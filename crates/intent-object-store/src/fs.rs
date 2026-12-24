//! Filesystem-backed [`ObjectStore`] for local/single-host orchestrators, dev,
//! CI, and operator-provisioned RWX NFSv4.1/EFS volumes.
//!
//! ## Concurrency and durability invariants
//! - Objects are never mutated in place outside [`ObjectStore::put`]: every
//!   `put` writes a fresh temporary inode, `fsync`s it, and publishes it
//!   atomically via `rename` or `hard_link`.
//! - Cross-process mutual exclusion uses two-level advisory locks on writable
//!   file descriptors (`O_RDWR | O_CREAT`, required by NFSv4.1/EFS `flock`):
//!   1. `tenants/<key_segment>/.tenant-lock` (`LOCK_SH` for `put`/`delete`,
//!      `LOCK_EX` for `delete_prefix`).
//!   2. `<parent>/.dir-lock` (`LOCK_EX` for `put`/`delete`, acquired only after
//!      holding `.tenant-lock` and never unlinked during `put`/`delete`).
//! - `PutCondition::IfNoneMatchAny` additionally uses atomic `hard_link` so
//!   concurrent creates across processes cannot race even under weak locking.
//! - Parent directories are `fsync`ed after every publish (`rename` or
//!   `hard_link` + `unlink`) and `delete`.
//! - O(1) `head` and ranged `get`: each object carries a dot-prefixed sidecar
//!   `.meta-<name>` storing `(dev, ino, size, mtime, ctime, sha256)` taken from
//!   `fstat` on the still-open temp descriptor after publish. Readers verify
//!   all stat fields on their open descriptor before trusting the sidecar, and
//!   fall back to hashing the open descriptor on any mismatch.
//! - RWX mounts must be NFSv4.1/EFS with close-to-open visibility and real
//!   server-side locking (never `local_lock=all`, never EBS RWO).

use std::fs::{File as StdFile, OpenOptions};
use std::io::{ErrorKind, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, StreamExt as _};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _, AsyncWriteExt as _};

use crate::error::{ObjectStoreError, Result};
use crate::key::{KeyPrefix, ObjectKey, TenantId};
use crate::store::{
    ByteRange, GetResponse, ListOptions, ListPage, ListedObject, ObjectMeta, ObjectStore,
    PresignedUrl, PutBody, PutCondition, PutOptions, PutResult,
};

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);
const READ_CHUNK_SIZE: usize = 64 * 1024;
const TENANT_LOCK_NAME: &str = ".tenant-lock";
const DIR_LOCK_NAME: &str = ".dir-lock";
const META_PREFIX: &str = ".meta-";
const META_VERSION: u8 = 1;

/// Local filesystem object store rooted at a directory.
pub struct FsObjectStore {
    root: PathBuf,
}

impl FsObjectStore {
    /// Create a filesystem object store rooted at `root`.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// Root directory of this store.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn key_path(&self, key: &ObjectKey) -> PathBuf {
        self.root.join(key.as_str())
    }

    fn prefix_dir(&self, prefix: &KeyPrefix) -> PathBuf {
        self.root.join(prefix.as_str())
    }

    fn tenant_dir(&self, tenant: &TenantId) -> PathBuf {
        self.root.join("tenants").join(tenant.key_segment())
    }
}

fn meta_path_for(dest: &Path) -> Option<PathBuf> {
    let name = dest.file_name()?.to_str()?;
    Some(dest.parent()?.join(format!("{META_PREFIX}{name}")))
}

fn format_etag(sha256: &[u8; 32]) -> String {
    let mut hex = String::with_capacity(66);
    hex.push('"');
    for b in sha256 {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    hex.push('"');
    hex
}

fn normalize_etag(etag: &str) -> &str {
    etag.trim().trim_matches('"')
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileStamp {
    dev: u64,
    ino: u64,
    size: u64,
    mtime_sec: i64,
    mtime_nsec: u32,
    ctime_sec: i64,
    ctime_nsec: u32,
}

impl FileStamp {
    fn from_metadata(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            Self {
                dev: meta.dev(),
                ino: meta.ino(),
                size: meta.len(),
                mtime_sec: meta.mtime(),
                mtime_nsec: u32::try_from(meta.mtime_nsec()).unwrap_or(0),
                ctime_sec: meta.ctime(),
                ctime_nsec: u32::try_from(meta.ctime_nsec()).unwrap_or(0),
            }
        }
        #[cfg(not(unix))]
        {
            let (modified_sec, modified_nanos) = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or((0, 0), |d| {
                    (
                        i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
                        d.subsec_nanos(),
                    )
                });
            Self {
                dev: 0,
                ino: 0,
                size: meta.len(),
                mtime_sec: modified_sec,
                mtime_nsec: modified_nanos,
                ctime_sec: modified_sec,
                ctime_nsec: modified_nanos,
            }
        }
    }

    fn encode_sidecar(&self, sha256: &[u8; 32]) -> [u8; 81] {
        let mut buf = [0u8; 81];
        buf[0] = META_VERSION;
        buf[1..9].copy_from_slice(&self.dev.to_le_bytes());
        buf[9..17].copy_from_slice(&self.ino.to_le_bytes());
        buf[17..25].copy_from_slice(&self.size.to_le_bytes());
        buf[25..33].copy_from_slice(&self.mtime_sec.to_le_bytes());
        buf[33..37].copy_from_slice(&self.mtime_nsec.to_le_bytes());
        buf[37..45].copy_from_slice(&self.ctime_sec.to_le_bytes());
        buf[45..49].copy_from_slice(&self.ctime_nsec.to_le_bytes());
        buf[49..81].copy_from_slice(sha256);
        buf
    }

    fn decode_sidecar(bytes: &[u8]) -> Option<(Self, [u8; 32])> {
        if bytes.len() != 81 || bytes[0] != META_VERSION {
            return None;
        }
        let stamp = Self {
            dev: u64::from_le_bytes(bytes[1..9].try_into().ok()?),
            ino: u64::from_le_bytes(bytes[9..17].try_into().ok()?),
            size: u64::from_le_bytes(bytes[17..25].try_into().ok()?),
            mtime_sec: i64::from_le_bytes(bytes[25..33].try_into().ok()?),
            mtime_nsec: u32::from_le_bytes(bytes[33..37].try_into().ok()?),
            ctime_sec: i64::from_le_bytes(bytes[37..45].try_into().ok()?),
            ctime_nsec: u32::from_le_bytes(bytes[45..49].try_into().ok()?),
        };
        let mut sha256 = [0u8; 32];
        sha256.copy_from_slice(&bytes[49..81]);
        Some((stamp, sha256))
    }
}

/// Advisory cross-process file lock guard (releases lock on drop).
struct FileLockGuard {
    _file: StdFile,
}

fn acquire_lock_sync(path: &Path, exclusive: bool) -> std::io::Result<FileLockGuard> {
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)?;
    if exclusive {
        file.lock()?;
    } else {
        file.lock_shared()?;
    }
    Ok(FileLockGuard { _file: file })
}

async fn acquire_lock(path: PathBuf, exclusive: bool) -> Result<FileLockGuard> {
    tokio::task::spawn_blocking(move || acquire_lock_sync(&path, exclusive))
        .await
        .map_err(|err| ObjectStoreError::Backend(format!("lock task failed: {err}")))?
        .map_err(ObjectStoreError::Io)
}

#[cfg_attr(
    not(unix),
    expect(
        clippy::unnecessary_wraps,
        reason = "unix implementation returns fsync I/O errors"
    )
)]
fn sync_parent_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        match StdFile::open(dir) {
            Ok(f) => {
                if let Err(err) = f.sync_all() {
                    // Some pseudo-filesystems return EINVAL on directory fsync.
                    if err.kind() != ErrorKind::InvalidInput {
                        return Err(err);
                    }
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

fn write_sidecar_sync(
    parent: &Path,
    dest: &Path,
    stamp: FileStamp,
    sha256: &[u8; 32],
) -> std::io::Result<()> {
    let Some(meta_dest) = meta_path_for(dest) else {
        return Ok(());
    };
    let tmp_name = format!(
        ".tmp-meta-{}-{}",
        std::process::id(),
        TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    );
    let tmp_meta = parent.join(tmp_name);
    let encoded = stamp.encode_sidecar(sha256);
    let write_res = (|| -> std::io::Result<()> {
        let mut f = StdFile::create(&tmp_meta)?;
        f.write_all(&encoded)?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp_meta, &meta_dest)?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp_meta);
    }
    write_res
}

fn read_sidecar_if_fresh_sync(dest: &Path, expected: FileStamp) -> Option<[u8; 32]> {
    let meta_dest = meta_path_for(dest)?;
    let bytes = std::fs::read(&meta_dest).ok()?;
    let (stored_stamp, sha256) = FileStamp::decode_sidecar(&bytes)?;
    if stored_stamp == expected {
        Some(sha256)
    } else {
        None
    }
}

fn hash_open_std_file(file: &mut StdFile) -> std::io::Result<[u8; 32]> {
    file.seek(SeekFrom::Start(0))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().into())
}

async fn hash_open_tokio_file(file: &mut tokio::fs::File) -> Result<[u8; 32]> {
    file.seek(SeekFrom::Start(0)).await?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().into())
}

fn is_internal_dotfile(name: &std::ffi::OsStr) -> bool {
    name.to_str().is_some_and(|s| s.starts_with('.'))
}

fn walk_files_sync(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if is_internal_dotfile(&entry.file_name()) {
            continue;
        }
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            walk_files_sync(&path, out)?;
        } else if file_type.is_file() {
            out.push(path);
        }
    }
    Ok(())
}

/// Remove every user file and internal dot-file under `dir`, returning ONLY
/// the number of user objects deleted, and prune empty subdirectories.
fn delete_prefix_sync(dir: &Path) -> std::io::Result<u64> {
    let entries = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err),
    };
    let mut deleted = 0u64;
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        let internal = is_internal_dotfile(&entry.file_name());
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            deleted += delete_prefix_sync(&path)?;
            let _ = std::fs::remove_dir(&path);
        } else if file_type.is_file() {
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    if !internal {
                        deleted += 1;
                    }
                }
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
    }
    sync_parent_dir(dir)?;
    Ok(deleted)
}

#[async_trait]
impl ObjectStore for FsObjectStore {
    async fn put(&self, key: &ObjectKey, body: PutBody, opts: PutOptions) -> Result<PutResult> {
        let tenant_dir = self.tenant_dir(key.tenant());
        tokio::fs::create_dir_all(&tenant_dir).await?;
        let tenant_lock = acquire_lock(tenant_dir.join(TENANT_LOCK_NAME), false).await?;

        let dest = self.key_path(key);
        let parent = dest
            .parent()
            .ok_or_else(|| ObjectStoreError::Backend("object key has no parent dir".to_owned()))?
            .to_path_buf();
        tokio::fs::create_dir_all(&parent).await?;

        let tmp_name = format!(
            ".tmp-{}-{}",
            std::process::id(),
            TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let tmp_path = parent.join(tmp_name);

        let write_result = async {
            let mut out = tokio::fs::File::create(&tmp_path).await?;
            let mut hasher = Sha256::new();
            let total = match body {
                PutBody::Bytes(bytes) => {
                    hasher.update(&bytes);
                    out.write_all(&bytes).await?;
                    bytes.len() as u64
                }
                PutBody::File(src) => {
                    let mut reader = tokio::fs::File::open(src).await?;
                    let mut buf = vec![0u8; 256 * 1024];
                    let mut written = 0u64;
                    loop {
                        let n = reader.read(&mut buf).await?;
                        if n == 0 {
                            break;
                        }
                        hasher.update(&buf[..n]);
                        out.write_all(&buf[..n]).await?;
                        written += n as u64;
                    }
                    written
                }
                PutBody::Stream(mut stream) => {
                    let mut written = 0u64;
                    while let Some(chunk) = stream.next().await {
                        let bytes = chunk?;
                        hasher.update(&bytes);
                        out.write_all(&bytes).await?;
                        written += bytes.len() as u64;
                    }
                    written
                }
            };
            if let Some(expected_len) = opts.content_length {
                if total != expected_len {
                    return Err(ObjectStoreError::ChecksumMismatch {
                        key: key.as_str().to_owned(),
                        expected: format!("{expected_len} bytes"),
                        actual: format!("{total} bytes"),
                    });
                }
            }
            out.sync_all().await?;
            // On Unix, keep the temp descriptor open across publish so we can
            // fstat the exact published inode after link/rename without a path
            // re-stat. On non-Unix (Windows), close before rename/hard_link to
            // avoid ERROR_SHARING_VIOLATION.
            #[cfg(unix)]
            let std_tmp = out.into_std().await;
            #[cfg(not(unix))]
            drop(out);
            let sha256: [u8; 32] = hasher.finalize().into();
            #[cfg(unix)]
            let res = (std_tmp, total, sha256);
            #[cfg(not(unix))]
            let res = (total, sha256);
            Ok::<_, ObjectStoreError>(res)
        }
        .await;

        #[cfg(unix)]
        let (std_tmp, total, sha256) = match write_result {
            Ok(parts) => parts,
            Err(err) => {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                drop(tenant_lock);
                return Err(err);
            }
        };
        #[cfg(not(unix))]
        let (total, sha256) = match write_result {
            Ok(parts) => parts,
            Err(err) => {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                drop(tenant_lock);
                return Err(err);
            }
        };

        let etag = format_etag(&sha256);
        let key_str = key.as_str().to_owned();
        let tmp_path_blocking = tmp_path.clone();
        let dest_blocking = dest.clone();
        let parent_blocking = parent.clone();
        let condition = opts.condition.clone();

        // Move `tenant_lock` into the blocking publish closure so dropping the
        // async future cannot release `.tenant-lock` while the blocking publish
        // or parent-dir fsync is still running.
        tokio::task::spawn_blocking(move || -> Result<()> {
            let _tenant_lock = tenant_lock;
            let _dir_lock = acquire_lock_sync(&parent_blocking.join(DIR_LOCK_NAME), true)?;

            let publish_result = (|| -> Result<()> {
                match condition {
                    PutCondition::None => {
                        if let Some(meta_dest) = meta_path_for(&dest_blocking) {
                            let _ = std::fs::remove_file(meta_dest);
                        }
                        std::fs::rename(&tmp_path_blocking, &dest_blocking)?;
                    }
                    PutCondition::IfNoneMatchAny => {
                        match std::fs::hard_link(&tmp_path_blocking, &dest_blocking) {
                            Ok(()) => {
                                let _ = std::fs::remove_file(&tmp_path_blocking);
                                if let Some(meta_dest) = meta_path_for(&dest_blocking) {
                                    let _ = std::fs::remove_file(meta_dest);
                                }
                            }
                            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                                return Err(ObjectStoreError::PreconditionFailed {
                                    key: key_str,
                                    message: "object already exists (If-None-Match: *)".to_owned(),
                                });
                            }
                            Err(err) => return Err(ObjectStoreError::Io(err)),
                        }
                    }
                    PutCondition::IfMatch(expected) => {
                        let mut existing = match StdFile::open(&dest_blocking) {
                            Ok(f) => f,
                            Err(err) if err.kind() == ErrorKind::NotFound => {
                                return Err(ObjectStoreError::PreconditionFailed {
                                    key: key_str,
                                    message: "object does not exist (If-Match)".to_owned(),
                                });
                            }
                            Err(err) => return Err(ObjectStoreError::Io(err)),
                        };
                        let existing_stamp = FileStamp::from_metadata(&existing.metadata()?);
                        let current_sha =
                            match read_sidecar_if_fresh_sync(&dest_blocking, existing_stamp) {
                                Some(sha) => sha,
                                None => hash_open_std_file(&mut existing)?,
                            };
                        drop(existing);
                        let current_etag = format_etag(&current_sha);
                        if normalize_etag(&current_etag) != normalize_etag(&expected) {
                            return Err(ObjectStoreError::PreconditionFailed {
                                key: key_str,
                                message: format!(
                                    "ETag mismatch: expected {expected}, current {current_etag}"
                                ),
                            });
                        }
                        if let Some(meta_dest) = meta_path_for(&dest_blocking) {
                            let _ = std::fs::remove_file(meta_dest);
                        }
                        std::fs::rename(&tmp_path_blocking, &dest_blocking)?;
                    }
                }

                // On Unix, fstat the still-open temp descriptor after
                // link/rename so (dev, ino, size, mtime, ctime) reflect the
                // published inode. On non-Unix, the handle was closed prior to
                // publish, so stat the published destination under `.dir-lock`.
                #[cfg(unix)]
                let published_stamp = {
                    let stamp = FileStamp::from_metadata(&std_tmp.metadata()?);
                    drop(std_tmp);
                    stamp
                };
                #[cfg(not(unix))]
                let published_stamp = FileStamp::from_metadata(&std::fs::metadata(&dest_blocking)?);

                write_sidecar_sync(&parent_blocking, &dest_blocking, published_stamp, &sha256)?;
                sync_parent_dir(&parent_blocking)?;
                Ok(())
            })();

            if publish_result.is_err() {
                let _ = std::fs::remove_file(&tmp_path_blocking);
            }
            publish_result
        })
        .await
        .map_err(|err| ObjectStoreError::Backend(format!("put publish task failed: {err}")))??;

        Ok(PutResult {
            bytes: total,
            sha256,
            etag,
        })
    }

    async fn get(&self, key: &ObjectKey, range: Option<ByteRange>) -> Result<GetResponse> {
        let path = self.key_path(key);
        let mut file = match tokio::fs::File::open(&path).await {
            Ok(file) => file,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return Err(ObjectStoreError::NotFound {
                    key: key.as_str().to_owned(),
                });
            }
            Err(err) => return Err(ObjectStoreError::Io(err)),
        };
        let meta = file.metadata().await?;
        let total_size = meta.len();
        let last_modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        let stamp = FileStamp::from_metadata(&meta);

        let (start, remaining) = match range {
            None => (0u64, total_size),
            Some(r) => {
                if total_size == 0 || r.start >= total_size {
                    return Err(ObjectStoreError::InvalidRange {
                        key: key.as_str().to_owned(),
                        message: format!(
                            "range {}-{} out of bounds for object of size {total_size}",
                            r.start, r.end_inclusive
                        ),
                    });
                }
                let end = r.end_inclusive.min(total_size - 1);
                (r.start, end - r.start + 1)
            }
        };

        let path_for_meta = path.clone();
        let cached_sha =
            tokio::task::spawn_blocking(move || read_sidecar_if_fresh_sync(&path_for_meta, stamp))
                .await
                .map_err(|err| {
                    ObjectStoreError::Backend(format!("sidecar read task failed: {err}"))
                })?;

        let sha256 = match cached_sha {
            Some(sha) => sha,
            None => hash_open_tokio_file(&mut file).await?,
        };
        let etag = format_etag(&sha256);

        file.seek(SeekFrom::Start(start)).await?;

        let body_stream = stream::unfold((file, remaining), |(mut file, mut rem)| async move {
            if rem == 0 {
                return None;
            }
            let to_read =
                usize::try_from(rem.min(READ_CHUNK_SIZE as u64)).unwrap_or(READ_CHUNK_SIZE);
            let mut buf = vec![0u8; to_read];
            match file.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    rem -= n as u64;
                    Some((Ok(Bytes::from(buf)), (file, rem)))
                }
                Err(err) => Some((Err(ObjectStoreError::Io(err)), (file, 0))),
            }
        });

        Ok(GetResponse {
            meta: ObjectMeta {
                key: key.clone(),
                size: remaining,
                etag,
                sha256: if range.is_none() { Some(sha256) } else { None },
                last_modified,
            },
            body: Box::pin(body_stream),
        })
    }

    async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta> {
        let path = self.key_path(key);
        let key_clone = key.clone();
        tokio::task::spawn_blocking(move || -> Result<ObjectMeta> {
            let mut file = match StdFile::open(&path) {
                Ok(f) => f,
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    return Err(ObjectStoreError::NotFound {
                        key: key_clone.as_str().to_owned(),
                    });
                }
                Err(err) => return Err(ObjectStoreError::Io(err)),
            };
            let meta = file.metadata()?;
            let size = meta.len();
            let last_modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            let stamp = FileStamp::from_metadata(&meta);
            let sha256 = match read_sidecar_if_fresh_sync(&path, stamp) {
                Some(sha) => sha,
                None => hash_open_std_file(&mut file)?,
            };
            Ok(ObjectMeta {
                key: key_clone,
                size,
                etag: format_etag(&sha256),
                sha256: Some(sha256),
                last_modified,
            })
        })
        .await
        .map_err(|err| ObjectStoreError::Backend(format!("head task failed: {err}")))?
    }

    async fn list(&self, prefix: &KeyPrefix, opts: ListOptions) -> Result<ListPage> {
        let dir = self.prefix_dir(prefix);
        let paths = tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            walk_files_sync(&dir, &mut out)?;
            Ok::<_, std::io::Error>(out)
        })
        .await
        .map_err(|err| ObjectStoreError::Backend(format!("list walk task failed: {err}")))??;

        let mut all = Vec::new();
        for path in paths {
            let Ok(rel) = path.strip_prefix(&self.root) else {
                continue;
            };
            let raw_key = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            let Ok(key) = ObjectKey::parse_for_tenant(prefix.tenant(), &raw_key) else {
                continue;
            };
            let meta = match tokio::fs::metadata(&path).await {
                Ok(meta) => meta,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err) => return Err(ObjectStoreError::Io(err)),
            };
            let last_modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            all.push(ListedObject {
                key,
                size: meta.len(),
                etag: None,
                last_modified,
            });
        }

        all.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));

        if let Some(ref cursor) = opts.continuation_token {
            all.retain(|obj| obj.key.as_str() > cursor.as_str());
        }

        let max_keys = opts
            .max_keys
            .map(|n| usize::try_from(n).unwrap_or(usize::MAX));
        let next_continuation_token = match max_keys {
            Some(limit) if all.len() > limit => {
                all.truncate(limit);
                all.last().map(|obj| obj.key.as_str().to_owned())
            }
            _ => None,
        };

        Ok(ListPage {
            objects: all,
            next_continuation_token,
        })
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        let tenant_dir = self.tenant_dir(key.tenant());
        let path = self.key_path(key);
        // Never create directories or lock files when the tenant or target is absent.
        if !tokio::fs::try_exists(&tenant_dir).await? || !tokio::fs::try_exists(&path).await? {
            return Ok(());
        }
        let tenant_lock = acquire_lock(tenant_dir.join(TENANT_LOCK_NAME), false).await?;
        tokio::task::spawn_blocking(move || -> Result<()> {
            let _tenant_lock = tenant_lock;
            let Some(parent) = path.parent() else {
                return Ok(());
            };
            if !parent.exists() {
                return Ok(());
            }
            let _dir_lock = acquire_lock_sync(&parent.join(DIR_LOCK_NAME), true)?;
            if let Some(meta_dest) = meta_path_for(&path) {
                let _ = std::fs::remove_file(meta_dest);
            }
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(ObjectStoreError::Io(err)),
            }
            sync_parent_dir(parent)?;
            Ok(())
        })
        .await
        .map_err(|err| ObjectStoreError::Backend(format!("delete task failed: {err}")))??;
        Ok(())
    }

    async fn delete_prefix(&self, prefix: &KeyPrefix) -> Result<u64> {
        let tenant_dir = self.tenant_dir(prefix.tenant());
        let dir = self.prefix_dir(prefix);
        // Never create directories or lock files when the tenant or prefix is absent.
        if !tokio::fs::try_exists(&tenant_dir).await? || !tokio::fs::try_exists(&dir).await? {
            return Ok(0);
        }
        let tenant_lock = acquire_lock(tenant_dir.join(TENANT_LOCK_NAME), true).await?;
        tokio::task::spawn_blocking(move || -> std::io::Result<u64> {
            let _tenant_lock = tenant_lock;
            if !dir.exists() {
                return Ok(0);
            }
            delete_prefix_sync(&dir)
        })
        .await
        .map_err(|err| ObjectStoreError::Backend(format!("delete_prefix task failed: {err}")))?
        .map_err(ObjectStoreError::Io)
    }

    async fn presign_get(&self, _key: &ObjectKey, _expires_in: Duration) -> Result<PresignedUrl> {
        Err(ObjectStoreError::Unsupported(
            "presign_get is not supported by FsObjectStore".to_owned(),
        ))
    }
}
