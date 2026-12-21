//! Filesystem-backed [`ObjectStore`] for tests and local runs.

use std::io::{ErrorKind, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, StreamExt as _};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _, AsyncWriteExt as _};
use tokio::sync::Mutex;

use crate::error::{ObjectStoreError, Result};
use crate::key::{KeyPrefix, ObjectKey};
use crate::store::{
    ByteRange, GetResponse, ListOptions, ListPage, ListedObject, ObjectMeta, ObjectStore,
    PresignedUrl, PutBody, PutCondition, PutOptions, PutResult,
};

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);
const READ_CHUNK_SIZE: usize = 64 * 1024;

/// Local filesystem object store rooted at a directory.
pub struct FsObjectStore {
    root: PathBuf,
    write_lock: Mutex<()>,
}

impl FsObjectStore {
    /// Create a filesystem object store rooted at `root`.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            write_lock: Mutex::new(()),
        }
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

async fn hash_file(path: &Path) -> Result<(u64, [u8; 32])> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut total = 0u64;
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((total, hasher.finalize().into()))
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
        let file_name = entry.file_name();
        if let Some(name) = file_name.to_str() {
            if name.starts_with(".tmp-") {
                continue;
            }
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

#[async_trait]
impl ObjectStore for FsObjectStore {
    async fn put(&self, key: &ObjectKey, body: PutBody, opts: PutOptions) -> Result<PutResult> {
        let dest = self.key_path(key);
        let parent = dest
            .parent()
            .ok_or_else(|| ObjectStoreError::Backend("object key has no parent dir".to_owned()))?;
        tokio::fs::create_dir_all(parent).await?;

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
            drop(out);

            let sha256: [u8; 32] = hasher.finalize().into();
            let etag = format_etag(&sha256);

            let _guard = self.write_lock.lock().await;
            match &opts.condition {
                PutCondition::None => {}
                PutCondition::IfNoneMatchAny => {
                    if tokio::fs::try_exists(&dest).await? {
                        return Err(ObjectStoreError::PreconditionFailed {
                            key: key.as_str().to_owned(),
                            message: "object already exists (If-None-Match: *)".to_owned(),
                        });
                    }
                }
                PutCondition::IfMatch(expected) => {
                    if !tokio::fs::try_exists(&dest).await? {
                        return Err(ObjectStoreError::PreconditionFailed {
                            key: key.as_str().to_owned(),
                            message: "object does not exist (If-Match)".to_owned(),
                        });
                    }
                    let (_, current_sha) = hash_file(&dest).await?;
                    let current_etag = format_etag(&current_sha);
                    if normalize_etag(&current_etag) != normalize_etag(expected) {
                        return Err(ObjectStoreError::PreconditionFailed {
                            key: key.as_str().to_owned(),
                            message: format!(
                                "ETag mismatch: expected {expected}, current {current_etag}"
                            ),
                        });
                    }
                }
            }

            tokio::fs::rename(&tmp_path, &dest).await?;
            Ok::<_, ObjectStoreError>(PutResult {
                bytes: total,
                sha256,
                etag,
            })
        }
        .await;

        if write_result.is_err() {
            let _ = tokio::fs::remove_file(&tmp_path).await;
        }
        write_result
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
        let last_modified = meta.modified()?;

        // Compute SHA-256 on the already-opened file descriptor (avoids TOCTOU re-open).
        let mut hasher = Sha256::new();
        let mut hash_buf = vec![0u8; 256 * 1024];
        loop {
            let n = file.read(&mut hash_buf).await?;
            if n == 0 {
                break;
            }
            hasher.update(&hash_buf[..n]);
        }
        let sha256: [u8; 32] = hasher.finalize().into();
        let etag = format_etag(&sha256);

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
        let meta = match tokio::fs::metadata(&path).await {
            Ok(meta) => meta,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return Err(ObjectStoreError::NotFound {
                    key: key.as_str().to_owned(),
                });
            }
            Err(err) => return Err(ObjectStoreError::Io(err)),
        };
        let last_modified = meta.modified()?;
        let (size, sha256) = hash_file(&path).await?;
        Ok(ObjectMeta {
            key: key.clone(),
            size,
            etag: format_etag(&sha256),
            sha256: Some(sha256),
            last_modified,
        })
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
            let last_modified = meta.modified()?;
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
        let _guard = self.write_lock.lock().await;
        let path = self.key_path(key);
        match tokio::fs::remove_file(&path).await {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
            Err(err) => Err(ObjectStoreError::Io(err)),
        }
    }

    async fn delete_prefix(&self, prefix: &KeyPrefix) -> Result<u64> {
        let _guard = self.write_lock.lock().await;
        let dir = self.prefix_dir(prefix);
        let paths = tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            walk_files_sync(&dir, &mut out)?;
            Ok::<_, std::io::Error>(out)
        })
        .await
        .map_err(|err| ObjectStoreError::Backend(format!("delete_prefix walk failed: {err}")))??;

        let mut deleted = 0u64;
        for path in paths {
            match tokio::fs::remove_file(&path).await {
                Ok(()) => deleted += 1,
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(ObjectStoreError::Io(err)),
            }
        }
        Ok(deleted)
    }

    async fn presign_get(&self, _key: &ObjectKey, _expires_in: Duration) -> Result<PresignedUrl> {
        Err(ObjectStoreError::Unsupported(
            "presign_get is not supported by FsObjectStore".to_owned(),
        ))
    }
}
