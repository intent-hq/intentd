//! General [`ObjectStore`] trait, [`TenantStore`] per-tenant handle, and
//! parallel ranged download helpers.

use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, Stream, StreamExt as _, TryStreamExt as _};
use tokio::io::{AsyncSeekExt as _, AsyncWriteExt as _};
use tokio::sync::Mutex;

use crate::error::{ObjectStoreError, Result};
use crate::key::{KeyPrefix, ObjectKey, ObjectKind, TenantId, TenantKeyBuilder};

static DL_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Boxed async byte stream used for streaming puts and gets.
pub type BoxByteStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send + 'static>>;

/// Input payload for [`ObjectStore::put`].
pub enum PutBody {
    /// In-memory bytes.
    Bytes(Bytes),
    /// On-disk file path (streamed in chunks without loading the whole file into memory).
    File(PathBuf),
    /// Arbitrary async byte stream.
    Stream(BoxByteStream),
}

impl PutBody {
    /// Wrap a [`Bytes`] buffer.
    #[must_use]
    pub fn from_bytes(bytes: impl Into<Bytes>) -> Self {
        Self::Bytes(bytes.into())
    }

    /// Wrap an on-disk file path.
    #[must_use]
    pub fn from_file(path: impl Into<PathBuf>) -> Self {
        Self::File(path.into())
    }

    /// Wrap an async byte stream.
    #[must_use]
    pub fn from_stream<S>(stream: S) -> Self
    where
        S: Stream<Item = Result<Bytes>> + Send + 'static,
    {
        Self::Stream(Box::pin(stream))
    }
}

impl From<Bytes> for PutBody {
    fn from(bytes: Bytes) -> Self {
        Self::Bytes(bytes)
    }
}

impl From<Vec<u8>> for PutBody {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Bytes(Bytes::from(bytes))
    }
}

impl From<PathBuf> for PutBody {
    fn from(path: PathBuf) -> Self {
        Self::File(path)
    }
}

/// Optional write precondition for [`ObjectStore::put`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum PutCondition {
    /// Unconditional overwrite.
    #[default]
    None,
    /// Create-only (`If-None-Match: *`); fails with [`ObjectStoreError::PreconditionFailed`]
    /// if the object already exists.
    IfNoneMatchAny,
    /// Compare-and-swap (`If-Match: <etag>`); fails with [`ObjectStoreError::PreconditionFailed`]
    /// if the object is missing or its current `ETag` differs.
    IfMatch(String),
}

/// Options for [`ObjectStore::put`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PutOptions {
    /// Optional expected content length in bytes (verified when supplied).
    pub content_length: Option<u64>,
    /// Optional MIME content type (for example `application/octet-stream`).
    pub content_type: Option<String>,
    /// Optional conditional write precondition.
    pub condition: PutCondition,
}

impl PutOptions {
    /// Set expected content length.
    #[must_use]
    pub const fn with_content_length(mut self, len: u64) -> Self {
        self.content_length = Some(len);
        self
    }

    /// Set MIME content type.
    #[must_use]
    pub fn with_content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = Some(content_type.into());
        self
    }

    /// Require that the object does not yet exist (`If-None-Match: *`).
    #[must_use]
    pub fn if_none_match_any(mut self) -> Self {
        self.condition = PutCondition::IfNoneMatchAny;
        self
    }

    /// Require that the existing object matches `etag` (`If-Match: <etag>`).
    #[must_use]
    pub fn if_match(mut self, etag: impl Into<String>) -> Self {
        self.condition = PutCondition::IfMatch(etag.into());
        self
    }
}

/// Result of a successful [`ObjectStore::put`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutResult {
    /// Total bytes written.
    pub bytes: u64,
    /// SHA-256 digest of the uploaded bytes.
    pub sha256: [u8; 32],
    /// Backend `ETag` (usable with [`PutCondition::IfMatch`]).
    pub etag: String,
}

/// Inclusive byte range `[start, end_inclusive]` for [`ObjectStore::get`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    /// First byte offset (0-based, inclusive).
    pub start: u64,
    /// Last byte offset (0-based, inclusive).
    pub end_inclusive: u64,
}

impl ByteRange {
    /// Construct an inclusive byte range `[start, end_inclusive]`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::InvalidRange`] if `start > end_inclusive`.
    pub fn new(start: u64, end_inclusive: u64) -> Result<Self> {
        if start > end_inclusive {
            return Err(ObjectStoreError::InvalidRange {
                key: String::new(),
                message: format!("start ({start}) > end_inclusive ({end_inclusive})"),
            });
        }
        Ok(Self {
            start,
            end_inclusive,
        })
    }

    /// Number of bytes spanned by this range.
    #[must_use]
    pub const fn len(&self) -> u64 {
        (self.end_inclusive - self.start).saturating_add(1)
    }

    /// Always false for a valid inclusive range.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        false
    }

    /// Format as an HTTP `Range` header value (`bytes=start-end`).
    #[must_use]
    pub fn to_http_header(&self) -> String {
        format!("bytes={}-{}", self.start, self.end_inclusive)
    }
}

/// Metadata for a stored object returned by [`ObjectStore::head`] and [`ObjectStore::get`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    /// Validated object key.
    pub key: ObjectKey,
    /// Byte length of the object (or returned slice for a ranged `get`).
    pub size: u64,
    /// Backend `ETag`.
    pub etag: String,
    /// Optional SHA-256 checksum (present when stored/returned by the backend).
    pub sha256: Option<[u8; 32]>,
    /// Backend last-modified timestamp.
    pub last_modified: SystemTime,
}

/// Streaming response from [`ObjectStore::get`].
pub struct GetResponse {
    /// Object metadata.
    pub meta: ObjectMeta,
    /// Async stream of body chunks.
    pub body: BoxByteStream,
}

impl GetResponse {
    /// Collect the entire stream into a contiguous [`Bytes`] buffer.
    ///
    /// # Errors
    ///
    /// Propagates any stream read error.
    pub async fn collect_bytes(mut self) -> Result<Bytes> {
        let mut buf = Vec::with_capacity(usize::try_from(self.meta.size).unwrap_or(0));
        while let Some(chunk) = self.body.next().await {
            buf.extend_from_slice(&chunk?);
        }
        Ok(Bytes::from(buf))
    }

    /// Stream the response atomically to `dest` via a sibling temp file + rename.
    /// Returns total bytes written.
    ///
    /// # Errors
    ///
    /// Propagates stream read or local I/O errors.
    pub async fn write_to_file(mut self, dest: &Path) -> Result<u64> {
        if let Some(parent) = dest.parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent).await?;
            }
        }
        let tmp_path = dest.with_file_name(format!(
            ".tmp-get-{}-{}",
            std::process::id(),
            DL_TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let res = async {
            let mut file = tokio::fs::File::create(&tmp_path).await?;
            let mut total = 0u64;
            while let Some(chunk) = self.body.next().await {
                let bytes = chunk?;
                file.write_all(&bytes).await?;
                total += bytes.len() as u64;
            }
            file.sync_all().await?;
            drop(file);
            tokio::fs::rename(&tmp_path, dest).await?;
            Ok::<_, ObjectStoreError>(total)
        }
        .await;
        if res.is_err() {
            let _ = tokio::fs::remove_file(&tmp_path).await;
        }
        res
    }
}

/// Pagination options for [`ObjectStore::list`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListOptions {
    /// Maximum number of objects to return in one page.
    pub max_keys: Option<u32>,
    /// Opaque continuation token from the previous [`ListPage::next_continuation_token`].
    pub continuation_token: Option<String>,
}

/// Entry returned in a [`ListPage`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    /// Validated object key.
    pub key: ObjectKey,
    /// Object size in bytes.
    pub size: u64,
    /// Optional `ETag`.
    pub etag: Option<String>,
    /// Backend last-modified timestamp.
    pub last_modified: SystemTime,
}

impl ListedObject {
    /// Age of this object relative to `now` (clamped to zero if `last_modified` is in the future).
    #[must_use]
    pub fn age(&self, now: SystemTime) -> Duration {
        now.duration_since(self.last_modified)
            .unwrap_or(Duration::ZERO)
    }
}

/// One page of results from [`ObjectStore::list`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPage {
    /// Objects in this page, sorted lexicographically by key.
    pub objects: Vec<ListedObject>,
    /// Token to fetch the next page, or `None` if this is the final page.
    pub next_continuation_token: Option<String>,
}

/// Presigned GET URL returned by [`ObjectStore::presign_get`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PresignedUrl {
    /// Signed HTTP(S) URL.
    pub url: String,
    /// Approximate expiration timestamp.
    pub expires_at: SystemTime,
}

/// Tuning parameters for parallel ranged downloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParallelDownloadConfig {
    /// Chunk size in bytes for each ranged GET (default 8 MiB).
    pub chunk_size: u64,
    /// Maximum concurrent ranged GET requests (default 8).
    pub max_concurrency: usize,
}

impl Default for ParallelDownloadConfig {
    fn default() -> Self {
        Self {
            chunk_size: 8 * 1024 * 1024,
            max_concurrency: 8,
        }
    }
}

/// Backend-agnostic object store trait (implemented by [`crate::FsObjectStore`]
/// and [`crate::S3ObjectStore`]).
#[async_trait]
pub trait ObjectStore: Send + Sync {
    /// Store an object with SHA-256 verification, multipart upload for large
    /// payloads, and optional conditional write preconditions.
    async fn put(&self, key: &ObjectKey, body: PutBody, opts: PutOptions) -> Result<PutResult>;

    /// Fetch an object as a byte stream, optionally limited to an inclusive byte range.
    async fn get(&self, key: &ObjectKey, range: Option<ByteRange>) -> Result<GetResponse>;

    /// Read object metadata (size, `ETag`, optional SHA-256, last-modified) without
    /// transferring the object body.
    async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta>;

    /// List objects under `prefix` with pagination.
    async fn list(&self, prefix: &KeyPrefix, opts: ListOptions) -> Result<ListPage>;

    /// Delete an object. Idempotent: deleting a missing key succeeds.
    async fn delete(&self, key: &ObjectKey) -> Result<()>;

    /// Delete all objects under `prefix` (paginated list + batched deletes on S3),
    /// returning the number of deleted objects. Idempotent on an empty prefix.
    async fn delete_prefix(&self, prefix: &KeyPrefix) -> Result<u64>;

    /// Generate a presigned GET URL valid for `expires_in`.
    ///
    /// Backends that do not serve HTTP URLs (such as [`crate::FsObjectStore`])
    /// return [`ObjectStoreError::Unsupported`].
    async fn presign_get(&self, key: &ObjectKey, expires_in: Duration) -> Result<PresignedUrl>;
}

/// Stream an object in byte order using parallel ranged GETs with a
/// configurable piece size (`cfg.chunk_size`) and bounded prefetch concurrency
/// (`cfg.max_concurrency`).
///
/// # Errors
///
/// Propagates `head` or initial `get` errors.
pub async fn download_parallel_stream(
    store: Arc<dyn ObjectStore>,
    key: ObjectKey,
    cfg: ParallelDownloadConfig,
) -> Result<BoxByteStream> {
    let meta = store.head(&key).await?;
    if meta.size == 0 {
        return Ok(Box::pin(stream::empty()));
    }
    let chunk_size = cfg.chunk_size.max(64 * 1024);
    let concurrency = cfg.max_concurrency.max(1);
    if meta.size <= chunk_size {
        return Ok(store.get(&key, None).await?.body);
    }

    let expected_etag = meta.etag;
    let ranges = compute_byte_ranges(meta.size, chunk_size);
    let piece_stream = stream::iter(ranges)
        .map(move |range| {
            let store = Arc::clone(&store);
            let key = key.clone();
            let expected_etag = expected_etag.clone();
            async move {
                let resp = store.get(&key, Some(range)).await?;
                if resp.meta.etag != expected_etag {
                    return Err(ObjectStoreError::PreconditionFailed {
                        key: key.as_str().to_owned(),
                        message: format!(
                            "object changed during parallel download (expected ETag {expected_etag}, got {})",
                            resp.meta.etag
                        ),
                    });
                }
                let bytes = resp.collect_bytes().await?;
                if bytes.len() as u64 != range.len() {
                    return Err(ObjectStoreError::Unavailable(format!(
                        "short ranged read for {}: expected {} bytes, got {}",
                        key.as_str(),
                        range.len(),
                        bytes.len()
                    )));
                }
                Ok(bytes)
            }
        })
        .buffered(concurrency);
    Ok(Box::pin(piece_stream))
}

/// Download an object into memory using parallel ranged GETs when larger than
/// `cfg.chunk_size`.
///
/// # Errors
///
/// Propagates `head` or ranged `get` errors.
pub async fn download_parallel_bytes(
    store: &dyn ObjectStore,
    key: &ObjectKey,
    cfg: ParallelDownloadConfig,
) -> Result<Bytes> {
    let meta = store.head(key).await?;
    if meta.size == 0 {
        return Ok(Bytes::new());
    }
    let chunk_size = cfg.chunk_size.max(64 * 1024);
    let concurrency = cfg.max_concurrency.max(1);
    if meta.size <= chunk_size {
        return store.get(key, None).await?.collect_bytes().await;
    }

    let total_usize = usize::try_from(meta.size).map_err(|_| {
        ObjectStoreError::Backend(format!(
            "object {} ({} bytes) exceeds addressable memory",
            key.as_str(),
            meta.size
        ))
    })?;
    let expected_etag = meta.etag;
    let ranges = compute_byte_ranges(meta.size, chunk_size);
    let chunks: Vec<(u64, Bytes)> = stream::iter(ranges)
        .map(|range| {
            let expected_etag = expected_etag.clone();
            async move {
                let resp = store.get(key, Some(range)).await?;
                if resp.meta.etag != expected_etag {
                    return Err(ObjectStoreError::PreconditionFailed {
                        key: key.as_str().to_owned(),
                        message: format!(
                            "object changed during parallel download (expected ETag {expected_etag}, got {})",
                            resp.meta.etag
                        ),
                    });
                }
                let bytes = resp.collect_bytes().await?;
                if bytes.len() as u64 != range.len() {
                    return Err(ObjectStoreError::Unavailable(format!(
                        "short ranged read for {}: expected {} bytes, got {}",
                        key.as_str(),
                        range.len(),
                        bytes.len()
                    )));
                }
                Ok::<_, ObjectStoreError>((range.start, bytes))
            }
        })
        .buffer_unordered(concurrency)
        .try_collect()
        .await?;

    let mut assembled = vec![0u8; total_usize];
    for (start, chunk) in chunks {
        let offset = usize::try_from(start)
            .map_err(|_| ObjectStoreError::Backend("range start overflow".to_owned()))?;
        let end = offset + chunk.len();
        if end > assembled.len() {
            return Err(ObjectStoreError::Backend(format!(
                "ranged GET returned out-of-bounds chunk for {}",
                key.as_str()
            )));
        }
        assembled[offset..end].copy_from_slice(&chunk);
    }
    Ok(Bytes::from(assembled))
}

/// Download an object atomically to `dest` on disk using parallel ranged GETs.
///
/// # Errors
///
/// Propagates `head`, ranged `get`, or local file I/O errors.
pub async fn download_parallel_to_file(
    store: &dyn ObjectStore,
    key: &ObjectKey,
    dest: &Path,
    cfg: ParallelDownloadConfig,
) -> Result<u64> {
    let meta = store.head(key).await?;
    let chunk_size = cfg.chunk_size.max(64 * 1024);
    let concurrency = cfg.max_concurrency.max(1);

    if meta.size <= chunk_size {
        return store.get(key, None).await?.write_to_file(dest).await;
    }

    if let Some(parent) = dest.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent).await?;
        }
    }
    let tmp_path = dest.with_file_name(format!(
        ".tmp-par-{}-{}",
        std::process::id(),
        DL_TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));

    let dl_result = async {
        let file = tokio::fs::File::create(&tmp_path).await?;
        file.set_len(meta.size).await?;
        let file = Arc::new(Mutex::new(file));

        let expected_etag = meta.etag;
        let ranges = compute_byte_ranges(meta.size, chunk_size);
        stream::iter(ranges)
            .map(|range| {
                let file = Arc::clone(&file);
                let expected_etag = expected_etag.clone();
                async move {
                    let resp = store.get(key, Some(range)).await?;
                    if resp.meta.etag != expected_etag {
                        return Err(ObjectStoreError::PreconditionFailed {
                            key: key.as_str().to_owned(),
                            message: format!(
                                "object changed during parallel download (expected ETag {expected_etag}, got {})",
                                resp.meta.etag
                            ),
                        });
                    }
                    let chunk = resp.collect_bytes().await?;
                    if chunk.len() as u64 != range.len() {
                        return Err(ObjectStoreError::Unavailable(format!(
                            "short ranged read for {}: expected {} bytes, got {}",
                            key.as_str(),
                            range.len(),
                            chunk.len()
                        )));
                    }
                    let mut guard = file.lock().await;
                    guard.seek(SeekFrom::Start(range.start)).await?;
                    guard.write_all(&chunk).await?;
                    Ok::<_, ObjectStoreError>(())
                }
            })
            .buffer_unordered(concurrency)
            .try_collect::<Vec<()>>()
            .await?;

        {
            let guard = file.lock().await;
            guard.sync_all().await?;
        }
        drop(file);
        tokio::fs::rename(&tmp_path, dest).await?;
        Ok::<_, ObjectStoreError>(meta.size)
    }
    .await;

    if dl_result.is_err() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
    }
    dl_result
}

pub(crate) fn compute_byte_ranges(total_bytes: u64, chunk_size: u64) -> Vec<ByteRange> {
    let mut ranges = Vec::new();
    let mut start = 0u64;
    while start < total_bytes {
        let end = (start + chunk_size - 1).min(total_bytes - 1);
        ranges.push(ByteRange {
            start,
            end_inclusive: end,
        });
        start = end + 1;
    }
    ranges
}

/// Per-tenant object store handle bound to one [`TenantId`].
///
/// Callers build keys and prefixes through this handle (guaranteeing the tenant
/// comes from the session) and every operation refuses keys/prefixes belonging
/// to any other tenant with [`ObjectStoreError::CrossTenantAccess`].
#[derive(Clone)]
pub struct TenantStore {
    store: Arc<dyn ObjectStore>,
    keys: TenantKeyBuilder,
}

impl TenantStore {
    /// Bind an [`ObjectStore`] backend to a single validated [`TenantId`].
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, tenant: TenantId) -> Self {
        Self {
            store,
            keys: TenantKeyBuilder::new(tenant),
        }
    }

    /// The bound tenant identifier.
    #[must_use]
    pub fn tenant(&self) -> &TenantId {
        self.keys.tenant()
    }

    /// Build a validated [`ObjectKey`] for this tenant.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::InvalidKey`] if `segments` is empty or invalid.
    pub fn key(&self, kind: ObjectKind, segments: &[&str]) -> Result<ObjectKey> {
        self.keys.key(kind, segments)
    }

    /// Build a validated [`KeyPrefix`] for this tenant.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::InvalidKey`] if any segment is invalid.
    pub fn prefix(&self, kind: ObjectKind, segments: &[&str]) -> Result<KeyPrefix> {
        self.keys.prefix(kind, segments)
    }

    fn check_tenant(&self, key_tenant: &TenantId) -> Result<()> {
        if key_tenant != self.tenant() {
            return Err(ObjectStoreError::CrossTenantAccess {
                expected: self.tenant().as_str().to_owned(),
                actual: key_tenant.as_str().to_owned(),
            });
        }
        Ok(())
    }

    /// Put an object for this tenant.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `key` belongs to
    /// another tenant, or propagates backend errors.
    pub async fn put(&self, key: &ObjectKey, body: PutBody, opts: PutOptions) -> Result<PutResult> {
        self.check_tenant(key.tenant())?;
        self.store.put(key, body, opts).await
    }

    /// Put an on-disk file for this tenant (streaming multipart upload with
    /// SHA-256 above the backend threshold).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `key` belongs to
    /// another tenant, or propagates backend / I/O errors.
    pub async fn put_file(
        &self,
        key: &ObjectKey,
        path: impl Into<PathBuf>,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.put(key, PutBody::File(path.into()), opts).await
    }

    /// Get an object (or inclusive byte range) for this tenant.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `key` belongs to
    /// another tenant, or propagates backend errors.
    pub async fn get(&self, key: &ObjectKey, range: Option<ByteRange>) -> Result<GetResponse> {
        self.check_tenant(key.tenant())?;
        self.store.get(key, range).await
    }

    /// Get an inclusive byte range of an object for this tenant.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `key` belongs to
    /// another tenant, or propagates backend errors.
    pub async fn get_range(&self, key: &ObjectKey, range: ByteRange) -> Result<GetResponse> {
        self.get(key, Some(range)).await
    }

    /// Stream an object in byte order using parallel ranged GETs with a
    /// configurable piece size.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `key` belongs to
    /// another tenant, or propagates backend errors.
    pub async fn get_parallel_stream(
        &self,
        key: &ObjectKey,
        cfg: ParallelDownloadConfig,
    ) -> Result<BoxByteStream> {
        self.check_tenant(key.tenant())?;
        download_parallel_stream(Arc::clone(&self.store), key.clone(), cfg).await
    }

    /// Head an object for this tenant.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `key` belongs to
    /// another tenant, or propagates backend errors.
    pub async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta> {
        self.check_tenant(key.tenant())?;
        self.store.head(key).await
    }

    /// List one page of objects under `prefix` for this tenant.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `prefix` belongs to
    /// another tenant, or propagates backend errors.
    pub async fn list(&self, prefix: &KeyPrefix, opts: ListOptions) -> Result<ListPage> {
        self.check_tenant(prefix.tenant())?;
        self.store.list(prefix, opts).await
    }

    /// List all objects under `prefix` across all pages.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `prefix` belongs to
    /// another tenant, or propagates backend errors.
    pub async fn list_all(&self, prefix: &KeyPrefix) -> Result<Vec<ListedObject>> {
        self.check_tenant(prefix.tenant())?;
        let mut all = Vec::new();
        let mut token = None;
        loop {
            let page = self
                .store
                .list(
                    prefix,
                    ListOptions {
                        max_keys: None,
                        continuation_token: token,
                    },
                )
                .await?;
            all.extend(page.objects);
            match page.next_continuation_token {
                Some(next) => token = Some(next),
                None => break,
            }
        }
        Ok(all)
    }

    /// Delete an object for this tenant (idempotent).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `key` belongs to
    /// another tenant, or propagates backend errors.
    pub async fn delete(&self, key: &ObjectKey) -> Result<()> {
        self.check_tenant(key.tenant())?;
        self.store.delete(key).await
    }

    /// Delete all objects under `prefix` for this tenant, returning the count deleted.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `prefix` belongs to
    /// another tenant, or propagates backend errors.
    pub async fn delete_prefix(&self, prefix: &KeyPrefix) -> Result<u64> {
        self.check_tenant(prefix.tenant())?;
        self.store.delete_prefix(prefix).await
    }

    /// Generate a presigned GET URL for an object of this tenant.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `key` belongs to
    /// another tenant, [`ObjectStoreError::Unsupported`] on backends without
    /// presigning, or propagates backend errors.
    pub async fn presign_get(&self, key: &ObjectKey, expires_in: Duration) -> Result<PresignedUrl> {
        self.check_tenant(key.tenant())?;
        self.store.presign_get(key, expires_in).await
    }

    /// Download an object into memory using parallel ranged GETs.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `key` belongs to
    /// another tenant, or propagates backend errors.
    pub async fn download_parallel_bytes(
        &self,
        key: &ObjectKey,
        cfg: ParallelDownloadConfig,
    ) -> Result<Bytes> {
        self.check_tenant(key.tenant())?;
        download_parallel_bytes(self.store.as_ref(), key, cfg).await
    }

    /// Download an object atomically to `dest` on disk using parallel ranged GETs.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::CrossTenantAccess`] if `key` belongs to
    /// another tenant, or propagates backend errors.
    pub async fn download_parallel_to_file(
        &self,
        key: &ObjectKey,
        dest: &Path,
        cfg: ParallelDownloadConfig,
    ) -> Result<u64> {
        self.check_tenant(key.tenant())?;
        download_parallel_to_file(self.store.as_ref(), key, dest, cfg).await
    }
}
