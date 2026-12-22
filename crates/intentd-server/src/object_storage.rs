//! Tenant object storage for cloud tenants on `intentd-server` (A7 design
//! §2.2–§3.2, §5, §6):
//!
//! - Environment configuration (`INTENTD_OBJECTS_S3_BUCKET`, `_S3_REGION`,
//!   `_TENANT_ROLE_ARN`, `_KMS_KEY_ARN`, plus MinIO/test overrides and limits)
//! - Per-tenant STS sessions via `intent_object_store::TenantRoleConfig`
//!   (`session_name_prefix = "intentd-server"`)
//! - Object-backed [`AttachmentBlobs`] and [`AssetBlobs`] implementations
//!   using `intent-object-store` + Postgres pointer/quota API (`TenantObjectStore`)
//! - Fail-closed [`UnconfiguredCloudAttachmentBlobs`] and
//!   [`UnconfiguredCloudAssetBlobs`] returning `Error::CloudManaged` when
//!   object storage is not configured on the server
//! - Lightweight readiness state reported on `GET /ready`.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use intent_core::{BoxFuture, Error, Result, WorkspaceId};
#[cfg(feature = "postgres")]
use intent_object_store::{
    ByteRange, ObjectKind, ObjectStoreError, PutBody, PutOptions, TenantId as ObjTenantId,
    TenantStore,
};
use intent_object_store::{
    ObjectStore, S3ObjectStore, S3ObjectStoreConfig, StaticCredentials, TenantRoleConfig,
};
use intent_services::feature_api::{
    AssetBlobChunk, AssetBlobData, AssetBlobSummary, AssetBlobs, AttachmentBlobBytes,
    AttachmentBlobs, ImportedAttachmentBlob, KeptAttachmentBlob, PlacedAttachmentBlob,
    SavedAssetBlob, UploadStagingBudget, DEFAULT_UPLOAD_STAGING_BUDGET_BYTES,
};

#[cfg(feature = "postgres")]
use intent_store::postgres::{NoteAssetRecord, ObjectQuotaOutcome, TenantObjectStore};

/// S3 bucket name (`intent-<env>-objects`).
pub const S3_BUCKET_ENV: &str = "INTENTD_OBJECTS_S3_BUCKET";
/// Optional AWS region override.
pub const S3_REGION_ENV: &str = "INTENTD_OBJECTS_S3_REGION";
/// Optional per-tenant STS role ARN (`server-tenant`).
pub const TENANT_ROLE_ARN_ENV: &str = "INTENTD_OBJECTS_TENANT_ROLE_ARN";
/// Optional SSE-KMS key ARN (bucket default SSE-KMS enforced).
pub const KMS_KEY_ARN_ENV: &str = "INTENTD_OBJECTS_KMS_KEY_ARN";
/// Optional S3 endpoint URL override (for `MinIO` / local tests).
pub const S3_ENDPOINT_ENV: &str = "INTENTD_OBJECTS_S3_ENDPOINT";
/// Force S3 path-style addressing (`true` / `1`, for `MinIO`).
pub const S3_FORCE_PATH_STYLE_ENV: &str = "INTENTD_OBJECTS_S3_FORCE_PATH_STYLE";
/// Optional static S3 access key (for `MinIO` / local tests).
pub const S3_ACCESS_KEY_ENV: &str = "INTENTD_OBJECTS_S3_ACCESS_KEY_ID";
/// Optional static S3 secret key (for `MinIO` / local tests; secret).
pub const S3_SECRET_KEY_ENV: &str = "INTENTD_OBJECTS_S3_SECRET_ACCESS_KEY";
/// Optional STS endpoint URL override (for tests).
pub const STS_ENDPOINT_ENV: &str = "INTENTD_OBJECTS_STS_ENDPOINT";
/// Per-tenant stored byte quota for A7 object kinds (default 20 GiB).
pub const QUOTA_BYTES_ENV: &str = "INTENTD_OBJECTS_QUOTA_BYTES";
/// Per-process upload staging byte budget (default 8 GiB).
pub const STAGING_BUDGET_BYTES_ENV: &str = "INTENTD_OBJECTS_STAGING_BUDGET_BYTES";

/// Default per-tenant stored byte quota for A7 kinds (20 GiB, A7 design §6).
pub const DEFAULT_QUOTA_BYTES: u64 = 20 * 1024 * 1024 * 1024;
/// Default per-process upload staging budget (8 GiB, A7 design §2.4, §6).
pub const DEFAULT_STAGING_BUDGET_BYTES: u64 = DEFAULT_UPLOAD_STAGING_BUDGET_BYTES;

/// Parsed server object storage configuration.
#[derive(Debug, Clone)]
pub struct ObjectStorageConfig {
    pub s3: S3ObjectStoreConfig,
    pub kms_key_arn: Option<String>,
    pub quota_bytes: u64,
    pub staging_budget_bytes: u64,
}

fn non_empty(get: &impl Fn(&str) -> Option<String>, key: &str) -> Option<String> {
    get(key)
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

fn parse_bool(
    get: &impl Fn(&str) -> Option<String>,
    key: &str,
) -> std::result::Result<bool, String> {
    match non_empty(get, key) {
        None => Ok(false),
        Some(raw) => match raw.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" => Ok(true),
            "0" | "false" | "no" => Ok(false),
            _ => Err(format!("{key}={raw:?}: expected true/false or 1/0")),
        },
    }
}

fn parse_u64(
    get: &impl Fn(&str) -> Option<String>,
    key: &str,
    default: u64,
) -> std::result::Result<u64, String> {
    match non_empty(get, key) {
        None => Ok(default),
        Some(raw) => raw
            .parse::<u64>()
            .map_err(|e| format!("{key}={raw:?}: invalid integer: {e}")),
    }
}

impl ObjectStorageConfig {
    /// Parse object storage config from `get`. Returns `Ok(None)` when
    /// `INTENTD_OBJECTS_S3_BUCKET` is unset (cloud tenants then fail closed
    /// with `cloud-managed`).
    ///
    /// # Errors
    /// Returns a human-readable error naming any invalid environment variable.
    pub fn from_env(
        get: impl Fn(&str) -> Option<String>,
    ) -> std::result::Result<Option<Self>, String> {
        let Some(bucket) = non_empty(&get, S3_BUCKET_ENV) else {
            return Ok(None);
        };
        let mut s3 = S3ObjectStoreConfig::new(bucket);
        s3.region = non_empty(&get, S3_REGION_ENV);
        s3.endpoint_url = non_empty(&get, S3_ENDPOINT_ENV);
        s3.force_path_style = parse_bool(&get, S3_FORCE_PATH_STYLE_ENV)?;
        let access = non_empty(&get, S3_ACCESS_KEY_ENV);
        let secret = non_empty(&get, S3_SECRET_KEY_ENV);
        match (access, secret) {
            (Some(access_key_id), Some(secret_access_key)) => {
                s3.static_credentials = Some(StaticCredentials {
                    access_key_id,
                    secret_access_key,
                    session_token: None,
                });
            }
            (None, None) => {}
            _ => {
                return Err(format!(
                    "{S3_ACCESS_KEY_ENV} and {S3_SECRET_KEY_ENV} must be set together"
                ));
            }
        }
        if let Some(role_arn) = non_empty(&get, TENANT_ROLE_ARN_ENV) {
            let mut role =
                TenantRoleConfig::new(role_arn).with_session_name_prefix("intentd-server");
            role.sts_endpoint_url = non_empty(&get, STS_ENDPOINT_ENV);
            s3.tenant_role = Some(role);
        }
        let kms_key_arn = non_empty(&get, KMS_KEY_ARN_ENV);
        let quota_bytes = parse_u64(&get, QUOTA_BYTES_ENV, DEFAULT_QUOTA_BYTES)?;
        let staging_budget_bytes =
            parse_u64(&get, STAGING_BUDGET_BYTES_ENV, DEFAULT_STAGING_BUDGET_BYTES)?;
        Ok(Some(Self {
            s3,
            kms_key_arn,
            quota_bytes,
            staging_budget_bytes,
        }))
    }
}

/// Process-wide object storage backend shared by all cloud tenants on one
/// `intentd-server` instance.
pub struct ObjectStorageBackend {
    #[cfg_attr(
        not(feature = "postgres"),
        expect(dead_code, reason = "used by postgres-backed tenant blob ports")
    )]
    store: Arc<dyn ObjectStore>,
    quota_bytes: u64,
    staging_budget: Arc<UploadStagingBudget>,
    healthy: AtomicBool,
}

impl std::fmt::Debug for ObjectStorageBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStorageBackend")
            .field("quota_bytes", &self.quota_bytes)
            .field("staging_budget_bytes", &self.staging_budget.limit_bytes())
            .field("healthy", &self.is_healthy())
            .finish_non_exhaustive()
    }
}

impl ObjectStorageBackend {
    /// Wrap an initialized [`ObjectStore`] with quota and upload staging limits.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, quota_bytes: u64, staging_budget_bytes: u64) -> Self {
        Self {
            store,
            quota_bytes,
            staging_budget: UploadStagingBudget::new(staging_budget_bytes),
            healthy: AtomicBool::new(true),
        }
    }

    /// Initialize an S3-backed [`ObjectStorageBackend`] from [`ObjectStorageConfig`].
    ///
    /// # Errors
    /// When the S3 client cannot be constructed.
    pub async fn from_config(config: ObjectStorageConfig) -> std::result::Result<Self, String> {
        if config.kms_key_arn.is_some() {
            tracing::info!(
                "object storage KMS key ARN configured (bucket default SSE-KMS enforced)"
            );
        }
        let s3 = S3ObjectStore::new(config.s3)
            .await
            .map_err(|e| format!("initialize S3 object store: {e}"))?;
        Ok(Self::new(
            Arc::new(s3),
            config.quota_bytes,
            config.staging_budget_bytes,
        ))
    }

    /// Process-wide upload staging byte budget shared across cloud tenants.
    #[must_use]
    pub fn staging_budget(&self) -> Arc<UploadStagingBudget> {
        Arc::clone(&self.staging_budget)
    }

    /// Per-tenant object quota in bytes.
    #[must_use]
    pub fn quota_bytes(&self) -> u64 {
        self.quota_bytes
    }

    /// Last-observed object storage health for `GET /ready`.
    #[must_use]
    pub fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Acquire)
    }

    /// Record the outcome of an object storage call so `GET /ready` reflects
    /// current object storage health.
    pub fn set_healthy(&self, ok: bool) {
        self.healthy.store(ok, Ordering::Release);
    }

    /// Build a tenant-scoped [`ObjectAttachmentBlobs`] port.
    ///
    /// # Errors
    /// When `tenant` is not a valid object-store tenant identifier.
    #[cfg(feature = "postgres")]
    pub fn attachment_blobs(
        self: &Arc<Self>,
        tenant: &str,
        store: intent_store::Store,
        object_store: TenantObjectStore,
    ) -> Result<Arc<ObjectAttachmentBlobs>> {
        let tenant_id = ObjTenantId::new(tenant)
            .map_err(|e| Error::Internal(format!("invalid object-store tenant id: {e}")))?;
        let tenant_store = TenantStore::new(Arc::clone(&self.store), tenant_id);
        Ok(Arc::new(ObjectAttachmentBlobs {
            backend: Arc::clone(self),
            tenant_store,
            store,
            object_store,
        }))
    }

    /// Build a tenant-scoped [`ObjectAssetBlobs`] port.
    ///
    /// # Errors
    /// When `tenant` is not a valid object-store tenant identifier.
    #[cfg(feature = "postgres")]
    pub fn asset_blobs(
        self: &Arc<Self>,
        tenant: &str,
        object_store: TenantObjectStore,
    ) -> Result<Arc<ObjectAssetBlobs>> {
        let tenant_id = ObjTenantId::new(tenant)
            .map_err(|e| Error::Internal(format!("invalid object-store tenant id: {e}")))?;
        let tenant_store = TenantStore::new(Arc::clone(&self.store), tenant_id);
        Ok(Arc::new(ObjectAssetBlobs {
            backend: Arc::clone(self),
            tenant_store,
            object_store,
        }))
    }
}

static OBJECT_STORAGE: OnceLock<Arc<ObjectStorageBackend>> = OnceLock::new();

/// Install the process-wide object storage backend (called once at startup).
///
/// # Errors
/// When a backend is already installed.
pub fn install_object_storage(
    backend: Arc<ObjectStorageBackend>,
) -> std::result::Result<(), String> {
    OBJECT_STORAGE
        .set(backend)
        .map_err(|_| "object storage backend is already installed".to_owned())
}

/// Process-wide object storage backend if configured.
#[must_use]
pub fn object_storage() -> Option<Arc<ObjectStorageBackend>> {
    OBJECT_STORAGE.get().cloned()
}

fn unconfigured_err() -> Error {
    Error::CloudManaged("object storage is not configured on this server".to_owned())
}

#[cfg(feature = "postgres")]
fn map_store_error(backend: &ObjectStorageBackend, err: ObjectStoreError, op: &str) -> Error {
    match err {
        ObjectStoreError::NotFound { .. } => Error::NotFound(format!("{op}: object not found")),
        ObjectStoreError::InvalidKey(msg) => Error::InvalidParams(format!("{op}: {msg}")),
        ObjectStoreError::InvalidRange { message, .. } => {
            Error::InvalidParams(format!("{op}: {message}"))
        }
        other => {
            backend.set_healthy(false);
            Error::StorageUnavailable(format!("{op}: {other}"))
        }
    }
}

#[cfg(feature = "postgres")]
fn hex_sha256(digest: [u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut hex = String::with_capacity(64);
    for b in digest {
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

/// Fail-closed [`AttachmentBlobs`] installed for cloud tenants when object
/// storage is not configured on the server (A7 design §5.4).
#[derive(Debug, Default, Clone, Copy)]
pub struct UnconfiguredCloudAttachmentBlobs;

impl AttachmentBlobs for UnconfiguredCloudAttachmentBlobs {
    fn is_object_backed(&self) -> bool {
        true
    }

    fn place<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _attachment_id: &'a str,
        _root: Option<&'a str>,
        _file_name: &'a str,
        _source: &'a intent_services::storage_ports::AttachmentSource<'a>,
    ) -> BoxFuture<'a, Result<PlacedAttachmentBlob>> {
        Box::pin(async { Err(unconfigured_err()) })
    }

    fn keep_home_copy<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _attachment_id: &'a str,
        _root: Option<&'a str>,
        _stored_path: &'a str,
        _source: &'a intent_services::storage_ports::AttachmentSource<'a>,
    ) -> BoxFuture<'a, Result<KeptAttachmentBlob>> {
        Box::pin(async { Err(unconfigured_err()) })
    }

    fn delete_placed<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _root: Option<&'a str>,
        _stored_path: &'a str,
        _object_key: Option<&'a str>,
        _size: u64,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn exists<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _root: Option<&'a str>,
        _record: &'a intent_store::AttachmentRecord,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async { Err(unconfigured_err()) })
    }

    fn read_range<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _root: Option<&'a str>,
        _record: &'a intent_store::AttachmentRecord,
        _max_bytes: u64,
        _range: Option<(u64, u64)>,
    ) -> BoxFuture<'a, Result<AttachmentBlobBytes>> {
        Box::pin(async { Err(unconfigured_err()) })
    }

    fn import_file<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _attachment_id: &'a str,
        _source_path: &'a Path,
    ) -> BoxFuture<'a, Result<Option<ImportedAttachmentBlob>>> {
        Box::pin(async { Err(unconfigured_err()) })
    }
}

/// Fail-closed [`AssetBlobs`] installed for cloud tenants when object storage
/// is not configured on the server (A7 design §5.4).
#[derive(Debug, Default, Clone, Copy)]
pub struct UnconfiguredCloudAssetBlobs;

impl AssetBlobs for UnconfiguredCloudAssetBlobs {
    fn is_object_backed(&self) -> bool {
        true
    }

    fn is_configured(&self) -> bool {
        // Return true so callers enter the port and receive structured
        // `Error::CloudManaged` rather than generic `Error::Internal`.
        true
    }

    fn save<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _base_asset_id: &'a str,
        _bytes: Vec<u8>,
        _original_name: Option<String>,
        _mime_type: String,
        _created_at: String,
    ) -> BoxFuture<'a, Result<SavedAssetBlob>> {
        Box::pin(async { Err(unconfigured_err()) })
    }

    fn save_imported<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _asset_id: &'a str,
        _bytes: Vec<u8>,
        _original_name: Option<String>,
        _mime_type: String,
        _created_at: String,
    ) -> BoxFuture<'a, Result<SavedAssetBlob>> {
        Box::pin(async { Err(unconfigured_err()) })
    }

    fn read<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _asset_id: &'a str,
    ) -> BoxFuture<'a, Result<AssetBlobData>> {
        Box::pin(async { Err(unconfigured_err()) })
    }

    fn read_chunk<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _asset_id: &'a str,
        _offset: u64,
        _length: u64,
    ) -> BoxFuture<'a, Result<AssetBlobChunk>> {
        Box::pin(async { Err(unconfigured_err()) })
    }

    fn list<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<Vec<AssetBlobSummary>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

#[cfg(feature = "postgres")]
async fn compute_source_sha256(
    source: &intent_services::storage_ports::AttachmentSource<'_>,
) -> Result<String> {
    use sha2::Digest as _;
    use std::fmt::Write as _;
    let digest = match source {
        intent_services::storage_ports::AttachmentSource::Bytes(bytes) => {
            sha2::Sha256::digest(bytes)
        }
        intent_services::storage_ports::AttachmentSource::CopyFrom(path) => {
            let path = path.to_path_buf();
            tokio::task::spawn_blocking(move || -> std::io::Result<[u8; 32]> {
                use std::io::Read as _;
                let mut file = std::fs::File::open(path)?;
                let mut hasher = sha2::Sha256::new();
                let mut buf = vec![0u8; 64 * 1024];
                loop {
                    let n = file.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    hasher.update(&buf[..n]);
                }
                Ok(hasher.finalize().into())
            })
            .await
            .map_err(|e| Error::Internal(format!("hash attachment task failed: {e}")))?
            .map_err(|e| Error::Internal(format!("hash attachment failed: {e}")))?
            .into()
        }
    };
    let mut hex = String::with_capacity(64);
    for b in digest {
        let _ = write!(hex, "{b:02x}");
    }
    Ok(hex)
}

#[cfg(feature = "postgres")]
fn sanitize_cloud_attachment_name(raw: &str) -> Option<String> {
    let base = Path::new(raw.trim()).file_name()?.to_str()?.trim();
    if base.is_empty() || base == "." || base == ".." {
        return None;
    }
    let cleaned: String = base
        .chars()
        .map(|c| {
            if c.is_control() || matches!(c, '/' | '\\') {
                '_'
            } else {
                c
            }
        })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

#[cfg(feature = "postgres")]
fn split_stem_ext(name: &str) -> (&str, &str) {
    match name.rfind('.') {
        Some(idx) if idx > 0 => (&name[..idx], &name[idx..]),
        _ => (name, ""),
    }
}

/// S3 + Postgres [`AttachmentBlobs`] implementation for cloud tenants (A7 §3.1).
#[cfg(feature = "postgres")]
pub struct ObjectAttachmentBlobs {
    backend: Arc<ObjectStorageBackend>,
    tenant_store: TenantStore,
    store: intent_store::Store,
    object_store: TenantObjectStore,
}

#[cfg(feature = "postgres")]
impl ObjectAttachmentBlobs {
    async fn reserve_quota(&self, bytes: u64) -> Result<()> {
        match self
            .object_store
            .try_reserve_object_usage(bytes, self.backend.quota_bytes)
            .await?
        {
            ObjectQuotaOutcome::Admitted { .. } => Ok(()),
            ObjectQuotaOutcome::Exceeded {
                used_bytes,
                quota_bytes,
                ..
            } => Err(Error::StorageQuota {
                current: used_bytes,
                max: quota_bytes,
            }),
        }
    }

    async fn choose_unique_name(
        &self,
        workspace_id: &WorkspaceId,
        sanitized: &str,
    ) -> Result<(String, String)> {
        let candidate = format!(".intent/attachments/{sanitized}");
        if self
            .store
            .get_attachment_by_stored_path(workspace_id, &candidate)
            .await?
            .is_none()
        {
            return Ok((sanitized.to_owned(), candidate));
        }
        let (stem, ext) = split_stem_ext(sanitized);
        for suffix in 2u32..10_000 {
            let name = format!("{stem}-{suffix}{ext}");
            let rel = format!(".intent/attachments/{name}");
            if self
                .store
                .get_attachment_by_stored_path(workspace_id, &rel)
                .await?
                .is_none()
            {
                return Ok((name, rel));
            }
        }
        let fallback = format!("{stem}-{}{ext}", uuid::Uuid::new_v4().simple());
        let rel = format!(".intent/attachments/{fallback}");
        Ok((fallback, rel))
    }

    async fn upload_source(
        &self,
        workspace_id: &WorkspaceId,
        attachment_id: &str,
        source: &intent_services::storage_ports::AttachmentSource<'_>,
        idempotent_if_none_match: bool,
    ) -> Result<(String, String, u64, bool)> {
        let size = match source {
            intent_services::storage_ports::AttachmentSource::Bytes(bytes) => bytes.len() as u64,
            intent_services::storage_ports::AttachmentSource::CopyFrom(path) => {
                tokio::fs::metadata(path)
                    .await
                    .map_err(|e| Error::Internal(format!("stat staged attachment failed: {e}")))?
                    .len()
            }
        };
        let key = self
            .tenant_store
            .key(ObjectKind::Attachments, &[&workspace_id.0, attachment_id])
            .map_err(|e| map_store_error(&self.backend, e, "build attachment key"))?;
        self.reserve_quota(size).await?;
        let opts = if idempotent_if_none_match {
            PutOptions::default().if_none_match_any()
        } else {
            PutOptions::default()
        };
        let put_res = match source {
            intent_services::storage_ports::AttachmentSource::Bytes(bytes) => {
                self.tenant_store
                    .put(&key, PutBody::from_bytes(bytes.to_vec()), opts)
                    .await
            }
            intent_services::storage_ports::AttachmentSource::CopyFrom(path) => {
                self.tenant_store.put_file(&key, path, opts).await
            }
        };
        match put_res {
            Ok(res) => {
                self.backend.set_healthy(true);
                Ok((
                    key.as_str().to_owned(),
                    hex_sha256(res.sha256),
                    res.bytes,
                    true,
                ))
            }
            Err(ObjectStoreError::PreconditionFailed { .. }) if idempotent_if_none_match => {
                // Retried home placement: the object already landed on an
                // earlier attempt. Release the duplicate quota reservation and
                // verify the stored length matches before treating as success.
                let _ = self.object_store.release_object_usage(size).await;
                let meta =
                    self.tenant_store.head(&key).await.map_err(|e| {
                        map_store_error(&self.backend, e, "head existing attachment")
                    })?;
                self.backend.set_healthy(true);
                if meta.size != size {
                    return Err(Error::Internal(format!(
                        "existing attachment object {key} size {} does not match retry size {size}",
                        meta.size
                    )));
                }
                let sha256 = compute_source_sha256(source).await?;
                Ok((key.as_str().to_owned(), sha256, meta.size, false))
            }
            Err(err) => {
                let _ = self.object_store.release_object_usage(size).await;
                Err(map_store_error(&self.backend, err, "put attachment"))
            }
        }
    }

    fn attachment_key(
        &self,
        workspace_id: &WorkspaceId,
        record: &intent_store::AttachmentRecord,
    ) -> Result<intent_object_store::ObjectKey> {
        if let Some(raw) = record.object_key.as_deref() {
            // Validate segments by rebuilding under this tenant's prefix.
            let prefix = format!(
                "tenants/{}/attachments/",
                self.tenant_store.tenant().as_str()
            );
            if let Some(rest) = raw.strip_prefix(&prefix) {
                let segs: Vec<&str> = rest.split('/').collect();
                return self
                    .tenant_store
                    .key(ObjectKind::Attachments, &segs)
                    .map_err(|e| map_store_error(&self.backend, e, "parse attachment key"));
            }
        }
        self.tenant_store
            .key(ObjectKind::Attachments, &[&workspace_id.0, &record.id])
            .map_err(|e| map_store_error(&self.backend, e, "build attachment key"))
    }
}

#[cfg(feature = "postgres")]
impl AttachmentBlobs for ObjectAttachmentBlobs {
    fn is_object_backed(&self) -> bool {
        true
    }

    fn place<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        attachment_id: &'a str,
        _root: Option<&'a str>,
        file_name: &'a str,
        source: &'a intent_services::storage_ports::AttachmentSource<'a>,
    ) -> BoxFuture<'a, Result<PlacedAttachmentBlob>> {
        Box::pin(async move {
            let sanitized = sanitize_cloud_attachment_name(file_name).ok_or_else(|| {
                Error::InvalidParams(format!("invalid attachment fileName: {file_name:?}"))
            })?;
            let (chosen_name, stored_path) =
                self.choose_unique_name(workspace_id, &sanitized).await?;
            let (object_key, sha256, size, _) = self
                .upload_source(workspace_id, attachment_id, source, false)
                .await?;
            Ok(PlacedAttachmentBlob {
                path: stored_path,
                file_name: chosen_name,
                size,
                object_key: Some(object_key),
                sha256: Some(sha256),
            })
        })
    }

    fn keep_home_copy<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        attachment_id: &'a str,
        _root: Option<&'a str>,
        _stored_path: &'a str,
        source: &'a intent_services::storage_ports::AttachmentSource<'a>,
    ) -> BoxFuture<'a, Result<KeptAttachmentBlob>> {
        Box::pin(async move {
            let (object_key, sha256, size, created_object) = self
                .upload_source(workspace_id, attachment_id, source, true)
                .await?;
            Ok(KeptAttachmentBlob {
                kept: true,
                object_key: Some(object_key),
                sha256: Some(sha256),
                size,
                created_object,
            })
        })
    }

    fn delete_placed<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _root: Option<&'a str>,
        _stored_path: &'a str,
        object_key: Option<&'a str>,
        size: u64,
    ) -> BoxFuture<'a, ()> {
        let key_str = object_key.map(str::to_owned);
        Box::pin(async move {
            if let Some(raw) = key_str {
                let prefix = format!(
                    "tenants/{}/attachments/",
                    self.tenant_store.tenant().as_str()
                );
                if let Some(rest) = raw.strip_prefix(&prefix) {
                    let segs: Vec<&str> = rest.split('/').collect();
                    if let Ok(key) = self.tenant_store.key(ObjectKind::Attachments, &segs) {
                        let _ = self.tenant_store.delete(&key).await;
                    }
                }
                let _ = self.object_store.release_object_usage(size).await;
            }
        })
    }

    fn exists<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        _root: Option<&'a str>,
        record: &'a intent_store::AttachmentRecord,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let key = self.attachment_key(workspace_id, record)?;
            match self.tenant_store.head(&key).await {
                Ok(_) => {
                    self.backend.set_healthy(true);
                    Ok(true)
                }
                Err(ObjectStoreError::NotFound { .. }) => {
                    self.backend.set_healthy(true);
                    Ok(false)
                }
                Err(err) => Err(map_store_error(&self.backend, err, "head attachment")),
            }
        })
    }

    fn read_range<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        _root: Option<&'a str>,
        record: &'a intent_store::AttachmentRecord,
        max_bytes: u64,
        range: Option<(u64, u64)>,
    ) -> BoxFuture<'a, Result<AttachmentBlobBytes>> {
        Box::pin(async move {
            let key = self.attachment_key(workspace_id, record)?;
            let meta = match self.tenant_store.head(&key).await {
                Ok(m) => {
                    self.backend.set_healthy(true);
                    m
                }
                Err(ObjectStoreError::NotFound { .. }) => {
                    self.backend.set_healthy(true);
                    return Err(Error::Internal(format!(
                        "attachment file missing: {}",
                        record.stored_path
                    )));
                }
                Err(err) => return Err(map_store_error(&self.backend, err, "head attachment")),
            };
            let total_size = meta.size;
            if let Some((offset, length)) = range {
                if offset > total_size {
                    return Err(Error::InvalidParams(format!(
                        "attachment-range-invalid: offset {offset} is past the end of \"{}\" ({total_size} bytes)",
                        record.file_name
                    )));
                }
                let want = length.min(max_bytes);
                if want == 0 || offset == total_size {
                    return Ok(AttachmentBlobBytes {
                        bytes: Vec::new(),
                        total_size,
                    });
                }
                let end_inclusive = offset
                    .saturating_add(want)
                    .min(total_size)
                    .saturating_sub(1);
                let byte_range = ByteRange::new(offset, end_inclusive).map_err(|e| {
                    Error::InvalidParams(format!("invalid attachment byte range: {e}"))
                })?;
                let bytes = self
                    .tenant_store
                    .get_range(&key, byte_range)
                    .await
                    .map_err(|e| map_store_error(&self.backend, e, "get attachment range"))?
                    .collect_bytes()
                    .await
                    .map_err(|e| map_store_error(&self.backend, e, "read attachment range"))?;
                self.backend.set_healthy(true);
                Ok(AttachmentBlobBytes {
                    bytes: bytes.to_vec(),
                    total_size,
                })
            } else {
                if total_size > max_bytes {
                    return Err(Error::InvalidParams(format!(
                        "attachment-too-large-for-link: \"{}\" is {total_size} bytes; limit is {max_bytes} bytes",
                        record.file_name
                    )));
                }
                let bytes = self
                    .tenant_store
                    .get(&key, None)
                    .await
                    .map_err(|e| map_store_error(&self.backend, e, "get attachment"))?
                    .collect_bytes()
                    .await
                    .map_err(|e| map_store_error(&self.backend, e, "read attachment"))?;
                self.backend.set_healthy(true);
                Ok(AttachmentBlobBytes {
                    bytes: bytes.to_vec(),
                    total_size,
                })
            }
        })
    }

    fn import_file<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        attachment_id: &'a str,
        source_path: &'a Path,
    ) -> BoxFuture<'a, Result<Option<ImportedAttachmentBlob>>> {
        Box::pin(async move {
            let source = intent_services::storage_ports::AttachmentSource::CopyFrom(source_path);
            let (object_key, sha256, size, _) = self
                .upload_source(workspace_id, attachment_id, &source, false)
                .await?;
            Ok(Some(ImportedAttachmentBlob {
                object_key,
                sha256,
                size,
            }))
        })
    }

    fn rollback_imported<'a>(&'a self, object_key: &'a str, size: u64) -> BoxFuture<'a, ()> {
        let key_str = object_key.to_owned();
        Box::pin(async move {
            let prefix = format!(
                "tenants/{}/attachments/",
                self.tenant_store.tenant().as_str()
            );
            if let Some(rest) = key_str.strip_prefix(&prefix) {
                let segs: Vec<&str> = rest.split('/').collect();
                if let Ok(key) = self.tenant_store.key(ObjectKind::Attachments, &segs) {
                    let _ = self.tenant_store.delete(&key).await;
                }
            }
            let _ = self.object_store.release_object_usage(size).await;
        })
    }
}

/// S3 + Postgres [`AssetBlobs`] implementation for cloud tenants (A7 §3.2).
#[cfg(feature = "postgres")]
pub struct ObjectAssetBlobs {
    backend: Arc<ObjectStorageBackend>,
    tenant_store: TenantStore,
    object_store: TenantObjectStore,
}

#[cfg(feature = "postgres")]
impl ObjectAssetBlobs {
    async fn reserve_quota(&self, bytes: u64) -> Result<()> {
        match self
            .object_store
            .try_reserve_object_usage(bytes, self.backend.quota_bytes)
            .await?
        {
            ObjectQuotaOutcome::Admitted { .. } => Ok(()),
            ObjectQuotaOutcome::Exceeded {
                used_bytes,
                quota_bytes,
                ..
            } => Err(Error::StorageQuota {
                current: used_bytes,
                max: quota_bytes,
            }),
        }
    }

    #[expect(clippy::too_many_arguments)]
    async fn put_and_insert(
        &self,
        workspace_id: &WorkspaceId,
        asset_id: &str,
        bytes: Vec<u8>,
        original_name: Option<String>,
        mime_type: String,
        created_at: String,
        allow_collision_suffix: bool,
    ) -> Result<SavedAssetBlob> {
        let size = bytes.len() as u64;
        let size_i64 = i64::try_from(size)
            .map_err(|_| Error::InvalidParams("asset size exceeds i64::MAX".to_owned()))?;
        self.reserve_quota(size).await?;

        let (stem, ext) = split_stem_ext(asset_id);
        let max_attempts: u32 = if allow_collision_suffix { 64 } else { 1 };
        for attempt in 0..max_attempts {
            let candidate = if attempt == 0 {
                asset_id.to_owned()
            } else {
                format!("{stem}-{}{ext}", attempt + 1)
            };
            let key = match self
                .tenant_store
                .key(ObjectKind::NoteAssets, &[&workspace_id.0, &candidate])
            {
                Ok(k) => k,
                Err(e) => {
                    let _ = self.object_store.release_object_usage(size).await;
                    return Err(map_store_error(&self.backend, e, "build asset key"));
                }
            };
            let put = match self
                .tenant_store
                .put(
                    &key,
                    PutBody::from_bytes(bytes.clone()),
                    PutOptions::default().if_none_match_any(),
                )
                .await
            {
                Ok(res) => {
                    self.backend.set_healthy(true);
                    res
                }
                Err(ObjectStoreError::PreconditionFailed { .. }) => {
                    // Existing object at `key`: never overwrite or delete it.
                    // Advance to the next collision suffix when allowed, or
                    // treat an already-present imported asset as idempotent.
                    self.backend.set_healthy(true);
                    if !allow_collision_suffix {
                        let _ = self.object_store.release_object_usage(size).await;
                        return Ok(SavedAssetBlob {
                            path: format!("workspace-asset://{}/{}", workspace_id.0, candidate),
                            asset_id: candidate,
                        });
                    }
                    continue;
                }
                Err(err) => {
                    let _ = self.object_store.release_object_usage(size).await;
                    return Err(map_store_error(&self.backend, err, "put note asset"));
                }
            };
            let record = NoteAssetRecord {
                workspace_id: workspace_id.clone(),
                asset_id: candidate.clone(),
                mime_type: mime_type.clone(),
                original_name: original_name.clone(),
                size: size_i64,
                sha256: hex_sha256(put.sha256),
                object_key: key.as_str().to_owned(),
                created_at: created_at.clone(),
            };
            match self.object_store.insert_note_asset(&record).await {
                Ok(true) => {
                    return Ok(SavedAssetBlob {
                        path: format!("workspace-asset://{}/{}", workspace_id.0, candidate),
                        asset_id: candidate,
                    });
                }
                Ok(false) => {
                    let _ = self.tenant_store.delete(&key).await;
                    if !allow_collision_suffix {
                        let _ = self.object_store.release_object_usage(size).await;
                        return Ok(SavedAssetBlob {
                            path: format!("workspace-asset://{}/{}", workspace_id.0, candidate),
                            asset_id: candidate,
                        });
                    }
                }
                Err(err) => {
                    let _ = self.tenant_store.delete(&key).await;
                    let _ = self.object_store.release_object_usage(size).await;
                    return Err(err);
                }
            }
        }
        let _ = self.object_store.release_object_usage(size).await;
        Err(Error::Internal(format!(
            "failed to allocate unique note asset id for {asset_id}"
        )))
    }
}

#[cfg(feature = "postgres")]
impl AssetBlobs for ObjectAssetBlobs {
    fn is_object_backed(&self) -> bool {
        true
    }

    fn is_configured(&self) -> bool {
        true
    }

    fn save<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        base_asset_id: &'a str,
        bytes: Vec<u8>,
        original_name: Option<String>,
        mime_type: String,
        created_at: String,
    ) -> BoxFuture<'a, Result<SavedAssetBlob>> {
        Box::pin(async move {
            self.put_and_insert(
                workspace_id,
                base_asset_id,
                bytes,
                original_name,
                mime_type,
                created_at,
                true,
            )
            .await
        })
    }

    fn save_imported<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        asset_id: &'a str,
        bytes: Vec<u8>,
        original_name: Option<String>,
        mime_type: String,
        created_at: String,
    ) -> BoxFuture<'a, Result<SavedAssetBlob>> {
        Box::pin(async move {
            self.put_and_insert(
                workspace_id,
                asset_id,
                bytes,
                original_name,
                mime_type,
                created_at,
                false,
            )
            .await
        })
    }

    fn read<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        asset_id: &'a str,
    ) -> BoxFuture<'a, Result<AssetBlobData>> {
        Box::pin(async move {
            let record = self
                .object_store
                .get_note_asset(workspace_id, asset_id)
                .await?
                .ok_or_else(|| Error::NotFound(format!("asset not found: {asset_id}")))?;
            let key = self
                .tenant_store
                .key(ObjectKind::NoteAssets, &[&workspace_id.0, &record.asset_id])
                .map_err(|e| map_store_error(&self.backend, e, "build asset key"))?;
            let bytes = self
                .tenant_store
                .get(&key, None)
                .await
                .map_err(|e| map_store_error(&self.backend, e, "get note asset"))?
                .collect_bytes()
                .await
                .map_err(|e| map_store_error(&self.backend, e, "read note asset"))?;
            self.backend.set_healthy(true);
            Ok(AssetBlobData {
                asset_id: record.asset_id,
                bytes: bytes.to_vec(),
                mime_type: record.mime_type,
                original_name: record.original_name,
            })
        })
    }

    fn read_chunk<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        asset_id: &'a str,
        offset: u64,
        length: u64,
    ) -> BoxFuture<'a, Result<AssetBlobChunk>> {
        Box::pin(async move {
            let record = self
                .object_store
                .get_note_asset(workspace_id, asset_id)
                .await?
                .ok_or_else(|| Error::NotFound(format!("asset not found: {asset_id}")))?;
            let total_size = u64::try_from(record.size).unwrap_or(0);
            let bytes = if offset >= total_size || length == 0 {
                Vec::new()
            } else {
                let key = self
                    .tenant_store
                    .key(ObjectKind::NoteAssets, &[&workspace_id.0, &record.asset_id])
                    .map_err(|e| map_store_error(&self.backend, e, "build asset key"))?;
                let end_inclusive = offset
                    .saturating_add(length)
                    .min(total_size)
                    .saturating_sub(1);
                let range = ByteRange::new(offset, end_inclusive)
                    .map_err(|e| Error::InvalidParams(format!("invalid asset byte range: {e}")))?;
                let got = self
                    .tenant_store
                    .get_range(&key, range)
                    .await
                    .map_err(|e| map_store_error(&self.backend, e, "get note asset range"))?
                    .collect_bytes()
                    .await
                    .map_err(|e| map_store_error(&self.backend, e, "read note asset range"))?;
                self.backend.set_healthy(true);
                got.to_vec()
            };
            Ok(AssetBlobChunk {
                asset_id: record.asset_id,
                bytes,
                total_size,
                mime_type: record.mime_type,
                original_name: record.original_name,
            })
        })
    }

    fn list<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<Vec<AssetBlobSummary>>> {
        Box::pin(async move {
            let records = self.object_store.list_note_assets(workspace_id).await?;
            Ok(records
                .into_iter()
                .map(|r| AssetBlobSummary {
                    asset_id: r.asset_id,
                    size_bytes: u64::try_from(r.size).unwrap_or(0),
                })
                .collect())
        })
    }

    fn rollback_imported<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        asset_id: &'a str,
    ) -> BoxFuture<'a, ()> {
        let ws = workspace_id.clone();
        let id = asset_id.to_owned();
        Box::pin(async move {
            if let Ok(Some(removed)) = self.object_store.delete_note_asset(&ws, &id).await {
                if let Ok(key) = self
                    .tenant_store
                    .key(ObjectKind::NoteAssets, &[&ws.0, &removed.asset_id])
                {
                    let _ = self.tenant_store.delete(&key).await;
                }
                let _ = self
                    .object_store
                    .release_object_usage(u64::try_from(removed.size).unwrap_or(0))
                    .await;
            }
        })
    }
}
