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

#[cfg(feature = "postgres")]
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "postgres")]
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex, OnceLock};
#[cfg(feature = "postgres")]
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use intent_core::blob::{BlobStorage, LocalBlobStorage};
use intent_core::{BoxFuture, Error, Result, TenantKind, WorkspaceId};
#[cfg(feature = "postgres")]
use intent_object_store::{
    ByteRange, ListOptions, ObjectKind, ObjectStoreError, PutBody, PutCondition, PutOptions,
    TenantId as ObjTenantId, TenantStore,
};
use intent_object_store::{
    FsObjectStore, ObjectStore, S3ObjectStore, S3ObjectStoreConfig, StaticCredentials,
    TenantRoleConfig,
};
use intent_services::feature_api::{
    AppBundleFile, AppBundles, AssetBlobChunk, AssetBlobData, AssetBlobSummary, AssetBlobs,
    AttachmentBlobBytes, AttachmentBlobs, ImportedAttachmentBlob, KeptAttachmentBlob,
    PlacedAttachmentBlob, SavedAssetBlob, ScriptOutputArchive, UploadStagingBudget,
    DEFAULT_UPLOAD_STAGING_BUDGET_BYTES,
};
#[cfg(feature = "postgres")]
use intent_services::feature_api::{
    LiveRunCheck, ObjectStorageMaintenance, OrphanSweepReport, WorkspaceObjectDeleteReport,
};

#[cfg(feature = "postgres")]
use intent_store::postgres::{
    NoteAssetRecord, ObjectQuotaOutcome, ScriptOutputSnapshotRecord, SnapshotPointerMove,
    TenantObjectStore,
};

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
/// Optional local filesystem object store root for self-hosted orchestrators
/// (never used for `TenantKind::Cloud`).
pub const FS_DIR_ENV: &str = "INTENTD_OBJECTS_FS_DIR";
/// Deprecated storage mode env var for self-hosted orchestrators.
///
/// Object storage is now the only supported mode: unset is accepted silently,
/// `"object"` (case-insensitive) is accepted with a deprecation warning, and
/// `"legacy"` (or any other value) fails start-up.
pub const ORCHESTRATOR_STORAGE_MODE_ENV: &str = "INTENTD_ORCHESTRATOR_STORAGE_MODE";

/// Validate the deprecated [`ORCHESTRATOR_STORAGE_MODE_ENV`] environment
/// variable at server start-up.
///
/// - Unset or blank -> `Ok(false)` (no warning).
/// - `"object"` (case-insensitive, trimmed) -> `Ok(true)` (caller logs a
///   one-line deprecation warning).
/// - `"legacy"` (case-insensitive, trimmed) -> `Err` explaining that legacy
///   orchestrator storage mode has been removed and naming the last release
///   carrying the one-off migration (`v0.11.557`).
/// - Any other value -> `Err`.
///
/// # Errors
/// Returns a human-readable start-up error for `"legacy"` or any unrecognized
/// value.
pub fn validate_deprecated_storage_mode_env(
    get: impl Fn(&str) -> Option<String>,
) -> std::result::Result<bool, String> {
    match non_empty(&get, ORCHESTRATOR_STORAGE_MODE_ENV) {
        None => Ok(false),
        Some(raw) => match raw.to_ascii_lowercase().as_str() {
            "object" => Ok(true),
            "legacy" => Err(format!(
                "{ORCHESTRATOR_STORAGE_MODE_ENV}={raw:?}: legacy orchestrator storage mode has \
                 been removed; object storage is now the only supported mode (last release with \
                 legacy start-up migration: v0.11.557; unset {ORCHESTRATOR_STORAGE_MODE_ENV})"
            )),
            _ => Err(format!(
                "{ORCHESTRATOR_STORAGE_MODE_ENV}={raw:?}: unsupported value (variable is \
                 deprecated; unset it or set \"object\")"
            )),
        },
    }
}

/// Parse [`FS_DIR_ENV`] for self-hosted orchestrators, failing fast if both
/// [`S3_BUCKET_ENV`] and [`FS_DIR_ENV`] are configured simultaneously.
///
/// # Errors
/// Returns an error if both S3 and filesystem object stores are configured.
pub fn fs_dir_from_env(
    get: impl Fn(&str) -> Option<String>,
) -> std::result::Result<Option<PathBuf>, String> {
    let fs_dir = non_empty(&get, FS_DIR_ENV).map(PathBuf::from);
    if fs_dir.is_some() && non_empty(&get, S3_BUCKET_ENV).is_some() {
        return Err(format!(
            "cannot set both {S3_BUCKET_ENV} and {FS_DIR_ENV}: choose one object store backend"
        ));
    }
    Ok(fs_dir)
}

/// Default per-tenant stored byte quota for A7 kinds (20 GiB, A7 design §6).
pub const DEFAULT_QUOTA_BYTES: u64 = 20 * 1024 * 1024 * 1024;
/// Default per-process upload staging budget (8 GiB, A7 design §2.4, §6).
pub const DEFAULT_STAGING_BUDGET_BYTES: u64 = DEFAULT_UPLOAD_STAGING_BUDGET_BYTES;

/// Parsed per-tenant quota and per-process upload staging budget shared by both
/// S3 and filesystem object storage backends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjectStorageLimits {
    pub quota_bytes: u64,
    pub staging_budget_bytes: u64,
}

impl Default for ObjectStorageLimits {
    fn default() -> Self {
        Self {
            quota_bytes: DEFAULT_QUOTA_BYTES,
            staging_budget_bytes: DEFAULT_STAGING_BUDGET_BYTES,
        }
    }
}

impl ObjectStorageLimits {
    /// Parse [`QUOTA_BYTES_ENV`] and [`STAGING_BUDGET_BYTES_ENV`] with defaults.
    ///
    /// # Errors
    /// Returns a human-readable error if either variable is not a valid `u64`.
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> std::result::Result<Self, String> {
        let quota_bytes = parse_u64(&get, QUOTA_BYTES_ENV, DEFAULT_QUOTA_BYTES)?;
        let staging_budget_bytes =
            parse_u64(&get, STAGING_BUDGET_BYTES_ENV, DEFAULT_STAGING_BUDGET_BYTES)?;
        Ok(Self {
            quota_bytes,
            staging_budget_bytes,
        })
    }
}

/// Parsed server S3 object storage configuration (used for `TenantKind::Cloud`
/// and optionally `TenantKind::SelfHosted`; never reads `INTENTD_OBJECTS_FS_DIR`).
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
        if non_empty(&get, FS_DIR_ENV).is_some() {
            return Err(format!(
                "cannot set both {S3_BUCKET_ENV} and {FS_DIR_ENV}: choose one object store backend"
            ));
        }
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

/// Default per-process app bundle LRU capacity in bytes (32 MiB, A7 §3.3).
const APP_BUNDLE_LRU_MAX_BYTES: usize = 32 * 1024 * 1024;
/// Maximum number of cached app bundle file objects per process.
const APP_BUNDLE_LRU_MAX_ENTRIES: usize = 256;
/// Largest single bundle file eligible for the per-process LRU cache (2 MiB).
const APP_BUNDLE_LRU_MAX_ENTRY_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Default)]
struct AppBundleLruState {
    entries: HashMap<String, (Vec<u8>, u64)>,
    total_bytes: usize,
    tick: u64,
}

/// Small bounded per-process LRU cache for immutable app bundle objects keyed
/// by full tenant-scoped object key (`tenants/<t>/apps/<app>/<hash>/<sha256>`).
#[derive(Debug)]
struct AppBundleLru {
    max_bytes: usize,
    max_entries: usize,
    max_entry_bytes: usize,
    state: Mutex<AppBundleLruState>,
}

impl AppBundleLru {
    fn new(max_bytes: usize, max_entries: usize, max_entry_bytes: usize) -> Self {
        Self {
            max_bytes,
            max_entries,
            max_entry_bytes,
            state: Mutex::new(AppBundleLruState::default()),
        }
    }

    #[cfg_attr(
        not(feature = "postgres"),
        expect(dead_code, reason = "used by ObjectAppBundles under postgres feature")
    )]
    fn get(&self, key: &str) -> Option<Vec<u8>> {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.tick = guard.tick.wrapping_add(1);
        let tick = guard.tick;
        let entry = guard.entries.get_mut(key)?;
        entry.1 = tick;
        Some(entry.0.clone())
    }

    #[cfg_attr(
        not(feature = "postgres"),
        expect(dead_code, reason = "used by ObjectAppBundles under postgres feature")
    )]
    fn insert(&self, key: String, bytes: Vec<u8>) {
        if bytes.len() > self.max_entry_bytes || bytes.len() > self.max_bytes {
            return;
        }
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((old, _)) = guard.entries.remove(&key) {
            guard.total_bytes = guard.total_bytes.saturating_sub(old.len());
        }
        while (guard.entries.len() >= self.max_entries
            || guard.total_bytes.saturating_add(bytes.len()) > self.max_bytes)
            && !guard.entries.is_empty()
        {
            let Some(oldest_key) = guard
                .entries
                .iter()
                .min_by_key(|(_, (_, ts))| *ts)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some((evicted, _)) = guard.entries.remove(&oldest_key) {
                guard.total_bytes = guard.total_bytes.saturating_sub(evicted.len());
            }
        }
        guard.tick = guard.tick.wrapping_add(1);
        let tick = guard.tick;
        guard.total_bytes = guard.total_bytes.saturating_add(bytes.len());
        guard.entries.insert(key, (bytes, tick));
    }

    #[cfg_attr(
        not(feature = "postgres"),
        expect(dead_code, reason = "used by ObjectAppBundles under postgres feature")
    )]
    fn evict_prefix(&self, prefix: &str) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut removed_bytes = 0usize;
        guard.entries.retain(|k, (v, _)| {
            if k.starts_with(prefix) {
                removed_bytes = removed_bytes.saturating_add(v.len());
                false
            } else {
                true
            }
        });
        guard.total_bytes = guard.total_bytes.saturating_sub(removed_bytes);
    }
}

/// Per-tenant in-process quota accounting tracker shared across all four
/// object-backed storage ports and [`ObjectTenantMaintenance`] on the tenant's
/// owner process.
///
/// Tracks:
/// - `in_flight_bytes`: bytes currently reserved in Postgres whose S3 `put` or
///   `delete` + quota release has not yet completed.
/// - `released_bytes`: monotonic cumulative bytes released via Postgres by
///   this process.
/// - `in_flight_unknown_deletes`: count of prefix deletes whose freed byte
///   count is only known after Postgres deletes the pointer rows (script output
///   run/script/workspace deletes).
///
/// This lets [`ObjectTenantMaintenance::sweep_orphan_objects`] compute a
/// reservation-safe delta for quota stranded by earlier crashes or DB errors
/// without ever erasing an in-flight upload's reservation or double-releasing
/// a concurrent delete.
#[cfg(feature = "postgres")]
#[derive(Debug, Default)]
struct TenantUsageTracker {
    in_flight_bytes: AtomicU64,
    released_bytes: AtomicU64,
    in_flight_unknown_deletes: AtomicUsize,
}

#[cfg(feature = "postgres")]
impl TenantUsageTracker {
    fn begin_in_flight(self: &Arc<Self>, bytes: u64) -> InFlightQuotaGuard {
        if bytes > 0 {
            self.in_flight_bytes.fetch_add(bytes, Ordering::SeqCst);
        }
        InFlightQuotaGuard {
            tracker: Arc::clone(self),
            bytes,
        }
    }

    fn begin_unknown_delete(self: &Arc<Self>) -> InFlightUnknownDeleteGuard {
        self.in_flight_unknown_deletes
            .fetch_add(1, Ordering::SeqCst);
        InFlightUnknownDeleteGuard {
            tracker: Arc::clone(self),
        }
    }

    fn record_release(&self, bytes: u64) {
        if bytes > 0 {
            self.released_bytes.fetch_add(bytes, Ordering::SeqCst);
        }
    }

    fn in_flight_bytes(&self) -> u64 {
        self.in_flight_bytes.load(Ordering::SeqCst)
    }

    fn released_bytes(&self) -> u64 {
        self.released_bytes.load(Ordering::SeqCst)
    }

    fn has_in_flight_unknown_deletes(&self) -> bool {
        self.in_flight_unknown_deletes.load(Ordering::SeqCst) > 0
    }
}

#[cfg(feature = "postgres")]
struct InFlightQuotaGuard {
    tracker: Arc<TenantUsageTracker>,
    bytes: u64,
}

#[cfg(feature = "postgres")]
impl Drop for InFlightQuotaGuard {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.tracker
                .in_flight_bytes
                .fetch_sub(self.bytes, Ordering::SeqCst);
        }
    }
}

#[cfg(feature = "postgres")]
struct InFlightUnknownDeleteGuard {
    tracker: Arc<TenantUsageTracker>,
}

#[cfg(feature = "postgres")]
impl Drop for InFlightUnknownDeleteGuard {
    fn drop(&mut self) {
        self.tracker
            .in_flight_unknown_deletes
            .fetch_sub(1, Ordering::SeqCst);
    }
}

/// Process-wide object storage backend shared by all cloud tenants on one
/// `intentd-server` instance.
pub struct ObjectStorageBackend {
    store: Arc<dyn ObjectStore>,
    quota_bytes: u64,
    staging_budget: Arc<UploadStagingBudget>,
    #[cfg_attr(
        not(feature = "postgres"),
        expect(dead_code, reason = "used by ObjectAppBundles under postgres feature")
    )]
    app_bundle_lru: AppBundleLru,
    #[cfg(feature = "postgres")]
    tenant_trackers: Mutex<HashMap<String, Arc<TenantUsageTracker>>>,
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
            app_bundle_lru: AppBundleLru::new(
                APP_BUNDLE_LRU_MAX_BYTES,
                APP_BUNDLE_LRU_MAX_ENTRIES,
                APP_BUNDLE_LRU_MAX_ENTRY_BYTES,
            ),
            #[cfg(feature = "postgres")]
            tenant_trackers: Mutex::new(HashMap::new()),
            healthy: AtomicBool::new(true),
        }
    }

    #[cfg(feature = "postgres")]
    fn tenant_tracker(&self, tenant: &str) -> Arc<TenantUsageTracker> {
        let mut map = self
            .tenant_trackers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(
            map.entry(tenant.to_owned())
                .or_insert_with(|| Arc::new(TenantUsageTracker::default())),
        )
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

    /// Initialize a filesystem-backed [`ObjectStorageBackend`] for self-hosted
    /// orchestrators (single-host or operator-provisioned RWX volume; never
    /// used for `TenantKind::Cloud` via environment configuration).
    #[must_use]
    pub fn from_fs_dir(root: PathBuf, limits: ObjectStorageLimits) -> Self {
        Self::new(
            Arc::new(FsObjectStore::new(root)),
            limits.quota_bytes,
            limits.staging_budget_bytes,
        )
    }

    /// Underlying process-wide [`ObjectStore`] handle.
    #[must_use]
    pub fn object_store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.store)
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
        let tenant_id = ObjTenantId::from_postgres_tenant(tenant)
            .map_err(|e| Error::Internal(format!("invalid object-store tenant id: {e}")))?;
        let tenant_store = TenantStore::new(Arc::clone(&self.store), tenant_id);
        Ok(Arc::new(ObjectAttachmentBlobs {
            backend: Arc::clone(self),
            tenant_store,
            store,
            object_store,
            tracker: self.tenant_tracker(tenant),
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
        let tenant_id = ObjTenantId::from_postgres_tenant(tenant)
            .map_err(|e| Error::Internal(format!("invalid object-store tenant id: {e}")))?;
        let tenant_store = TenantStore::new(Arc::clone(&self.store), tenant_id);
        Ok(Arc::new(ObjectAssetBlobs {
            backend: Arc::clone(self),
            tenant_store,
            object_store,
            tracker: self.tenant_tracker(tenant),
        }))
    }

    /// Build a tenant-scoped [`ObjectAppBundles`] port (A7 §3.3).
    ///
    /// # Errors
    /// When `tenant` is not a valid object-store tenant identifier.
    #[cfg(feature = "postgres")]
    pub fn app_bundles(
        self: &Arc<Self>,
        tenant: &str,
        object_store: TenantObjectStore,
    ) -> Result<Arc<ObjectAppBundles>> {
        let tenant_id = ObjTenantId::from_postgres_tenant(tenant)
            .map_err(|e| Error::Internal(format!("invalid object-store tenant id: {e}")))?;
        let tenant_store = TenantStore::new(Arc::clone(&self.store), tenant_id);
        Ok(Arc::new(ObjectAppBundles {
            backend: Arc::clone(self),
            tenant_store,
            object_store,
            tracker: self.tenant_tracker(tenant),
        }))
    }

    /// Build a tenant-scoped [`ObjectScriptOutputArchive`] port (A7 §3.4).
    /// Live logs stay under `<scratch_dir>/script-output`.
    ///
    /// # Errors
    /// When `tenant` is not a valid object-store tenant identifier.
    #[cfg(feature = "postgres")]
    pub fn script_output_archive(
        self: &Arc<Self>,
        tenant: &str,
        scratch_dir: &Path,
        object_store: TenantObjectStore,
    ) -> Result<Arc<ObjectScriptOutputArchive>> {
        let tenant_id = ObjTenantId::from_postgres_tenant(tenant)
            .map_err(|e| Error::Internal(format!("invalid object-store tenant id: {e}")))?;
        let tenant_store = TenantStore::new(Arc::clone(&self.store), tenant_id);
        Ok(Arc::new(ObjectScriptOutputArchive {
            backend: Arc::clone(self),
            tenant_store,
            object_store,
            tracker: self.tenant_tracker(tenant),
            live_dir: scratch_dir.join("script-output"),
            run_seqs: Mutex::new(HashMap::new()),
        }))
    }

    /// Build the [`ObjectStorageMaintenance`] port for `tenant` (A7 §6, step O8):
    /// workspace hard-delete prefix cleanup and daily orphan sweep.
    ///
    /// # Errors
    /// Returns [`Error::InvalidParams`] if `tenant` is not a valid object-store
    /// tenant identifier.
    #[cfg(feature = "postgres")]
    pub fn tenant_maintenance(
        self: &Arc<Self>,
        tenant: &str,
        object_store: TenantObjectStore,
    ) -> Result<Arc<dyn ObjectStorageMaintenance>> {
        let tenant_id = ObjTenantId::from_postgres_tenant(tenant).map_err(|e| {
            Error::InvalidParams(format!("invalid tenant id for object store: {e}"))
        })?;
        let tenant_store = TenantStore::new(Arc::clone(&self.store), tenant_id);
        Ok(Arc::new(ObjectTenantMaintenance {
            backend: Arc::clone(self),
            tenant_store,
            object_store,
            tracker: self.tenant_tracker(tenant),
            maintenance_lock: tokio::sync::Mutex::new(()),
        }))
    }
}

static OBJECT_STORAGE: OnceLock<Arc<ObjectStorageBackend>> = OnceLock::new();
static ORCHESTRATOR_OBJECT_STORAGE: OnceLock<Arc<ObjectStorageBackend>> = OnceLock::new();

/// Install the process-wide S3 object storage backend (called once at startup).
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

/// Process-wide S3 object storage backend if configured.
#[must_use]
pub fn object_storage() -> Option<Arc<ObjectStorageBackend>> {
    OBJECT_STORAGE.get().cloned()
}

/// Install the process-wide local filesystem object storage backend for
/// `TenantKind::SelfHosted` orchestrators (`INTENTD_OBJECTS_FS_DIR` or
/// single-host `<data_dir>/objects`). Never returned to `TenantKind::Cloud`.
///
/// # Errors
/// When an orchestrator filesystem object storage backend is already installed.
pub fn install_orchestrator_object_storage(
    backend: Arc<ObjectStorageBackend>,
) -> std::result::Result<(), String> {
    ORCHESTRATOR_OBJECT_STORAGE
        .set(backend)
        .map_err(|_| "orchestrator object storage backend is already installed".to_owned())
}

/// Process-wide self-hosted filesystem object storage backend if configured.
#[must_use]
pub fn orchestrator_object_storage() -> Option<Arc<ObjectStorageBackend>> {
    ORCHESTRATOR_OBJECT_STORAGE.get().cloned()
}

/// Resolve the process-wide [`ObjectStorageBackend`] eligible for `kind`.
///
/// - `TenantKind::Cloud` ONLY ever receives the S3 backend ([`object_storage`]),
///   never the local filesystem backend (R14).
/// - `TenantKind::SelfHosted` uses S3 if configured, otherwise the local
///   filesystem backend.
#[must_use]
pub fn object_storage_for_tenant(kind: TenantKind) -> Option<Arc<ObjectStorageBackend>> {
    resolve_object_storage_for_tenant(kind, object_storage(), orchestrator_object_storage())
}

fn resolve_object_storage_for_tenant(
    kind: TenantKind,
    s3_backend: Option<Arc<ObjectStorageBackend>>,
    fs_backend: Option<Arc<ObjectStorageBackend>>,
) -> Option<Arc<ObjectStorageBackend>> {
    match kind {
        TenantKind::Cloud => s3_backend,
        TenantKind::SelfHosted => s3_backend.or(fs_backend),
    }
}

/// Combined object-storage health string for `GET /ready` across whichever
/// backend (S3 or self-hosted `FsObjectStore`) is installed (R12).
#[must_use]
pub fn ready_object_storage_health() -> Option<&'static str> {
    ready_object_storage_health_from(
        object_storage().as_deref(),
        orchestrator_object_storage().as_deref(),
    )
}

fn ready_object_storage_health_from(
    s3: Option<&ObjectStorageBackend>,
    fs: Option<&ObjectStorageBackend>,
) -> Option<&'static str> {
    if s3.is_none() && fs.is_none() {
        return None;
    }
    let ok = s3.is_none_or(ObjectStorageBackend::is_healthy)
        && fs.is_none_or(ObjectStorageBackend::is_healthy);
    Some(if ok { "ok" } else { "degraded" })
}

/// Resolve `(backend, include_cloud, include_static)` for
/// [`TenantObjectDeletionRunner`] across both static and dynamic server modes.
///
/// - When S3 is installed, deletes deleted `Cloud` and `Static` tenants.
/// - When only the local `FsObjectStore` backend is installed, deletes ONLY
///   deleted `Static` tenants (never `Cloud`, R14).
#[must_use]
pub fn tenant_deletion_target() -> Option<(Arc<ObjectStorageBackend>, bool, bool)> {
    resolve_tenant_deletion_target(object_storage(), orchestrator_object_storage())
}

fn resolve_tenant_deletion_target(
    s3_backend: Option<Arc<ObjectStorageBackend>>,
    fs_backend: Option<Arc<ObjectStorageBackend>>,
) -> Option<(Arc<ObjectStorageBackend>, bool, bool)> {
    if let Some(s3) = s3_backend {
        return Some((s3, true, true));
    }
    if let Some(fs) = fs_backend {
        return Some((fs, false, true));
    }
    None
}

fn unconfigured_err() -> Error {
    Error::CloudManaged("object storage is not configured on this server".to_owned())
}

fn unconfigured_orchestrator_err() -> Error {
    Error::StorageUnavailable(format!(
        "object storage is not configured for this orchestrator server; \
         set {S3_BUCKET_ENV} or {FS_DIR_ENV}"
    ))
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

    fn open_media_stream<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _root: Option<&'a str>,
        _record: &'a intent_store::AttachmentRecord,
        _range: Option<intent_core::media::MediaStreamRange>,
        _include_body: bool,
    ) -> BoxFuture<'a, Result<intent_core::media::MediaOpen>> {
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

    fn open_media_stream<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _asset_id: &'a str,
        _range: Option<intent_core::media::MediaStreamRange>,
        _include_body: bool,
    ) -> BoxFuture<'a, Result<intent_core::media::MediaOpen>> {
        Box::pin(async { Err(unconfigured_err()) })
    }
}

/// Fail-closed [`AttachmentBlobs`] installed for `TenantKind::SelfHosted` in
/// `object` mode when no shared object store is configured (for example
/// multi-replica mode with neither `INTENTD_OBJECTS_S3_BUCKET` nor
/// `INTENTD_OBJECTS_FS_DIR`, R13).
#[derive(Debug, Default, Clone, Copy)]
pub struct UnconfiguredOrchestratorAttachmentBlobs;

impl AttachmentBlobs for UnconfiguredOrchestratorAttachmentBlobs {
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
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
    }

    fn keep_home_copy<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _attachment_id: &'a str,
        _root: Option<&'a str>,
        _stored_path: &'a str,
        _source: &'a intent_services::storage_ports::AttachmentSource<'a>,
    ) -> BoxFuture<'a, Result<KeptAttachmentBlob>> {
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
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
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
    }

    fn read_range<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _root: Option<&'a str>,
        _record: &'a intent_store::AttachmentRecord,
        _max_bytes: u64,
        _range: Option<(u64, u64)>,
    ) -> BoxFuture<'a, Result<AttachmentBlobBytes>> {
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
    }

    fn import_file<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _attachment_id: &'a str,
        _source_path: &'a Path,
    ) -> BoxFuture<'a, Result<Option<ImportedAttachmentBlob>>> {
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
    }

    fn open_media_stream<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _root: Option<&'a str>,
        _record: &'a intent_store::AttachmentRecord,
        _range: Option<intent_core::media::MediaStreamRange>,
        _include_body: bool,
    ) -> BoxFuture<'a, Result<intent_core::media::MediaOpen>> {
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
    }
}

/// Fail-closed [`AssetBlobs`] installed for `TenantKind::SelfHosted` in
/// `object` mode when no shared object store is configured (R13).
#[derive(Debug, Default, Clone, Copy)]
pub struct UnconfiguredOrchestratorAssetBlobs;

impl AssetBlobs for UnconfiguredOrchestratorAssetBlobs {
    fn is_object_backed(&self) -> bool {
        true
    }

    fn is_configured(&self) -> bool {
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
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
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
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
    }

    fn read<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _asset_id: &'a str,
    ) -> BoxFuture<'a, Result<AssetBlobData>> {
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
    }

    fn read_chunk<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _asset_id: &'a str,
        _offset: u64,
        _length: u64,
    ) -> BoxFuture<'a, Result<AssetBlobChunk>> {
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
    }

    fn list<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<Vec<AssetBlobSummary>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn open_media_stream<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _asset_id: &'a str,
        _range: Option<intent_core::media::MediaStreamRange>,
        _include_body: bool,
    ) -> BoxFuture<'a, Result<intent_core::media::MediaOpen>> {
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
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
    tracker: Arc<TenantUsageTracker>,
}

#[cfg(feature = "postgres")]
fn parse_attachment_object_key(
    tenant_store: &TenantStore,
    raw: &str,
) -> Option<intent_object_store::Result<intent_object_store::ObjectKey>> {
    let prefix = format!(
        "tenants/{}/attachments/",
        tenant_store.tenant().key_segment()
    );
    let rest = raw.strip_prefix(&prefix)?;
    let segs: Vec<&str> = rest.split('/').collect();
    Some(tenant_store.key(ObjectKind::Attachments, &segs))
}

#[cfg(feature = "postgres")]
impl ObjectAttachmentBlobs {
    async fn reserve_quota(&self, bytes: u64) -> Result<InFlightQuotaGuard> {
        let guard = self.tracker.begin_in_flight(bytes);
        match self
            .object_store
            .try_reserve_object_usage(bytes, self.backend.quota_bytes)
            .await?
        {
            ObjectQuotaOutcome::Admitted { .. } => Ok(guard),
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

    async fn release_quota_best_effort(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        if self.object_store.release_object_usage(bytes).await.is_ok() {
            self.tracker.record_release(bytes);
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
        let _in_flight = self.reserve_quota(size).await?;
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
                self.release_quota_best_effort(size).await;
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
                self.release_quota_best_effort(size).await;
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
            if let Some(parsed) = parse_attachment_object_key(&self.tenant_store, raw) {
                return parsed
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
                let _in_flight = self.tracker.begin_in_flight(size);
                if let Some(Ok(key)) = parse_attachment_object_key(&self.tenant_store, &raw) {
                    let _ = self.tenant_store.delete(&key).await;
                }
                self.release_quota_best_effort(size).await;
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

    fn open_media_stream<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _root: Option<&'a str>,
        record: &'a intent_store::AttachmentRecord,
        range: Option<intent_core::media::MediaStreamRange>,
        include_body: bool,
    ) -> BoxFuture<'a, Result<intent_core::media::MediaOpen>> {
        let record = record.clone();
        Box::pin(async move {
            use futures_util::StreamExt as _;
            use intent_core::media::{
                has_active_content_signature, is_allowed_media_mime, media_mime_from_extension,
                MediaOpen, MediaStreamMeta, MAX_MEDIA_STREAM_BYTES, UNSUPPORTED_MEDIA_TYPE_CODE,
            };

            let mime_type = record
                .mime_type
                .as_deref()
                .filter(|m| !m.trim().is_empty())
                .map(str::to_owned)
                .or_else(|| media_mime_from_extension(&record.stored_path).map(str::to_owned))
                .ok_or_else(|| {
                    Error::InvalidParams(format!(
                        "{UNSUPPORTED_MEDIA_TYPE_CODE}: unsupported attachment MIME type for {}",
                        record.stored_path
                    ))
                })?;
            if !is_allowed_media_mime(&mime_type) {
                return Err(Error::InvalidParams(format!(
                    "{UNSUPPORTED_MEDIA_TYPE_CODE}: unsupported attachment MIME type {mime_type}"
                )));
            }
            let total_size = u64::try_from(record.size).unwrap_or(0);
            if total_size > MAX_MEDIA_STREAM_BYTES {
                return Err(Error::InvalidParams(format!(
                    "attachment exceeds {MAX_MEDIA_STREAM_BYTES} byte streaming limit"
                )));
            }
            let key_str = record.object_key.as_deref().ok_or_else(|| {
                Error::Internal(format!(
                    "attachment missing object key: {}",
                    record.stored_path
                ))
            })?;
            let key = parse_attachment_object_key(&self.tenant_store, key_str)
                .ok_or_else(|| Error::Internal("invalid attachment object key".to_owned()))?
                .map_err(|e| Error::Internal(format!("attachment object key: {e}")))?;

            if total_size > 0 {
                let probe_end = total_size.min(64) - 1;
                let probe_range = ByteRange::new(0, probe_end)
                    .map_err(|e| Error::Internal(format!("invalid probe byte range: {e}")))?;
                let prefix = self
                    .tenant_store
                    .get_range(&key, probe_range)
                    .await
                    .map_err(|e| map_store_error(&self.backend, e, "probe attachment header"))?
                    .collect_bytes()
                    .await
                    .map_err(|e| map_store_error(&self.backend, e, "read attachment header"))?;
                if has_active_content_signature(&prefix) {
                    return Err(Error::InvalidParams(format!(
                        "{UNSUPPORTED_MEDIA_TYPE_CODE}: active content signature rejected"
                    )));
                }
            }

            let etag = record.sha256.as_deref().map_or_else(
                || format!("\"att-{}-{total_size:x}\"", record.id),
                |sha| format!("\"{sha}\""),
            );
            let meta = MediaStreamMeta {
                mime_type,
                size: total_size,
                etag,
                immutable: false,
                canonical_resource: record.stored_path.clone(),
            };
            if !include_body || total_size == 0 {
                return Ok(MediaOpen::Stream { meta, stream: None });
            }
            let (range_start, range_end) = match range {
                Some(r) => (r.start, r.end_inclusive.min(total_size - 1)),
                None => (0, total_size - 1),
            };
            let byte_range = ByteRange::new(range_start, range_end)
                .map_err(|e| Error::InvalidParams(format!("range not satisfiable: {e}")))?;
            let resp = self
                .tenant_store
                .get_range(&key, byte_range)
                .await
                .map_err(|e| map_store_error(&self.backend, e, "stream attachment range"))?;
            self.backend.set_healthy(true);
            let mut s3_stream = resp.body;
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            let backend = self.backend.clone();
            // caller-binding: allow — streams bytes for an already-authorized media request
            tokio::spawn(async move {
                while let Some(item) = s3_stream.next().await {
                    match item {
                        Ok(bytes) => {
                            if tx.send(Ok(bytes.to_vec())).await.is_err() {
                                return;
                            }
                        }
                        Err(e) => {
                            let _ = tx
                                .send(Err(map_store_error(&backend, e, "stream attachment body")))
                                .await;
                            return;
                        }
                    }
                }
            });
            Ok(MediaOpen::Stream {
                meta,
                stream: Some(rx),
            })
        })
    }

    fn rollback_imported<'a>(&'a self, object_key: &'a str, size: u64) -> BoxFuture<'a, ()> {
        let key_str = object_key.to_owned();
        Box::pin(async move {
            let _in_flight = self.tracker.begin_in_flight(size);
            if let Some(Ok(key)) = parse_attachment_object_key(&self.tenant_store, &key_str) {
                let _ = self.tenant_store.delete(&key).await;
            }
            self.release_quota_best_effort(size).await;
        })
    }
}

/// S3 + Postgres [`AssetBlobs`] implementation for cloud tenants (A7 §3.2).
#[cfg(feature = "postgres")]
pub struct ObjectAssetBlobs {
    backend: Arc<ObjectStorageBackend>,
    tenant_store: TenantStore,
    object_store: TenantObjectStore,
    tracker: Arc<TenantUsageTracker>,
}

#[cfg(feature = "postgres")]
impl ObjectAssetBlobs {
    async fn reserve_quota(&self, bytes: u64) -> Result<InFlightQuotaGuard> {
        let guard = self.tracker.begin_in_flight(bytes);
        match self
            .object_store
            .try_reserve_object_usage(bytes, self.backend.quota_bytes)
            .await?
        {
            ObjectQuotaOutcome::Admitted { .. } => Ok(guard),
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

    async fn release_quota_best_effort(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        if self.object_store.release_object_usage(bytes).await.is_ok() {
            self.tracker.record_release(bytes);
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
        let _in_flight = self.reserve_quota(size).await?;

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
                    self.release_quota_best_effort(size).await;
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
                        self.release_quota_best_effort(size).await;
                        return Ok(SavedAssetBlob {
                            path: format!("workspace-asset://{}/{}", workspace_id.0, candidate),
                            asset_id: candidate,
                        });
                    }
                    continue;
                }
                Err(err) => {
                    self.release_quota_best_effort(size).await;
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
                        self.release_quota_best_effort(size).await;
                        return Ok(SavedAssetBlob {
                            path: format!("workspace-asset://{}/{}", workspace_id.0, candidate),
                            asset_id: candidate,
                        });
                    }
                }
                Err(err) => {
                    let _ = self.tenant_store.delete(&key).await;
                    self.release_quota_best_effort(size).await;
                    return Err(err);
                }
            }
        }
        self.release_quota_best_effort(size).await;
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

    fn open_media_stream<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        asset_id: &'a str,
        range: Option<intent_core::media::MediaStreamRange>,
        include_body: bool,
    ) -> BoxFuture<'a, Result<intent_core::media::MediaOpen>> {
        let ws = workspace_id.clone();
        let asset_id = asset_id.to_owned();
        Box::pin(async move {
            use futures_util::StreamExt as _;
            use intent_core::media::{
                asset_etag, has_active_content_signature, is_allowed_media_mime, MediaOpen,
                MediaStreamMeta, MAX_MEDIA_STREAM_BYTES, UNSUPPORTED_MEDIA_TYPE_CODE,
            };

            let record = self
                .object_store
                .get_note_asset(&ws, &asset_id)
                .await?
                .ok_or_else(|| Error::Internal(format!("Failed to read asset: {asset_id}")))?;
            if !is_allowed_media_mime(&record.mime_type) {
                return Err(Error::InvalidParams(format!(
                    "{UNSUPPORTED_MEDIA_TYPE_CODE}: unsupported asset MIME type {}",
                    record.mime_type
                )));
            }
            let total_size = u64::try_from(record.size).unwrap_or(0);
            if total_size > MAX_MEDIA_STREAM_BYTES {
                return Err(Error::InvalidParams(format!(
                    "asset exceeds {MAX_MEDIA_STREAM_BYTES} byte streaming limit"
                )));
            }
            let key = self
                .tenant_store
                .key(ObjectKind::NoteAssets, &[&ws.0, &record.asset_id])
                .map_err(|e| Error::Internal(format!("asset object key: {e}")))?;

            // Magic-byte active-content guard on leading bytes.
            if total_size > 0 {
                let probe_end = total_size.min(64) - 1;
                let probe_range = ByteRange::new(0, probe_end)
                    .map_err(|e| Error::Internal(format!("invalid probe byte range: {e}")))?;
                let prefix = self
                    .tenant_store
                    .get_range(&key, probe_range)
                    .await
                    .map_err(|e| map_store_error(&self.backend, e, "probe note asset header"))?
                    .collect_bytes()
                    .await
                    .map_err(|e| map_store_error(&self.backend, e, "read note asset header"))?;
                if has_active_content_signature(&prefix) {
                    return Err(Error::InvalidParams(format!(
                        "{UNSUPPORTED_MEDIA_TYPE_CODE}: active content signature rejected"
                    )));
                }
            }

            let meta = MediaStreamMeta {
                mime_type: record.mime_type.clone(),
                size: total_size,
                etag: asset_etag(&record.asset_id, total_size),
                immutable: true,
                canonical_resource: record.asset_id.clone(),
            };
            if !include_body || total_size == 0 {
                return Ok(MediaOpen::Stream { meta, stream: None });
            }
            let (range_start, range_end) = match range {
                Some(r) => (r.start, r.end_inclusive.min(total_size - 1)),
                None => (0, total_size - 1),
            };
            let byte_range = ByteRange::new(range_start, range_end)
                .map_err(|e| Error::InvalidParams(format!("range not satisfiable: {e}")))?;
            let resp = self
                .tenant_store
                .get_range(&key, byte_range)
                .await
                .map_err(|e| map_store_error(&self.backend, e, "stream note asset range"))?;
            self.backend.set_healthy(true);
            let mut s3_stream = resp.body;
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            let backend = self.backend.clone();
            // caller-binding: allow — streams bytes for an already-authorized media request
            tokio::spawn(async move {
                while let Some(item) = s3_stream.next().await {
                    match item {
                        Ok(bytes) => {
                            if tx.send(Ok(bytes.to_vec())).await.is_err() {
                                return;
                            }
                        }
                        Err(e) => {
                            let _ = tx
                                .send(Err(map_store_error(&backend, e, "stream note asset body")))
                                .await;
                            return;
                        }
                    }
                }
            });
            Ok(MediaOpen::Stream {
                meta,
                stream: Some(rx),
            })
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
                let bytes = u64::try_from(removed.size).unwrap_or(0);
                let _in_flight = self.tracker.begin_in_flight(bytes);
                if let Ok(key) = self
                    .tenant_store
                    .key(ObjectKind::NoteAssets, &[&ws.0, &removed.asset_id])
                {
                    let _ = self.tenant_store.delete(&key).await;
                }
                self.release_quota_best_effort(bytes).await;
            }
        })
    }
}

// ---------------------------------------------------------------------------
// AppBundles (A7 §3.3)
// ---------------------------------------------------------------------------

/// Fail-closed [`AppBundles`] installed for cloud tenants when object storage
/// is not configured on the server (A7 design §5.4, `methods/apps.md`).
#[derive(Debug, Default, Clone, Copy)]
pub struct UnconfiguredCloudAppBundles;

impl AppBundles for UnconfiguredCloudAppBundles {
    fn is_object_backed(&self) -> bool {
        true
    }

    fn write_bundle<'a>(
        &'a self,
        _app_id: &'a str,
        _bundle_hash: &'a str,
        _files: Vec<AppBundleFile>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(unconfigured_err()) })
    }

    fn read_file<'a>(
        &'a self,
        _app_id: &'a str,
        _bundle_hash: &'a str,
        _path: &'a str,
        _file_sha256: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>>> {
        Box::pin(async { Err(unconfigured_err()) })
    }

    fn delete_bundle<'a>(&'a self, _app_id: &'a str, _bundle_hash: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn delete_app<'a>(&'a self, _app_id: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}

/// Fail-closed [`AppBundles`] installed for `TenantKind::SelfHosted` in
/// `object` mode when no shared object store is configured (R13).
#[derive(Debug, Default, Clone, Copy)]
pub struct UnconfiguredOrchestratorAppBundles;

impl AppBundles for UnconfiguredOrchestratorAppBundles {
    fn is_object_backed(&self) -> bool {
        true
    }

    fn write_bundle<'a>(
        &'a self,
        _app_id: &'a str,
        _bundle_hash: &'a str,
        _files: Vec<AppBundleFile>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
    }

    fn read_file<'a>(
        &'a self,
        _app_id: &'a str,
        _bundle_hash: &'a str,
        _path: &'a str,
        _file_sha256: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>>> {
        Box::pin(async { Err(unconfigured_orchestrator_err()) })
    }

    fn delete_bundle<'a>(&'a self, _app_id: &'a str, _bundle_hash: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn delete_app<'a>(&'a self, _app_id: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}

/// Fail-closed [`ScriptOutputArchive`] installed for cloud tenants when object
/// storage is not configured on the server: live logs still stay inside
/// `<tenant>/scratch/script-output` (never durable disk) and archiving is off.
#[derive(Debug, Clone)]
pub struct UnconfiguredCloudScriptOutputArchive {
    live_dir: PathBuf,
}

/// Fail-closed [`ScriptOutputArchive`] for self-hosted orchestrator tenants in
/// object mode when no shared object backend is configured: live logs stay
/// inside `<tenant>/scratch/script-output` and archiving is off.
pub type UnconfiguredOrchestratorScriptOutputArchive = UnconfiguredCloudScriptOutputArchive;

impl UnconfiguredCloudScriptOutputArchive {
    #[must_use]
    pub fn new(scratch_dir: &Path) -> Self {
        Self {
            live_dir: scratch_dir.join("script-output"),
        }
    }
}

impl ScriptOutputArchive for UnconfiguredCloudScriptOutputArchive {
    fn live_storage(&self) -> Arc<dyn BlobStorage> {
        Arc::new(LocalBlobStorage::new(self.live_dir.clone()))
    }

    fn put_snapshot<'a>(
        &'a self,
        _workspace_id: &'a str,
        _script_id: &'a str,
        _run_id: &'a str,
        _bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn get_snapshot<'a>(
        &'a self,
        _workspace_id: &'a str,
        _script_id: &'a str,
        _run_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>>> {
        Box::pin(async { Ok(None) })
    }

    fn delete_run<'a>(
        &'a self,
        _workspace_id: &'a str,
        _script_id: &'a str,
        _run_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn delete_script<'a>(
        &'a self,
        _workspace_id: &'a str,
        _script_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn delete_workspace<'a>(&'a self, _workspace_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

#[cfg(feature = "postgres")]
fn bundle_hash_hex(bundle_hash: &str) -> &str {
    bundle_hash.strip_prefix("sha256:").unwrap_or(bundle_hash)
}

#[cfg(feature = "postgres")]
async fn sum_prefix_bytes(
    tenant_store: &TenantStore,
    prefix: &intent_object_store::KeyPrefix,
) -> std::result::Result<u64, ObjectStoreError> {
    let mut total: u64 = 0;
    let mut token: Option<String> = None;
    loop {
        let page = tenant_store
            .list(
                prefix,
                ListOptions {
                    continuation_token: token,
                    max_keys: Some(1000),
                },
            )
            .await?;
        for obj in &page.objects {
            total = total.saturating_add(obj.size);
        }
        match page.next_continuation_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    Ok(total)
}

/// S3 + Postgres [`AppBundles`] implementation for cloud tenants (A7 §3.3).
///
/// Files are stored at `tenants/<tenant>/apps/<app>/<hash_hex>/<file_sha256>`;
/// the app record holds the `path -> sha256` mapping so bundle filenames with
/// spaces or non-ASCII characters never appear in S3 keys.
#[cfg(feature = "postgres")]
pub struct ObjectAppBundles {
    backend: Arc<ObjectStorageBackend>,
    tenant_store: TenantStore,
    object_store: TenantObjectStore,
    tracker: Arc<TenantUsageTracker>,
}

#[cfg(feature = "postgres")]
impl ObjectAppBundles {
    async fn reserve_quota(&self, bytes: u64) -> Result<InFlightQuotaGuard> {
        let guard = self.tracker.begin_in_flight(bytes);
        match self
            .object_store
            .try_reserve_object_usage(bytes, self.backend.quota_bytes)
            .await?
        {
            ObjectQuotaOutcome::Admitted { .. } => Ok(guard),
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

    async fn release_quota(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let delta = -i64::try_from(bytes).unwrap_or(i64::MAX);
        match self.object_store.adjust_object_usage(delta, None).await {
            Ok(_) => self.tracker.record_release(bytes),
            Err(err) => {
                tracing::warn!(bytes, error = %err, "failed to release app bundle quota");
            }
        }
    }

    async fn delete_prefix_and_release_quota(&self, prefix: &intent_object_store::KeyPrefix) {
        self.backend.app_bundle_lru.evict_prefix(prefix.as_str());
        let bytes = match sum_prefix_bytes(&self.tenant_store, prefix).await {
            Ok(b) => b,
            Err(err) => {
                tracing::warn!(prefix = %prefix, error = %err, "failed to measure app bundle prefix before delete");
                0
            }
        };
        let _in_flight = self.tracker.begin_in_flight(bytes);
        match self.tenant_store.delete_prefix(prefix).await {
            Ok(_) => {
                self.backend.set_healthy(true);
                self.release_quota(bytes).await;
            }
            Err(err) => {
                tracing::warn!(prefix = %prefix, error = %err, "failed to delete app bundle prefix from object storage");
            }
        }
    }
}

#[cfg(feature = "postgres")]
impl AppBundles for ObjectAppBundles {
    fn is_object_backed(&self) -> bool {
        true
    }

    fn write_bundle<'a>(
        &'a self,
        app_id: &'a str,
        bundle_hash: &'a str,
        files: Vec<AppBundleFile>,
    ) -> BoxFuture<'a, Result<()>> {
        let app_id = app_id.to_owned();
        let hash_hex = bundle_hash_hex(bundle_hash).to_owned();
        Box::pin(async move {
            use sha2::Digest as _;

            // Deduplicate identical file bodies within the bundle so each
            // `<file_sha256>` object is uploaded and quota-counted once.
            let mut unique: BTreeMap<String, Vec<u8>> = BTreeMap::new();
            for file in files {
                let sha = hex_sha256(sha2::Sha256::digest(&file.bytes).into());
                unique.entry(sha).or_insert(file.bytes);
            }

            let mut uploaded: Vec<(intent_object_store::ObjectKey, u64)> = Vec::new();
            for (sha, bytes) in unique {
                let size = bytes.len() as u64;
                let key = self
                    .tenant_store
                    .key(ObjectKind::Apps, &[&app_id, &hash_hex, &sha])
                    .map_err(|e| map_store_error(&self.backend, e, "build app bundle key"))?;
                let _in_flight = match self.reserve_quota(size).await {
                    Ok(guard) => guard,
                    Err(Error::StorageQuota { .. })
                        if self.tenant_store.head(&key).await.is_ok() =>
                    {
                        // Same-hash replace near quota: immutable object is
                        // already stored, so 0 net bytes are added.
                        self.backend.set_healthy(true);
                        continue;
                    }
                    Err(err) => {
                        for (prev_key, prev_size) in uploaded {
                            let _del = self.tracker.begin_in_flight(prev_size);
                            let _ = self.tenant_store.delete(&prev_key).await;
                            self.release_quota(prev_size).await;
                        }
                        return Err(err);
                    }
                };
                let put_res = self
                    .tenant_store
                    .put(
                        &key,
                        PutBody::from_bytes(bytes),
                        PutOptions {
                            condition: PutCondition::IfNoneMatchAny,
                            ..PutOptions::default()
                        },
                    )
                    .await;
                match put_res {
                    Ok(_) => {
                        self.backend.set_healthy(true);
                        uploaded.push((key, size));
                    }
                    Err(ObjectStoreError::PreconditionFailed { .. }) => {
                        // Idempotent re-write of an existing bundle object:
                        // release the duplicate reservation.
                        self.backend.set_healthy(true);
                        self.release_quota(size).await;
                    }
                    Err(err) => {
                        self.release_quota(size).await;
                        for (prev_key, prev_size) in uploaded {
                            let _del = self.tracker.begin_in_flight(prev_size);
                            let _ = self.tenant_store.delete(&prev_key).await;
                            self.release_quota(prev_size).await;
                        }
                        return Err(map_store_error(&self.backend, err, "put app bundle file"));
                    }
                }
            }
            Ok(())
        })
    }

    fn read_file<'a>(
        &'a self,
        app_id: &'a str,
        bundle_hash: &'a str,
        _path: &'a str,
        file_sha256: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>>> {
        let app_id = app_id.to_owned();
        let hash_hex = bundle_hash_hex(bundle_hash).to_owned();
        let file_sha256 = file_sha256.map(str::to_owned);
        Box::pin(async move {
            let Some(sha) = file_sha256 else {
                return Ok(None);
            };
            let key = self
                .tenant_store
                .key(ObjectKind::Apps, &[&app_id, &hash_hex, &sha])
                .map_err(|e| map_store_error(&self.backend, e, "build app bundle key"))?;
            if let Some(hit) = self.backend.app_bundle_lru.get(key.as_str()) {
                return Ok(Some(hit));
            }
            match self.tenant_store.get(&key, None).await {
                Ok(resp) => {
                    let bytes = resp
                        .collect_bytes()
                        .await
                        .map_err(|e| map_store_error(&self.backend, e, "read app bundle file"))?
                        .to_vec();
                    self.backend.set_healthy(true);
                    self.backend
                        .app_bundle_lru
                        .insert(key.as_str().to_owned(), bytes.clone());
                    Ok(Some(bytes))
                }
                Err(ObjectStoreError::NotFound { .. }) => Ok(None),
                Err(err) => Err(map_store_error(&self.backend, err, "get app bundle file")),
            }
        })
    }

    fn delete_bundle<'a>(&'a self, app_id: &'a str, bundle_hash: &'a str) -> BoxFuture<'a, ()> {
        let app_id = app_id.to_owned();
        let hash_hex = bundle_hash_hex(bundle_hash).to_owned();
        Box::pin(async move {
            match self
                .tenant_store
                .prefix(ObjectKind::Apps, &[&app_id, &hash_hex])
            {
                Ok(prefix) => self.delete_prefix_and_release_quota(&prefix).await,
                Err(err) => {
                    tracing::warn!(app_id = %app_id, error = %err, "invalid app bundle delete prefix");
                }
            }
        })
    }

    fn delete_app<'a>(&'a self, app_id: &'a str) -> BoxFuture<'a, ()> {
        let app_id = app_id.to_owned();
        Box::pin(async move {
            match self.tenant_store.prefix(ObjectKind::Apps, &[&app_id]) {
                Ok(prefix) => self.delete_prefix_and_release_quota(&prefix).await,
                Err(err) => {
                    tracing::warn!(app_id = %app_id, error = %err, "invalid app delete prefix");
                }
            }
        })
    }
}

// ---------------------------------------------------------------------------
// ScriptOutputArchive (A7 §3.4)
// ---------------------------------------------------------------------------

/// Format a [`SystemTime`] as an RFC3339 UTC timestamp with 9-digit
/// fractional seconds (`YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ`), matching
/// `intent_core::now_iso()` for exact lexicographical comparison against
/// `script_output_snapshot.updated_at`.
#[cfg(feature = "postgres")]
fn format_utc_rfc3339(time: SystemTime) -> String {
    let dur = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = dur.as_secs();
    let nanos = dur.subsec_nanos();
    let days = (secs / 86_400).cast_signed();
    let sod = secs % 86_400;
    let hour = sod / 3600;
    let minute = (sod % 3600) / 60;
    let second = sod % 60;
    // Howard Hinnant's civil-from-days algorithm (UTC proleptic Gregorian).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097).cast_unsigned();
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe.cast_signed() + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}.{nanos:09}Z")
}

/// Encode an arbitrary identifier (e.g. user-supplied `script_id` containing
/// `:`, `/`, whitespace, leading `.`, or non-ASCII) into an injective,
/// `intent-object-store` `validate_segment`-safe ASCII segment (`[A-Za-z0-9_-]`,
/// <= 255 bytes).
#[cfg(feature = "postgres")]
fn encode_s3_segment(raw: &str) -> String {
    use sha2::Digest as _;
    use std::fmt::Write as _;

    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' {
            out.push(char::from(b));
        } else if b == b'_' {
            out.push_str("__");
        } else {
            let _ = write!(out, "_{b:02x}");
        }
    }
    if out.is_empty() || out.len() > 255 {
        let digest = hex_sha256(sha2::Sha256::digest(raw.as_bytes()).into());
        format!("h_{digest}")
    } else {
        out
    }
}

/// S3 + Postgres [`ScriptOutputArchive`] implementation for cloud tenants (A7 §3.4).
///
/// Live append logs stay under `<tenant>/scratch/script-output`; compacted
/// snapshots are uploaded to `tenants/<tenant>/script-output/<ws>/<script>/<run>/<seq>.log`
/// with a fenced `script_output_snapshot` pointer row in Postgres.
#[cfg(feature = "postgres")]
pub struct ObjectScriptOutputArchive {
    backend: Arc<ObjectStorageBackend>,
    tenant_store: TenantStore,
    object_store: TenantObjectStore,
    tracker: Arc<TenantUsageTracker>,
    live_dir: PathBuf,
    run_seqs: Mutex<HashMap<(String, String, String), i64>>,
}

#[cfg(feature = "postgres")]
impl ObjectScriptOutputArchive {
    async fn reserve_quota(&self, bytes: u64) -> Result<InFlightQuotaGuard> {
        let guard = self.tracker.begin_in_flight(bytes);
        match self
            .object_store
            .try_reserve_object_usage(bytes, self.backend.quota_bytes)
            .await?
        {
            ObjectQuotaOutcome::Admitted { .. } => Ok(guard),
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

    async fn release_quota(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let delta = -i64::try_from(bytes).unwrap_or(i64::MAX);
        match self.object_store.adjust_object_usage(delta, None).await {
            Ok(_) => self.tracker.record_release(bytes),
            Err(err) => {
                tracing::warn!(bytes, error = %err, "failed to release script output snapshot quota");
            }
        }
    }

    async fn delete_snapshot_object(&self, ws: &str, script_id: &str, run_id: &str, seq: i64) {
        let ws_seg = encode_s3_segment(ws);
        let script_seg = encode_s3_segment(script_id);
        let run_seg = encode_s3_segment(run_id);
        let seg = format!("{seq}.log");
        match self.tenant_store.key(
            ObjectKind::ScriptOutput,
            &[&ws_seg, &script_seg, &run_seg, &seg],
        ) {
            Ok(key) => {
                if let Err(err) = self.tenant_store.delete(&key).await {
                    tracing::warn!(key = %key, error = %err, "failed to delete superseded script output snapshot");
                }
            }
            Err(err) => {
                tracing::warn!(error = %err, "invalid superseded script output snapshot key");
            }
        }
    }
}

#[cfg(feature = "postgres")]
impl ScriptOutputArchive for ObjectScriptOutputArchive {
    fn is_archive_enabled(&self) -> bool {
        true
    }

    fn live_storage(&self) -> Arc<dyn BlobStorage> {
        Arc::new(LocalBlobStorage::new(self.live_dir.clone()))
    }

    fn put_snapshot<'a>(
        &'a self,
        workspace_id: &'a str,
        script_id: &'a str,
        run_id: &'a str,
        bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<()>> {
        let ws = WorkspaceId::from_string(workspace_id.to_owned());
        let ws_str = workspace_id.to_owned();
        let script_id = script_id.to_owned();
        let run_id = run_id.to_owned();
        Box::pin(async move {
            let db_seq = self
                .object_store
                .get_script_output_snapshot(&ws, &script_id, &run_id)
                .await?
                .map_or(0, |r| r.seq);
            let next_seq = {
                let mut seqs = self
                    .run_seqs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let entry = seqs
                    .entry((ws_str.clone(), script_id.clone(), run_id.clone()))
                    .or_insert(0);
                let next = (*entry).max(db_seq).saturating_add(1);
                *entry = next;
                next
            };

            let byte_count = bytes.len() as u64;
            let row_bytes = i64::try_from(byte_count)
                .map_err(|_| Error::InvalidParams("script output snapshot too large".into()))?;
            let ws_seg = encode_s3_segment(&ws_str);
            let script_seg = encode_s3_segment(&script_id);
            let run_seg = encode_s3_segment(&run_id);
            let seg = format!("{next_seq}.log");
            let key = self
                .tenant_store
                .key(
                    ObjectKind::ScriptOutput,
                    &[&ws_seg, &script_seg, &run_seg, &seg],
                )
                .map_err(|e| map_store_error(&self.backend, e, "build script output key"))?;

            let _in_flight = self.reserve_quota(byte_count).await?;
            if let Err(err) = self
                .tenant_store
                .put(&key, PutBody::from_bytes(bytes), PutOptions::default())
                .await
            {
                self.release_quota(byte_count).await;
                return Err(map_store_error(
                    &self.backend,
                    err,
                    "put script output snapshot",
                ));
            }
            self.backend.set_healthy(true);

            let record = ScriptOutputSnapshotRecord {
                workspace_id: ws,
                script_id: script_id.clone(),
                run_id: run_id.clone(),
                seq: next_seq,
                bytes: row_bytes,
                object_key: key.as_str().to_owned(),
                updated_at: intent_core::now_iso(),
            };
            match self.object_store.move_script_output_snapshot(&record).await {
                Ok(SnapshotPointerMove::Inserted) => Ok(()),
                Ok(SnapshotPointerMove::Moved { previous }) => {
                    let prev_bytes = u64::try_from(previous.bytes).unwrap_or(0);
                    let _del = self.tracker.begin_in_flight(prev_bytes);
                    self.delete_snapshot_object(&ws_str, &script_id, &run_id, previous.seq)
                        .await;
                    self.release_quota(prev_bytes).await;
                    Ok(())
                }
                Ok(SnapshotPointerMove::Stale { .. }) => {
                    let _ = self.tenant_store.delete(&key).await;
                    self.release_quota(byte_count).await;
                    Ok(())
                }
                Err(err) => {
                    let _ = self.tenant_store.delete(&key).await;
                    self.release_quota(byte_count).await;
                    Err(err)
                }
            }
        })
    }

    fn get_snapshot<'a>(
        &'a self,
        workspace_id: &'a str,
        script_id: &'a str,
        run_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>>> {
        let ws = WorkspaceId::from_string(workspace_id.to_owned());
        let ws_str = workspace_id.to_owned();
        let script_id = script_id.to_owned();
        let run_id = run_id.to_owned();
        Box::pin(async move {
            let Some(row) = self
                .object_store
                .get_script_output_snapshot(&ws, &script_id, &run_id)
                .await?
            else {
                return Ok(None);
            };
            let ws_seg = encode_s3_segment(&ws_str);
            let script_seg = encode_s3_segment(&script_id);
            let run_seg = encode_s3_segment(&run_id);
            let seg = format!("{}.log", row.seq);
            let key = self
                .tenant_store
                .key(
                    ObjectKind::ScriptOutput,
                    &[&ws_seg, &script_seg, &run_seg, &seg],
                )
                .map_err(|e| map_store_error(&self.backend, e, "build script output key"))?;
            match self.tenant_store.get(&key, None).await {
                Ok(resp) => {
                    let bytes = resp
                        .collect_bytes()
                        .await
                        .map_err(|e| {
                            map_store_error(&self.backend, e, "read script output snapshot")
                        })?
                        .to_vec();
                    self.backend.set_healthy(true);
                    Ok(Some(bytes))
                }
                Err(ObjectStoreError::NotFound { .. }) => Ok(None),
                Err(err) => Err(map_store_error(
                    &self.backend,
                    err,
                    "get script output snapshot",
                )),
            }
        })
    }

    fn delete_run<'a>(
        &'a self,
        workspace_id: &'a str,
        script_id: &'a str,
        run_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        let ws = WorkspaceId::from_string(workspace_id.to_owned());
        let ws_str = workspace_id.to_owned();
        let script_id = script_id.to_owned();
        let run_id = run_id.to_owned();
        Box::pin(async move {
            let ws_seg = encode_s3_segment(&ws_str);
            let script_seg = encode_s3_segment(&script_id);
            let run_seg = encode_s3_segment(&run_id);
            let prefix = self
                .tenant_store
                .prefix(ObjectKind::ScriptOutput, &[&ws_seg, &script_seg, &run_seg])
                .map_err(|e| map_store_error(&self.backend, e, "build script output prefix"))?;
            let _unknown_del = self.tracker.begin_unknown_delete();
            // Delete S3 objects first: if object storage fails transiently,
            // the Postgres pointer row stays intact so retries and retention
            // sweeps can recover both the objects and their quota charge.
            self.tenant_store
                .delete_prefix(&prefix)
                .await
                .map_err(|e| map_store_error(&self.backend, e, "delete script output run"))?;
            self.backend.set_healthy(true);
            self.run_seqs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&(ws_str, script_id.clone(), run_id.clone()));
            if let Some(removed) = self
                .object_store
                .delete_script_output_snapshot_and_release_usage(&ws, &script_id, &run_id)
                .await?
            {
                self.tracker
                    .record_release(u64::try_from(removed.bytes).unwrap_or(0));
            }
            Ok(())
        })
    }

    fn delete_script<'a>(
        &'a self,
        workspace_id: &'a str,
        script_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        let ws = WorkspaceId::from_string(workspace_id.to_owned());
        let ws_str = workspace_id.to_owned();
        let script_id = script_id.to_owned();
        Box::pin(async move {
            let ws_seg = encode_s3_segment(&ws_str);
            let script_seg = encode_s3_segment(&script_id);
            let prefix = self
                .tenant_store
                .prefix(ObjectKind::ScriptOutput, &[&ws_seg, &script_seg])
                .map_err(|e| map_store_error(&self.backend, e, "build script output prefix"))?;
            let _unknown_del = self.tracker.begin_unknown_delete();
            self.tenant_store
                .delete_prefix(&prefix)
                .await
                .map_err(|e| map_store_error(&self.backend, e, "delete script output script"))?;
            self.backend.set_healthy(true);
            self.run_seqs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .retain(|(w, s, _), _| w != &ws_str || s != &script_id);
            let removed = self
                .object_store
                .delete_script_output_snapshots_for_script_and_release_usage(&ws, &script_id)
                .await?;
            let freed: u64 = removed
                .iter()
                .map(|r| u64::try_from(r.bytes).unwrap_or(0))
                .sum();
            self.tracker.record_release(freed);
            Ok(())
        })
    }

    fn delete_workspace<'a>(&'a self, workspace_id: &'a str) -> BoxFuture<'a, Result<()>> {
        let ws = WorkspaceId::from_string(workspace_id.to_owned());
        let ws_str = workspace_id.to_owned();
        Box::pin(async move {
            let ws_seg = encode_s3_segment(&ws_str);
            let prefix = self
                .tenant_store
                .prefix(ObjectKind::ScriptOutput, &[&ws_seg])
                .map_err(|e| map_store_error(&self.backend, e, "build script output prefix"))?;
            let _unknown_del = self.tracker.begin_unknown_delete();
            self.tenant_store
                .delete_prefix(&prefix)
                .await
                .map_err(|e| map_store_error(&self.backend, e, "delete script output workspace"))?;
            self.backend.set_healthy(true);
            self.run_seqs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .retain(|(w, _, _), _| w != &ws_str);
            let removed = self
                .object_store
                .delete_workspace_script_output_snapshots_and_release_usage(&ws)
                .await?;
            let freed: u64 = removed
                .iter()
                .map(|r| u64::try_from(r.bytes).unwrap_or(0))
                .sum();
            self.tracker.record_release(freed);
            Ok(())
        })
    }

    fn sweep_expired<'a>(
        &'a self,
        max_age: Duration,
        is_live: LiveRunCheck<'a>,
    ) -> BoxFuture<'a, (usize, usize, usize)> {
        Box::pin(async move {
            if max_age.is_zero() {
                return (0, 0, 0);
            }
            let Some(cutoff) = SystemTime::now().checked_sub(max_age) else {
                return (0, 0, 0);
            };
            let cutoff_iso = format_utc_rfc3339(cutoff);
            let expired = match self
                .object_store
                .list_expired_script_output_snapshots(&cutoff_iso)
                .await
            {
                Ok(rows) => rows,
                Err(err) => {
                    tracing::warn!(error = %err, "script output snapshot expiry query failed");
                    return (0, 0, 1);
                }
            };
            let mut deleted = 0usize;
            let mut skipped_live = 0usize;
            let mut failed = 0usize;
            for row in expired {
                if is_live(row.workspace_id.as_str(), &row.script_id, &row.run_id) {
                    skipped_live += 1;
                    continue;
                }
                match self
                    .delete_run(row.workspace_id.as_str(), &row.script_id, &row.run_id)
                    .await
                {
                    Ok(()) => deleted += 1,
                    Err(err) => {
                        tracing::warn!(
                            workspace = %row.workspace_id,
                            script = %row.script_id,
                            run = %row.run_id,
                            error = %err,
                            "script output snapshot expiry delete failed"
                        );
                        failed += 1;
                    }
                }
            }
            (deleted, skipped_live, failed)
        })
    }
}

// ---------------------------------------------------------------------------
// ObjectStorageMaintenance & TenantObjectDeletionRunner (A7 §6, step O8)
// ---------------------------------------------------------------------------

/// The three workspace-scoped object kinds deleted on workspace hard delete.
#[cfg(feature = "postgres")]
pub const WORKSPACE_OBJECT_KINDS: [ObjectKind; 3] = [
    ObjectKind::Attachments,
    ObjectKind::NoteAssets,
    ObjectKind::ScriptOutput,
];

/// The four server-owned object kinds (A7 §5, §6). `ObjectKind::Repos` is owned
/// by `intentd-repos` (A3d-R8) and is never touched by `intentd-server`.
#[cfg(feature = "postgres")]
pub const SERVER_OBJECT_KINDS: [ObjectKind; 4] = [
    ObjectKind::Attachments,
    ObjectKind::NoteAssets,
    ObjectKind::Apps,
    ObjectKind::ScriptOutput,
];

/// Lease scope for deleted-tenant server-object cleanup across `intentd-server`
/// processes (`key = ""`).
#[cfg(feature = "postgres")]
pub const SCOPE_TENANT_OBJECT_DELETE: &str = "storage.tenant-delete";

/// Default lease TTL for deleted-tenant object cleanup (60 s, renewed at half-TTL).
#[cfg(feature = "postgres")]
pub const DEFAULT_TENANT_DELETE_LEASE_TTL: Duration = Duration::from_secs(60);

/// Default cadence for scanning `tenant_placement` for deleted cloud tenants.
#[cfg(feature = "postgres")]
pub const DEFAULT_TENANT_DELETE_POLL_INTERVAL: Duration = Duration::from_secs(3_600);

/// S3 + Postgres [`ObjectStorageMaintenance`] implementation for one cloud
/// tenant, using its `server-tenant`-scoped [`TenantStore`].
#[cfg(feature = "postgres")]
pub struct ObjectTenantMaintenance {
    backend: Arc<ObjectStorageBackend>,
    tenant_store: TenantStore,
    object_store: TenantObjectStore,
    tracker: Arc<TenantUsageTracker>,
    /// Serializes `delete_workspace_objects` and `sweep_orphan_objects` on this
    /// tenant's owner process so they never double-release quota for the same
    /// deleted object.
    maintenance_lock: tokio::sync::Mutex<()>,
}

#[cfg(feature = "postgres")]
impl ObjectTenantMaintenance {
    async fn release_quota(&self, bytes: u64) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        self.object_store.release_object_usage(bytes).await?;
        self.tracker.record_release(bytes);
        Ok(())
    }

    async fn release_quota_best_effort(&self, bytes: u64) {
        if let Err(err) = self.release_quota(bytes).await {
            tracing::warn!(
                tenant = %self.object_store.tenant(),
                bytes,
                error = %err,
                "failed to release tenant object usage quota (daily sweep reconciliation will repair)"
            );
        }
    }
}

#[cfg(feature = "postgres")]
impl ObjectStorageMaintenance for ObjectTenantMaintenance {
    fn delete_workspace_objects<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<WorkspaceObjectDeleteReport>> {
        let ws = workspace_id.as_str().to_owned();
        Box::pin(async move {
            let _guard = self.maintenance_lock.lock().await;
            let mut report = WorkspaceObjectDeleteReport::default();
            for kind in WORKSPACE_OBJECT_KINDS {
                // `ObjectScriptOutputArchive` encodes workspace segments via
                // `encode_s3_segment` (escaping `_` and `.`), whereas
                // attachments and note assets use the raw workspace ID.
                let seg = if kind == ObjectKind::ScriptOutput {
                    encode_s3_segment(&ws)
                } else {
                    ws.clone()
                };
                let prefix = self.tenant_store.prefix(kind, &[&seg]).map_err(|e| {
                    map_store_error(&self.backend, e, "build workspace delete prefix")
                })?;
                // List and delete page-by-page, releasing quota for each
                // actually-deleted object before returning on any error so
                // partial S3 failures never leak or double-release quota.
                let mut token: Option<String> = None;
                loop {
                    let page = self
                        .tenant_store
                        .list(
                            &prefix,
                            ListOptions {
                                continuation_token: token,
                                ..ListOptions::default()
                            },
                        )
                        .await
                        .map_err(|e| {
                            map_store_error(&self.backend, e, "list workspace prefix for delete")
                        })?;
                    self.backend.set_healthy(true);
                    let mut page_bytes = 0u64;
                    for meta in page.objects {
                        match self.tenant_store.delete(&meta.key).await {
                            Ok(()) => {
                                self.backend.set_healthy(true);
                                report.deleted_objects = report.deleted_objects.saturating_add(1);
                                report.deleted_bytes =
                                    report.deleted_bytes.saturating_add(meta.size);
                                page_bytes = page_bytes.saturating_add(meta.size);
                            }
                            Err(ObjectStoreError::NotFound { .. }) => {
                                self.backend.set_healthy(true);
                            }
                            Err(err) => {
                                if page_bytes > 0 {
                                    self.release_quota_best_effort(page_bytes).await;
                                }
                                return Err(map_store_error(
                                    &self.backend,
                                    err,
                                    "delete workspace object",
                                ));
                            }
                        }
                    }
                    if page_bytes > 0 {
                        self.release_quota(page_bytes).await?;
                    }
                    match page.next_continuation_token {
                        Some(next) => token = Some(next),
                        None => break,
                    }
                }
                // Final prefix sweep (idempotent; catches any stragglers).
                let extra = self
                    .tenant_store
                    .delete_prefix(&prefix)
                    .await
                    .map_err(|e| map_store_error(&self.backend, e, "delete workspace prefix"))?;
                self.backend.set_healthy(true);
                report.deleted_objects = report.deleted_objects.saturating_add(extra);
            }
            Ok(report)
        })
    }

    fn sweep_orphan_objects(
        &self,
        min_age: Duration,
        now: SystemTime,
    ) -> BoxFuture<'_, Result<OrphanSweepReport>> {
        Box::pin(async move {
            let _guard = self.maintenance_lock.lock().await;
            // Snapshot release counter -> Postgres usage -> in-flight bytes in
            // this exact order BEFORE scanning S3. Any reservation included in
            // `usage_before` is either:
            //   (a) already on S3 when scanned (`surviving_bytes` or `deleted_bytes`),
            //   (b) still in flight at `in_flight_before` or `in_flight_after`, or
            //   (c) released concurrently (`released_after - released_before`).
            // Reservations made AFTER `usage_before` are never subtracted.
            let released_before = self.tracker.released_bytes();
            let usage_before = self.object_store.get_object_usage().await?;
            let in_flight_before = self.tracker.in_flight_bytes();

            let mut report = OrphanSweepReport::default();
            let mut surviving_bytes = 0u64;
            let mut sweep_own_releases = 0u64;
            for kind in SERVER_OBJECT_KINDS {
                let prefix = self
                    .tenant_store
                    .prefix(kind, &[])
                    .map_err(|e| map_store_error(&self.backend, e, "build orphan sweep prefix"))?;
                let mut token: Option<String> = None;
                loop {
                    let page = self
                        .tenant_store
                        .list(
                            &prefix,
                            ListOptions {
                                continuation_token: token,
                                ..ListOptions::default()
                            },
                        )
                        .await
                        .map_err(|e| map_store_error(&self.backend, e, "list objects for sweep"))?;
                    self.backend.set_healthy(true);
                    let mut page_bytes = 0u64;
                    for meta in page.objects {
                        report.scanned = report.scanned.saturating_add(1);
                        // Fresh objects (< min_age, or clock skew into the future)
                        // are never candidates for deletion, making concurrent
                        // uploads safe.
                        let is_old = now
                            .duration_since(meta.last_modified)
                            .is_ok_and(|age| age >= min_age);
                        if !is_old {
                            report.skipped_fresh = report.skipped_fresh.saturating_add(1);
                            surviving_bytes = surviving_bytes.saturating_add(meta.size);
                            continue;
                        }
                        // Re-check Postgres AFTER listing so any row committed
                        // before or concurrently with the list is observed.
                        let live = match self
                            .object_store
                            .has_live_object_key(meta.key.as_str())
                            .await
                        {
                            Ok(live) => live,
                            Err(err) => {
                                if page_bytes > 0 {
                                    self.release_quota_best_effort(page_bytes).await;
                                }
                                return Err(err);
                            }
                        };
                        if live {
                            report.skipped_referenced = report.skipped_referenced.saturating_add(1);
                            surviving_bytes = surviving_bytes.saturating_add(meta.size);
                            continue;
                        }
                        match self.tenant_store.delete(&meta.key).await {
                            Ok(()) => {
                                self.backend.set_healthy(true);
                                report.deleted = report.deleted.saturating_add(1);
                                report.deleted_bytes =
                                    report.deleted_bytes.saturating_add(meta.size);
                                page_bytes = page_bytes.saturating_add(meta.size);
                            }
                            Err(ObjectStoreError::NotFound { .. }) => {
                                self.backend.set_healthy(true);
                            }
                            Err(err) => {
                                if page_bytes > 0 {
                                    self.release_quota_best_effort(page_bytes).await;
                                }
                                return Err(map_store_error(
                                    &self.backend,
                                    err,
                                    "delete orphan object",
                                ));
                            }
                        }
                    }
                    if page_bytes > 0 {
                        self.release_quota(page_bytes).await?;
                        sweep_own_releases = sweep_own_releases.saturating_add(page_bytes);
                    }
                    match page.next_continuation_token {
                        Some(next) => token = Some(next),
                        None => break,
                    }
                }
            }

            // Reservation-safe stranded-quota reconciliation: release only the
            // positive delta of `usage_before` that cannot be accounted for by
            // surviving S3 objects (all 4 kinds, fresh or referenced), orphans
            // deleted in this sweep, in-flight reservations/deletes, or
            // concurrent releases.
            let unknown_deletes_active = self.tracker.has_in_flight_unknown_deletes();
            let in_flight_after = self.tracker.in_flight_bytes();
            let released_after = self.tracker.released_bytes();
            if !unknown_deletes_active {
                let concurrent_releases = released_after
                    .saturating_sub(released_before)
                    .saturating_sub(sweep_own_releases);
                let accounted = surviving_bytes
                    .saturating_add(report.deleted_bytes)
                    .saturating_add(in_flight_before)
                    .saturating_add(in_flight_after)
                    .saturating_add(concurrent_releases);
                let stranded = usage_before.saturating_sub(accounted);
                if stranded > 0 {
                    self.release_quota(stranded).await?;
                }
            }
            Ok(report)
        })
    }
}

/// Summary of a deleted-tenant object cleanup pass.
#[cfg(feature = "postgres")]
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TenantDeletionPassSummary {
    pub leases_acquired: u64,
    pub skipped_leased: u64,
    pub deleted_objects: u64,
    pub errors: u64,
}

/// Configuration for [`TenantObjectDeletionRunner`].
#[cfg(feature = "postgres")]
#[derive(Debug, Clone)]
pub struct TenantObjectDeletionConfig {
    pub holder_id: String,
    pub lease_ttl: Duration,
    pub poll_interval: Duration,
    /// Whether to sweep deleted `PlacementKind::Cloud` tenants.
    pub include_cloud: bool,
    /// Whether to sweep deleted `PlacementKind::Static` (self-hosted) tenants.
    pub include_static: bool,
}

#[cfg(feature = "postgres")]
impl TenantObjectDeletionConfig {
    #[must_use]
    pub fn new(holder_id: impl Into<String>) -> Self {
        Self {
            holder_id: holder_id.into(),
            lease_ttl: DEFAULT_TENANT_DELETE_LEASE_TTL,
            poll_interval: DEFAULT_TENANT_DELETE_POLL_INTERVAL,
            include_cloud: true,
            include_static: true,
        }
    }

    /// Restrict which `tenant_placement.kind` values this runner sweeps.
    ///
    /// A runner backed by `FsObjectStore` sets `include_cloud = false` so it
    /// never touches cloud tenants (R14).
    #[must_use]
    pub const fn with_placement_kinds(mut self, include_cloud: bool, include_static: bool) -> Self {
        self.include_cloud = include_cloud;
        self.include_static = include_static;
        self
    }
}

/// Coordinates per-tenant deletion of the server's four object kinds
/// (`attachments/`, `note-assets/`, `apps/`, `script-output/`) for deleted
/// tenants (`tenant_placement.status = 'deleted'`) across multiple
/// `intentd-server` processes using the unified `lease` table.
///
/// Never touches `repos/` (owned by `intentd-repos` / `RepoEngine` maintenance, A3d-R8).
#[cfg(feature = "postgres")]
pub struct TenantObjectDeletionRunner {
    pool: intent_store::postgres::PgPool,
    backend: Arc<ObjectStorageBackend>,
    config: TenantObjectDeletionConfig,
}

#[cfg(feature = "postgres")]
impl TenantObjectDeletionRunner {
    #[must_use]
    pub fn new(
        pool: intent_store::postgres::PgPool,
        backend: Arc<ObjectStorageBackend>,
        config: TenantObjectDeletionConfig,
    ) -> Self {
        Self {
            pool,
            backend,
            config,
        }
    }

    /// Discover deleted cloud tenants from cluster-scoped `tenant_placement`.
    ///
    /// # Errors
    /// Propagates database errors.
    pub async fn discover_deleted_cloud_tenants(&self) -> Result<Vec<ObjTenantId>> {
        self.discover_deleted_by_kinds(true, false).await
    }

    /// Discover deleted tenants matching this runner's configured placement
    /// kinds (`Cloud` and/or `Static`) from cluster-scoped `tenant_placement`.
    ///
    /// # Errors
    /// Propagates database errors.
    pub async fn discover_deleted_tenants(&self) -> Result<Vec<ObjTenantId>> {
        self.discover_deleted_by_kinds(self.config.include_cloud, self.config.include_static)
            .await
    }

    async fn discover_deleted_by_kinds(
        &self,
        include_cloud: bool,
        include_static: bool,
    ) -> Result<Vec<ObjTenantId>> {
        let rows = intent_store::postgres::tenant_placements(&self.pool).await?;
        let mut out = Vec::new();
        for row in rows {
            let kind_matches = match row.kind {
                intent_store::postgres::PlacementKind::Cloud => include_cloud,
                intent_store::postgres::PlacementKind::Static => include_static,
            };
            if kind_matches && row.status == intent_store::postgres::PlacementStatus::Deleted {
                if let Ok(tid) = ObjTenantId::from_postgres_tenant(row.tenant.as_str()) {
                    out.push(tid);
                }
            }
        }
        Ok(out)
    }

    /// Delete the server's four object kinds (`attachments/`, `note-assets/`,
    /// `apps/`, `script-output/`) for one deleted tenant under the
    /// `storage.tenant-delete` lease, renewing at half-TTL. Returns `Ok(None)`
    /// when another `intentd-server` process currently holds the lease.
    ///
    /// # Errors
    /// Propagates lease or object-store errors.
    pub async fn delete_tenant_objects_for(&self, tenant: &ObjTenantId) -> Result<Option<u64>> {
        let pg_tenant = intent_store::postgres::TenantId::new(tenant.raw_id())?;
        let ttl = self.config.lease_ttl;
        let Some(lease) = intent_store::postgres::acquire_server_maintenance_lease(
            &self.pool,
            &pg_tenant,
            SCOPE_TENANT_OBJECT_DELETE,
            "",
            &self.config.holder_id,
            ttl,
        )
        .await?
        else {
            return Ok(None);
        };

        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        let lease_lost = Arc::new(AtomicBool::new(false));
        let renew_pool = self.pool.clone();
        let renew_lease = lease.clone();
        let renew_lost = Arc::clone(&lease_lost);
        let renew_every = (ttl / 2).max(Duration::from_millis(50));
        let renew_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = tokio::time::sleep(renew_every) => {
                        match intent_store::postgres::renew_server_maintenance_lease(
                            &renew_pool,
                            &renew_lease,
                            ttl,
                        )
                        .await
                        {
                            Ok(true) => {}
                            Ok(false) => {
                                renew_lost.store(true, Ordering::Release);
                                tracing::warn!(
                                    tenant = %renew_lease.tenant_id,
                                    "storage.tenant-delete lease lost during renewal"
                                );
                                break;
                            }
                            Err(err) => {
                                tracing::warn!(
                                    tenant = %renew_lease.tenant_id,
                                    error = %err,
                                    "storage.tenant-delete lease renewal failed"
                                );
                            }
                        }
                    }
                    _ = stop_rx.changed() => break,
                }
            }
        });

        let tenant_store = TenantStore::new(Arc::clone(&self.backend.store), tenant.clone());
        let mut deleted_total = 0u64;
        let mut result: Result<()> = Ok(());
        for kind in SERVER_OBJECT_KINDS {
            if lease_lost.load(Ordering::Acquire) {
                result = Err(Error::Internal("storage.tenant-delete lease lost".into()));
                break;
            }
            let prefix = match tenant_store.prefix(kind, &[]) {
                Ok(p) => p,
                Err(err) => {
                    result = Err(map_store_error(
                        &self.backend,
                        err,
                        "build tenant delete prefix",
                    ));
                    break;
                }
            };
            match tenant_store.delete_prefix(&prefix).await {
                Ok(n) => {
                    self.backend.set_healthy(true);
                    deleted_total = deleted_total.saturating_add(n);
                }
                Err(err) => {
                    result = Err(map_store_error(
                        &self.backend,
                        err,
                        "delete tenant kind prefix",
                    ));
                    break;
                }
            }
        }

        let _ = stop_tx.send(true);
        let _ = renew_task.await;
        if let Err(err) =
            intent_store::postgres::release_server_maintenance_lease(&self.pool, &lease).await
        {
            tracing::warn!(
                tenant = %lease.tenant_id,
                error = %err,
                "failed to release storage.tenant-delete lease"
            );
        }

        result.map(|()| Some(deleted_total))
    }

    /// Run one pass across `deleted_tenants`, acquiring each tenant's
    /// `storage.tenant-delete` lease in turn.
    pub async fn run_tenant_deletion_pass(
        &self,
        deleted_tenants: &[ObjTenantId],
    ) -> TenantDeletionPassSummary {
        let mut summary = TenantDeletionPassSummary::default();
        for tenant in deleted_tenants {
            match self.delete_tenant_objects_for(tenant).await {
                Ok(Some(deleted)) => {
                    summary.leases_acquired = summary.leases_acquired.saturating_add(1);
                    summary.deleted_objects = summary.deleted_objects.saturating_add(deleted);
                    if deleted > 0 {
                        tracing::info!(
                            tenant = %tenant,
                            deleted_objects = deleted,
                            "deleted server object kinds for deleted cloud tenant"
                        );
                    }
                }
                Ok(None) => {
                    summary.skipped_leased = summary.skipped_leased.saturating_add(1);
                }
                Err(err) => {
                    tracing::warn!(
                        tenant = %tenant,
                        error = %err,
                        "deleted-tenant server object cleanup failed"
                    );
                    summary.errors = summary.errors.saturating_add(1);
                }
            }
        }
        summary
    }

    /// Run the periodic deleted-tenant cleanup loop until `shutdown` resolves.
    pub async fn serve(self: Arc<Self>, shutdown: impl std::future::Future<Output = ()>) {
        let mut tick = tokio::time::interval(self.config.poll_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                () = &mut shutdown => break,
                _ = tick.tick() => {
                    match self.discover_deleted_tenants().await {
                        Ok(deleted) if !deleted.is_empty() => {
                            let _ = self.run_tenant_deletion_pass(&deleted).await;
                        }
                        Ok(_) => {}
                        Err(err) => {
                            tracing::warn!(
                                error = %err,
                                "discover_deleted_tenants failed"
                            );
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod config_tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn validate_deprecated_storage_mode_env_accepts_unset_and_object_rejects_legacy_and_unknown() {
        let empty: HashMap<&str, &str> = HashMap::new();
        assert!(
            !validate_deprecated_storage_mode_env(|k| empty.get(k).map(|v| (*v).to_owned()))
                .unwrap()
        );

        let blank = HashMap::from([(ORCHESTRATOR_STORAGE_MODE_ENV, "   ")]);
        assert!(
            !validate_deprecated_storage_mode_env(|k| blank.get(k).map(|v| (*v).to_owned()))
                .unwrap()
        );

        for raw in ["object", "OBJECT", " Object "] {
            let env = HashMap::from([(ORCHESTRATOR_STORAGE_MODE_ENV, raw)]);
            assert!(
                validate_deprecated_storage_mode_env(|k| env.get(k).map(|v| (*v).to_owned()))
                    .unwrap(),
                "raw={raw:?} must be accepted with deprecation warning"
            );
        }

        for raw in ["legacy", "LEGACY", " Legacy "] {
            let env = HashMap::from([(ORCHESTRATOR_STORAGE_MODE_ENV, raw)]);
            let err = validate_deprecated_storage_mode_env(|k| env.get(k).map(|v| (*v).to_owned()))
                .expect_err("legacy storage mode must fail startup");
            assert!(
                err.contains(ORCHESTRATOR_STORAGE_MODE_ENV)
                    && err.contains("removed")
                    && err.contains("v0.11.557"),
                "raw={raw:?}: unexpected error: {err}"
            );
        }

        let bad = HashMap::from([(ORCHESTRATOR_STORAGE_MODE_ENV, "disk")]);
        let err = validate_deprecated_storage_mode_env(|k| bad.get(k).map(|v| (*v).to_owned()))
            .expect_err("unknown storage mode must error");
        assert!(err.contains(ORCHESTRATOR_STORAGE_MODE_ENV));
    }

    #[test]
    fn fs_dir_and_s3_bucket_env_are_mutually_exclusive() {
        let fs_only = HashMap::from([(FS_DIR_ENV, "/var/lib/intent/objects")]);
        assert_eq!(
            fs_dir_from_env(|k| fs_only.get(k).map(|v| (*v).to_owned())).unwrap(),
            Some(std::path::PathBuf::from("/var/lib/intent/objects"))
        );
        assert!(
            ObjectStorageConfig::from_env(|k| fs_only.get(k).map(|v| (*v).to_owned()))
                .unwrap()
                .is_none(),
            "FS_DIR_ENV alone must never enable S3 ObjectStorageConfig for Cloud tenants"
        );

        let both = HashMap::from([
            (FS_DIR_ENV, "/var/lib/intent/objects"),
            (S3_BUCKET_ENV, "intent-bucket"),
        ]);
        let fs_err = fs_dir_from_env(|k| both.get(k).map(|v| (*v).to_owned()))
            .expect_err("both FS and S3 must error in fs_dir_from_env");
        assert!(fs_err.contains(S3_BUCKET_ENV) && fs_err.contains(FS_DIR_ENV));

        let s3_err = ObjectStorageConfig::from_env(|k| both.get(k).map(|v| (*v).to_owned()))
            .expect_err("both FS and S3 must error in ObjectStorageConfig::from_env");
        assert!(s3_err.contains(S3_BUCKET_ENV) && s3_err.contains(FS_DIR_ENV));
    }

    #[test]
    fn object_storage_limits_from_env_parses_defaults_and_rejects_bad_values() {
        let empty: HashMap<&str, &str> = HashMap::new();
        assert_eq!(
            ObjectStorageLimits::from_env(|k| empty.get(k).map(|v| (*v).to_owned())).unwrap(),
            ObjectStorageLimits::default()
        );
        let custom = HashMap::from([
            (QUOTA_BYTES_ENV, "1024"),
            (STAGING_BUDGET_BYTES_ENV, "2048"),
        ]);
        assert_eq!(
            ObjectStorageLimits::from_env(|k| custom.get(k).map(|v| (*v).to_owned())).unwrap(),
            ObjectStorageLimits {
                quota_bytes: 1024,
                staging_budget_bytes: 2048,
            }
        );
        let bad = HashMap::from([(QUOTA_BYTES_ENV, "not-a-number")]);
        let err = ObjectStorageLimits::from_env(|k| bad.get(k).map(|v| (*v).to_owned()))
            .expect_err("invalid quota must fail");
        assert!(err.contains(QUOTA_BYTES_ENV));
    }

    #[test]
    fn cloud_never_receives_fs_backend_and_ready_health_covers_both() {
        let fs = Arc::new(ObjectStorageBackend::from_fs_dir(
            PathBuf::from("unused-fs"),
            ObjectStorageLimits::default(),
        ));
        let s3_like = Arc::new(ObjectStorageBackend::from_fs_dir(
            PathBuf::from("unused-s3"),
            ObjectStorageLimits::default(),
        ));

        // Cloud NEVER receives fs_backend (R14).
        assert!(
            resolve_object_storage_for_tenant(TenantKind::Cloud, None, Some(Arc::clone(&fs)),)
                .is_none()
        );
        // SelfHosted prefers S3, otherwise uses fs_backend.
        assert!(resolve_object_storage_for_tenant(
            TenantKind::SelfHosted,
            None,
            Some(Arc::clone(&fs)),
        )
        .is_some());

        // Deletion target for Fs-only never includes Cloud placements (R14).
        let (_, include_cloud, include_static) =
            resolve_tenant_deletion_target(None, Some(Arc::clone(&fs)))
                .expect("fs target for self-hosted");
        assert!(!include_cloud);
        assert!(include_static);
        let (_, s3_cloud, s3_static) =
            resolve_tenant_deletion_target(Some(Arc::clone(&s3_like)), None)
                .expect("s3 target covers cloud and static");
        assert!(s3_cloud);
        assert!(s3_static);
        assert!(resolve_tenant_deletion_target(None, None).is_none());

        // Ready health reflects Fs and S3 backends (R12).
        assert_eq!(ready_object_storage_health_from(None, None), None);
        assert_eq!(
            ready_object_storage_health_from(None, Some(&fs)),
            Some("ok")
        );
        fs.set_healthy(false);
        assert_eq!(
            ready_object_storage_health_from(None, Some(&fs)),
            Some("degraded")
        );
        assert_eq!(
            ready_object_storage_health_from(Some(&s3_like), Some(&fs)),
            Some("degraded")
        );
        fs.set_healthy(true);
        assert_eq!(
            ready_object_storage_health_from(Some(&s3_like), Some(&fs)),
            Some("ok")
        );
    }

    #[tokio::test]
    async fn unconfigured_orchestrator_ports_fail_closed_with_storage_unavailable() {
        let ws = WorkspaceId::from_string("ws-unconf".to_owned());
        let att_err = UnconfiguredOrchestratorAttachmentBlobs
            .place(
                &ws,
                "att-1",
                None,
                "a.txt",
                &intent_services::storage_ports::AttachmentSource::Bytes(b"hi"),
            )
            .await
            .expect_err("attachment place must fail closed");
        assert!(matches!(att_err, Error::StorageUnavailable(_)));
        assert!(
            !att_err.to_string().contains(ORCHESTRATOR_STORAGE_MODE_ENV),
            "unconfigured error must not mention removed env var: {att_err}"
        );

        let asset_err = UnconfiguredOrchestratorAssetBlobs
            .save(
                &ws,
                "asset-1",
                vec![1, 2, 3],
                None,
                "image/png".to_owned(),
                "2026-01-01T00:00:00Z".to_owned(),
            )
            .await
            .expect_err("asset save must fail closed");
        assert!(matches!(asset_err, Error::StorageUnavailable(_)));

        let app_err = UnconfiguredOrchestratorAppBundles
            .read_file("demo", "sha256:abc", "index.html", Some("deadbeef"))
            .await
            .expect_err("app read_file must fail closed");
        assert!(matches!(app_err, Error::StorageUnavailable(_)));
    }
}

#[cfg(all(test, feature = "postgres"))]
mod tests {
    use super::*;
    use intent_object_store::FsObjectStore;

    #[test]
    fn parse_attachment_object_key_matches_encoded_postgres_tenant_segment() {
        let tid = ObjTenantId::from_postgres_tenant("org:team.sub").expect("valid pg tenant");
        assert!(tid.key_segment().starts_with("=h="));
        let tenant_store = TenantStore::new(
            Arc::new(FsObjectStore::new(std::path::PathBuf::from("unused"))),
            tid,
        );
        let built = tenant_store
            .key(ObjectKind::Attachments, &["ws-1", "att-1"])
            .expect("build key");
        let parsed = parse_attachment_object_key(&tenant_store, built.as_str())
            .expect("encoded prefix must match")
            .expect("parsed key ok");
        assert_eq!(parsed.as_str(), built.as_str());
        assert_eq!(parsed.tenant().raw_id(), "org:team.sub");
    }
}
