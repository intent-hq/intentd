//! Integration tests for A7-O7: cloud tenant `AppBundles` and
//! `ScriptOutputArchive` on S3 (`MinIO`) + Postgres.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (skipped without
//! the URL unless `INTENT_STORE_REQUIRE_PG=1`). S3 tests run against real
//! `MinIO` and fail if `minio` is absent when `INTENTD_REQUIRE_MINIO=1`.

#![cfg(all(unix, feature = "postgres"))]

mod lease_timing;

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use intent_core::{
    with_caller, Caller, Error, HostRole, PrincipalId, ScriptMode, TenantKind, WorkspaceApi as _,
    WorkspaceId,
};
use intent_object_store::{
    ByteRange, GetResponse, KeyPrefix, ListOptions, ListPage, ObjectKey, ObjectKind, ObjectMeta,
    ObjectStore, ObjectStoreError, PresignedUrl, PutBody, PutOptions, PutResult, S3ObjectStore,
    S3ObjectStoreConfig, StaticCredentials, TenantId as ObjTenantId, TenantStore,
};
use intent_services::retention::TenantSweepTiming;
use intent_store::postgres::{self as pg, SecretKeyring, TenantObjectStore};
use intent_store::OrchestratorOnly;
use intentd_server::object_storage::{
    ObjectStorageBackend, DEFAULT_QUOTA_BYTES, DEFAULT_STAGING_BUDGET_BYTES,
};
use intentd_server::serve::serve_tenant_with_kind_and_deps;
use lease_timing::lease_timing;
use serde_json::{json, Map, Value};
use sha2::Digest as _;

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn test_keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x42u8; 32]).expect("test keyring"))
}

fn owner() -> Caller {
    Caller::Wire {
        principal_id: PrincipalId::new(),
        host_role: HostRole::Owner,
    }
}

fn params(v: &Value) -> Map<String, Value> {
    v.as_object().cloned().unwrap_or_default()
}

#[track_caller]
fn pg_url() -> Option<String> {
    match std::env::var("INTENT_STORE_TEST_PG_URL") {
        Ok(u) if !u.trim().is_empty() => Some(u),
        _ => {
            assert!(
                std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
                "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
            );
            None
        }
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let digest = sha2::Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for b in digest {
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

fn collect_files_outside_scratch(tenant_dir: &Path) -> Vec<String> {
    fn walk(base: &Path, cur: &Path, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(cur) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let rel = path.strip_prefix(base).unwrap_or(&path);
            if rel.starts_with("scratch") {
                continue;
            }
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                out.push(rel.to_string_lossy().into_owned());
            }
        }
    }
    let mut out = Vec::new();
    walk(tenant_dir, tenant_dir, &mut out);
    out
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc: u32 = 0xffff_ffff;
    for &b in bytes {
        crc ^= u32::from(b);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }
    !crc
}

/// Minimal stored-entry ZIP writer for test app packages.
fn build_stored_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut central = Vec::new();
    for (name, data) in entries {
        let name_bytes = name.as_bytes();
        let crc = crc32(data);
        let len = u32::try_from(data.len()).expect("zip entry fits u32");
        let name_len = u16::try_from(name_bytes.len()).expect("zip name fits u16");
        let offset = u32::try_from(out.len()).expect("zip offset fits u32");

        // Local file header
        out.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
        out.extend_from_slice(&20u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // method 0 = stored
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&name_len.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(name_bytes);
        out.extend_from_slice(data);

        // Central directory header
        central.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
        central.extend_from_slice(&((3u16 << 8) | 0x0014_u16).to_le_bytes());
        central.extend_from_slice(&20u16.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&crc.to_le_bytes());
        central.extend_from_slice(&len.to_le_bytes());
        central.extend_from_slice(&len.to_le_bytes());
        central.extend_from_slice(&name_len.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&(0o100_644u32 << 16).to_le_bytes());
        central.extend_from_slice(&offset.to_le_bytes());
        central.extend_from_slice(name_bytes);
    }
    let central_offset = u32::try_from(out.len()).expect("central offset fits u32");
    let central_size = u32::try_from(central.len()).expect("central size fits u32");
    let count = u16::try_from(entries.len()).expect("entry count fits u16");
    out.extend_from_slice(&central);
    // End of central directory
    out.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&central_size.to_le_bytes());
    out.extend_from_slice(&central_offset.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out
}

fn app_manifest(id: &str, version: &str) -> Vec<u8> {
    json!({
        "manifestVersion": 1,
        "id": id,
        "name": format!("App {id}"),
        "version": version,
        "permissions": { "level": 1, "features": [] },
    })
    .to_string()
    .into_bytes()
}

async fn upload_app_package(svc: &intent_services::Services, zip_bytes: &[u8]) -> String {
    let sha = sha256_hex(zip_bytes);
    let begun = with_caller(
        owner(),
        svc.file_app_package_upload_begin("app.intentapp".into(), zip_bytes.len() as u64, sha),
    )
    .await
    .expect("begin app-package upload");
    let upload_id = begun["uploadId"].as_str().unwrap().to_owned();
    let data = base64::engine::general_purpose::STANDARD.encode(zip_bytes);
    with_caller(
        owner(),
        svc.file_attachment_upload_chunk(upload_id.clone(), 0, data),
    )
    .await
    .expect("chunk app-package upload");
    upload_id
}

/// Counting wrapper around an [`ObjectStore`] so tests can prove LRU cache hits
/// do not issue additional S3 GETs and inject transient `delete_prefix` outages.
struct CountingObjectStore {
    inner: Arc<dyn ObjectStore>,
    gets: AtomicUsize,
    fail_delete_prefix: AtomicBool,
}

impl CountingObjectStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            gets: AtomicUsize::new(0),
            fail_delete_prefix: AtomicBool::new(false),
        })
    }

    fn get_count(&self) -> usize {
        self.gets.load(Ordering::Acquire)
    }

    fn set_fail_delete_prefix(&self, fail: bool) {
        self.fail_delete_prefix.store(fail, Ordering::Release);
    }
}

#[async_trait]
impl ObjectStore for CountingObjectStore {
    async fn put(
        &self,
        key: &ObjectKey,
        body: PutBody,
        opts: PutOptions,
    ) -> intent_object_store::Result<PutResult> {
        self.inner.put(key, body, opts).await
    }

    async fn get(
        &self,
        key: &ObjectKey,
        range: Option<ByteRange>,
    ) -> intent_object_store::Result<GetResponse> {
        self.gets.fetch_add(1, Ordering::AcqRel);
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &ObjectKey) -> intent_object_store::Result<ObjectMeta> {
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &KeyPrefix,
        opts: ListOptions,
    ) -> intent_object_store::Result<ListPage> {
        self.inner.list(prefix, opts).await
    }

    async fn delete(&self, key: &ObjectKey) -> intent_object_store::Result<()> {
        self.inner.delete(key).await
    }

    async fn delete_prefix(&self, prefix: &KeyPrefix) -> intent_object_store::Result<u64> {
        if self.fail_delete_prefix.load(Ordering::Acquire) {
            return Err(ObjectStoreError::Unavailable(
                "simulated transient delete_prefix outage".into(),
            ));
        }
        self.inner.delete_prefix(prefix).await
    }

    async fn presign_get(
        &self,
        key: &ObjectKey,
        expires_in: Duration,
    ) -> intent_object_store::Result<PresignedUrl> {
        self.inner.presign_get(key, expires_in).await
    }
}

async fn minio_s3(
    minio: &intentd_test_support::minio::MinioServer,
    bucket: String,
) -> S3ObjectStore {
    let mut s3_cfg = S3ObjectStoreConfig::new(bucket);
    s3_cfg.region = Some("us-east-2".to_owned());
    s3_cfg.endpoint_url = Some(minio.endpoint_url());
    s3_cfg.force_path_style = true;
    s3_cfg.static_credentials = Some(StaticCredentials {
        access_key_id: minio.access_key().to_owned(),
        secret_access_key: minio.secret_key().to_owned(),
        session_token: None,
    });
    let s3 = S3ObjectStore::new(s3_cfg)
        .await
        .expect("init S3ObjectStore");
    s3.ensure_bucket().await.expect("ensure MinIO bucket");
    s3
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_app_install_path_and_unconfigured_package_refuse_with_cloud_managed() {
    let Some(url) = pg_url() else {
        return;
    };
    let pool = pg::connect(&url, 4).await.expect("connect pg");
    pg::migrate(&pool).await.expect("migrate pg");
    let dir = tempfile::tempdir().unwrap();
    let tenant = format!("a7-o7-unconf-{}", run_id());
    let served = serve_tenant_with_kind_and_deps(
        pool,
        &tenant,
        dir.path(),
        "inst-o7-unconf",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        None,
    )
    .await
    .expect("serve unconfigured cloud tenant");
    let svc = served.services().clone();

    // Workspace path install is refused with cloud-managed on cloud tenants.
    let err = with_caller(
        owner(),
        svc.app_call(
            "app.install".into(),
            params(&json!({ "workspaceId": WorkspaceId::chief().as_str(), "path": "my-app" })),
        ),
    )
    .await
    .expect_err("workspace path app.install must be refused on cloud");
    assert!(
        matches!(err, Error::CloudManaged(_)),
        "expected CloudManaged for workspace path install, got {err:?}"
    );

    // Package install on an unconfigured cloud server is also refused with cloud-managed.
    let manifest = app_manifest("unconf-app", "1.0.0");
    let zip = build_stored_zip(&[
        ("intent-app.json", &manifest),
        ("index.html", b"<h1>unconf</h1>"),
    ]);
    let upload_id = upload_app_package(&svc, &zip).await;
    let err = with_caller(
        owner(),
        svc.app_call(
            "app.install".into(),
            params(&json!({ "uploadId": upload_id })),
        ),
    )
    .await
    .expect_err("package install without object storage must fail closed");
    assert!(
        matches!(err, Error::CloudManaged(_)),
        "expected CloudManaged for unconfigured package install, got {err:?}"
    );

    let stray = collect_files_outside_scratch(&intentd_server::tenant_dir(dir.path(), &tenant));
    assert!(
        stray.is_empty(),
        "unconfigured cloud tenant wrote outside scratch/: {stray:?}"
    );

    served.drain(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_app_bundles_install_read_lru_replace_uninstall_on_minio() {
    let Some(url) = pg_url() else {
        return;
    };
    let Some(minio) = intentd_test_support::minio::MinioServer::start().await else {
        return;
    };
    let pool = pg::connect(&url, 4).await.expect("connect pg");
    pg::migrate(&pool).await.expect("migrate pg");

    let s3 = Arc::new(minio_s3(&minio, format!("intent-a7-o7-apps-{}", run_id())).await);
    let counting = CountingObjectStore::new(Arc::clone(&s3) as Arc<dyn ObjectStore>);
    let backend = Arc::new(ObjectStorageBackend::new(
        Arc::clone(&counting) as Arc<dyn ObjectStore>,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));

    let dir = tempfile::tempdir().unwrap();
    let tenant = format!("a7-o7-apps-{}", run_id());
    let served = serve_tenant_with_kind_and_deps(
        pool,
        &tenant,
        dir.path(),
        "inst-o7-apps",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(Arc::clone(&backend)),
    )
    .await
    .expect("serve cloud tenant with MinIO");
    let svc = served.services().clone();

    // Workspace path install is still refused with cloud-managed even when object storage is configured.
    let path_err = with_caller(
        owner(),
        svc.app_call(
            "app.install".into(),
            params(&json!({ "workspaceId": WorkspaceId::chief().as_str(), "path": "." })),
        ),
    )
    .await
    .expect_err("workspace path install must be refused on cloud");
    assert!(
        matches!(path_err, Error::CloudManaged(_)),
        "expected CloudManaged, got {path_err:?}"
    );

    // Verify duplicate identical files in a bundle are deduplicated in S3 and
    // quota, and same-hash replace keeps the active bundle intact without
    // double-charging quota.
    let dup_body = b"duplicated-bundle-payload";
    let manifest_v1 = app_manifest("demo-cloud-app", "1.0.0");
    let index_v1 = b"<h1>v1</h1>";
    let asset_v1 = b"spaced asset content v1";
    let zip_v1 = build_stored_zip(&[
        ("intent-app.json", &manifest_v1),
        ("index.html", index_v1),
        ("assets/hello world.txt", asset_v1),
        ("assets/copy-a.txt", dup_body),
        ("assets/copy-b.txt", dup_body),
    ]);
    let upload_v1 = upload_app_package(&svc, &zip_v1).await;
    // dryRun validates and returns without writing S3 objects or quota.
    let dry = with_caller(
        owner(),
        svc.app_call(
            "app.install".into(),
            params(&json!({ "uploadId": upload_v1, "dryRun": true })),
        ),
    )
    .await
    .expect("dryRun install");
    assert_eq!(dry["dryRun"], true);
    let obj_store_check = TenantObjectStore::new(svc.store()).unwrap();
    assert_eq!(
        obj_store_check.get_object_usage().await.unwrap(),
        0,
        "dryRun must not write S3 objects or charge quota"
    );

    let installed_v1 = with_caller(
        owner(),
        svc.app_call(
            "app.install".into(),
            params(&json!({ "uploadId": upload_v1 })),
        ),
    )
    .await
    .expect("install v1 on cloud");
    let hash_v1 = installed_v1["app"]["bundleHash"]
        .as_str()
        .unwrap()
        .to_owned();
    let hash_v1_hex = hash_v1.strip_prefix("sha256:").unwrap();
    assert!(
        installed_v1["app"].get("bundleFiles").is_none(),
        "wire App JSON must not expose internal bundleFiles map"
    );

    // Verify S3 objects exist at apps/<app>/<hash_hex>/<file_sha256> (5 files, 4 unique hashes).
    let tenant_store = TenantStore::new(
        Arc::clone(&s3) as Arc<dyn ObjectStore>,
        ObjTenantId::new(&tenant).unwrap(),
    );
    let prefix_v1 = tenant_store
        .prefix(ObjectKind::Apps, &["demo-cloud-app", hash_v1_hex])
        .unwrap();
    let page_v1 = tenant_store
        .list(&prefix_v1, ListOptions::default())
        .await
        .unwrap();
    assert_eq!(
        page_v1.objects.len(),
        4,
        "expected 4 deduplicated bundle objects in S3 for 5 files"
    );
    let expected_v1_bytes =
        (manifest_v1.len() + index_v1.len() + asset_v1.len() + dup_body.len()) as u64;
    assert_eq!(
        obj_store_check.get_object_usage().await.unwrap(),
        expected_v1_bytes
    );

    // Same-hash replace is idempotent and does not double-charge quota.
    let upload_v1_again = upload_app_package(&svc, &zip_v1).await;
    with_caller(
        owner(),
        svc.app_call(
            "app.install".into(),
            params(&json!({ "uploadId": upload_v1_again, "replace": true })),
        ),
    )
    .await
    .expect("same-hash replace on cloud");
    assert_eq!(
        obj_store_check.get_object_usage().await.unwrap(),
        expected_v1_bytes,
        "same-hash replace must not double-charge quota"
    );

    // Read bundle files including the spaced filename; verify LRU serves repeat read without another S3 GET.
    let gets_before = counting.get_count();
    let read_asset = with_caller(
        owner(),
        svc.app_call(
            "app.readBundle".into(),
            params(&json!({ "appId": "demo-cloud-app", "path": "assets/hello world.txt" })),
        ),
    )
    .await
    .expect("read spaced asset from S3");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(read_asset["contentBase64"].as_str().unwrap())
        .unwrap();
    assert_eq!(decoded, asset_v1);
    assert_eq!(counting.get_count(), gets_before + 1);

    let read_asset_again = with_caller(
        owner(),
        svc.app_call(
            "app.readBundle".into(),
            params(&json!({ "appId": "demo-cloud-app", "path": "assets/hello world.txt" })),
        ),
    )
    .await
    .expect("read spaced asset from LRU");
    assert_eq!(
        read_asset_again["contentBase64"],
        read_asset["contentBase64"]
    );
    assert_eq!(
        counting.get_count(),
        gets_before + 1,
        "repeat app.readBundle must hit per-process LRU cache"
    );

    // Replace with v2 bundle: new prefix written, old prefix deleted.
    let manifest_v2 = app_manifest("demo-cloud-app", "2.0.0");
    let index_v2 = b"<h1>v2 updated</h1>";
    let zip_v2 = build_stored_zip(&[("intent-app.json", &manifest_v2), ("index.html", index_v2)]);
    let upload_v2 = upload_app_package(&svc, &zip_v2).await;
    let installed_v2 = with_caller(
        owner(),
        svc.app_call(
            "app.install".into(),
            params(&json!({ "uploadId": upload_v2, "replace": true })),
        ),
    )
    .await
    .expect("replace with v2");
    let hash_v2 = installed_v2["app"]["bundleHash"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(hash_v1, hash_v2);

    let old_page = tenant_store
        .list(&prefix_v1, ListOptions::default())
        .await
        .unwrap();
    assert!(
        old_page.objects.is_empty(),
        "replace must delete old bundle prefix from S3"
    );

    let read_v2 = with_caller(
        owner(),
        svc.app_call(
            "app.readBundle".into(),
            params(&json!({ "appId": "demo-cloud-app", "path": "index.html" })),
        ),
    )
    .await
    .expect("read v2 index.html");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(read_v2["contentBase64"].as_str().unwrap())
            .unwrap(),
        index_v2
    );

    let obj_store = TenantObjectStore::new(svc.store()).unwrap();
    let expected_v2_bytes = (manifest_v2.len() + index_v2.len()) as u64;
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        expected_v2_bytes,
        "quota usage after replace must equal v2 bundle size"
    );

    // Uninstall removes row, S3 prefix, and frees quota.
    let uninstalled = with_caller(
        owner(),
        svc.app_call(
            "app.uninstall".into(),
            params(&json!({ "appId": "demo-cloud-app" })),
        ),
    )
    .await
    .expect("uninstall app");
    assert_eq!(uninstalled["removed"], true);
    let app_prefix = tenant_store
        .prefix(ObjectKind::Apps, &["demo-cloud-app"])
        .unwrap();
    let after_uninstall = tenant_store
        .list(&app_prefix, ListOptions::default())
        .await
        .unwrap();
    assert!(
        after_uninstall.objects.is_empty(),
        "uninstall must delete app prefix from S3"
    );
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        0,
        "uninstall must release app bundle quota"
    );

    let stray = collect_files_outside_scratch(&intentd_server::tenant_dir(dir.path(), &tenant));
    assert!(
        stray.is_empty(),
        "cloud app operations wrote durable files outside scratch/: {stray:?}"
    );

    served.drain(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_script_output_snapshots_failover_and_retention_on_minio() {
    let Some(url) = pg_url() else {
        return;
    };
    let Some(minio) = intentd_test_support::minio::MinioServer::start().await else {
        return;
    };
    let pool = pg::connect(&url, 4).await.expect("connect pg");
    pg::migrate(&pool).await.expect("migrate pg");

    let s3 = Arc::new(minio_s3(&minio, format!("intent-a7-o7-scripts-{}", run_id())).await);
    let wrapped_s3 = CountingObjectStore::new(Arc::clone(&s3) as Arc<dyn ObjectStore>);
    let backend = Arc::new(ObjectStorageBackend::new(
        Arc::clone(&wrapped_s3) as Arc<dyn ObjectStore>,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));

    let tenant = format!("a7-o7-scripts-{}", run_id());
    let ws = WorkspaceId::chief();

    // Holder 1: create a script, record a runId, upload snapshot seq 1 then seq 2.
    let dir1 = tempfile::tempdir().unwrap();
    let mut served1 = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &tenant,
        dir1.path(),
        "inst-o7-holder-1",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(Arc::clone(&backend)),
    )
    .await
    .expect("serve holder 1");
    let svc1 = served1.services().clone();

    let created = with_caller(
        Caller::Daemon,
        svc1.script_create(
            ws.clone(),
            intent_core::ScriptCreateParams {
                purpose: None,
                name: "build".into(),
                command: "echo ok".into(),
                mode: ScriptMode::Command,
                cwd: None,
                env: None,
                category: None,
                auto_start: None,
                script_id: None,
            },
        ),
    )
    .await
    .expect("create script");
    let script_id = created["id"].as_str().unwrap().to_owned();
    let run_id_val = format!("run-{}", run_id());

    // Admit and settle a run on holder 1 so holder 2 hydrates its runId on failover.
    svc1.store()
        .admit_script_run(&ws, &script_id, &run_id_val)
        .await
        .expect("admit script run");
    let settled = svc1
        .store()
        .settle_script_run(
            &ws,
            &script_id,
            &run_id_val,
            &intent_core::ScriptLastRun {
                run_id: Some(run_id_val.clone()),
                outcome: intent_core::ScriptRunOutcome::Succeeded,
                exit_code: Some(0),
                started_at: Some(intent_core::now_iso()),
                stopped_at: intent_core::now_iso(),
                error: None,
                started_by: None,
                exit_reason: None,
            },
            false,
        )
        .await
        .expect("settle script run");
    assert!(settled, "script run must settle");

    // Upload snapshot 1 then snapshot 2 via ScriptOutputArchive.
    let archive1 = svc1.script_output_archive();
    let snap1 = b"line-1\nline-2\n".to_vec();
    let snap2 = b"line-1\nline-2\nline-3\nline-4\n".to_vec();
    archive1
        .put_snapshot(ws.as_str(), &script_id, &run_id_val, snap1)
        .await
        .expect("put snapshot 1");
    archive1
        .put_snapshot(ws.as_str(), &script_id, &run_id_val, snap2.clone())
        .await
        .expect("put snapshot 2");

    // Verify pointer moved to seq 2, 1.log deleted from MinIO, 2.log present, and quota matches snap2.
    let obj_store1 = TenantObjectStore::new(svc1.store()).unwrap();
    let ptr = obj_store1
        .get_script_output_snapshot(&ws, &script_id, &run_id_val)
        .await
        .unwrap()
        .expect("snapshot pointer row");
    assert_eq!(ptr.seq, 2);
    assert_eq!(ptr.bytes, i64::try_from(snap2.len()).unwrap());

    let tenant_store = TenantStore::new(
        Arc::clone(&s3) as Arc<dyn ObjectStore>,
        ObjTenantId::new(&tenant).unwrap(),
    );
    // Derive the encoded run prefix from the committed pointer's object_key.
    let run_prefix_segments: Vec<&str> = ptr
        .object_key
        .strip_prefix(&format!("tenants/{tenant}/script-output/"))
        .expect("object_key starts with tenant script-output prefix")
        .rsplit_once('/')
        .expect("object_key ends with /<seq>.log")
        .0
        .split('/')
        .collect();
    let run_prefix = tenant_store
        .prefix(ObjectKind::ScriptOutput, &run_prefix_segments)
        .unwrap();
    let objs = tenant_store
        .list(&run_prefix, ListOptions::default())
        .await
        .unwrap();
    assert_eq!(
        objs.objects.len(),
        1,
        "previous snapshot 1.log must be deleted after pointer move"
    );
    assert!(
        objs.objects[0].key.as_str().ends_with("/2.log"),
        "remaining snapshot must be 2.log, got {}",
        objs.objects[0].key
    );
    assert_eq!(
        obj_store1.get_object_usage().await.unwrap(),
        snap2.len() as u64
    );

    let stray1 = collect_files_outside_scratch(&intentd_server::tenant_dir(dir1.path(), &tenant));
    assert!(
        stray1.is_empty(),
        "holder 1 wrote durable files outside scratch/: {stray1:?}"
    );

    // Drain holder 1, fire its fence, wait for stop, and release its lease
    // (simulating failover: its local scratch dir is deleted).
    served1.drain(None).await;
    assert!(served1.fence().fire("failover"));
    served1.stopped().await;
    assert!(served1
        .lease()
        .release()
        .await
        .expect("release holder 1 lease"));
    drop(served1);

    // Holder 2 on a fresh directory with NO local log file.
    let dir2 = tempfile::tempdir().unwrap();
    let served2 = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &tenant,
        dir2.path(),
        "inst-o7-holder-2",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(Arc::clone(&backend)),
    )
    .await
    .expect("serve holder 2");
    let svc2 = served2.services().clone();

    // `script.output` (text, paginated, cursor) on holder 2 serves the latest S3 snapshot.
    let out_text = with_caller(
        Caller::Daemon,
        svc2.script_output(ws.clone(), script_id.clone(), Some(50), None, None),
    )
    .await
    .expect("script.output text after failover");
    assert_eq!(
        out_text.as_str().unwrap(),
        "[5 lines]\nline-1\nline-2\nline-3\nline-4\n"
    );

    let out_page = with_caller(
        Caller::Daemon,
        svc2.script_output(ws.clone(), script_id.clone(), Some(2), Some(true), None),
    )
    .await
    .expect("script.output paginated after failover");
    assert!(
        out_page["items"].as_array().is_some_and(|a| !a.is_empty()),
        "paginated output after failover must return snapshot lines: {out_page}"
    );

    let out_cursor = with_caller(
        Caller::Daemon,
        svc2.script_output_cursor(ws.clone(), script_id.clone(), Some(50)),
    )
    .await
    .expect("script.output cursor after failover");
    let cursor_bytes = base64::engine::general_purpose::STANDARD
        .decode(out_cursor["data"].as_str().unwrap())
        .unwrap();
    assert_eq!(cursor_bytes, snap2);

    // Retention sweep deletes expired snapshots from Postgres + S3 and frees quota.
    let (deleted, skipped, failed) = svc2
        .script_output_archive()
        .sweep_expired(Duration::from_secs(0), Box::new(|_, _, _| false))
        .await;
    assert_eq!(
        (deleted, skipped, failed),
        (0, 0, 0),
        "0 max_age disables expiry"
    );

    // Insert an old snapshot row + object via a colon-containing script_id
    // (proving special-character script IDs encode safely) and verify
    // `sweep_expired` skips live runs and deletes non-live expired runs.
    let special_script = "build:web";
    let old_run = format!("run-old-{}", run_id());
    let old_bytes = b"expired-log-bytes".to_vec();
    svc2.script_output_archive()
        .put_snapshot(ws.as_str(), special_script, &old_run, old_bytes.clone())
        .await
        .expect("put snapshot with colon script_id");
    let obj_store2 = TenantObjectStore::new(svc2.store()).unwrap();
    let old_row = obj_store2
        .get_script_output_snapshot(&ws, special_script, &old_run)
        .await
        .unwrap()
        .expect("special script_id snapshot row");
    // Backdate updated_at directly to simulate an expired snapshot.
    sqlx::query(
        "UPDATE script_output_snapshot SET updated_at = $1 \
         WHERE tenant_id = $2 AND workspace_id = $3 AND script_id = $4 AND run_id = $5",
    )
    .bind("2020-01-01T00:00:00.000000000Z")
    .bind(&tenant)
    .bind(ws.as_str())
    .bind(special_script)
    .bind(&old_run)
    .execute(&pool)
    .await
    .expect("backdate expired snapshot");

    let old_run_for_live = old_run.clone();
    let (deleted_live, skipped_live, failed_live) = svc2
        .script_output_archive()
        .sweep_expired(
            Duration::from_secs(3600),
            Box::new(move |_, _, r| r == old_run_for_live),
        )
        .await;
    assert_eq!(
        (deleted_live, skipped_live, failed_live),
        (0, 1, 0),
        "sweep_expired must skip live runs"
    );

    let (deleted, skipped, failed) = svc2
        .script_output_archive()
        .sweep_expired(Duration::from_secs(3600), Box::new(|_, _, _| false))
        .await;
    assert_eq!((deleted, skipped, failed), (1, 0, 0));
    assert!(
        obj_store2
            .get_script_output_snapshot(&ws, special_script, &old_run)
            .await
            .unwrap()
            .is_none(),
        "expired snapshot pointer row must be deleted"
    );
    let old_key_segments: Vec<&str> = old_row
        .object_key
        .strip_prefix(&format!("tenants/{tenant}/script-output/"))
        .unwrap()
        .split('/')
        .collect();
    let old_key = tenant_store
        .key(ObjectKind::ScriptOutput, &old_key_segments)
        .unwrap();
    assert!(
        tenant_store.head(&old_key).await.is_err(),
        "expired snapshot S3 object must be deleted"
    );
    // Fresh snapshot is still present.
    assert!(obj_store2
        .get_script_output_snapshot(&ws, &script_id, &run_id_val)
        .await
        .unwrap()
        .is_some());

    // script.remove deletes remaining snapshots for that script.
    with_caller(
        Caller::Daemon,
        svc2.script_remove(ws.clone(), script_id.clone()),
    )
    .await
    .expect("script.remove");
    assert!(
        obj_store2
            .get_script_output_snapshot(&ws, &script_id, &run_id_val)
            .await
            .unwrap()
            .is_none(),
        "script.remove must delete snapshot rows"
    );
    assert_eq!(
        obj_store2.get_object_usage().await.unwrap(),
        0,
        "script.remove must release snapshot quota"
    );

    // Transient S3 delete_prefix failure must keep the Postgres pointer row and
    // quota intact so a subsequent retry recovers both objects and quota.
    let ws2 = "ws-delete-check";
    svc2.script_output_archive()
        .put_snapshot(ws2, "s1", "r1", b"ws2-snapshot-bytes".to_vec())
        .await
        .expect("put ws2 snapshot");
    let ws2_id = WorkspaceId::from_string(ws2.to_owned());
    let ws2_bytes = b"ws2-snapshot-bytes".len() as u64;
    assert_eq!(obj_store2.get_object_usage().await.unwrap(), ws2_bytes);

    wrapped_s3.set_fail_delete_prefix(true);
    let del_err = svc2
        .script_output_archive()
        .delete_run(ws2, "s1", "r1")
        .await
        .expect_err("delete_run must fail when S3 delete_prefix fails");
    assert!(
        matches!(del_err, Error::StorageUnavailable(_)),
        "expected StorageUnavailable, got {del_err:?}"
    );
    assert!(
        obj_store2
            .get_script_output_snapshot(&ws2_id, "s1", "r1")
            .await
            .unwrap()
            .is_some(),
        "failed delete_run must preserve Postgres pointer row for retry"
    );
    assert_eq!(
        obj_store2.get_object_usage().await.unwrap(),
        ws2_bytes,
        "failed delete_run must preserve quota charge until S3 delete succeeds"
    );

    // Recovery: simulate a DB failure on the quota update inside the atomic
    // delete transaction (via a temporary BEFORE UPDATE trigger scoped to this
    // tenant), verify the pointer row + quota roll back together, then drop the
    // trigger and verify retry completes cleanly.
    wrapped_s3.set_fail_delete_prefix(false);
    let trig_fn = format!("fail_quota_{}", run_id());
    let trig_name = format!("trg_fail_quota_{}", run_id());
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION {trig_fn}() RETURNS trigger AS $$ \
         BEGIN \
           IF NEW.tenant_id = '{tenant}' THEN \
             RAISE EXCEPTION 'simulated quota update failure'; \
           END IF; \
           RETURN NEW; \
         END; \
         $$ LANGUAGE plpgsql"
    )))
    .execute(&pool)
    .await
    .expect("create fail_quota function");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TRIGGER {trig_name} BEFORE UPDATE ON tenant_object_usage \
         FOR EACH ROW EXECUTE FUNCTION {trig_fn}()"
    )))
    .execute(&pool)
    .await
    .expect("create fail_quota trigger");

    let quota_err = svc2
        .script_output_archive()
        .delete_run(ws2, "s1", "r1")
        .await
        .expect_err("delete_run must fail when atomic quota decrement fails");
    assert!(
        matches!(quota_err, Error::Internal(_)),
        "expected Internal DB error on quota trigger failure, got {quota_err:?}"
    );
    assert!(
        obj_store2
            .get_script_output_snapshot(&ws2_id, "s1", "r1")
            .await
            .unwrap()
            .is_some(),
        "failed quota update must roll back Postgres pointer deletion atomically"
    );
    assert_eq!(
        obj_store2.get_object_usage().await.unwrap(),
        ws2_bytes,
        "failed quota update must preserve quota charge for retry"
    );

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TRIGGER {trig_name} ON tenant_object_usage"
    )))
    .execute(&pool)
    .await
    .expect("drop fail_quota trigger");
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP FUNCTION {trig_fn}()")))
        .execute(&pool)
        .await
        .expect("drop fail_quota function");

    // Retry succeeds cleanly and releases both the pointer row and quota.
    svc2.script_output_archive()
        .delete_workspace(ws2)
        .await
        .expect("delete_workspace recovery");
    assert!(
        obj_store2
            .get_script_output_snapshot(&ws2_id, "s1", "r1")
            .await
            .unwrap()
            .is_none(),
        "delete_workspace recovery must remove Postgres pointer row"
    );
    assert_eq!(
        obj_store2.get_object_usage().await.unwrap(),
        0,
        "delete_workspace recovery must release snapshot quota"
    );

    served2.drain(None).await;
}
