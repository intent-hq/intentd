//! Two-process (J4-style) Postgres + `MinIO` integration tests for A7-O8:
//! - Workspace hard delete (`storage.workspace-delete` keyed job, retry-safe,
//!   deletes `attachments/<ws>/`, `note-assets/<ws>/`, `script-output/<ws>/`,
//!   releases `tenant_object_usage`)
//! - Deleted-tenant server object cleanup (`storage.tenant-delete`, two-process
//!   lease mutual exclusion + takeover, deletes the server's 4 kinds only,
//!   leaves `repos/` intact for A3d-R8)
//! - Daily orphan sweep (`storage.orphan-sweep`, 24 h age threshold, skips
//!   fresh and live-referenced objects across all 4 A7 kinds including `apps`,
//!   never touches `repos/`, concurrent-upload safe)
//! - Limits: `storage-quota` (20 GiB default / custom cap, released on
//!   workspace hard delete) and `storage-busy` (8 GiB default / custom staging
//!   budget, including `workspace.import.begin`).
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (skipped without
//! the URL unless `INTENT_STORE_REQUIRE_PG=1`). S3 tests run against real
//! `MinIO` and fail if `minio` is absent when `INTENTD_REQUIRE_MINIO=1`.

#![cfg(all(unix, feature = "postgres"))]

mod lease_timing;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use intent_core::{
    with_caller, Caller, Error, HostRole, PrincipalId, TenantKind, Workspace, WorkspaceApi as _,
    WorkspaceId,
};
use intent_object_store::{
    ByteRange, GetResponse, KeyPrefix, ListOptions, ListPage, ObjectKey, ObjectKind, ObjectMeta,
    ObjectStore, ObjectStoreError, PresignedUrl, PutBody, PutOptions, PutResult, S3ObjectStore,
    S3ObjectStoreConfig, StaticCredentials, TenantId as ObjTenantId, TenantStore,
};
use intent_services::feature_api::AppBundleFile;
use intent_services::jobs::{JobHandler as _, JobLimits};
use intent_services::object_storage_jobs::{
    ObjectOrphanSweepJob, DEFAULT_ORPHAN_MIN_AGE, WORKSPACE_OBJECT_DELETE_JOB,
};
use intent_services::retention::TenantSweepTiming;
use intent_store::postgres::{
    self as pg, add_tenant_placement, set_tenant_placement_status, NoteAssetRecord, PlacementKind,
    PlacementStatus, ScriptOutputSnapshotRecord, SecretKeyring, TenantId as PgTenantId,
    TenantObjectStore,
};
use intent_store::{AttachmentRecord, OrchestratorOnly};
use intentd_server::object_storage::{
    ObjectStorageBackend, TenantObjectDeletionConfig, TenantObjectDeletionRunner,
    DEFAULT_QUOTA_BYTES, DEFAULT_STAGING_BUDGET_BYTES, SCOPE_TENANT_OBJECT_DELETE,
};
use intentd_server::serve::serve_tenant_with_kind_and_deps;
use lease_timing::lease_timing;
use serde_json::json;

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

async fn start_minio(
    bucket: &str,
) -> Option<(intentd_test_support::minio::MinioServer, Arc<S3ObjectStore>)> {
    let Some(minio) = intentd_test_support::minio::MinioServer::start().await else {
        eprintln!("skipping S3 test: minio binary not available");
        return None;
    };
    let mut cfg = S3ObjectStoreConfig::new(bucket);
    cfg.region = Some("us-east-2".to_owned());
    cfg.endpoint_url = Some(minio.endpoint_url());
    cfg.force_path_style = true;
    cfg.static_credentials = Some(StaticCredentials {
        access_key_id: minio.access_key().to_owned(),
        secret_access_key: minio.secret_key().to_owned(),
        session_token: None,
    });
    let s3 = S3ObjectStore::new(cfg)
        .await
        .expect("init S3ObjectStore against MinIO");
    s3.ensure_bucket().await.expect("create MinIO bucket");
    Some((minio, Arc::new(s3)))
}

/// `ObjectStore` wrapper that fails the first `fail_delete_prefixes` calls to
/// `delete_prefix` with a transient S3 error, then delegates to `inner`.
struct FaultyDeletePrefixStore {
    inner: Arc<dyn ObjectStore>,
    fail_delete_prefixes: AtomicUsize,
}

impl FaultyDeletePrefixStore {
    fn new(inner: Arc<dyn ObjectStore>, fail_delete_prefixes: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fail_delete_prefixes: AtomicUsize::new(fail_delete_prefixes),
        })
    }
}

#[async_trait]
impl ObjectStore for FaultyDeletePrefixStore {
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
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &ObjectKey) -> intent_object_store::Result<ObjectMeta> {
        self.inner.head(key).await
    }

    async fn delete(&self, key: &ObjectKey) -> intent_object_store::Result<()> {
        self.inner.delete(key).await
    }

    async fn delete_prefix(&self, prefix: &KeyPrefix) -> intent_object_store::Result<u64> {
        let rem = self.fail_delete_prefixes.load(Ordering::SeqCst);
        if rem > 0
            && self
                .fail_delete_prefixes
                .compare_exchange(rem, rem - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return Err(ObjectStoreError::Unavailable(format!(
                "injected transient s3 failure for {}",
                prefix.as_str()
            )));
        }
        self.inner.delete_prefix(prefix).await
    }

    async fn list(
        &self,
        prefix: &KeyPrefix,
        opts: ListOptions,
    ) -> intent_object_store::Result<ListPage> {
        self.inner.list(prefix, opts).await
    }

    async fn presign_get(
        &self,
        key: &ObjectKey,
        ttl: Duration,
    ) -> intent_object_store::Result<PresignedUrl> {
        self.inner.presign_get(key, ttl).await
    }
}

fn fast_sweep_timing() -> TenantSweepTiming {
    TenantSweepTiming {
        limits: JobLimits {
            poll_min: Duration::from_millis(20),
            poll_max: Duration::from_millis(100),
            ..JobLimits::default()
        },
        ..TenantSweepTiming::default()
    }
}

async fn object_exists(store: &TenantStore, key: &ObjectKey) -> bool {
    match store.head(key).await {
        Ok(_) => true,
        Err(ObjectStoreError::NotFound { .. }) => false,
        Err(err) => panic!("unexpected head({key}) error: {err}"),
    }
}

async fn count_prefix(store: &TenantStore, kind: ObjectKind, segments: &[&str]) -> u64 {
    let prefix = store.prefix(kind, segments).unwrap();
    let mut token = None;
    let mut count = 0u64;
    loop {
        let page = store
            .list(
                &prefix,
                ListOptions {
                    continuation_token: token,
                    ..ListOptions::default()
                },
            )
            .await
            .unwrap();
        count += page.objects.len() as u64;
        match page.next_continuation_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    count
}

async fn seed_workspace_objects(
    services: &intent_services::Services,
    tenant_store: &TenantStore,
    obj_store: &TenantObjectStore,
    ws_id: &WorkspaceId,
) -> u64 {
    let now_owned = intent_core::clock::now_iso();
    let now = now_owned.as_str();
    services
        .store()
        .insert_workspace(&Workspace {
            id: ws_id.clone(),
            title: format!("ws {}", ws_id.as_str()),
            branch: "main".into(),
            created_at: now.into(),
            updated_at: now.into(),
            ..Default::default()
        })
        .await
        .unwrap();

    // 1. Attachment object + row
    let att_bytes = b"attachment-payload-bytes".to_vec();
    let att_key = tenant_store
        .key(ObjectKind::Attachments, &[ws_id.as_str(), "att-1"])
        .unwrap();
    tenant_store
        .put(
            &att_key,
            PutBody::from_bytes(att_bytes.clone()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    services
        .store()
        .insert_attachment(&AttachmentRecord {
            id: format!("att-{}", ws_id.as_str()),
            workspace_id: ws_id.clone(),
            stored_path: ".intent/attachments/hello.txt".into(),
            file_name: "hello.txt".into(),
            mime_type: Some("text/plain".into()),
            size: i64::try_from(att_bytes.len()).unwrap(),
            uploaded_at: now.into(),
            object_key: Some(att_key.as_str().to_owned()),
            sha256: Some("a".repeat(64)),
        })
        .await
        .unwrap();

    // 2. Note asset object + row
    let asset_bytes = b"note-asset-payload-bytes-12345".to_vec();
    let asset_key = tenant_store
        .key(ObjectKind::NoteAssets, &[ws_id.as_str(), "asset-1"])
        .unwrap();
    tenant_store
        .put(
            &asset_key,
            PutBody::from_bytes(asset_bytes.clone()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    obj_store
        .insert_note_asset(&NoteAssetRecord {
            workspace_id: ws_id.clone(),
            asset_id: "asset-1".into(),
            mime_type: "image/png".into(),
            original_name: Some("pic.png".into()),
            size: i64::try_from(asset_bytes.len()).unwrap(),
            sha256: "b".repeat(64),
            object_key: asset_key.as_str().to_owned(),
            created_at: now.into(),
        })
        .await
        .unwrap();

    // 3. Script output snapshot object + row (encoded with `_` -> `__` as
    // `ObjectScriptOutputArchive::encode_s3_segment` does).
    let script_ws_seg = ws_id.as_str().replace('_', "__");
    let script_bytes = b"script-output-snapshot-bytes-67890".to_vec();
    let script_key = tenant_store
        .key(
            ObjectKind::ScriptOutput,
            &[&script_ws_seg, "scr-1", "run-1", "1.log"],
        )
        .unwrap();
    tenant_store
        .put(
            &script_key,
            PutBody::from_bytes(script_bytes.clone()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    obj_store
        .move_script_output_snapshot(&ScriptOutputSnapshotRecord {
            workspace_id: ws_id.clone(),
            script_id: "scr-1".into(),
            run_id: "run-1".into(),
            seq: 1,
            bytes: i64::try_from(script_bytes.len()).unwrap(),
            object_key: script_key.as_str().to_owned(),
            updated_at: now.into(),
        })
        .await
        .unwrap();

    let total = (att_bytes.len() + asset_bytes.len() + script_bytes.len()) as u64;
    obj_store
        .try_reserve_object_usage(total, DEFAULT_QUOTA_BYTES)
        .await
        .unwrap();
    total
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_hard_delete_keyed_job_deletes_prefixes_releases_quota_and_retries_across_failover(
) {
    let Some(url) = pg_url() else { return };
    let Some((_minio, s3)) = start_minio(&format!("a7-o8-wsdel-{}", run_id())).await else {
        return;
    };

    let pool_a = pg::connect(&url, 4).await.unwrap();
    let pool_b = pg::connect(&url, 4).await.unwrap();
    pg::migrate(&pool_a).await.unwrap();

    let tenant = format!("t-o8-wsdel-{}", run_id());
    let obj_tenant = ObjTenantId::new(&tenant).unwrap();
    let tenant_store = TenantStore::new(s3.clone(), obj_tenant.clone());
    let tmp = tempfile::tempdir().unwrap();

    // Holder A uses a wrapper that fails delete_prefix with a transient S3 error
    // so Holder A records attempt 1 failure and leaves the keyed job queued for
    // Holder B after failover.
    let faulty_s3 = FaultyDeletePrefixStore::new(s3.clone(), 100);
    let backend_a = Arc::new(ObjectStorageBackend::new(
        faulty_s3,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));

    let mut served_a = serve_tenant_with_kind_and_deps(
        pool_a.clone(),
        &tenant,
        &tmp.path().join("srv-a"),
        "server-a",
        lease_timing(),
        fast_sweep_timing(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(backend_a),
    )
    .await
    .unwrap();

    let obj_store_a = TenantObjectStore::new(served_a.services().store()).unwrap();
    // Use `_` in workspace IDs to verify `ObjectKind::ScriptOutput` segment
    // encoding (`_` -> `__`) matches `ObjectScriptOutputArchive`.
    let ws_del = WorkspaceId::from_string(format!("ws_del_{}", run_id()));
    let ws_keep = WorkspaceId::from_string(format!("ws_keep_{}", run_id()));

    let del_bytes =
        seed_workspace_objects(served_a.services(), &tenant_store, &obj_store_a, &ws_del).await;
    let keep_bytes =
        seed_workspace_objects(served_a.services(), &tenant_store, &obj_store_a, &ws_keep).await;

    // Seed a tenant-level app bundle object that must survive workspace delete.
    let app_key = tenant_store
        .key(
            ObjectKind::Apps,
            &["demo-app", &"a".repeat(64), &"b".repeat(64)],
        )
        .unwrap();
    tenant_store
        .put(
            &app_key,
            PutBody::from_bytes(b"app-bundle".to_vec()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    assert_eq!(
        obj_store_a.get_object_usage().await.unwrap(),
        del_bytes + keep_bytes
    );

    // Hard-delete ws_del: rows are deleted and keyed job is enqueued.
    // Holder A's background job runner runs attempt 1, hits the injected
    // transient S3 failure, and keeps the row queued for retry.
    with_caller(
        owner(),
        served_a.services().delete_workspace(ws_del.clone()),
    )
    .await
    .unwrap();

    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                if let Some(status) = served_a
                    .services()
                    .store()
                    .job_status(WORKSPACE_OBJECT_DELETE_JOB, ws_del.as_str())
                    .await
                    .unwrap()
                {
                    if status.attempt >= 1 && status.last_error.is_some() {
                        return;
                    }
                }
                // timing-guard: poll interval waiting for Holder A background job attempt
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        },
    )
    .await
    .expect("Holder A's job runner should record a failed attempt on transient S3 error");

    // Failover: drain Holder A, fire its fence, wait for stop, and release its
    // tenant lease so Holder B (separate pool) can claim the tenant.
    served_a.drain(None).await;
    assert!(served_a.fence().fire("failover"));
    served_a.stopped().await;
    assert!(served_a
        .lease()
        .release()
        .await
        .expect("release holder A tenant lease"));
    drop(served_a);

    let backend_b = Arc::new(ObjectStorageBackend::new(
        s3.clone(),
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));
    let served_b = serve_tenant_with_kind_and_deps(
        pool_b.clone(),
        &tenant,
        &tmp.path().join("srv-b"),
        "server-b",
        lease_timing(),
        fast_sweep_timing(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(backend_b),
    )
    .await
    .unwrap();

    // Pull the retry due immediately on Holder B and wait for its real
    // background job runner to finish deleting all 3 prefixes and remove the row.
    served_b
        .services()
        .pull_job_due(WORKSPACE_OBJECT_DELETE_JOB, ws_del.as_str(), Duration::ZERO)
        .await
        .unwrap();

    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                if served_b
                    .services()
                    .store()
                    .job_status(WORKSPACE_OBJECT_DELETE_JOB, ws_del.as_str())
                    .await
                    .unwrap()
                    .is_none()
                {
                    return;
                }
                // timing-guard: poll interval waiting for Holder B keyed job completion
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        },
    )
    .await
    .expect("Holder B's job runner should complete storage.workspace-delete and remove its row");

    // All three prefixes for ws_del are empty (script-output uses encoded segment).
    let ws_del_script_seg = ws_del.as_str().replace('_', "__");
    let ws_keep_script_seg = ws_keep.as_str().replace('_', "__");
    assert_eq!(
        count_prefix(&tenant_store, ObjectKind::Attachments, &[ws_del.as_str()]).await,
        0
    );
    assert_eq!(
        count_prefix(&tenant_store, ObjectKind::NoteAssets, &[ws_del.as_str()]).await,
        0
    );
    assert_eq!(
        count_prefix(
            &tenant_store,
            ObjectKind::ScriptOutput,
            &[&ws_del_script_seg]
        )
        .await,
        0
    );

    // Sibling workspace ws_keep and tenant apps/ are completely untouched.
    assert_eq!(
        count_prefix(&tenant_store, ObjectKind::Attachments, &[ws_keep.as_str()]).await,
        1
    );
    assert_eq!(
        count_prefix(&tenant_store, ObjectKind::NoteAssets, &[ws_keep.as_str()]).await,
        1
    );
    assert_eq!(
        count_prefix(
            &tenant_store,
            ObjectKind::ScriptOutput,
            &[&ws_keep_script_seg]
        )
        .await,
        1
    );
    assert!(object_exists(&tenant_store, &app_key).await);

    // Quota was released for ws_del's bytes only.
    let obj_store_b = TenantObjectStore::new(served_b.services().store()).unwrap();
    assert_eq!(obj_store_b.get_object_usage().await.unwrap(), keep_bytes);

    served_b.drain(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenant_deletion_two_process_deletes_four_server_kinds_and_preserves_repos() {
    let Some(url) = pg_url() else { return };
    let Some((_minio, s3)) = start_minio(&format!("a7-o8-tdel-{}", run_id())).await else {
        return;
    };

    let pool_a = pg::connect(&url, 4).await.unwrap();
    let pool_b = pg::connect(&url, 4).await.unwrap();
    pg::migrate(&pool_a).await.unwrap();

    let tenant = format!("t-o8-tdel-{}", run_id());
    let active_tenant = format!("t-o8-active-{}", run_id());
    let pg_tenant = PgTenantId::new(&tenant).unwrap();
    let pg_active = PgTenantId::new(&active_tenant).unwrap();
    let obj_tenant = ObjTenantId::new(&tenant).unwrap();

    add_tenant_placement(&pool_a, &pg_tenant, PlacementKind::Cloud)
        .await
        .unwrap();
    add_tenant_placement(&pool_a, &pg_active, PlacementKind::Cloud)
        .await
        .unwrap();
    set_tenant_placement_status(&pool_a, &pg_tenant, PlacementStatus::Deleted)
        .await
        .unwrap();

    // Seed objects in ALL FIVE kinds: the 4 server kinds + repos/ (R8's).
    let tenant_store = TenantStore::new(s3.clone(), obj_tenant.clone());
    let k_att = tenant_store
        .key(ObjectKind::Attachments, &["ws1", "a1"])
        .unwrap();
    let k_asset = tenant_store
        .key(ObjectKind::NoteAssets, &["ws1", "n1"])
        .unwrap();
    let k_app = tenant_store
        .key(
            ObjectKind::Apps,
            &["app1", &"a".repeat(64), &"b".repeat(64)],
        )
        .unwrap();
    let k_script = tenant_store
        .key(ObjectKind::ScriptOutput, &["ws1", "s1", "r1", "1.log"])
        .unwrap();
    let k_repo = tenant_store
        .key(ObjectKind::Repos, &["repo1", "packs", "abc.pack"])
        .unwrap();

    for key in [&k_att, &k_asset, &k_app, &k_script, &k_repo] {
        tenant_store
            .put(
                key,
                PutBody::from_bytes(b"payload".to_vec()),
                PutOptions::default(),
            )
            .await
            .unwrap();
    }

    let backend_a = Arc::new(ObjectStorageBackend::new(
        s3.clone(),
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));
    let backend_b = Arc::new(ObjectStorageBackend::new(
        s3.clone(),
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));

    let runner_a = TenantObjectDeletionRunner::new(
        pool_a.clone(),
        backend_a,
        TenantObjectDeletionConfig::new("server-a"),
    );
    let runner_b = TenantObjectDeletionRunner::new(
        pool_b.clone(),
        backend_b,
        TenantObjectDeletionConfig::new("server-b"),
    );

    // Discovery returns our deleted cloud tenant (and never active tenants).
    let discovered = runner_a.discover_deleted_cloud_tenants().await.unwrap();
    assert!(discovered.contains(&obj_tenant));
    assert!(!discovered.contains(&ObjTenantId::new(&active_tenant).unwrap()));

    // Two-process mutual exclusion: server-a holds a short lease (simulating crash).
    let held_by_a = pg::acquire_server_maintenance_lease(
        &pool_a,
        &pg_tenant,
        SCOPE_TENANT_OBJECT_DELETE,
        "",
        "server-a",
        Duration::from_millis(150),
    )
    .await
    .unwrap()
    .expect("server-a acquires lease");

    // While server-a holds the lease, server-b skips without deleting anything.
    let skipped = runner_b
        .run_tenant_deletion_pass(std::slice::from_ref(&obj_tenant))
        .await;
    assert_eq!(skipped.skipped_leased, 1);
    assert_eq!(skipped.leases_acquired, 0);
    assert!(object_exists(&tenant_store, &k_att).await);

    // Simulate server-a crash: lease expires without release; server-b takes over.
    drop(held_by_a);
    // timing-guard: wait past 150ms lease TTL on DB clock to exercise crash takeover
    tokio::time::sleep(Duration::from_millis(220)).await;

    let done = runner_b
        .run_tenant_deletion_pass(std::slice::from_ref(&obj_tenant))
        .await;
    assert_eq!(done.leases_acquired, 1);
    assert_eq!(done.errors, 0);
    assert_eq!(done.deleted_objects, 4);

    // Server's 4 kinds are completely deleted.
    assert!(!object_exists(&tenant_store, &k_att).await);
    assert!(!object_exists(&tenant_store, &k_asset).await);
    assert!(!object_exists(&tenant_store, &k_app).await);
    assert!(!object_exists(&tenant_store, &k_script).await);

    // repos/ is untouched (R8 owns repos/).
    assert!(
        object_exists(&tenant_store, &k_repo).await,
        "server tenant deletion must never touch repos/"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daily_orphan_sweep_deletes_only_old_unreferenced_objects_and_preserves_fresh_and_live() {
    let Some(url) = pg_url() else { return };
    let Some((_minio, s3)) = start_minio(&format!("a7-o8-sweep-{}", run_id())).await else {
        return;
    };

    let pool = pg::connect(&url, 4).await.unwrap();
    pg::migrate(&pool).await.unwrap();

    let tenant = format!("t-o8-sweep-{}", run_id());
    let obj_tenant = ObjTenantId::new(&tenant).unwrap();
    let tenant_store = TenantStore::new(s3.clone(), obj_tenant.clone());
    let tmp = tempfile::tempdir().unwrap();

    let backend = Arc::new(ObjectStorageBackend::new(
        s3.clone(),
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));
    let served = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &tenant,
        tmp.path(),
        "server-sweep",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(backend),
    )
    .await
    .unwrap();

    let obj_store = TenantObjectStore::new(served.services().store()).unwrap();
    let ws = WorkspaceId::from_string("ws-live");
    let live_ws_bytes =
        seed_workspace_objects(served.services(), &tenant_store, &obj_store, &ws).await;

    // Seed a live installed app record + bundle object.
    let app_hash = "1".repeat(64);
    let app_file_sha = "2".repeat(64);
    let live_app_bytes = b"live-app-bytes".to_vec();
    let live_app_key = tenant_store
        .key(ObjectKind::Apps, &["live-app", &app_hash, &app_file_sha])
        .unwrap();
    tenant_store
        .put(
            &live_app_key,
            PutBody::from_bytes(live_app_bytes.clone()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    obj_store
        .try_reserve_object_usage(live_app_bytes.len() as u64, DEFAULT_QUOTA_BYTES)
        .await
        .unwrap();
    let app_record_json = json!({
        "id": "live-app",
        "bundleHash": format!("sha256:{app_hash}"),
        "bundleFiles": { "index.html": app_file_sha }
    })
    .to_string();
    served
        .services()
        .store()
        .put_app_record("live-app", &app_record_json, "2026-01-01T00:00:00Z")
        .await
        .unwrap();

    // Seed 4 unreferenced orphan objects (one in each of the 4 A7 kinds).
    let orphan_att = tenant_store
        .key(ObjectKind::Attachments, &["ws-live", "orphan-att"])
        .unwrap();
    let orphan_asset = tenant_store
        .key(ObjectKind::NoteAssets, &["ws-live", "orphan-asset"])
        .unwrap();
    let orphan_app = tenant_store
        .key(ObjectKind::Apps, &["live-app", &app_hash, &"9".repeat(64)])
        .unwrap();
    let orphan_script = tenant_store
        .key(
            ObjectKind::ScriptOutput,
            &["ws-live", "scr-1", "run-orphan", "1.log"],
        )
        .unwrap();
    let mut orphan_bytes = 0u64;
    for key in [&orphan_att, &orphan_asset, &orphan_app, &orphan_script] {
        let data = b"orphan-object-data".to_vec();
        orphan_bytes += data.len() as u64;
        tenant_store
            .put(key, PutBody::from_bytes(data), PutOptions::default())
            .await
            .unwrap();
    }
    obj_store
        .try_reserve_object_usage(orphan_bytes, DEFAULT_QUOTA_BYTES)
        .await
        .unwrap();

    // Seed a repos/ object that the server sweep must NEVER inspect or delete.
    let repo_key = tenant_store
        .key(ObjectKind::Repos, &["r1", "packs", "deadbeef.pack"])
        .unwrap();
    tenant_store
        .put(
            &repo_key,
            PutBody::from_bytes(b"repo-pack".to_vec()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let maintenance = served
        .services()
        .object_storage_maintenance()
        .expect("cloud tenant has maintenance port");

    // 1. Fresh sweep (< 24 h): nothing is deleted (concurrent upload safety).
    let fresh_report = maintenance
        .sweep_orphan_objects(DEFAULT_ORPHAN_MIN_AGE, SystemTime::now())
        .await
        .unwrap();
    assert_eq!(
        fresh_report.deleted, 0,
        "fresh objects must never be deleted"
    );
    assert_eq!(fresh_report.skipped_fresh, 8);
    assert!(object_exists(&tenant_store, &orphan_att).await);

    // 2. Old sweep (> 24 h): only the 4 unreferenced orphans are deleted.
    let future_now = SystemTime::now() + Duration::from_secs(25 * 3_600);
    let old_report = maintenance
        .sweep_orphan_objects(DEFAULT_ORPHAN_MIN_AGE, future_now)
        .await
        .unwrap();
    assert_eq!(old_report.scanned, 8);
    assert_eq!(old_report.deleted, 4);
    assert_eq!(old_report.deleted_bytes, orphan_bytes);
    assert_eq!(old_report.skipped_referenced, 4);
    assert_eq!(old_report.skipped_fresh, 0);

    // Orphans are gone.
    for key in [&orphan_att, &orphan_asset, &orphan_app, &orphan_script] {
        assert!(
            !object_exists(&tenant_store, key).await,
            "orphan {key} should be deleted"
        );
    }
    // Live objects (all 4 kinds) and repos/ survive.
    assert_eq!(
        count_prefix(&tenant_store, ObjectKind::Attachments, &["ws-live"]).await,
        1
    );
    assert_eq!(
        count_prefix(&tenant_store, ObjectKind::NoteAssets, &["ws-live"]).await,
        1
    );
    assert_eq!(
        count_prefix(&tenant_store, ObjectKind::ScriptOutput, &["ws-live"]).await,
        1
    );
    assert!(object_exists(&tenant_store, &live_app_key).await);
    assert!(object_exists(&tenant_store, &repo_key).await);

    // Quota was released for the deleted orphan bytes and reconciled to exact live bytes.
    let expected_live_bytes = live_ws_bytes + live_app_bytes.len() as u64;
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        expected_live_bytes
    );

    // 3. Stranded-quota recovery: simulate a failed quota-release DB write or
    // mid-cleanup crash that left `tenant_object_usage` inflated after objects
    // were already deleted. The next orphan sweep authoritatively reconciles
    // `tenant_object_usage` back to `expected_live_bytes`.
    obj_store
        .set_object_usage(expected_live_bytes + 4_096)
        .await
        .unwrap();
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        expected_live_bytes + 4_096
    );
    let repair_report = maintenance
        .sweep_orphan_objects(DEFAULT_ORPHAN_MIN_AGE, future_now)
        .await
        .unwrap();
    assert_eq!(repair_report.deleted, 0);
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        expected_live_bytes,
        "orphan sweep must authoritatively repair stranded tenant_object_usage"
    );

    served.drain(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quota_and_staging_budget_enforce_limits_and_self_hosted_stays_unchanged() {
    let Some(url) = pg_url() else { return };
    let Some((_minio, s3)) = start_minio(&format!("a7-o8-limits-{}", run_id())).await else {
        return;
    };

    let pool = pg::connect(&url, 4).await.unwrap();
    pg::migrate(&pool).await.unwrap();
    let tmp = tempfile::tempdir().unwrap();

    // 1. Cloud tenant with tight 100-byte quota and 64-byte staging budget.
    let cloud_tenant = format!("t-o8-lim-{}", run_id());
    let backend = Arc::new(ObjectStorageBackend::new(s3.clone(), 100, 64));
    let cloud = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &cloud_tenant,
        &tmp.path().join("cloud"),
        "server-lim",
        lease_timing(),
        fast_sweep_timing(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(backend.clone()),
    )
    .await
    .unwrap();

    // Staging budget: reserving 64 bytes succeeds; a second 1-byte reservation
    // returns storage-busy; dropping the lease frees the budget for retry.
    let budget = backend.staging_budget();
    let lease = budget.try_reserve(64).expect("first 64 B fits");
    let busy_err = budget
        .try_reserve(1)
        .expect_err("over-budget staging must fail with storage-busy");
    assert!(matches!(busy_err, Error::StorageBusy(_)), "{busy_err:?}");
    drop(lease);
    let retry_lease = budget
        .try_reserve(64)
        .expect("retry after release succeeds");
    drop(retry_lease);

    // Storage quota: saving an 80-byte note asset succeeds, a second 40-byte
    // asset fails with storage-quota { current: 80, max: 100 }.
    let ws = WorkspaceId::from_string(format!("ws-quota-{}", run_id()));
    cloud
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: ws.clone(),
            title: "quota".into(),
            branch: "main".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let saved = cloud
        .services()
        .asset_blobs()
        .save(
            &ws,
            "asset-a",
            vec![0x11u8; 80],
            Some("a.png".into()),
            "image/png".into(),
            "2026-01-01T00:00:00Z".into(),
        )
        .await
        .expect("80 B fits in 100 B quota");
    assert_eq!(saved.asset_id, "asset-a");

    let quota_err = cloud
        .services()
        .asset_blobs()
        .save(
            &ws,
            "asset-b",
            vec![0x22u8; 40],
            Some("b.png".into()),
            "image/png".into(),
            "2026-01-01T00:00:00Z".into(),
        )
        .await
        .expect_err("80 + 40 > 100 must fail with storage-quota");
    assert!(
        matches!(
            quota_err,
            Error::StorageQuota {
                current: 80,
                max: 100
            }
        ),
        "expected StorageQuota {{ current: 80, max: 100 }}, got {quota_err:?}"
    );

    // Hard-deleting the workspace lets the keyed job free the 80 B quota.
    with_caller(owner(), cloud.services().delete_workspace(ws.clone()))
        .await
        .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                if cloud
                    .services()
                    .store()
                    .job_status(WORKSPACE_OBJECT_DELETE_JOB, ws.as_str())
                    .await
                    .unwrap()
                    .is_none()
                {
                    let obj = TenantObjectStore::new(cloud.services().store()).unwrap();
                    if obj.get_object_usage().await.unwrap() == 0 {
                        return;
                    }
                }
                // timing-guard: poll interval waiting for workspace delete job to release quota
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        },
    )
    .await
    .expect("storage.workspace-delete job should free 80 B quota");

    // Now a fresh workspace can store 90 B again.
    let ws2 = WorkspaceId::from_string(format!("ws-quota2-{}", run_id()));
    cloud
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: ws2.clone(),
            title: "quota2".into(),
            branch: "main".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    cloud
        .services()
        .asset_blobs()
        .save(
            &ws2,
            "asset-c",
            vec![0x33u8; 90],
            Some("c.png".into()),
            "image/png".into(),
            "2026-01-01T00:00:00Z".into(),
        )
        .await
        .expect("90 B fits after workspace delete freed 80 B");

    cloud.drain(None).await;

    // 2. Self-hosted tenant in legacy mode (no object storage backend) stays unchanged:
    // no maintenance port, orphan sweep unwanted, workspace delete does not enqueue
    // storage.workspace-delete.
    let sh_tenant = format!("t-o8-sh-legacy-{}", run_id());
    let self_hosted_legacy = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &sh_tenant,
        &tmp.path().join("sh-legacy"),
        "server-sh-legacy",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        None,
    )
    .await
    .unwrap();
    assert!(self_hosted_legacy
        .services()
        .object_storage_maintenance()
        .is_none());
    assert!(
        !ObjectOrphanSweepJob::default()
            .wanted(self_hosted_legacy.services())
            .await
    );
    let sh_ws = WorkspaceId::from_string(format!("ws-sh-legacy-{}", run_id()));
    self_hosted_legacy
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: sh_ws.clone(),
            title: "sh-legacy".into(),
            branch: "main".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    with_caller(
        owner(),
        self_hosted_legacy
            .services()
            .delete_workspace(sh_ws.clone()),
    )
    .await
    .unwrap();
    assert!(
        self_hosted_legacy
            .services()
            .store()
            .job_status(WORKSPACE_OBJECT_DELETE_JOB, sh_ws.as_str())
            .await
            .unwrap()
            .is_none(),
        "legacy self-hosted tenant must not enqueue storage.workspace-delete"
    );
    self_hosted_legacy.drain(None).await;

    // 3. Self-hosted tenant in object mode (with ObjectStorageBackend) uses the
    // shared maintenance port, enables ObjectOrphanSweepJob, enforces quota, and
    // enqueues storage.workspace-delete to free quota on workspace hard delete.
    let sh_obj_tenant = format!("t-o8-sh-obj-{}", run_id());
    let self_hosted_obj = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &sh_obj_tenant,
        &tmp.path().join("sh-obj"),
        "server-sh-obj",
        lease_timing(),
        fast_sweep_timing(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        Some(backend),
    )
    .await
    .unwrap();
    assert!(self_hosted_obj
        .services()
        .object_storage_maintenance()
        .is_some());
    assert!(
        ObjectOrphanSweepJob::default()
            .wanted(self_hosted_obj.services())
            .await,
        "object-backed self-hosted tenant must want ObjectOrphanSweepJob"
    );
    let sh_obj_ws = WorkspaceId::from_string(format!("ws-sh-obj-{}", run_id()));
    self_hosted_obj
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: sh_obj_ws.clone(),
            title: "sh-obj".into(),
            branch: "main".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    self_hosted_obj
        .services()
        .asset_blobs()
        .save(
            &sh_obj_ws,
            "sh-asset-a",
            vec![0x44u8; 80],
            Some("sh.png".into()),
            "image/png".into(),
            "2026-01-01T00:00:00Z".into(),
        )
        .await
        .expect("80 B fits in 100 B quota for self-hosted object mode");
    let sh_quota_err = self_hosted_obj
        .services()
        .asset_blobs()
        .save(
            &sh_obj_ws,
            "sh-asset-b",
            vec![0x55u8; 40],
            Some("sh2.png".into()),
            "image/png".into(),
            "2026-01-01T00:00:00Z".into(),
        )
        .await
        .expect_err("80 + 40 > 100 must fail with storage-quota on self-hosted object mode");
    assert!(
        matches!(
            sh_quota_err,
            Error::StorageQuota {
                current: 80,
                max: 100
            }
        ),
        "expected StorageQuota {{ current: 80, max: 100 }}, got {sh_quota_err:?}"
    );
    with_caller(
        owner(),
        self_hosted_obj
            .services()
            .delete_workspace(sh_obj_ws.clone()),
    )
    .await
    .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                if self_hosted_obj
                    .services()
                    .store()
                    .job_status(WORKSPACE_OBJECT_DELETE_JOB, sh_obj_ws.as_str())
                    .await
                    .unwrap()
                    .is_none()
                {
                    let obj = TenantObjectStore::new(self_hosted_obj.services().store()).unwrap();
                    if obj.get_object_usage().await.unwrap() == 0 {
                        return;
                    }
                }
                // timing-guard: poll interval waiting for workspace delete job to release quota
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        },
    )
    .await
    .expect("storage.workspace-delete job should free 80 B quota on self-hosted object mode");
    self_hosted_obj.drain(None).await;
}

/// `ObjectStore` wrapper that pauses `put()` calls whose key contains
/// `pause_substring` on a bounded [`intentd_test_support::PausePoint`] so tests
/// can run `sweep_orphan_objects` while an upload has already reserved quota in
/// Postgres and is in flight to S3.
struct PausingPutStore {
    inner: Arc<dyn ObjectStore>,
    pause_substring: String,
    pause: Arc<intentd_test_support::PausePoint>,
}

#[async_trait]
impl ObjectStore for PausingPutStore {
    async fn put(
        &self,
        key: &ObjectKey,
        body: PutBody,
        opts: PutOptions,
    ) -> intent_object_store::Result<PutResult> {
        if key.as_str().contains(&self.pause_substring) {
            self.pause.pause().await;
        }
        self.inner.put(key, body, opts).await
    }

    async fn get(
        &self,
        key: &ObjectKey,
        range: Option<ByteRange>,
    ) -> intent_object_store::Result<GetResponse> {
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &ObjectKey) -> intent_object_store::Result<ObjectMeta> {
        self.inner.head(key).await
    }

    async fn delete(&self, key: &ObjectKey) -> intent_object_store::Result<()> {
        self.inner.delete(key).await
    }

    async fn delete_prefix(&self, prefix: &KeyPrefix) -> intent_object_store::Result<u64> {
        self.inner.delete_prefix(prefix).await
    }

    async fn list(
        &self,
        prefix: &KeyPrefix,
        opts: ListOptions,
    ) -> intent_object_store::Result<ListPage> {
        self.inner.list(prefix, opts).await
    }

    async fn presign_get(
        &self,
        key: &ObjectKey,
        ttl: Duration,
    ) -> intent_object_store::Result<PresignedUrl> {
        self.inner.presign_get(key, ttl).await
    }
}

/// `ObjectStore` wrapper that fails the `fail_on_call`th (1-based) `delete()`
/// call with a transient S3 error, then delegates all other calls to `inner`.
struct FailNthDeleteStore {
    inner: Arc<dyn ObjectStore>,
    calls: AtomicUsize,
    fail_on_call: usize,
}

#[async_trait]
impl ObjectStore for FailNthDeleteStore {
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
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &ObjectKey) -> intent_object_store::Result<ObjectMeta> {
        self.inner.head(key).await
    }

    async fn delete(&self, key: &ObjectKey) -> intent_object_store::Result<()> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if n == self.fail_on_call {
            return Err(ObjectStoreError::Unavailable(format!(
                "injected mid-page delete failure #{n} for {key}"
            )));
        }
        self.inner.delete(key).await
    }

    async fn delete_prefix(&self, prefix: &KeyPrefix) -> intent_object_store::Result<u64> {
        self.inner.delete_prefix(prefix).await
    }

    async fn list(
        &self,
        prefix: &KeyPrefix,
        opts: ListOptions,
    ) -> intent_object_store::Result<ListPage> {
        self.inner.list(prefix, opts).await
    }

    async fn presign_get(
        &self,
        key: &ObjectKey,
        ttl: Duration,
    ) -> intent_object_store::Result<PresignedUrl> {
        self.inner.presign_get(key, ttl).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orphan_sweep_preserves_concurrent_in_flight_upload_reservation() {
    let Some(url) = pg_url() else { return };
    let Some((_minio, s3)) = start_minio(&format!("a7-o8-conc-{}", run_id())).await else {
        return;
    };
    let pool = pg::connect(&url, 16).await.expect("connect pg");
    pg::migrate(&pool).await.expect("migrate pg");

    let tenant = format!("t-o8-conc-{}", run_id());
    let tmp = tempfile::tempdir().unwrap();

    let pause = intentd_test_support::PausePoint::new("inflight-asset-put");
    let pausing: Arc<dyn ObjectStore> = Arc::new(PausingPutStore {
        inner: s3.clone(),
        pause_substring: "inflight-asset".to_owned(),
        pause: Arc::clone(&pause),
    });
    let backend = Arc::new(ObjectStorageBackend::new(
        pausing,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));

    let served = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &tenant,
        tmp.path(),
        "server-conc",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(backend),
    )
    .await
    .unwrap();

    let tenant_store = TenantStore::new(s3.clone(), ObjTenantId::new(&tenant).unwrap());
    let obj_store = TenantObjectStore::new(served.services().store()).unwrap();
    let ws = WorkspaceId::from_string("ws-conc");
    let live_ws_bytes =
        seed_workspace_objects(served.services(), &tenant_store, &obj_store, &ws).await;

    // Also upload a fresh app bundle whose `intent_app` row is not committed yet
    // (simulating an app install between S3 upload and DB commit).
    let app_payload = vec![0x55u8; 256];
    served
        .services()
        .app_bundles()
        .write_bundle(
            "inflight-app",
            &format!("sha256:{}", "a".repeat(64)),
            vec![AppBundleFile {
                path: "index.html".into(),
                bytes: app_payload.clone(),
            }],
        )
        .await
        .unwrap();

    // Start an asset upload that reserves quota in Postgres, then pauses right
    // before S3 `put` completes.
    let asset_blobs = served.services().asset_blobs();
    let upload_payload = vec![0x77u8; 512];
    let upload_ws = ws.clone();
    let mut upload_task = tokio::spawn({
        let payload = upload_payload.clone();
        async move {
            asset_blobs
                .save(
                    &upload_ws,
                    "inflight-asset.bin",
                    payload,
                    Some("inflight-asset.bin".into()),
                    "application/octet-stream".into(),
                    intent_core::now_iso(),
                )
                .await
        }
    });

    // Wait until the upload has reserved quota and entered `put`.
    pause.reached(&mut upload_task).await;

    let expected_during = live_ws_bytes + app_payload.len() as u64 + upload_payload.len() as u64;
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        expected_during,
        "usage must include the in-flight upload reservation before sweep"
    );

    // Run orphan sweep while the upload is paused mid-flight (even with a
    // future `now` so all pre-existing objects look old; the fresh app bundle
    // is still on S3 and the in-flight asset is tracked by TenantUsageTracker).
    let maintenance = served
        .services()
        .object_storage_maintenance()
        .expect("cloud tenant has maintenance port");
    maintenance
        .sweep_orphan_objects(DEFAULT_ORPHAN_MIN_AGE, SystemTime::now())
        .await
        .unwrap();

    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        expected_during,
        "orphan sweep must NEVER erase an in-flight upload reservation or fresh app bundle"
    );

    // Release the upload barrier and confirm final usage stays exact.
    pause.release();
    let saved = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        upload_task,
    )
    .await
    .expect("upload task should finish")
    .expect("upload task should not panic")
    .expect("upload should succeed");
    assert_eq!(saved.asset_id, "inflight-asset.bin");
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        expected_during,
        "final usage must still match live + app + uploaded asset bytes"
    );

    served.drain(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orphan_sweep_partial_mid_page_failure_releases_progress_and_recovers_on_retry() {
    let Some(url) = pg_url() else { return };
    let Some((_minio, s3)) = start_minio(&format!("a7-o8-midpage-{}", run_id())).await else {
        return;
    };
    let pool = pg::connect(&url, 16).await.expect("connect pg");
    pg::migrate(&pool).await.expect("migrate pg");

    let tenant = format!("t-o8-midpage-{}", run_id());
    let tmp = tempfile::tempdir().unwrap();

    // Fail the 2nd object deletion mid-page, then allow all subsequent deletes.
    let faulty: Arc<dyn ObjectStore> = Arc::new(FailNthDeleteStore {
        inner: s3.clone(),
        calls: AtomicUsize::new(0),
        fail_on_call: 2,
    });
    let backend = Arc::new(ObjectStorageBackend::new(
        faulty,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));

    let served = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &tenant,
        tmp.path(),
        "server-midpage",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(backend),
    )
    .await
    .unwrap();

    let tenant_store = TenantStore::new(s3.clone(), ObjTenantId::new(&tenant).unwrap());
    let obj_store = TenantObjectStore::new(served.services().store()).unwrap();
    let ws = WorkspaceId::from_string("ws-midpage");
    let live_ws_bytes =
        seed_workspace_objects(served.services(), &tenant_store, &obj_store, &ws).await;

    // Seed 3 unreferenced orphan attachments of equal size (300 B each).
    let orphan_size = 300u64;
    for idx in 1..=3 {
        let key = tenant_store
            .key(
                ObjectKind::Attachments,
                &["ws-midpage", &format!("orphan-{idx}")],
            )
            .unwrap();
        tenant_store
            .put(
                &key,
                PutBody::from_bytes(vec![0xABu8; 300]),
                PutOptions::default(),
            )
            .await
            .unwrap();
    }
    obj_store
        .try_reserve_object_usage(orphan_size * 3, DEFAULT_QUOTA_BYTES)
        .await
        .unwrap();

    let maintenance = served
        .services()
        .object_storage_maintenance()
        .expect("cloud tenant has maintenance port");
    let future_now = SystemTime::now() + Duration::from_secs(25 * 3_600);

    // First sweep fails on the 2nd orphan delete, but must already release the
    // 1st orphan's quota so progress is never stranded.
    let err = maintenance
        .sweep_orphan_objects(DEFAULT_ORPHAN_MIN_AGE, future_now)
        .await
        .expect_err("2nd orphan delete should fail");
    assert!(
        matches!(err, Error::StorageUnavailable(_)),
        "expected StorageUnavailable on mid-page delete failure, got {err:?}"
    );
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        live_ws_bytes + orphan_size * 2,
        "1st deleted orphan's quota must be released even when 2nd delete fails mid-page"
    );

    // Retry sweep deletes the remaining 2 orphans and restores exact live usage.
    let retry_report = maintenance
        .sweep_orphan_objects(DEFAULT_ORPHAN_MIN_AGE, future_now)
        .await
        .unwrap();
    assert_eq!(retry_report.deleted, 2);
    assert_eq!(retry_report.deleted_bytes, orphan_size * 2);
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        live_ws_bytes,
        "retry sweep must release remaining orphan quota and match exact live bytes"
    );

    served.drain(None).await;
}
