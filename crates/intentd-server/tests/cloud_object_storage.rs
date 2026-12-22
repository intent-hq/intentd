//! Integration tests for A7-O6: tenant object storage implementations for
//! attachments, note assets, workspace status images, published files, and
//! workspace import/export on cloud tenants (Postgres + `MinIO`).
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (skipped without
//! the URL unless `INTENT_STORE_REQUIRE_PG=1`). S3 tests run against real
//! `MinIO` and fail if `minio` is absent when `INTENTD_REQUIRE_MINIO=1`.

#![cfg(all(unix, feature = "postgres"))]

mod lease_timing;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine as _;
use intent_core::{
    with_caller, Caller, Error, HomeId, HomeState, TenantKind, WorkspaceApi as _, WorkspaceHome,
    WorkspaceId,
};
use intent_object_store::{
    ByteRange, GetResponse, KeyPrefix, ListOptions, ListPage, ObjectKey, ObjectMeta, ObjectStore,
    ObjectStoreError, PresignedUrl, PutBody, PutOptions, PutResult, S3ObjectStore,
    S3ObjectStoreConfig, StaticCredentials,
};
use intent_services::retention::TenantSweepTiming;
use intent_services::storage_ports::AttachmentSource;
use intent_store::postgres::{self as pg, SecretKeyring};
use intent_store::OrchestratorOnly;
use intentd_server::object_storage::{
    ObjectStorageBackend, ObjectStorageConfig, DEFAULT_QUOTA_BYTES, DEFAULT_STAGING_BUDGET_BYTES,
    KMS_KEY_ARN_ENV, S3_BUCKET_ENV, S3_REGION_ENV, TENANT_ROLE_ARN_ENV,
};
use intentd_server::serve::serve_tenant_with_kind_and_deps;
use lease_timing::lease_timing;
use sha2::Digest as _;

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn test_keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x42u8; 32]).expect("test keyring"))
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

#[test]
fn object_storage_config_parses_server_env_and_sts_role() {
    let vars: HashMap<&str, &str> = HashMap::from([
        (S3_BUCKET_ENV, "intent-prod-objects"),
        (S3_REGION_ENV, "us-east-2"),
        (
            TENANT_ROLE_ARN_ENV,
            "arn:aws:iam::123456789012:role/server-tenant",
        ),
        (
            KMS_KEY_ARN_ENV,
            "arn:aws:kms:us-east-2:123456789012:key/objects",
        ),
    ]);
    let cfg = ObjectStorageConfig::from_env(|k| vars.get(k).map(|v| (*v).to_owned()))
        .expect("parse config")
        .expect("bucket is set");
    assert_eq!(cfg.s3.bucket, "intent-prod-objects");
    assert_eq!(cfg.s3.region.as_deref(), Some("us-east-2"));
    let role = cfg.s3.tenant_role.as_ref().expect("tenant role configured");
    assert_eq!(
        role.role_arn,
        "arn:aws:iam::123456789012:role/server-tenant"
    );
    assert_eq!(role.session_name_prefix, "intentd-server");
    assert_eq!(
        cfg.kms_key_arn.as_deref(),
        Some("arn:aws:kms:us-east-2:123456789012:key/objects")
    );
    assert_eq!(cfg.quota_bytes, DEFAULT_QUOTA_BYTES);
    assert_eq!(cfg.staging_budget_bytes, DEFAULT_STAGING_BUDGET_BYTES);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unconfigured_cloud_tenant_fails_closed_with_cloud_managed() {
    let Some(url) = pg_url() else {
        return;
    };
    let pool = pg::connect(&url, 4).await.expect("connect pg");
    pg::migrate(&pool).await.expect("migrate pg");
    let dir = tempfile::tempdir().unwrap();
    let tenant = format!("a7-o6-unconf-{}", run_id());
    let served = serve_tenant_with_kind_and_deps(
        pool,
        &tenant,
        dir.path(),
        "inst-unconf",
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
    let chief = WorkspaceId::chief();

    // Attachment place on Assistant refuses with cloud-managed.
    let b64 = base64::engine::general_purpose::STANDARD.encode(b"hello");
    let err = with_caller(
        Caller::Daemon,
        svc.file_place_attachment(
            chief.clone(),
            "hello.txt".into(),
            Some(b64.clone()),
            None,
            Some("text/plain".into()),
            None,
        ),
    )
    .await
    .expect_err("unconfigured cloud attachment must fail closed");
    assert!(
        matches!(err, Error::CloudManaged(_)),
        "expected CloudManaged, got {err:?}"
    );

    // Note asset save refuses with cloud-managed.
    let err = with_caller(
        Caller::Daemon,
        svc.save_asset(chief.clone(), b64, "image/png".into(), Some("a.png".into())),
    )
    .await
    .expect_err("unconfigured cloud asset save must fail closed");
    assert!(
        matches!(err, Error::CloudManaged(_)),
        "expected CloudManaged, got {err:?}"
    );

    // Assistant non-attachment file write refuses with cloud-managed.
    let err = with_caller(
        Caller::Daemon,
        svc.file_write(chief, "notes.txt".into(), "hi".into(), None),
    )
    .await
    .expect_err("cloud Assistant file.write must fail closed");
    assert!(
        matches!(err, Error::CloudManaged(_)),
        "expected CloudManaged, got {err:?}"
    );

    served.drain(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_attachments_assets_staged_upload_and_quota_work_on_minio() {
    let Some(url) = pg_url() else {
        return;
    };
    let Some(minio) = intentd_test_support::minio::MinioServer::start().await else {
        return;
    };
    let pool = pg::connect(&url, 4).await.expect("connect pg");
    pg::migrate(&pool).await.expect("migrate pg");

    let bucket = format!("intent-a7-o6-{}", run_id());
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

    // Small quota (1 KiB) and staging budget (256 bytes) so we can verify
    // `storage-quota` and `storage-busy` directly on MinIO + Postgres.
    let backend = Arc::new(ObjectStorageBackend::new(
        Arc::new(s3) as Arc<dyn ObjectStore>,
        1024,
        256,
    ));

    let dir = tempfile::tempdir().unwrap();
    let tenant = format!("a7-o6-minio-{}", run_id());
    let served = serve_tenant_with_kind_and_deps(
        pool,
        &tenant,
        dir.path(),
        "inst-minio",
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

    // Assistant workspace (no home): attachment and assets live in S3 only.
    let ws = WorkspaceId::chief();

    let payload = b"cloud attachment bytes on minio";
    let b64 = base64::engine::general_purpose::STANDARD.encode(payload);
    let placed = with_caller(
        Caller::Daemon,
        svc.file_place_attachment(
            ws.clone(),
            "report.txt".into(),
            Some(b64),
            None,
            Some("text/plain".into()),
            None,
        ),
    )
    .await
    .expect("place attachment on cloud workspace without home");
    let att_id = placed["attachmentId"].as_str().unwrap().to_owned();
    let att_path = placed["path"].as_str().unwrap().to_owned();
    assert_eq!(att_path, ".intent/attachments/report.txt");

    // Reads by id and by path work from S3 with no home.
    let info = with_caller(Caller::Daemon, svc.file_get_attachment_info(att_id.clone()))
        .await
        .expect("getAttachmentInfo");
    assert_eq!(info["exists"], true);

    let remote = with_caller(
        Caller::Daemon,
        svc.remote_attachment_data(&ws, &att_id, 1024 * 1024, None),
    )
    .await
    .expect("remote_attachment_data");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(remote["data"].as_str().unwrap())
        .unwrap();
    assert_eq!(decoded, payload);

    // Ranged read at offset 0 includes sha256 from Postgres pointer row.
    let ranged = with_caller(
        Caller::Daemon,
        svc.remote_attachment_data(&ws, &att_id, 1024 * 1024, Some((0, 5))),
    )
    .await
    .expect("ranged remote_attachment_data");
    assert_eq!(ranged["sha256"].as_str().unwrap(), sha256_hex(payload));
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(ranged["data"].as_str().unwrap())
            .unwrap(),
        b"cloud"
    );

    let read = with_caller(
        Caller::Daemon,
        svc.file_read(ws.clone(), att_path.clone(), None, None),
    )
    .await
    .expect("file.read of attachment path from S3");
    assert_eq!(read.as_str().unwrap(), "cloud attachment bytes on minio");

    let chunk = with_caller(
        Caller::Daemon,
        svc.file_read_chunk(ws.clone(), att_path.clone(), 6, 10, None, None),
    )
    .await
    .expect("file.readChunk of attachment path from S3");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(chunk["content"].as_str().unwrap())
            .unwrap(),
        b"attachment"
    );

    let exists = with_caller(
        Caller::Daemon,
        svc.file_exists(ws.clone(), att_path.clone()),
    )
    .await
    .expect("file.exists from S3");
    assert_eq!(exists["exists"], true);
    assert_eq!(exists["isFile"], true);

    let stat = with_caller(Caller::Daemon, svc.file_stat(ws.clone(), att_path.clone()))
        .await
        .expect("file.stat from S3");
    assert_eq!(stat["size"], payload.len() as u64);
    assert_eq!(stat["isFile"], true);

    // Staged upload commit streams staged file via put_file to S3.
    let staged_payload = b"staged-upload-via-put-file";
    let staged_sha = sha256_hex(staged_payload);
    let begin = with_caller(
        Caller::Daemon,
        svc.file_attachment_upload_begin(
            ws.clone(),
            "staged.txt".into(),
            staged_payload.len() as u64,
            staged_sha.clone(),
            Some("text/plain".into()),
            None,
        ),
    )
    .await
    .expect("begin staged upload");
    let upload_id = begin["uploadId"].as_str().unwrap().to_owned();
    with_caller(
        Caller::Daemon,
        svc.file_attachment_upload_chunk(
            upload_id.clone(),
            0,
            base64::engine::general_purpose::STANDARD.encode(staged_payload),
        ),
    )
    .await
    .expect("chunk staged upload");
    let committed = with_caller(Caller::Daemon, svc.file_attachment_upload_commit(upload_id))
        .await
        .expect("commit staged upload");
    let staged_att_id = committed["attachmentId"].as_str().unwrap().to_owned();
    let staged_read = with_caller(
        Caller::Daemon,
        svc.remote_attachment_data(&ws, &staged_att_id, 1024 * 1024, None),
    )
    .await
    .expect("read committed staged upload from S3");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(staged_read["data"].as_str().unwrap())
            .unwrap(),
        staged_payload
    );

    // Staging budget cap (256 bytes) returns `storage-busy`.
    let big_sha = sha256_hex(&[0u8; 300]);
    let busy_err = with_caller(
        Caller::Daemon,
        svc.file_attachment_upload_begin(
            ws.clone(),
            "too-busy.bin".into(),
            300,
            big_sha,
            None,
            None,
        ),
    )
    .await
    .expect_err("exceeding staging budget must fail with storage-busy");
    assert!(
        matches!(busy_err, Error::StorageBusy(_)),
        "expected StorageBusy, got {busy_err:?}"
    );

    // Note asset save returns workspace-asset:// URL as `path` and reads back from S3.
    let png_bytes = b"\x89PNG\r\n\x1a\nfake-png-body";
    let png_b64 = base64::engine::general_purpose::STANDARD.encode(png_bytes);
    let saved = with_caller(
        Caller::Daemon,
        svc.save_asset(
            ws.clone(),
            png_b64,
            "image/png".into(),
            Some("shot.png".into()),
        ),
    )
    .await
    .expect("save_asset on cloud");
    assert_eq!(saved.path, saved.url);
    assert!(saved.path.starts_with("workspace-asset://"));

    let read_asset = with_caller(
        Caller::Daemon,
        svc.read_asset(ws.clone(), saved.asset_id.clone()),
    )
    .await
    .expect("read_asset from S3");
    let read_bytes = base64::engine::general_purpose::STANDARD
        .decode(&read_asset.data)
        .unwrap();
    assert_eq!(read_bytes, png_bytes);
    assert_eq!(read_asset.original_name.as_deref(), Some("shot.png"));

    let asset_chunk = with_caller(
        Caller::Daemon,
        svc.read_asset_chunk(ws.clone(), saved.asset_id.clone(), 1, 3),
    )
    .await
    .expect("read_asset_chunk from S3");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(asset_chunk["content"].as_str().unwrap())
            .unwrap(),
        b"PNG"
    );

    // Quota cap (1024 bytes) returns `storage-quota`.
    let over_quota = vec![b'q'; 1024];
    let over_b64 = base64::engine::general_purpose::STANDARD.encode(&over_quota);
    let quota_err = with_caller(
        Caller::Daemon,
        svc.save_asset(ws.clone(), over_b64, "image/png".into(), None),
    )
    .await
    .expect_err("exceeding tenant object quota must fail with storage-quota");
    assert!(
        matches!(quota_err, Error::StorageQuota { max: 1024, .. }),
        "expected StorageQuota, got {quota_err:?}"
    );

    // Nothing durable landed on server disk outside `scratch/`.
    let tenant_dir = intentd_server::tenant_dir(dir.path(), &tenant);
    let stray = collect_files_outside_scratch(&tenant_dir);
    assert!(
        stray.is_empty(),
        "cloud tenant wrote durable files outside scratch/: {stray:?}"
    );
    assert!(
        backend.is_healthy(),
        "object storage backend must report healthy"
    );

    served.drain(None).await;
}

/// An [`ObjectStore`] that always returns `ObjectStoreError::Unavailable` to
/// exercise `storage-unavailable` and `/ready` health degradation.
struct FailingObjectStore;

#[async_trait]
impl ObjectStore for FailingObjectStore {
    async fn put(
        &self,
        _key: &ObjectKey,
        _body: PutBody,
        _opts: PutOptions,
    ) -> intent_object_store::Result<PutResult> {
        Err(ObjectStoreError::Unavailable("simulated s3 outage".into()))
    }

    async fn get(
        &self,
        _key: &ObjectKey,
        _range: Option<ByteRange>,
    ) -> intent_object_store::Result<GetResponse> {
        Err(ObjectStoreError::Unavailable("simulated s3 outage".into()))
    }

    async fn head(&self, _key: &ObjectKey) -> intent_object_store::Result<ObjectMeta> {
        Err(ObjectStoreError::Unavailable("simulated s3 outage".into()))
    }

    async fn list(
        &self,
        _prefix: &KeyPrefix,
        _opts: ListOptions,
    ) -> intent_object_store::Result<ListPage> {
        Err(ObjectStoreError::Unavailable("simulated s3 outage".into()))
    }

    async fn delete(&self, _key: &ObjectKey) -> intent_object_store::Result<()> {
        Err(ObjectStoreError::Unavailable("simulated s3 outage".into()))
    }

    async fn delete_prefix(&self, _prefix: &KeyPrefix) -> intent_object_store::Result<u64> {
        Err(ObjectStoreError::Unavailable("simulated s3 outage".into()))
    }

    async fn presign_get(
        &self,
        _key: &ObjectKey,
        _expires_in: std::time::Duration,
    ) -> intent_object_store::Result<PresignedUrl> {
        Err(ObjectStoreError::Unavailable("simulated s3 outage".into()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_home_detached_reads_idempotent_copy_and_storage_unavailable_on_minio() {
    let Some(url) = pg_url() else {
        return;
    };
    let Some(minio) = intentd_test_support::minio::MinioServer::start().await else {
        return;
    };
    let pool = pg::connect(&url, 4).await.expect("connect pg");
    pg::migrate(&pool).await.expect("migrate pg");

    let bucket = format!("intent-a7-o6-home-{}", run_id());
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
    let backend = Arc::new(ObjectStorageBackend::new(
        Arc::new(s3) as Arc<dyn ObjectStore>,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));

    let dir = tempfile::tempdir().unwrap();
    let tenant = format!("a7-o6-home-{}", run_id());
    let served = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &tenant,
        dir.path(),
        "inst-home",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(Arc::clone(&backend)),
    )
    .await
    .expect("serve cloud tenant");
    let svc = served.services().clone();
    let ws = WorkspaceId::chief();

    // Place an attachment via keep_home_copy twice (simulating an idempotency
    // retry after a previous home placement succeeded): second call must
    // succeed via PutCondition::IfNoneMatchAny without double-charging quota.
    let body = b"from-home-copy-bytes";
    let att_id = uuid::Uuid::new_v4().to_string();
    let first = svc
        .attachment_blobs()
        .keep_home_copy(
            &ws,
            &att_id,
            None,
            ".intent/attachments/home-doc.txt",
            &AttachmentSource::Bytes(body),
        )
        .await
        .expect("first keep_home_copy");
    assert!(first.kept);
    assert!(first.object_key.is_some());
    assert_eq!(first.sha256.as_deref(), Some(sha256_hex(body).as_str()));

    let obj_store = intent_store::postgres::TenantObjectStore::new(svc.store()).unwrap();
    let usage_after_first = obj_store.get_object_usage().await.unwrap();
    assert_eq!(usage_after_first, body.len() as u64);

    let second = svc
        .attachment_blobs()
        .keep_home_copy(
            &ws,
            &att_id,
            None,
            ".intent/attachments/home-doc.txt",
            &AttachmentSource::Bytes(body),
        )
        .await
        .expect("idempotent retry of keep_home_copy");
    assert!(second.kept);
    assert_eq!(second.object_key, first.object_key);
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        usage_after_first,
        "idempotent retry must not double-charge quota"
    );

    // Record the attachment row and attach a detached cloud home (`node_id: None`,
    // `cloud_machine_id: Some(...)`).
    svc.store()
        .insert_attachment(&intent_store::AttachmentRecord {
            id: att_id.clone(),
            workspace_id: ws.clone(),
            file_name: "home-doc.txt".into(),
            mime_type: Some("text/plain".into()),
            size: i64::try_from(body.len()).unwrap(),
            uploaded_at: intent_core::now_iso(),
            stored_path: ".intent/attachments/home-doc.txt".into(),
            object_key: first.object_key.clone(),
            sha256: first.sha256.clone(),
        })
        .await
        .expect("insert attachment row");

    let home = WorkspaceHome {
        home_id: HomeId::new(),
        node_id: None,
        cloud_machine_id: Some("cloud-machine-1".into()),
        name: "cloud-home".into(),
        state: HomeState::Detached,
        since: intent_core::now_iso(),
        last_backup_at: None,
        backup_warning: false,
        setup: None,
    };
    svc.store()
        .set_workspace_home(&ws, &home)
        .await
        .expect("set detached cloud home");

    // With home detached, `home_route` falls back (returns None) for both
    // `file.read` of `.intent/attachments/*` and `file.getAttachmentInfo`.
    let mut read_params = serde_json::Map::new();
    read_params.insert("workspaceId".into(), serde_json::json!(ws.as_str()));
    read_params.insert(
        "path".into(),
        serde_json::json!(".intent/attachments/home-doc.txt"),
    );
    assert!(
        with_caller(Caller::Daemon, svc.home_route("file.read", &read_params))
            .await
            .is_none(),
        "detached cloud home must not route attachment path reads to home"
    );

    let mut info_params = serde_json::Map::new();
    info_params.insert("workspaceId".into(), serde_json::json!(ws.as_str()));
    info_params.insert("attachmentId".into(), serde_json::json!(att_id.as_str()));
    assert!(
        with_caller(
            Caller::Daemon,
            svc.home_route("file.getAttachmentInfo", &info_params)
        )
        .await
        .is_none(),
        "file.getAttachmentInfo always answers from S3 on cloud"
    );

    // Direct reads serve the stored S3 bytes while detached.
    let content = with_caller(
        Caller::Daemon,
        svc.file_read(
            ws.clone(),
            ".intent/attachments/home-doc.txt".into(),
            None,
            None,
        ),
    )
    .await
    .expect("detached file.read from S3");
    assert_eq!(content.as_str().unwrap(), "from-home-copy-bytes");

    let info = with_caller(Caller::Daemon, svc.file_get_attachment_info(att_id.clone()))
        .await
        .expect("detached getAttachmentInfo from S3");
    assert_eq!(info["exists"], true);

    served.drain(None).await;

    // Verify S3 outage returns `Error::StorageUnavailable` and flips backend health.
    let failing_backend = Arc::new(ObjectStorageBackend::new(
        Arc::new(FailingObjectStore) as Arc<dyn ObjectStore>,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));
    assert!(failing_backend.is_healthy());
    let dir2 = tempfile::tempdir().unwrap();
    let tenant2 = format!("a7-o6-outage-{}", run_id());
    let served2 = serve_tenant_with_kind_and_deps(
        pool,
        &tenant2,
        dir2.path(),
        "inst-outage",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(Arc::clone(&failing_backend)),
    )
    .await
    .expect("serve cloud tenant with failing object store");
    let svc2 = served2.services().clone();
    let b64 = base64::engine::general_purpose::STANDARD.encode(b"fail-me");
    let err = with_caller(
        Caller::Daemon,
        svc2.file_place_attachment(
            WorkspaceId::chief(),
            "outage.txt".into(),
            Some(b64),
            None,
            Some("text/plain".into()),
            None,
        ),
    )
    .await
    .expect_err("S3 outage must fail with StorageUnavailable");
    assert!(
        matches!(err, Error::StorageUnavailable(_)),
        "expected StorageUnavailable, got {err:?}"
    );
    assert!(
        !failing_backend.is_healthy(),
        "object storage backend must mark unhealthy after S3 outage"
    );
    served2.drain(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_asset_collision_preserves_existing_object_and_rollback_releases_quota() {
    let Some(url) = pg_url() else {
        return;
    };
    let Some(minio) = intentd_test_support::minio::MinioServer::start().await else {
        return;
    };
    let pool = pg::connect(&url, 4).await.expect("connect pg");
    pg::migrate(&pool).await.expect("migrate pg");

    let bucket = format!("intent-a7-o6-coll-{}", run_id());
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
    let backend = Arc::new(ObjectStorageBackend::new(
        Arc::new(s3) as Arc<dyn ObjectStore>,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));

    let dir = tempfile::tempdir().unwrap();
    let tenant = format!("a7-o6-coll-{}", run_id());
    let served = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &tenant,
        dir.path(),
        "inst-coll",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(Arc::clone(&backend)),
    )
    .await
    .expect("serve cloud tenant");
    let svc = served.services().clone();
    let ws = WorkspaceId::chief();
    let obj_store = intent_store::postgres::TenantObjectStore::new(svc.store()).unwrap();

    // Two saves with the exact same `base_asset_id`: the second must collide
    // cleanly via `IfNoneMatchAny`, advance to `-2`, and preserve the first
    // object's S3 bytes intact.
    let first_bytes = b"first-asset-payload";
    let second_bytes = b"second-asset-payload-different";
    let first_saved = svc
        .asset_blobs()
        .save(
            &ws,
            "collision.png",
            first_bytes.to_vec(),
            Some("collision.png".into()),
            "image/png".into(),
            intent_core::now_iso(),
        )
        .await
        .expect("save first asset");
    assert_eq!(first_saved.asset_id, "collision.png");

    let second_saved = svc
        .asset_blobs()
        .save(
            &ws,
            "collision.png",
            second_bytes.to_vec(),
            Some("collision.png".into()),
            "image/png".into(),
            intent_core::now_iso(),
        )
        .await
        .expect("save colliding asset");
    assert_eq!(second_saved.asset_id, "collision-2.png");

    let read_first = svc
        .asset_blobs()
        .read(&ws, &first_saved.asset_id)
        .await
        .expect("first asset must still exist and be readable");
    assert_eq!(read_first.bytes, first_bytes);

    let read_second = svc
        .asset_blobs()
        .read(&ws, &second_saved.asset_id)
        .await
        .expect("second asset must be readable");
    assert_eq!(read_second.bytes, second_bytes);

    let usage_after_saves = obj_store.get_object_usage().await.unwrap();
    assert_eq!(
        usage_after_saves,
        (first_bytes.len() + second_bytes.len()) as u64
    );

    // Imported asset rollback deletes both the S3 object and the `note_assets`
    // row and releases tenant object quota.
    let imported_bytes = b"imported-rollback-bytes";
    svc.asset_blobs()
        .save_imported(
            &ws,
            "rollback-me.png",
            imported_bytes.to_vec(),
            Some("rollback-me.png".into()),
            "image/png".into(),
            intent_core::now_iso(),
        )
        .await
        .expect("save_imported");
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        usage_after_saves + imported_bytes.len() as u64
    );

    // Repeating `save_imported` for the same asset_id must be idempotent and
    // preserve the existing object without double-charging quota.
    svc.asset_blobs()
        .save_imported(
            &ws,
            "rollback-me.png",
            b"different-ignored".to_vec(),
            Some("rollback-me.png".into()),
            "image/png".into(),
            intent_core::now_iso(),
        )
        .await
        .expect("idempotent save_imported");
    assert_eq!(
        svc.asset_blobs()
            .read(&ws, "rollback-me.png")
            .await
            .unwrap()
            .bytes,
        imported_bytes
    );
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        usage_after_saves + imported_bytes.len() as u64
    );

    svc.asset_blobs()
        .rollback_imported(&ws, "rollback-me.png")
        .await;
    assert!(
        svc.asset_blobs()
            .read(&ws, "rollback-me.png")
            .await
            .is_err(),
        "rolled-back asset must no longer be readable"
    );
    assert_eq!(
        obj_store.get_object_usage().await.unwrap(),
        usage_after_saves,
        "rollback_imported must release tenant object quota"
    );

    served.drain(None).await;
}
