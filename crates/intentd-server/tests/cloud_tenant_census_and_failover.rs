//! Integration tests for A7-O10: cloud tenant disk census and two-server
//! failover e2e (Postgres + `MinIO`).
//!
//! 1. `cloud_tenant_disk_census` opens a cloud tenant, exercises every served
//!    write (attachment place, staged upload, `workspace.create` attachments,
//!    `note.saveAsset`, `setStatusImage`, `ws.file.publish`, app install,
//!    home script run, provider profile create, user specialist create,
//!    workspace export and import, plus O8 workspace deletion and orphan sweep
//!    maintenance jobs) and fails if any file or symlink exists anywhere under
//!    `data_dir` outside `tenants/<escaped>/scratch/`.
//! 2. `cloud_tenant_failover_e2e` runs two servers against Postgres + `MinIO`,
//!    writes an attachment (with detached home), note image, status image,
//!    installed app bundle and script output snapshot on holder 1, kills
//!    holder 1 (dropping its local data dir and letting its lease expire), and
//!    proves holder 2 (fresh disk, cold cache) returns identical bytes for
//!    `file.getAttachmentInfo` + `ws.file.getAttachment`, `file.read` of the
//!    attachment path with the home detached, `note.readAsset` (note image and
//!    status image), `app.readBundle`, and `script.output`.
//!
//! 3. `cloud_tenant_process_kill_failover_e2e` spawns real `intentd-server` OS
//!    child processes (reusing `common::spawn_dynamic_server_child`), commits
//!    cloud-tenant objects over authenticated WebSocket RPC, starts an
//!    uncommitted mid-upload, abruptly `SIGKILL`s holder 1 and deletes its
//!    data dir, then verifies on replacement child holder 2: byte parity for
//!    all reads, no committed pointer to a missing object, clean mid-upload
//!    retry with consistent quota, and a clean disk census.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (skipped without
//! the URL unless `INTENT_STORE_REQUIRE_PG=1`). S3 tests run against real
//! `MinIO` and fail if `minio` is absent when `INTENTD_REQUIRE_MINIO=1`.

#![cfg(all(unix, feature = "postgres"))]

mod common;
mod lease_timing;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use intent_core::placement::{
    AgentPlacement, AgentPlatform, PlacementTarget, PlatformAvailability,
};
use intent_core::remote_launch::{
    EffectiveIsolation, RemoteLaunchNeeds, RemoteLaunchRequest, RemotePlacementView,
};
use intent_core::{
    with_caller, AgentId, AgentSession, BoxFuture, Caller, Error, HomeId, HomeState, HostRole,
    PrincipalId, Result, ScriptMode, TenantKind, Workspace, WorkspaceApi as _, WorkspaceCreate,
    WorkspaceCreateAttachment, WorkspaceCreateAttachmentKind, WorkspaceCreateInitialAgent,
    WorkspaceHome, WorkspaceId, WorkspaceStatus, WorkspaceUpdate,
};
use intent_object_store::{ObjectStore, S3ObjectStore, S3ObjectStoreConfig, StaticCredentials};
use intent_services::feature_api::feature_ports::{RemoteLaunchPort, RemoteRuntime};
use intent_services::object_storage_jobs::WORKSPACE_OBJECT_DELETE_JOB;
use intent_services::retention::TenantSweepTiming;
use intent_services::storage_ports::AttachmentSource;
use intent_services::{Services, SubscriptionFilter};
use intent_store::postgres::{
    self as pg, add_tenant_placement, PgPool, PlacementKind, SecretKeyring, TenantId as PgTenantId,
    LEASE_TTL,
};
use intent_store::{AttachmentRecord, OrchestratorOnly};
use intentd_server::cloud_auth::ACCOUNTS_INTERNAL_URL_ENV;
use intentd_server::listen::{
    INSECURE_ENV, INTERNAL_CA_ENV, INTERNAL_CERT_ENV, INTERNAL_KEY_ENV, INTERNAL_PORT_ENV,
    PUBLIC_DOMAIN_ENV, TLS_DIR_ENV,
};
use intentd_server::object_storage::{
    ObjectStorageBackend, DEFAULT_QUOTA_BYTES, DEFAULT_STAGING_BUDGET_BYTES, S3_ACCESS_KEY_ENV,
    S3_BUCKET_ENV, S3_ENDPOINT_ENV, S3_FORCE_PATH_STYLE_ENV, S3_REGION_ENV, S3_SECRET_KEY_ENV,
};
use intentd_server::serve::{serve_tenant_with_kind_and_deps, LeaseTiming, ServedTenant};
use lease_timing::{lease_timing, short_lease};
use serde_json::{json, Map, Value};
use sha2::Digest as _;

fn census_remote_view(placement: AgentPlacement) -> RemotePlacementView {
    RemotePlacementView {
        node_id: "node-census-1".to_string(),
        lease_id: "lease-census-1".to_string(),
        node_name: "Census Sandbox".to_string(),
        placement,
        effective_isolation: EffectiveIsolation::Isolated,
        placement_error: None,
        base_commit: "base".to_string(),
        submodules: None,
        setup: None,
        setup_script: None,
        skills: None,
        shared_checkout_of: None,
        parent_work: None,
        launched_on: None,
        launched_machine_sign_in: None,
        cloud_start: None,
        home_checkout: None,
    }
}

/// Minimal [`RemoteLaunchPort`] for cloud-tenant census and failover tests so
/// `workspace.create` (including creation-time `initialAgent.attachments`) runs
/// its real orchestrator placement and S3 attachment placement path without
/// needing a live remote node daemon.
struct CensusRemoteLaunchPort;

impl RemoteLaunchPort for CensusRemoteLaunchPort {
    fn placements<'a>(&'a self, _svc: &'a Services) -> BoxFuture<'a, Result<PlatformAvailability>> {
        Box::pin(async {
            let plat = AgentPlatform {
                os: intent_core::nodes::NodeOs::Linux,
                arch: intent_core::nodes::NodeArch::X86_64,
            };
            Ok(PlatformAvailability::new(
                [plat],
                [plat],
                intent_core::now_iso(),
            ))
        })
    }

    fn placement_help<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _render: intent_core::machine_selection::PlacementHelpRenderer,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async { None })
    }

    fn admit<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        placement: &'a AgentPlacement,
        _needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, Result<RemotePlacementView>> {
        let placement = placement.clone();
        Box::pin(async move { Ok(census_remote_view(placement)) })
    }

    fn admit_new_workspace<'a>(
        &'a self,
        _svc: &'a Services,
        placement: &'a AgentPlacement,
        _needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, Result<RemotePlacementView>> {
        let placement = placement.clone();
        Box::pin(async move { Ok(census_remote_view(placement)) })
    }

    fn choose_home<'a>(
        &'a self,
        _svc: &'a Services,
        _initial: Option<&'a RemotePlacementView>,
    ) -> BoxFuture<'a, Result<WorkspaceHome>> {
        Box::pin(async {
            Ok(WorkspaceHome {
                home_id: HomeId::new(),
                node_id: None,
                cloud_machine_id: Some("cloud-home-census".into()),
                name: "Census Cloud Home".into(),
                state: HomeState::Detached,
                since: intent_core::now_iso(),
                last_backup_at: None,
                backup_warning: false,
                setup: None,
            })
        })
    }

    fn launch<'a>(
        &'a self,
        _svc: &'a Services,
        _request: RemoteLaunchRequest,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn push_home<'a>(
        &'a self,
        _svc: &'a Services,
        _home: &'a WorkspaceHome,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn runtime<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Result<Arc<RemoteRuntime>>> {
        Box::pin(async { Err(Error::Internal("not used".into())) })
    }
}

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn test_keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x73u8; 32]).expect("test keyring"))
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

async fn minio_s3(
    minio: &intentd_test_support::minio::MinioServer,
    bucket: String,
) -> Arc<S3ObjectStore> {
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
    Arc::new(s3)
}

/// Walk the entire server `data_dir` and return every file or symlink that is
/// NOT inside `<tenant_dir>/scratch/` or the single documented process-wide
/// helper `<data_dir>/node-git-hooks/` (`server_disk_roots_lint.rs`:
/// `CloudClass::Process("process-wide git receive hooks installed once per process")`).
///
/// Walking `data_dir` (rather than only `tenant_dir`) ensures a new server
/// write class that writes into a sibling directory or at the `data_dir` root
/// cannot bypass the census.
#[track_caller]
fn collect_stray_files_outside_tenant_scratch(data_dir: &Path, tenant: &str) -> Vec<String> {
    let allowed_scratch = intentd_server::tenant_dir(data_dir, tenant).join("scratch");
    let allowed_process_hooks = data_dir.join("node-git-hooks");
    let mut out = Vec::new();
    let mut stack: Vec<PathBuf> = vec![data_dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && dir == data_dir => continue,
            Err(e) => panic!("census read_dir {}: {e}", dir.display()),
        };
        for entry in entries {
            let entry = entry.expect("census read_dir entry");
            let path = entry.path();
            let meta = std::fs::symlink_metadata(&path)
                .unwrap_or_else(|e| panic!("census symlink_metadata {}: {e}", path.display()));
            // Check symlink_metadata BEFORE the allowlist skip so a symlink
            // placed at `scratch` or `node-git-hooks` is never bypassed.
            if meta.file_type().is_dir() {
                if path == allowed_scratch || path == allowed_process_hooks {
                    continue;
                }
                stack.push(path);
            } else {
                let rel = path.strip_prefix(data_dir).unwrap_or(&path);
                out.push(rel.to_string_lossy().into_owned());
            }
        }
    }
    out.sort();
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

        out.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
        out.extend_from_slice(&20u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&name_len.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(name_bytes);
        out.extend_from_slice(data);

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

async fn serve_cloud_when_free(
    pool: &PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
    backend: Arc<ObjectStorageBackend>,
) -> ServedTenant {
    tokio::time::timeout(common::wait(), async {
        loop {
            match serve_tenant_with_kind_and_deps(
                pool.clone(),
                tenant,
                data_dir,
                instance,
                timing,
                TenantSweepTiming::default(),
                test_keyring(),
                OrchestratorOnly::for_tests(),
                TenantKind::Cloud,
                None,
                Some(Arc::clone(&backend)),
            )
            .await
            {
                Ok(served) => return served,
                Err(Error::NotOwner(_)) => {
                    // timing-guard: poll interval while the killed holder's lease expires
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(other) => panic!("serve cloud tenant {tenant}: {other:?}"),
            }
        }
    })
    .await
    .expect("cloud tenant lease frees up after holder kill")
}

/// Self-test proving the census walker cannot be bypassed: files inside
/// `<tenant_dir>/scratch/` are allowed, while any file in `<tenant_dir>`
/// outside `scratch/` or anywhere else under `data_dir` is flagged.
#[test]
fn census_walker_flags_any_file_outside_tenant_scratch() {
    let data_dir = tempfile::tempdir().unwrap();
    let tenant = "census-unit-tenant";
    let tenant_dir = intentd_server::tenant_dir(data_dir.path(), tenant);
    std::fs::create_dir_all(tenant_dir.join("scratch/staging")).unwrap();
    std::fs::write(tenant_dir.join("scratch/staging/part.tmp"), b"ephemeral").unwrap();
    std::fs::create_dir_all(data_dir.path().join("node-git-hooks")).unwrap();
    std::fs::write(
        data_dir.path().join("node-git-hooks/update"),
        b"#!/bin/sh\n",
    )
    .unwrap();

    assert!(
        collect_stray_files_outside_tenant_scratch(data_dir.path(), tenant).is_empty(),
        "files inside scratch/ and process-wide node-git-hooks/ must be allowed"
    );

    // A write inside the tenant dir outside scratch/ must be caught.
    std::fs::create_dir_all(tenant_dir.join("assets")).unwrap();
    std::fs::write(tenant_dir.join("assets/leak.png"), b"leak").unwrap();
    // A symlink outside scratch/ must also be caught.
    std::os::unix::fs::symlink("/dev/null", tenant_dir.join("stray-link")).unwrap();
    // A write at the server data_dir root outside tenants/ must also be caught.
    std::fs::write(data_dir.path().join("stray-root.json"), b"{}").unwrap();

    let stray = collect_stray_files_outside_tenant_scratch(data_dir.path(), tenant);
    assert_eq!(
        stray.len(),
        3,
        "expected all stray writes and symlinks to be flagged: {stray:?}"
    );
    assert!(stray.iter().any(|p| p.ends_with("assets/leak.png")));
    assert!(stray.iter().any(|p| p.ends_with("stray-link")));
    assert!(stray.iter().any(|p| p == "stray-root.json"));
}

/// A7 §7 runtime disk census: open a cloud tenant on Postgres + `MinIO`, run
/// every served write class (including O8 maintenance jobs), and fail if any
/// file or symlink exists anywhere under `data_dir` outside
/// `tenants/<escaped>/scratch/`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_tenant_disk_census() {
    let Some(url) = pg_url() else {
        return;
    };
    let Some(minio) = intentd_test_support::minio::MinioServer::start().await else {
        return;
    };
    let pool = pg::connect(&url, 8).await.expect("connect pg");
    pg::migrate(&pool).await.expect("migrate pg");

    let s3 = minio_s3(&minio, format!("intent-a7-o10-census-{}", run_id())).await;
    let backend = Arc::new(ObjectStorageBackend::new(
        Arc::clone(&s3) as Arc<dyn ObjectStore>,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));

    let data_dir = tempfile::tempdir().unwrap();
    let tenant = format!("a7-o10-census-{}", run_id());

    let served = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &tenant,
        data_dir.path(),
        "inst-o10-census",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(Arc::clone(&backend)),
    )
    .await
    .expect("serve cloud tenant for disk census");
    let svc = served
        .services()
        .clone()
        .with_remote_launch_port(Arc::new(CensusRemoteLaunchPort));
    let chief = WorkspaceId::chief();

    // 1. Attachment place (Assistant workspace, no home).
    let placed = with_caller(
        owner(),
        svc.file_place_attachment(
            chief.clone(),
            "census-place.txt".into(),
            Some(base64::engine::general_purpose::STANDARD.encode(b"census placed attachment")),
            None,
            Some("text/plain".into()),
            None,
        ),
    )
    .await
    .expect("1. file_place_attachment");
    assert!(placed["attachmentId"].as_str().is_some());

    // 2. Staged attachment upload (begin -> chunk -> commit).
    let staged_bytes = b"census staged upload payload";
    let begun = with_caller(
        owner(),
        svc.file_attachment_upload_begin(
            chief.clone(),
            "census-staged.txt".into(),
            staged_bytes.len() as u64,
            sha256_hex(staged_bytes),
            Some("text/plain".into()),
            None,
        ),
    )
    .await
    .expect("2a. file_attachment_upload_begin");
    let upload_id = begun["uploadId"].as_str().unwrap().to_owned();
    with_caller(
        owner(),
        svc.file_attachment_upload_chunk(
            upload_id.clone(),
            0,
            base64::engine::general_purpose::STANDARD.encode(staged_bytes),
        ),
    )
    .await
    .expect("2b. file_attachment_upload_chunk");
    with_caller(owner(), svc.file_attachment_upload_commit(upload_id))
        .await
        .expect("2c. file_attachment_upload_commit");

    // 3. workspace.create with attachments (enroll a ready node so orchestrator
    //    placement succeeds for initial_agent without launching a prompt turn,
    //    placing the creation-time attachment into S3).
    let now_node = intent_core::now_iso();
    let census_node = intent_core::nodes::NodeRecord {
        id: "node-census-1".into(),
        head_id: "head-census-1".into(),
        node_identity: "identity-census-1".into(),
        name: "Census Sandbox".into(),
        kind: intent_core::nodes::NodeKind::Static,
        os: intent_core::nodes::NodeOs::Linux,
        arch: intent_core::nodes::NodeArch::X86_64,
        state: intent_core::nodes::NodeState::Ready,
        draining: false,
        capacity: intent_core::nodes::NodeCapacity {
            max_agents: 4,
            reserved_agents: 0,
            memory_budget_bytes: 1 << 30,
            used_memory_bytes: 0,
            exclusive_reserved: false,
        },
        version: "test".into(),
        endpoint: Some("wss://node-census.example:443/node".into()),
        certificate_sha256: Some("a".repeat(64)),
        last_seen_at: None,
    };
    let census_lease = intent_core::nodes::NodeLease {
        owner: intent_core::nodes::LeaseOwner {
            head_id: census_node.head_id.clone(),
            node_id: census_node.id.clone(),
            node_identity: census_node.node_identity.clone(),
            lease_id: "lease-census-1".into(),
            incarnation: uuid::Uuid::new_v4().to_string(),
        },
        state: intent_core::nodes::LeaseState::Acquiring,
        created_at: now_node,
        last_seen_at: None,
        ack_seq: intent_core::nodes::NodeCounter(0),
        link_generation: intent_core::nodes::NodeCounter(0),
        release_requested: false,
        fence: None,
    };
    svc.store()
        .enroll_node(&census_node, &census_lease)
        .await
        .expect("enroll ready node for workspace.create attachments");

    let ws_create_att_bytes = b"workspace-create attachment bytes";
    let create_res = with_caller(
        owner(),
        svc.create_workspace(
            WorkspaceCreate {
                title: Some("Census Workspace".into()),
                initial_agent: Some(WorkspaceCreateInitialAgent {
                    name: Some("Census Agent".into()),
                    provider: Some("claude-code".into()),
                    model: Some("claude-sonnet-4-5".into()),
                    placement: Some(AgentPlacement {
                        target: Some(PlacementTarget::Remote),
                        node_id: Some("node-census-1".into()),
                        ..Default::default()
                    }),
                    attachments: Some(vec![WorkspaceCreateAttachment {
                        kind: WorkspaceCreateAttachmentKind::File,
                        file_name: "create-note.txt".into(),
                        mime_type: Some("text/plain".into()),
                        data: Some(
                            base64::engine::general_purpose::STANDARD.encode(ws_create_att_bytes),
                        ),
                        source_path: None,
                        upload_id: None,
                    }]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            None,
        ),
    )
    .await;
    let (ws_id, create_att_id) = match create_res {
        Ok(created_ws) => {
            let att_id = created_ws
                .initial_agent
                .as_ref()
                .and_then(|a| a.get("fileBlocks"))
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(|b| b.get("attachmentId"))
                .and_then(Value::as_str)
                .expect("workspace.create placed attachmentId")
                .to_owned();
            (created_ws.workspace.id, att_id)
        }
        Err(Error::RemoteMachine(ref pf))
            if pf.data.get("code").and_then(Value::as_str) == Some("launch-failed") =>
        {
            // Workspace and creation-time attachment succeeded; only remote
            // execution launch failed because no live execution node is dialed.
            let ws_id = WorkspaceId::from(
                pf.data["workspaceId"]
                    .as_str()
                    .expect("launch-failed workspaceId")
                    .to_owned(),
            );
            let att_id = pf.data["initialAgent"]["fileBlocks"][0]["attachmentId"]
                .as_str()
                .expect("launch-failed placed attachmentId")
                .to_owned();
            (ws_id, att_id)
        }
        Err(other) => panic!("3. workspace.create with attachments: {other:?}"),
    };
    let create_att_read = with_caller(
        owner(),
        svc.remote_attachment_data(&ws_id, &create_att_id, 1024 * 1024, None),
    )
    .await
    .expect("read workspace.create attachment from S3");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(create_att_read["data"].as_str().unwrap())
            .unwrap(),
        ws_create_att_bytes
    );

    // 4. note.saveAsset.
    let note_png = b"\x89PNG\r\n\x1a\ncensus-note-asset";
    let saved_note_asset = with_caller(
        owner(),
        svc.save_asset(
            ws_id.clone(),
            base64::engine::general_purpose::STANDARD.encode(note_png),
            "image/png".into(),
            Some("census-note.png".into()),
        ),
    )
    .await
    .expect("4. note.saveAsset");
    assert!(saved_note_asset.path.starts_with("workspace-asset://"));

    // 5. setStatusImage (save asset + update workspace statusImageAssetId).
    let status_png = b"\x89PNG\r\n\x1a\ncensus-status-image";
    let saved_status = with_caller(
        owner(),
        svc.save_asset(
            ws_id.clone(),
            base64::engine::general_purpose::STANDARD.encode(status_png),
            "image/png".into(),
            Some("status.png".into()),
        ),
    )
    .await
    .expect("5a. save status image asset");
    let updated_ws = with_caller(
        owner(),
        svc.update_workspace(
            ws_id.clone(),
            WorkspaceUpdate {
                status_image_asset_id: Some(Some(saved_status.asset_id.clone())),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("5b. update_workspace statusImageAssetId");
    assert_eq!(
        updated_ws.status_image_asset_id.as_deref(),
        Some(saved_status.asset_id.as_str())
    );

    // 6. ws.file.publish (from an external checkout dir outside data_dir).
    let external_checkout = tempfile::tempdir().unwrap();
    let publish_rel = "reports/census.pdf";
    let publish_abs = external_checkout.path().join(publish_rel);
    std::fs::create_dir_all(publish_abs.parent().unwrap()).unwrap();
    let pdf_bytes = b"%PDF-1.7\ncensus published report\n";
    std::fs::write(&publish_abs, pdf_bytes).unwrap();
    let pub_ws = WorkspaceId::from(format!("ws-census-pub-{}", run_id()));
    let now_pub = intent_core::now_iso();
    svc.store()
        .insert_workspace(&Workspace {
            id: pub_ws.clone(),
            title: "Publish Source".into(),
            path: Some(external_checkout.path().to_string_lossy().into_owned()),
            worktree_path: Some(external_checkout.path().to_string_lossy().into_owned()),
            branch: "main".into(),
            status: WorkspaceStatus::Active,
            created_at: now_pub.clone(),
            updated_at: now_pub.clone(),
            ..Default::default()
        })
        .await
        .expect("insert publish workspace");
    let pub_agent = AgentId::from(format!("agent-census-pub-{}", run_id()));
    svc.store()
        .insert_agent_session(&AgentSession {
            id: pub_agent.clone(),
            workspace_id: pub_ws.clone(),
            name: "Publisher".into(),
            created_at: now_pub.clone(),
            updated_at: now_pub,
            ..Default::default()
        })
        .await
        .expect("insert publisher agent session");
    let published = with_caller(
        Caller::Agent {
            agent_id: pub_agent.clone(),
        },
        svc.file_publish(pub_ws, Some(pub_agent), publish_rel.into(), None, None),
    )
    .await
    .expect("6. ws.file.publish");
    assert!(published["assetId"].as_str().is_some());

    // 7. App install (package upload + app.install + app.readBundle).
    let app_id = "census-app";
    let manifest = app_manifest(app_id, "1.0.0");
    let index_html = b"<h1>census app</h1>";
    let zip = build_stored_zip(&[("intent-app.json", &manifest), ("index.html", index_html)]);
    let app_upload_id = upload_app_package(&svc, &zip).await;
    with_caller(
        owner(),
        svc.app_call(
            "app.install".into(),
            params(&json!({ "uploadId": app_upload_id })),
        ),
    )
    .await
    .expect("7a. app.install");
    let read_bundle = with_caller(
        owner(),
        svc.app_call(
            "app.readBundle".into(),
            params(&json!({ "appId": app_id, "path": "index.html" })),
        ),
    )
    .await
    .expect("7b. app.readBundle");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(read_bundle["contentBase64"].as_str().unwrap())
            .unwrap(),
        index_html
    );

    // 8. Home script run (create + admit + settle + snapshot upload + read).
    let created_script = with_caller(
        owner(),
        svc.script_create(
            ws_id.clone(),
            intent_core::ScriptCreateParams {
                purpose: None,
                name: "census-script".into(),
                command: "echo census".into(),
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
    .expect("8a. script_create");
    let script_id = created_script["id"].as_str().unwrap().to_owned();
    let script_run_id = format!("run-{}", run_id());
    svc.store()
        .admit_script_run(&ws_id, &script_id, &script_run_id)
        .await
        .expect("8b. admit_script_run");
    assert!(svc
        .store()
        .settle_script_run(
            &ws_id,
            &script_id,
            &script_run_id,
            &intent_core::ScriptLastRun {
                run_id: Some(script_run_id.clone()),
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
        .expect("8c. settle_script_run"));
    svc.script_output_archive()
        .put_snapshot(
            ws_id.as_str(),
            &script_id,
            &script_run_id,
            b"census script line 1\ncensus script line 2\n".to_vec(),
        )
        .await
        .expect("8d. put_snapshot");
    let _ = with_caller(
        owner(),
        svc.script_output(ws_id.clone(), script_id, Some(20), None, None),
    )
    .await
    .expect("8e. script_output");

    // 9 & 10. Provider profile create + user specialist create (Postgres rows).
    let created_profile = with_caller(
        owner(),
        svc.provider_profiles_create(json!({
            "baseProviderId": "codex",
            "name": "Census Profile",
            "backup": true,
            "remoteCompatible": true,
            "env": [{ "key": "OPENAI_API_KEY", "kind": "set", "value": "sk-census" }],
        })),
    )
    .await
    .expect("9. provider_profiles_create");
    assert!(created_profile["profile"]["id"].as_str().is_some());

    let created_spec = with_caller(
        owner(),
        svc.specialist_create(
            "census-specialist".into(),
            json!({
                "name": "Census Specialist",
                "description": "Created during A7-O10 disk census",
                "prompt": "Verify zero files outside scratch/."
            }),
            Some("user".into()),
            None,
        ),
    )
    .await
    .expect("10. specialist_create");
    assert_eq!(created_spec["specialist"]["id"], "census-specialist");

    // 11. Workspace export + hard delete (O8 workspace-delete job) + import.
    let mut rx = served.bus().subscribe(SubscriptionFilter::default());
    let exported = with_caller(owner(), svc.workspace_export_start(ws_id.clone()))
        .await
        .expect("11a. workspace_export_start");
    let export_id = exported["exportId"].as_str().unwrap().to_owned();

    let (archive_size, archive_sha, manifest_val) = tokio::time::timeout(common::wait(), async {
        loop {
            let batch = rx.recv().await.expect("event bus open");
            for ev in batch {
                if ev.event_type == "workspace:transfer:ready"
                    && ev.data.get("exportId").and_then(Value::as_str) == Some(export_id.as_str())
                {
                    let size = ev.data["archiveSizeBytes"].as_u64().unwrap();
                    let sha = ev.data["archiveSha256"].as_str().unwrap().to_owned();
                    let manifest = ev.data["manifest"].clone();
                    return (size, sha, manifest);
                }
                if ev.event_type == "workspace:transfer:failed"
                    && ev.data.get("exportId").and_then(Value::as_str) == Some(export_id.as_str())
                {
                    panic!("workspace export failed: {}", ev.data);
                }
            }
        }
    })
    .await
    .expect("workspace export reaches ready");

    let mut chunks = Vec::new();
    let mut seq = 0u64;
    loop {
        let part = with_caller(owner(), svc.workspace_export_read(export_id.clone(), seq))
            .await
            .expect("11b. workspace_export_read");
        let total_chunks = part["totalChunks"].as_u64().unwrap();
        let data = part["data"].as_str().unwrap().to_owned();
        chunks.push((seq, data));
        seq += 1;
        if seq >= total_chunks {
            break;
        }
    }
    with_caller(
        owner(),
        svc.workspace_export_finalize(export_id, false, None),
    )
    .await
    .expect("11c. workspace_export_finalize");

    // Delete the exported workspace (enqueues O8's `storage.workspace-delete`
    // keyed job), wait for the real background job runner to finish deleting
    // the workspace's S3 objects and clear its job row before re-importing the
    // same workspace ID (avoiding any race with the re-import), and run O8's
    // `sweep_orphan_objects`.
    with_caller(owner(), svc.delete_workspace(ws_id.clone()))
        .await
        .expect("12a. delete_workspace (O8 workspace-delete enqueue)");
    tokio::time::timeout(common::wait(), async {
        loop {
            if svc
                .store()
                .job_status(WORKSPACE_OBJECT_DELETE_JOB, ws_id.as_str())
                .await
                .expect("poll storage.workspace-delete job status")
                .is_none()
            {
                return;
            }
            // timing-guard: poll interval waiting for background storage.workspace-delete job
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("12b. O8 storage.workspace-delete job completes");
    let maint = svc
        .object_storage_maintenance()
        .expect("cloud tenant has O8 object_storage_maintenance");
    let _ = maint
        .sweep_orphan_objects(
            Duration::from_secs(24 * 60 * 60),
            std::time::SystemTime::now(),
        )
        .await
        .expect("12c. O8 sweep_orphan_objects");

    // Defense-in-depth: verify Postgres `transfer_import_rows` rejects a
    // foreign-tenant `attachments.object_key` at the store boundary.
    let foreign_err = svc
        .store()
        .transfer_import_rows(&[(
            "attachments".into(),
            vec![json!({
                "id": "att-foreign",
                "workspace_id": ws_id.as_str(),
                "file_name": "evil.txt",
                "mime_type": "text/plain",
                "size": 4,
                "uploaded_at": intent_core::now_iso(),
                "stored_path": ".intent/attachments/evil.txt",
                "object_key": "tenants/other-tenant/attachments/ws/att-foreign",
                "sha256": "deadbeef",
            })],
        )])
        .await
        .expect_err("foreign-tenant attachments.object_key must be rejected");
    assert!(
        matches!(foreign_err, Error::InvalidParams(_)),
        "expected InvalidParams for foreign object_key, got {foreign_err:?}"
    );

    // Re-import the exported workspace into the same cloud tenant.
    let import_begun = with_caller(
        owner(),
        svc.workspace_import_begin(manifest_val, archive_size, archive_sha),
    )
    .await
    .expect("11d. workspace_import_begin");
    let import_id = import_begun["importId"].as_str().unwrap().to_owned();
    for (chunk_seq, chunk_b64) in chunks {
        with_caller(
            owner(),
            svc.workspace_import_chunk(import_id.clone(), chunk_seq, chunk_b64),
        )
        .await
        .expect("11e. workspace_import_chunk");
    }
    let imported = with_caller(owner(), svc.workspace_import_commit(import_id))
        .await
        .expect("11f. workspace_import_commit");
    assert_eq!(imported["workspace"]["id"].as_str(), Some(ws_id.as_str()));

    // Verify the imported workspace's attachment row kept its S3 object pointer
    // and its bytes are readable from MinIO.
    let imported_att = with_caller(
        owner(),
        svc.remote_attachment_data(&ws_id, &create_att_id, 1024 * 1024, None),
    )
    .await
    .expect("read re-imported attachment from S3");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(imported_att["data"].as_str().unwrap())
            .unwrap(),
        ws_create_att_bytes
    );

    // Final census assertion: zero files or symlinks anywhere under `data_dir`
    // outside `tenants/<escaped>/scratch/`.
    let stray = collect_stray_files_outside_tenant_scratch(data_dir.path(), &tenant);
    assert!(
        stray.is_empty(),
        "cloud tenant disk census failed: found files outside tenants/<escaped>/scratch/: {stray:?}"
    );

    served.drain(None).await;
}

/// A7 §7 failover e2e: two servers + Postgres + `MinIO`.
/// Write an attachment (with a detached home), a note image, a status image,
/// an installed app bundle, and a script output snapshot on holder 1. Kill
/// holder 1 (dropping its local data dir and letting its lease expire without
/// graceful release). On holder 2 (fresh disk, cold cache), verify identical
/// bytes for every required read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_tenant_failover_e2e() {
    let Some(url) = pg_url() else {
        return;
    };
    let Some(minio) = intentd_test_support::minio::MinioServer::start().await else {
        return;
    };
    let pool = pg::connect(&url, 8).await.expect("connect pg");
    pg::migrate(&pool).await.expect("migrate pg");

    let bucket = format!("intent-a7-o10-failover-{}", run_id());
    let s3_1 = minio_s3(&minio, bucket.clone()).await;
    let backend_1 = Arc::new(ObjectStorageBackend::new(
        Arc::clone(&s3_1) as Arc<dyn ObjectStore>,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));

    let tenant = format!("a7-o10-failover-{}", run_id());
    let dir1 = tempfile::tempdir().unwrap();
    let short = short_lease(Duration::from_secs(3), Duration::from_millis(500));

    // --- Holder 1 ---
    let mut holder1 = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &tenant,
        dir1.path(),
        "inst-o10-holder-1",
        short,
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(Arc::clone(&backend_1)),
    )
    .await
    .expect("serve holder 1");
    let svc1 = holder1
        .services()
        .clone()
        .with_remote_launch_port(Arc::new(CensusRemoteLaunchPort));
    let created_ws = with_caller(
        owner(),
        svc1.create_workspace(
            WorkspaceCreate {
                title: Some("Failover Workspace".into()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("holder 1 create_workspace");
    let ws = created_ws.workspace.id;

    // 1. Attachment placed on holder 1 with a detached cloud home so both
    //    `file.getAttachmentInfo` + `ws.file.getAttachment` and `file.read` of
    //    the attachment path with home detached are exercised across failover.
    let att_bytes = b"failover-attachment-exact-bytes-0123456789";
    let att_path = ".intent/attachments/failover-doc.txt";
    let att_id = uuid::Uuid::new_v4().to_string();
    let kept = svc1
        .attachment_blobs()
        .keep_home_copy(
            &ws,
            &att_id,
            None,
            att_path,
            &AttachmentSource::Bytes(att_bytes),
        )
        .await
        .expect("holder 1 keep_home_copy");
    assert!(kept.kept);
    svc1.store()
        .insert_attachment(&AttachmentRecord {
            id: att_id.clone(),
            workspace_id: ws.clone(),
            file_name: "failover-doc.txt".into(),
            mime_type: Some("text/plain".into()),
            size: i64::try_from(att_bytes.len()).unwrap(),
            uploaded_at: intent_core::now_iso(),
            stored_path: att_path.into(),
            object_key: kept.object_key.clone(),
            sha256: kept.sha256.clone(),
        })
        .await
        .expect("holder 1 insert attachment row");
    svc1.store()
        .set_workspace_home(
            &ws,
            &WorkspaceHome {
                home_id: HomeId::new(),
                node_id: None,
                cloud_machine_id: Some("cloud-home-failover".into()),
                name: "detached-home".into(),
                state: HomeState::Detached,
                since: intent_core::now_iso(),
                last_backup_at: None,
                backup_warning: false,
                setup: None,
            },
        )
        .await
        .expect("holder 1 attach detached home");

    // 2. Note image saved on holder 1.
    let note_img_bytes = b"\x89PNG\r\n\x1a\nfailover-note-image-bytes";
    let note_img = with_caller(
        owner(),
        svc1.save_asset(
            ws.clone(),
            base64::engine::general_purpose::STANDARD.encode(note_img_bytes),
            "image/png".into(),
            Some("note-img.png".into()),
        ),
    )
    .await
    .expect("holder 1 save note image");

    // 3. Status image saved and attached to workspace on holder 1.
    let status_img_bytes = b"\x89PNG\r\n\x1a\nfailover-status-image-bytes";
    let status_img = with_caller(
        owner(),
        svc1.save_asset(
            ws.clone(),
            base64::engine::general_purpose::STANDARD.encode(status_img_bytes),
            "image/png".into(),
            Some("status-img.png".into()),
        ),
    )
    .await
    .expect("holder 1 save status image");
    with_caller(
        owner(),
        svc1.update_workspace(
            ws.clone(),
            WorkspaceUpdate {
                status_image_asset_id: Some(Some(status_img.asset_id.clone())),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("holder 1 set statusImageAssetId");

    // 4. App installed on holder 1.
    let app_id = "failover-app";
    let manifest_bytes = app_manifest(app_id, "1.2.3");
    let bundle_file_bytes = b"<html><body>failover-bundle-exact-bytes</body></html>";
    let zip = build_stored_zip(&[
        ("intent-app.json", &manifest_bytes),
        ("index.html", bundle_file_bytes),
    ]);
    let app_upload = upload_app_package(&svc1, &zip).await;
    with_caller(
        owner(),
        svc1.app_call(
            "app.install".into(),
            params(&json!({ "uploadId": app_upload })),
        ),
    )
    .await
    .expect("holder 1 app.install");

    // 5. Script run and output snapshot uploaded on holder 1.
    let script_created = with_caller(
        owner(),
        svc1.script_create(
            ws.clone(),
            intent_core::ScriptCreateParams {
                purpose: None,
                name: "failover-script".into(),
                command: "echo failover".into(),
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
    .expect("holder 1 script_create");
    let script_id = script_created["id"].as_str().unwrap().to_owned();
    let script_run_id = format!("run-failover-{}", run_id());
    let script_bytes = b"failover-line-1\nfailover-line-2\nfailover-line-3\n";
    svc1.store()
        .admit_script_run(&ws, &script_id, &script_run_id)
        .await
        .expect("holder 1 admit_script_run");
    assert!(svc1
        .store()
        .settle_script_run(
            &ws,
            &script_id,
            &script_run_id,
            &intent_core::ScriptLastRun {
                run_id: Some(script_run_id.clone()),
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
        .expect("holder 1 settle_script_run"));
    svc1.script_output_archive()
        .put_snapshot(
            ws.as_str(),
            &script_id,
            &script_run_id,
            script_bytes.to_vec(),
        )
        .await
        .expect("holder 1 put_snapshot");

    // Verify holder 1 left nothing outside scratch/ before kill.
    let stray1 = collect_stray_files_outside_tenant_scratch(dir1.path(), &tenant);
    assert!(
        stray1.is_empty(),
        "holder 1 wrote outside scratch/: {stray1:?}"
    );

    // --- Kill holder 1 (ungraceful: fire fence, stop, drop holder and its disk) ---
    holder1.fence().fire("simulated pod kill");
    tokio::time::timeout(common::wait(), holder1.stopped())
        .await
        .expect("holder 1 stops after fence");
    drop(svc1);
    drop(holder1);
    drop(dir1);

    // --- Holder 2 (fresh disk, fresh S3 client / cold LRU cache) ---
    let s3_2 = minio_s3(&minio, bucket).await;
    let backend_2 = Arc::new(ObjectStorageBackend::new(
        Arc::clone(&s3_2) as Arc<dyn ObjectStore>,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));
    let dir2 = tempfile::tempdir().unwrap();
    let holder2 = serve_cloud_when_free(
        &pool,
        &tenant,
        dir2.path(),
        "inst-o10-holder-2",
        lease_timing(),
        Arc::clone(&backend_2),
    )
    .await;
    let svc2 = holder2.services().clone();

    // Read 1: file.getAttachmentInfo + ws.file.getAttachment (remote_attachment_data).
    let info2 = with_caller(owner(), svc2.file_get_attachment_info(att_id.clone()))
        .await
        .expect("holder 2 file.getAttachmentInfo");
    assert_eq!(info2["exists"], true);
    let att_remote2 = with_caller(
        owner(),
        svc2.remote_attachment_data(&ws, &att_id, 1024 * 1024, None),
    )
    .await
    .expect("holder 2 ws.file.getAttachment");
    let att_decoded2 = base64::engine::general_purpose::STANDARD
        .decode(att_remote2["data"].as_str().unwrap())
        .unwrap();
    assert_eq!(att_decoded2, att_bytes);

    // Read 2: file.read of the attachment path with the home detached.
    let mut read_params = Map::new();
    read_params.insert("workspaceId".into(), json!(ws.as_str()));
    read_params.insert("path".into(), json!(att_path));
    assert!(
        with_caller(owner(), svc2.home_route("file.read", &read_params))
            .await
            .is_none(),
        "detached home must fall back to S3 on holder 2"
    );
    let file_read2 = with_caller(
        owner(),
        svc2.file_read(ws.clone(), att_path.into(), None, None),
    )
    .await
    .expect("holder 2 file.read of detached attachment path");
    assert_eq!(file_read2.as_str().unwrap().as_bytes(), att_bytes);

    // Read 3a: note.readAsset for note image.
    let note_img2 = with_caller(owner(), svc2.read_asset(ws.clone(), note_img.asset_id))
        .await
        .expect("holder 2 note.readAsset (note image)");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(&note_img2.data)
            .unwrap(),
        note_img_bytes
    );

    // Read 3b: note.readAsset for status image (and statusImageAssetId persisted).
    let ws2 = svc2
        .store()
        .get_workspace(&ws)
        .await
        .expect("holder 2 get_workspace");
    assert_eq!(
        ws2.status_image_asset_id.as_deref(),
        Some(status_img.asset_id.as_str())
    );
    let status_img2 = with_caller(owner(), svc2.read_asset(ws.clone(), status_img.asset_id))
        .await
        .expect("holder 2 note.readAsset (status image)");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(&status_img2.data)
            .unwrap(),
        status_img_bytes
    );

    // Read 4: app.readBundle.
    let bundle2 = with_caller(
        owner(),
        svc2.app_call(
            "app.readBundle".into(),
            params(&json!({ "appId": app_id, "path": "index.html" })),
        ),
    )
    .await
    .expect("holder 2 app.readBundle");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(bundle2["contentBase64"].as_str().unwrap())
            .unwrap(),
        bundle_file_bytes
    );

    // Read 5: script.output (both text and cursor exact bytes).
    let out_text2 = with_caller(
        owner(),
        svc2.script_output(ws.clone(), script_id.clone(), Some(50), None, None),
    )
    .await
    .expect("holder 2 script.output text");
    assert!(
        out_text2
            .as_str()
            .unwrap()
            .contains("failover-line-1\nfailover-line-2\nfailover-line-3"),
        "unexpected script.output after failover: {out_text2}"
    );
    let out_cursor2 = with_caller(
        owner(),
        svc2.script_output_cursor(ws.clone(), script_id, Some(50)),
    )
    .await
    .expect("holder 2 script.output cursor");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(out_cursor2["data"].as_str().unwrap())
            .unwrap(),
        script_bytes
    );

    // Holder 2 also leaves zero files outside scratch/.
    let stray2 = collect_stray_files_outside_tenant_scratch(dir2.path(), &tenant);
    assert!(
        stray2.is_empty(),
        "holder 2 wrote outside scratch/: {stray2:?}"
    );

    holder2.drain(None).await;
}

/// Read `tenant_object_usage.bytes` directly from Postgres for `tenant`.
async fn pg_object_usage_bytes(pool: &PgPool, tenant: &str) -> u64 {
    let bytes: Option<i64> =
        sqlx::query_scalar("SELECT bytes FROM tenant_object_usage WHERE tenant_id = $1")
            .bind(tenant)
            .fetch_optional(pool)
            .await
            .expect("query tenant_object_usage");
    u64::try_from(bytes.unwrap_or(0)).expect("non-negative tenant_object_usage")
}

/// Real OS process-kill (`SIGKILL`) failover e2e on Postgres + `MinIO`:
///
/// Reuses the shared `common::spawn_dynamic_server_child` harness (factored out
/// of `repos_service_e2e`):
/// 1. Real `intentd-server` child process #1 (`srv-holder-1`) claims a cloud
///    tenant via dynamic placement with `INTENTD_OBJECTS_S3_*` pointed at
///    `MinIO`. Over a real WebSocket RPC connection it commits an attachment,
///    note image, status image, and installed app bundle, and starts a
///    **mid-upload** (`file.attachmentUpload.begin` + `chunk` with an
///    `idempotencyKey`, left uncommitted).
/// 2. `srv-holder-1` is abruptly killed with `SIGKILL` (`kill_tree()`) without
///    releasing its lease, and its local `INTENTD_DATA_DIR` is deleted.
/// 3. Replacement `intentd-server` child process #2 (`srv-holder-2`, fresh
///    `INTENTD_DATA_DIR`, cold S3 client & LRU cache) acquires the expired
///    tenant lease at a strictly higher epoch. Over a real WebSocket RPC
///    connection it proves:
///    - **Kill after upload:** `file.getAttachmentInfo`, `file.read` of the
///      detached-home attachment path and placed attachment, `note.readAsset`
///      (note image + status image), `app.readBundle`, and `script.output`
///      (from the stored snapshot) all return identical bytes.
///    - **Kill mid-upload:** no committed pointer exists for the killed
///      in-flight upload, committing the dead `uploadId` is refused cleanly,
///      retrying `file.attachmentUpload.begin` with the same `idempotencyKey`
///      + `chunk` + `commit` succeeds and reads back identical bytes, and
///      `tenant_object_usage` stays exact (no leaked reservation).
///    - **Disk census on replacement holder:** zero files or symlinks exist
///      under `srv-holder-2`'s `INTENTD_DATA_DIR` outside
///      `tenants/<escaped>/scratch/` (and process-wide `node-git-hooks/`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cloud_tenant_process_kill_failover_e2e() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };
    let Some(minio) = intentd_test_support::minio::MinioServer::start().await else {
        return;
    };

    let run = run_id();
    let bucket = format!("intent-a7-o10-sigkill-{run}");
    let s3 = minio_s3(&minio, bucket.clone()).await;
    let backend = Arc::new(ObjectStorageBackend::new(
        Arc::clone(&s3) as Arc<dyn ObjectStore>,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));

    let tenant = format!("a7-o10-sigkill-{run}");
    let pg_tenant = PgTenantId::new(&tenant).expect("valid tenant id");
    // 32 bytes of 0x73 base64-encoded — matches `test_keyring()`.
    let secrets_key_b64 = base64::engine::general_purpose::STANDARD.encode([0x73u8; 32]);

    // -------------------------------------------------------------------------
    // Phase 0: Seed a persisted cloud workspace with a detached cloud home, a
    // detached-home attachment copy in S3, and a settled script output snapshot
    // in S3, then release the bootstrap holder cleanly.
    // -------------------------------------------------------------------------
    let seed_dir = tempfile::tempdir().unwrap();
    let mut seed_served = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &tenant,
        seed_dir.path(),
        "srv-seed",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
        Some(Arc::clone(&backend)),
    )
    .await
    .expect("serve seed cloud tenant");
    let seed_svc = seed_served
        .services()
        .clone()
        .with_remote_launch_port(Arc::new(CensusRemoteLaunchPort));

    let created_ws = with_caller(
        owner(),
        seed_svc.create_workspace(
            WorkspaceCreate {
                title: Some("SIGKILL Failover Workspace".into()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("seed create_workspace");
    let ws = created_ws.workspace.id;

    // Seed a detached-home attachment copy in S3 + Postgres pointer.
    let detached_att_bytes = b"sigkill-detached-home-attachment-bytes-9876543210";
    let detached_att_path = ".intent/attachments/sigkill-doc.txt";
    let detached_att_id = uuid::Uuid::new_v4().to_string();
    let kept = seed_svc
        .attachment_blobs()
        .keep_home_copy(
            &ws,
            &detached_att_id,
            None,
            detached_att_path,
            &AttachmentSource::Bytes(detached_att_bytes),
        )
        .await
        .expect("seed keep_home_copy");
    assert!(kept.kept);
    seed_svc
        .store()
        .insert_attachment(&AttachmentRecord {
            id: detached_att_id.clone(),
            workspace_id: ws.clone(),
            file_name: "sigkill-doc.txt".into(),
            mime_type: Some("text/plain".into()),
            size: i64::try_from(detached_att_bytes.len()).unwrap(),
            uploaded_at: intent_core::now_iso(),
            stored_path: detached_att_path.into(),
            object_key: kept.object_key.clone(),
            sha256: kept.sha256.clone(),
        })
        .await
        .expect("seed insert_attachment");
    seed_svc
        .store()
        .set_workspace_home(
            &ws,
            &WorkspaceHome {
                home_id: HomeId::new(),
                node_id: None,
                cloud_machine_id: Some("cloud-home-sigkill".into()),
                name: "detached-sigkill-home".into(),
                state: HomeState::Detached,
                since: intent_core::now_iso(),
                last_backup_at: None,
                backup_warning: false,
                setup: None,
            },
        )
        .await
        .expect("seed detached workspace home");

    // Seed a settled script run and output snapshot in S3.
    let script_created = with_caller(
        owner(),
        seed_svc.script_create(
            ws.clone(),
            intent_core::ScriptCreateParams {
                purpose: None,
                name: "sigkill-script".into(),
                command: "echo sigkill".into(),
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
    .expect("seed script_create");
    let script_id = script_created["id"].as_str().unwrap().to_owned();
    let script_run_id = format!("run-sigkill-{run}");
    let script_bytes = b"sigkill-line-1\nsigkill-line-2\nsigkill-line-3\n";
    seed_svc
        .store()
        .admit_script_run(&ws, &script_id, &script_run_id)
        .await
        .expect("seed admit_script_run");
    assert!(seed_svc
        .store()
        .settle_script_run(
            &ws,
            &script_id,
            &script_run_id,
            &intent_core::ScriptLastRun {
                run_id: Some(script_run_id.clone()),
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
        .expect("seed settle_script_run"));
    seed_svc
        .script_output_archive()
        .put_snapshot(
            ws.as_str(),
            &script_id,
            &script_run_id,
            script_bytes.to_vec(),
        )
        .await
        .expect("seed put_snapshot");

    let (_, seed_epoch) = common::tenant_lease_row(&pool, &tenant).await;
    seed_served.drain(None).await;
    seed_served.fence().fire("hand off to real child holder 1");
    seed_served.stopped().await;
    assert!(seed_served
        .lease()
        .release()
        .await
        .expect("release seed lease"));
    drop(seed_svc);
    drop(seed_served);
    drop(seed_dir);

    add_tenant_placement(&pool, &pg_tenant, PlacementKind::Cloud)
        .await
        .expect("register cloud tenant in tenant_placement");

    // -------------------------------------------------------------------------
    // Phase 1: Real `intentd-server` OS child process #1 (`srv-holder-1`)
    // uploads live attachment, note image, status image, and app bundle over
    // WebSocket RPC, starts an uncommitted mid-upload, and is killed with
    // SIGKILL.
    // -------------------------------------------------------------------------
    let work_dir = tempfile::tempdir().unwrap();
    let mtls_dir = work_dir.path().join("internal-mtls");
    std::fs::create_dir_all(&mtls_dir).unwrap();
    let mtls_bundle = intentd_test_support::mtls::generate_mtls_bundle();
    let mtls_paths = mtls_bundle.write_to(&mtls_dir);
    let mtls_cert_str = mtls_paths.server_cert.to_string_lossy().into_owned();
    let mtls_key_str = mtls_paths.server_key.to_string_lossy().into_owned();
    let mtls_ca_str = mtls_paths.ca.to_string_lossy().into_owned();

    let public_domain = "cloud.test";
    let accounts = common::MockCloudAccounts::start(tenant.clone(), "u-o10-owner".into()).await;
    let token1 = accounts.admin_token(&tenant, "u-o10-owner", "s-sigkill-1");

    let server1_data_dir = work_dir.path().join("server1-data");
    let server1_listen_dir = work_dir.path().join("server1-listen");
    std::fs::create_dir_all(&server1_listen_dir).unwrap();
    let server1_tls = server1_listen_dir.join("tls");
    let server1_log = work_dir.path().join("srv-holder-1.log");

    let minio_endpoint = minio.endpoint_url();
    let minio_access = minio.access_key().to_owned();
    let minio_secret = minio.secret_key().to_owned();
    let server1_tls_str = server1_tls.to_string_lossy().into_owned();
    let env1 = [
        (S3_BUCKET_ENV, bucket.as_str()),
        (S3_REGION_ENV, "us-east-2"),
        (S3_ENDPOINT_ENV, minio_endpoint.as_str()),
        (S3_FORCE_PATH_STYLE_ENV, "true"),
        (S3_ACCESS_KEY_ENV, minio_access.as_str()),
        (S3_SECRET_KEY_ENV, minio_secret.as_str()),
        (INSECURE_ENV, "1"),
        (PUBLIC_DOMAIN_ENV, public_domain),
        (TLS_DIR_ENV, server1_tls_str.as_str()),
        (ACCOUNTS_INTERNAL_URL_ENV, accounts.base_url()),
        (
            intent_cloud_auth::ISSUER_ENV,
            common::MockCloudAccounts::ISSUER,
        ),
        (INTERNAL_PORT_ENV, "0"),
        (INTERNAL_CERT_ENV, mtls_cert_str.as_str()),
        (INTERNAL_KEY_ENV, mtls_key_str.as_str()),
        (INTERNAL_CA_ENV, mtls_ca_str.as_str()),
    ];
    let mut holder1 = common::spawn_dynamic_server_child(&common::DynamicServerChildConfig {
        db_url: &db_url,
        instance: "srv-holder-1",
        data_dir: &server1_data_dir,
        log_path: &server1_log,
        secrets_key_b64: &secrets_key_b64,
        extra_env: &env1,
    });

    let epoch1 = common::wait_for_child_lease_claim(
        &pool,
        &tenant,
        "srv-holder-1",
        seed_epoch,
        Duration::from_secs(30),
        &mut holder1,
        &server1_log,
    )
    .await;
    let mut ws1 = common::wait_for_child_cloud_ws(
        "srv-holder-1",
        &tenant,
        &mtls_bundle,
        &token1,
        &mut holder1,
        &server1_log,
    )
    .await;
    common::result(
        &common::ws_rpc(
            &mut ws1,
            1,
            "client.hello",
            json!({ "clientId": "sigkill-client-1" }),
        )
        .await,
    );

    // 1a. Committed attachment upload on holder 1 (`file.placeAttachment`).
    let placed_att_bytes = b"sigkill-holder1-placed-attachment-bytes";
    let placed_att = common::result(
        &common::ws_rpc(
            &mut ws1,
            2,
            "file.placeAttachment",
            json!({
                "workspaceId": WorkspaceId::chief().as_str(),
                "fileName": "holder1-placed.txt",
                "data": base64::engine::general_purpose::STANDARD.encode(placed_att_bytes),
                "mimeType": "text/plain",
            }),
        )
        .await,
    )
    .clone();
    let placed_att_id = placed_att["attachmentId"].as_str().unwrap().to_owned();
    let placed_att_path = placed_att["path"].as_str().unwrap().to_owned();

    // 1b. Committed note image + status image on holder 1.
    let note_img_bytes = b"\x89PNG\r\n\x1a\nsigkill-note-image-bytes";
    let saved_note_img = common::result(
        &common::ws_rpc(
            &mut ws1,
            3,
            "note.saveAsset",
            json!({
                "workspaceId": ws.as_str(),
                "data": base64::engine::general_purpose::STANDARD.encode(note_img_bytes),
                "mimeType": "image/png",
                "originalName": "sigkill-note.png",
            }),
        )
        .await,
    )
    .clone();
    let note_img_id = saved_note_img["assetId"].as_str().unwrap().to_owned();

    let status_img_bytes = b"\x89PNG\r\n\x1a\nsigkill-status-image-bytes";
    let saved_status_img = common::result(
        &common::ws_rpc(
            &mut ws1,
            4,
            "note.saveAsset",
            json!({
                "workspaceId": ws.as_str(),
                "data": base64::engine::general_purpose::STANDARD.encode(status_img_bytes),
                "mimeType": "image/png",
                "originalName": "sigkill-status.png",
            }),
        )
        .await,
    )
    .clone();
    let status_img_id = saved_status_img["assetId"].as_str().unwrap().to_owned();
    common::result(
        &common::ws_rpc(
            &mut ws1,
            5,
            "workspace.update",
            json!({
                "workspaceId": ws.as_str(),
                "statusImageAssetId": status_img_id,
            }),
        )
        .await,
    );

    // 1c. Committed app install on holder 1.
    let app_id = "sigkill-failover-app";
    let manifest_bytes = app_manifest(app_id, "2.0.0");
    let bundle_bytes = b"<html><body>sigkill-real-process-bundle</body></html>";
    let zip = build_stored_zip(&[
        ("intent-app.json", &manifest_bytes),
        ("index.html", bundle_bytes),
    ]);
    let app_begun = common::result(
        &common::ws_rpc(
            &mut ws1,
            6,
            "file.attachmentUpload.begin",
            json!({
                "purpose": "app-package",
                "fileName": "sigkill.intentapp",
                "sizeBytes": zip.len(),
                "sha256": sha256_hex(&zip),
            }),
        )
        .await,
    )
    .clone();
    let app_upload_id = app_begun["uploadId"].as_str().unwrap().to_owned();
    common::result(
        &common::ws_rpc(
            &mut ws1,
            7,
            "file.attachmentUpload.chunk",
            json!({
                "uploadId": app_upload_id,
                "seq": 0,
                "data": base64::engine::general_purpose::STANDARD.encode(&zip),
            }),
        )
        .await,
    );
    common::result(
        &common::ws_rpc(
            &mut ws1,
            8,
            "app.install",
            json!({ "uploadId": app_upload_id }),
        )
        .await,
    );

    // 1d. MID-UPLOAD on holder 1: begin + chunk staged in holder 1's scratch/,
    //     NEVER committed before SIGKILL.
    let mid_upload_bytes = b"sigkill-mid-upload-recovered-payload-424242";
    let mid_upload_sha = sha256_hex(mid_upload_bytes);
    let mid_upload_idem = format!("sigkill-mid-upload-idem-{run}");
    let mid_begun = common::result(
        &common::ws_rpc(
            &mut ws1,
            9,
            "file.attachmentUpload.begin",
            json!({
                "workspaceId": WorkspaceId::chief().as_str(),
                "fileName": "mid-upload.txt",
                "sizeBytes": mid_upload_bytes.len(),
                "sha256": mid_upload_sha,
                "mimeType": "text/plain",
                "idempotencyKey": mid_upload_idem,
            }),
        )
        .await,
    )
    .clone();
    let dead_upload_id = mid_begun["uploadId"].as_str().unwrap().to_owned();
    common::result(
        &common::ws_rpc(
            &mut ws1,
            10,
            "file.attachmentUpload.chunk",
            json!({
                "uploadId": dead_upload_id,
                "seq": 0,
                "data": base64::engine::general_purpose::STANDARD.encode(mid_upload_bytes),
            }),
        )
        .await,
    );

    let usage_before_kill = pg_object_usage_bytes(&pool, &tenant).await;
    let expected_committed_before_kill = (detached_att_bytes.len()
        + script_bytes.len()
        + placed_att_bytes.len()
        + note_img_bytes.len()
        + status_img_bytes.len()
        + manifest_bytes.len()
        + bundle_bytes.len()) as u64;
    assert_eq!(
        usage_before_kill, expected_committed_before_kill,
        "quota before SIGKILL must match committed objects only (no mid-upload leak)"
    );

    // Abrupt OS SIGKILL of holder 1 (lease is NOT released) and delete its disk.
    drop(ws1);
    holder1
        .kill_tree()
        .expect("SIGKILL real intentd-server holder 1");
    let _ = holder1.wait();
    std::fs::remove_dir_all(&server1_data_dir).expect("delete killed holder 1 data dir");

    // -------------------------------------------------------------------------
    // Phase 2: Replacement real `intentd-server` OS child process #2
    // (`srv-holder-2`) with fresh data dir and cold S3 client claims the
    // expired lease, proves byte parity for all reads, proves mid-upload
    // recovery + quota consistency, and passes the disk census.
    // -------------------------------------------------------------------------
    let token2 = accounts.admin_token(&tenant, "u-o10-owner", "s-sigkill-2");
    let server2_data_dir = work_dir.path().join("server2-data");
    let server2_listen_dir = work_dir.path().join("server2-listen");
    std::fs::create_dir_all(&server2_listen_dir).unwrap();
    let server2_tls = server2_listen_dir.join("tls");
    let server2_log = work_dir.path().join("srv-holder-2.log");
    let server2_tls_str = server2_tls.to_string_lossy().into_owned();
    let env2 = [
        (S3_BUCKET_ENV, bucket.as_str()),
        (S3_REGION_ENV, "us-east-2"),
        (S3_ENDPOINT_ENV, minio_endpoint.as_str()),
        (S3_FORCE_PATH_STYLE_ENV, "true"),
        (S3_ACCESS_KEY_ENV, minio_access.as_str()),
        (S3_SECRET_KEY_ENV, minio_secret.as_str()),
        (INSECURE_ENV, "1"),
        (PUBLIC_DOMAIN_ENV, public_domain),
        (TLS_DIR_ENV, server2_tls_str.as_str()),
        (ACCOUNTS_INTERNAL_URL_ENV, accounts.base_url()),
        (
            intent_cloud_auth::ISSUER_ENV,
            common::MockCloudAccounts::ISSUER,
        ),
        (INTERNAL_PORT_ENV, "0"),
        (INTERNAL_CERT_ENV, mtls_cert_str.as_str()),
        (INTERNAL_KEY_ENV, mtls_key_str.as_str()),
        (INTERNAL_CA_ENV, mtls_ca_str.as_str()),
    ];
    let mut holder2 = common::spawn_dynamic_server_child(&common::DynamicServerChildConfig {
        db_url: &db_url,
        instance: "srv-holder-2",
        data_dir: &server2_data_dir,
        log_path: &server2_log,
        secrets_key_b64: &secrets_key_b64,
        extra_env: &env2,
    });

    let epoch2 = common::wait_for_child_lease_claim(
        &pool,
        &tenant,
        "srv-holder-2",
        epoch1,
        LEASE_TTL + Duration::from_secs(30),
        &mut holder2,
        &server2_log,
    )
    .await;
    assert!(
        epoch2 > epoch1,
        "replacement holder epoch ({epoch2}) must exceed SIGKILL'd holder epoch ({epoch1})"
    );
    let mut ws2 = common::wait_for_child_cloud_ws(
        "srv-holder-2",
        &tenant,
        &mtls_bundle,
        &token2,
        &mut holder2,
        &server2_log,
    )
    .await;
    common::result(
        &common::ws_rpc(
            &mut ws2,
            1,
            "client.hello",
            json!({ "clientId": "sigkill-client-2" }),
        )
        .await,
    );

    // 2a. Kill-after-upload verification: file.getAttachmentInfo + attachment reads.
    let detached_info = common::result(
        &common::ws_rpc(
            &mut ws2,
            2,
            "file.getAttachmentInfo",
            json!({ "attachmentId": detached_att_id }),
        )
        .await,
    )
    .clone();
    assert_eq!(detached_info["exists"], true);
    let detached_read = common::result(
        &common::ws_rpc(
            &mut ws2,
            3,
            "file.read",
            json!({ "workspaceId": ws.as_str(), "path": detached_att_path }),
        )
        .await,
    )
    .clone();
    assert_eq!(
        detached_read.as_str().unwrap().as_bytes(),
        detached_att_bytes
    );

    let placed_info = common::result(
        &common::ws_rpc(
            &mut ws2,
            4,
            "file.getAttachmentInfo",
            json!({ "attachmentId": placed_att_id }),
        )
        .await,
    )
    .clone();
    assert_eq!(placed_info["exists"], true);
    let placed_read = common::result(
        &common::ws_rpc(
            &mut ws2,
            5,
            "file.read",
            json!({
                "workspaceId": WorkspaceId::chief().as_str(),
                "path": placed_att_path,
            }),
        )
        .await,
    )
    .clone();
    assert_eq!(placed_read.as_str().unwrap().as_bytes(), placed_att_bytes);

    // 2b. note.readAsset (note image + status image + statusImageAssetId).
    let note_img2 = common::result(
        &common::ws_rpc(
            &mut ws2,
            6,
            "note.readAsset",
            json!({ "workspaceId": ws.as_str(), "asset": note_img_id }),
        )
        .await,
    )
    .clone();
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(note_img2["data"].as_str().unwrap())
            .unwrap(),
        note_img_bytes
    );

    let ws2_get = common::result(
        &common::ws_rpc(
            &mut ws2,
            7,
            "workspace.get",
            json!({ "workspaceId": ws.as_str() }),
        )
        .await,
    )
    .clone();
    assert_eq!(
        ws2_get["workspace"]["statusImageAssetId"].as_str(),
        Some(status_img_id.as_str())
    );
    let status_img2 = common::result(
        &common::ws_rpc(
            &mut ws2,
            8,
            "note.readAsset",
            json!({ "workspaceId": ws.as_str(), "asset": status_img_id }),
        )
        .await,
    )
    .clone();
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(status_img2["data"].as_str().unwrap())
            .unwrap(),
        status_img_bytes
    );

    // 2c. app.readBundle.
    let bundle2 = common::result(
        &common::ws_rpc(
            &mut ws2,
            9,
            "app.readBundle",
            json!({ "appId": app_id, "path": "index.html" }),
        )
        .await,
    )
    .clone();
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(bundle2["contentBase64"].as_str().unwrap())
            .unwrap(),
        bundle_bytes
    );

    // 2d. script.output from the stored snapshot.
    let out2 = common::result(
        &common::ws_rpc(
            &mut ws2,
            10,
            "script.output",
            json!({ "workspaceId": ws.as_str(), "scriptId": script_id, "maxLines": 50 }),
        )
        .await,
    )
    .clone();
    assert!(
        out2.as_str()
            .unwrap()
            .contains("sigkill-line-1\nsigkill-line-2\nsigkill-line-3"),
        "unexpected script.output on replacement child holder: {out2}"
    );

    // 2e. Kill-mid-upload verification:
    // - No committed pointer exists for `mid_upload_idem` (no pointer to a missing object).
    let missing_idem_resp = common::ws_rpc(
        &mut ws2,
        11,
        "file.getAttachmentInfo",
        json!({
            "workspaceId": WorkspaceId::chief().as_str(),
            "idempotencyKey": mid_upload_idem,
        }),
    )
    .await;
    assert!(
        missing_idem_resp.get("error").is_some(),
        "killed mid-upload must not have a committed pointer: {missing_idem_resp}"
    );

    // - Attempting to commit the dead uploadId from holder 1 fails cleanly.
    let dead_commit_resp = common::ws_rpc(
        &mut ws2,
        12,
        "file.attachmentUpload.commit",
        json!({ "uploadId": dead_upload_id }),
    )
    .await;
    assert!(
        dead_commit_resp.get("error").is_some(),
        "dead uploadId from killed holder 1 must not commit: {dead_commit_resp}"
    );

    // - Retry path: begin again with the SAME idempotencyKey, chunk, commit,
    //   and read back the exact bytes.
    let retry_begun = common::result(
        &common::ws_rpc(
            &mut ws2,
            13,
            "file.attachmentUpload.begin",
            json!({
                "workspaceId": WorkspaceId::chief().as_str(),
                "fileName": "mid-upload.txt",
                "sizeBytes": mid_upload_bytes.len(),
                "sha256": mid_upload_sha,
                "mimeType": "text/plain",
                "idempotencyKey": mid_upload_idem,
            }),
        )
        .await,
    )
    .clone();
    let retry_upload_id = retry_begun["uploadId"].as_str().unwrap().to_owned();
    common::result(
        &common::ws_rpc(
            &mut ws2,
            14,
            "file.attachmentUpload.chunk",
            json!({
                "uploadId": retry_upload_id,
                "seq": 0,
                "data": base64::engine::general_purpose::STANDARD.encode(mid_upload_bytes),
            }),
        )
        .await,
    );
    let recovered = common::result(
        &common::ws_rpc(
            &mut ws2,
            15,
            "file.attachmentUpload.commit",
            json!({ "uploadId": retry_upload_id }),
        )
        .await,
    )
    .clone();
    let recovered_path = recovered["path"].as_str().unwrap().to_owned();
    let recovered_read = common::result(
        &common::ws_rpc(
            &mut ws2,
            16,
            "file.read",
            json!({
                "workspaceId": WorkspaceId::chief().as_str(),
                "path": recovered_path,
            }),
        )
        .await,
    )
    .clone();
    assert_eq!(
        recovered_read.as_str().unwrap().as_bytes(),
        mid_upload_bytes
    );

    // - Quota consistency: `tenant_object_usage` equals exact committed bytes.
    let usage_after_recovery = pg_object_usage_bytes(&pool, &tenant).await;
    assert_eq!(
        usage_after_recovery,
        usage_before_kill + mid_upload_bytes.len() as u64,
        "quota after mid-upload recovery must equal committed bytes with zero leaked reservation"
    );

    // 2f. Disk census on replacement holder `srv-holder-2`: zero files outside
    //     `tenants/<escaped>/scratch/` (and process-wide `node-git-hooks/`).
    let stray_holder2 = collect_stray_files_outside_tenant_scratch(&server2_data_dir, &tenant);
    assert!(
        stray_holder2.is_empty(),
        "replacement child holder srv-holder-2 wrote outside scratch/: {stray_holder2:?}"
    );

    drop(ws2);
    holder2
        .kill_tree()
        .expect("stop replacement intentd-server holder 2");
    let _ = holder2.wait();
}
