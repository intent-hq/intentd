//! Integration & E2E tests for PR 2 (A7 local object storage for self-hosted
//! orchestrators on `FsObjectStore` + Postgres, without MinIO/S3):
//!
//! 1. `self_hosted_fs_object_storage_roundtrip_census_and_jobs`:
//!    - Opens a `TenantKind::SelfHosted` tenant whose Postgres ID contains `:`
//!      (R5 encoded `=h=<sha256>` key segment) on `FsObjectStore` +
//!      `InProcessReposTransport`.
//!    - Exercises all 4 A7 object kinds (attachments, note assets + status
//!      image, app library bundle, script output snapshot) plus capability
//!      gates (`app.install { workspaceId, path }` and `__chief__` `file.write`
//!      refused without `Error::CloudManaged`, R8).
//!    - Runs `ObjectOrphanSweepJob` and proves live app bundle files for the
//!      `:`-containing tenant survive sweep while old unreferenced orphans are
//!      deleted and quota is reconciled (R5, R7).
//!    - Runs a full `data_dir` disk census proving zero files or symlinks exist
//!      outside `<tenant>/scratch/` and `<data_dir>/repos-cache/` (R10).
//!    - Verifies `TenantObjectDeletionRunner` configured for `FsObjectStore`
//!      (`include_cloud = false, include_static = true`) discovers and deletes
//!      ONLY `PlacementKind::Static` deleted tenants, never `Cloud` (R7, R14),
//!      and never touches `repos/`.
//! 2. `self_hosted_legacy_a7_preflight_refuses_unmigrated_rows_and_dirs`:
//!    - Verifies tenant-open preflight refuses `SelfHosted` in object mode when
//!      unmigrated Postgres rows (`attachments.object_key IS NULL`, `intent_app`
//!      without `bundleFiles`) or non-empty legacy disk directories
//!      (`assets/`, `apps/`, `script-output/`, `chief-cwd/.intent/attachments/`)
//!      exist, releases the tenant lease cleanly, and still allows legacy mode.
//! 3. `self_hosted_fs_two_process_sigkill_failover_and_ready_health_e2e`:
//!    - Spawns two real `intentd-server` OS child processes in static mode with
//!      `INTENTD_ORCHESTRATOR_STORAGE_MODE=object` and
//!      `INTENTD_OBJECTS_FS_DIR=<shared_dir>`.
//!    - Verifies `GET /ready` reports `200 OK` with `"objectStorage":"ok"` (R12).
//!    - Commits attachment, note asset, status image, and app bundle over UDS
//!      JSON-RPC on holder 1, runs a disk census, abruptly `SIGKILL`s holder 1,
//!      and deletes holder 1's entire `data_dir`.
//!    - Spawns holder 2 on a brand-new `data_dir` against the same Postgres and
//!      shared `INTENTD_OBJECTS_FS_DIR`, verifies `GET /ready` and byte-for-byte
//!      read parity for every artifact (R10, R11).
//! 4. `self_hosted_multi_replica_object_mode_refuses_pod_local_default`:
//!    - Spawns a real `intentd-server` child with `INTENTD_SERVER_REPLICA=1`
//!      plus `INTENTD_SERVER_REQUEST_WRITES=1` and
//!      `INTENTD_ORCHESTRATOR_STORAGE_MODE=object` and neither
//!      `INTENTD_OBJECTS_S3_BUCKET` nor `INTENTD_OBJECTS_FS_DIR`.
//!    - Proves `<data_dir>/objects` is never created and object storage writes
//!      fail closed with `storage-unavailable` (R13).

#![cfg(all(unix, feature = "postgres"))]

mod common;
mod lease_timing;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use base64::Engine as _;
use intent_core::{
    with_caller, Caller, Error, HostRole, PrincipalId, ScriptMode, TenantKind, Workspace,
    WorkspaceApi as _, WorkspaceId, WorkspaceUpdate,
};
use intent_object_store::{
    FsObjectStore, ObjectKind, PutBody, PutOptions, TenantId as ObjTenantId, TenantStore,
};
use intent_services::jobs::JobHandler as _;
use intent_services::object_storage_jobs::{ObjectOrphanSweepJob, DEFAULT_ORPHAN_MIN_AGE};
use intent_services::retention::TenantSweepTiming;
use intent_store::postgres::{
    self as pg, add_tenant_placement, set_tenant_placement_status, PlacementKind, PlacementStatus,
    SecretKeyring, TenantId as PgTenantId, LEASE_TTL,
};
use intent_store::{AttachmentRecord, OrchestratorOnly};
use intentd_server::listen::{INSECURE_ENV, SOCKET_ENV, TLS_DIR_ENV, WS_PORT_ENV};
use intentd_server::object_storage::{
    ObjectStorageBackend, ObjectStorageLimits, TenantObjectDeletionConfig,
    TenantObjectDeletionRunner, FS_DIR_ENV, ORCHESTRATOR_STORAGE_MODE_ENV,
};
use intentd_server::repos::{InProcessReposConfig, InProcessReposTransport, ReposTransport};
use intentd_server::serve::{
    serve_tenant_with_kind_and_deps, serve_tenant_with_kind_and_transports,
};
use lease_timing::lease_timing;
use serde_json::{json, Value};
use sha2::Digest as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn test_keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x5au8; 32]).expect("test keyring"))
}

fn owner() -> Caller {
    Caller::Wire {
        principal_id: PrincipalId::new(),
        host_role: HostRole::Owner,
    }
}

fn params(v: &Value) -> serde_json::Map<String, Value> {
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

/// Walk `data_dir` and return every file or symlink outside `<tenant>/scratch/`
/// and disposable `<data_dir>/repos-cache/`.
#[track_caller]
fn collect_stray_files(data_dir: &Path, tenant: &str) -> Vec<String> {
    let allowed_scratch = intentd_server::tenant_dir(data_dir, tenant).join("scratch");
    let allowed_repos_cache = data_dir.join("repos-cache");
    let mut out = Vec::new();
    let mut stack: Vec<PathBuf> = vec![data_dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && dir == data_dir => continue,
            Err(e) => panic!("census read_dir {}: {e}", dir.display()),
        };
        for entry in entries {
            let entry = entry.expect("census entry");
            let path = entry.path();
            let meta = std::fs::symlink_metadata(&path)
                .unwrap_or_else(|e| panic!("census symlink_metadata {}: {e}", path.display()));
            if meta.file_type().is_dir() {
                if path == allowed_scratch || path == allowed_repos_cache {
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

async fn http_get(port: u16, path: &str) -> (String, Value) {
    let mut tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    tcp.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").as_bytes(),
    )
    .await
    .unwrap();
    let mut resp = String::new();
    tcp.read_to_string(&mut resp).await.unwrap();
    let (head, body) = resp.split_once("\r\n\r\n").unwrap();
    (
        head.lines().next().unwrap().to_owned(),
        serde_json::from_str(body).unwrap(),
    )
}

fn parse_logged_ws_port(log: &str) -> Option<u16> {
    for line in log.lines().rev() {
        if !line.contains("multi-tenant client listener started") {
            continue;
        }
        if let Some(after) = line.split("ws_port=").nth(1) {
            let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
            if let Ok(port) = digits.parse::<u16>() {
                if port > 0 {
                    return Some(port);
                }
            }
        }
    }
    None
}

#[expect(clippy::too_many_arguments)]
fn spawn_static_server_child(
    db_url: &str,
    instance: &str,
    data_dir: &Path,
    socket_path: &Path,
    tls_dir: &Path,
    log_path: &Path,
    secrets_key_b64: &str,
    extra_env: &[(&str, &str)],
) -> intentd_test_support::GuardedChild {
    std::fs::create_dir_all(data_dir).expect("create child data dir");
    std::fs::create_dir_all(tls_dir).expect("create child tls dir");
    let log_file = std::fs::File::create(log_path).expect("create child log");
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_intentd-server"));
    cmd.env("INTENTD_POSTGRES_URL", db_url)
        .env_remove("INTENTD_POSTGRES_TENANTS")
        .env_remove(intentd_server::placement::PLACEMENT_ENV)
        .env("INTENTD_SERVER_INSTANCE", instance)
        .env(SOCKET_ENV, socket_path)
        .env(WS_PORT_ENV, "0")
        .env(TLS_DIR_ENV, tls_dir)
        .env(INSECURE_ENV, "1")
        .env("INTENTD_DATA_DIR", data_dir)
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .env("INTENTD_SECRETS_KEY", secrets_key_b64)
        .env("INTENTD_SECRETS_KEY_ID", "k1")
        .env_remove(intentd_server::REPLICA_ENV)
        .env_remove(intentd_server::FORWARDING_ENV)
        .env_remove(intentd_server::REQUEST_WRITES_ENV)
        .env_remove(intentd_server::HANDOFF_ENV)
        .env_remove(intentd_server::object_storage::S3_BUCKET_ENV)
        .env_remove(FS_DIR_ENV)
        .env_remove(intentd_server::repos::REPOS_URL_ENV)
        .env(intentd_server::CLAIM_WAIT_ENV, "0")
        .stdin(std::process::Stdio::null())
        .stdout(log_file.try_clone().expect("clone log"))
        .stderr(log_file);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    intentd_test_support::GuardedChild::spawn(&mut cmd).expect("spawn static intentd-server")
}

async fn wait_for_uds_and_ws_port(
    socket_path: &Path,
    child: &mut intentd_test_support::GuardedChild,
    log_path: &Path,
) -> (common::Uds, u16) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(30)),
        async {
            loop {
                if let Some(status) = child.try_wait().expect("poll child") {
                    panic!(
                        "child intentd-server exited early ({status}); log:\n{}",
                        std::fs::read_to_string(log_path).unwrap_or_default()
                    );
                }
                let log = std::fs::read_to_string(log_path).unwrap_or_default();
                if let Some(port) = parse_logged_ws_port(&log) {
                    if socket_path.exists() {
                        let client = common::Uds::connect(socket_path).await;
                        return (client, port);
                    }
                }
                // timing-guard: poll interval waiting for static server UDS + TLS listener startup
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        },
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "child intentd-server never opened UDS/WS; log:\n{}",
            std::fs::read_to_string(log_path).unwrap_or_default()
        )
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn self_hosted_fs_object_storage_roundtrip_census_and_jobs() {
    let Some(url) = pg_url() else { return };
    let pool = pg::connect(&url, 4).await.unwrap();
    pg::migrate(&pool).await.unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("server-data");
    let fs_root = tmp.path().join("shared-objects");
    let backend = Arc::new(ObjectStorageBackend::from_fs_dir(
        fs_root.clone(),
        ObjectStorageLimits::default(),
    ));
    let repos_cfg = InProcessReposConfig::from_env(&data_dir, |_| None).unwrap();
    let repos_transport: Arc<dyn ReposTransport> = Arc::new(
        InProcessReposTransport::new(pool.clone(), backend.object_store(), repos_cfg).unwrap(),
    );

    // R5: Postgres tenant ID containing `:` exercises `=h=<sha256>` key encoding
    // across all four A7 kinds AND orphan sweep's live app bundle check.
    let tenant = format!("org:self-hosted-a7-{}", run_id());
    let served = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-sh-a7",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(repos_transport),
        Some(backend.clone()),
    )
    .await
    .expect("serve self-hosted tenant on FsObjectStore");
    let svc = served.services();

    let ws = WorkspaceId::from_string(format!("ws-a7-{}", run_id()));
    svc.store()
        .insert_workspace(&Workspace {
            id: ws.clone(),
            title: "self-hosted a7".into(),
            branch: "main".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            ..Default::default()
        })
        .await
        .unwrap();

    // 1. Attachment round-trip (placed on __chief__).
    let att_bytes = b"self-hosted fs attachment payload";
    let placed = with_caller(
        owner(),
        svc.file_place_attachment(
            WorkspaceId::chief(),
            "note.txt".into(),
            Some(base64::engine::general_purpose::STANDARD.encode(att_bytes)),
            None,
            Some("text/plain".into()),
            None,
        ),
    )
    .await
    .expect("place attachment on FsObjectStore");
    let att_id = placed["attachmentId"].as_str().unwrap().to_owned();
    let att_read = with_caller(
        owner(),
        svc.remote_attachment_data(&WorkspaceId::chief(), &att_id, 1024 * 1024, None),
    )
    .await
    .expect("read attachment back");
    let decoded_att = base64::engine::general_purpose::STANDARD
        .decode(att_read["data"].as_str().unwrap())
        .unwrap();
    assert_eq!(decoded_att, att_bytes);

    // R8: __chief__ file.write must be refused in object mode (InvalidParams, not CloudManaged).
    let chief_write_err = with_caller(
        owner(),
        svc.file_write(
            WorkspaceId::chief(),
            "should-not-write.txt".into(),
            "nope".into(),
            None,
        ),
    )
    .await
    .expect_err("__chief__ file.write must be refused in object storage mode");
    assert!(
        matches!(chief_write_err, Error::InvalidParams(_)),
        "expected InvalidParams on self-hosted object mode, got {chief_write_err:?}"
    );

    // 2. Note asset + workspace status image round-trip.
    let asset_bytes = b"\x89PNG\r\n\x1a\nself-hosted-fs-asset";
    let saved_asset = with_caller(
        owner(),
        svc.save_asset(
            ws.clone(),
            base64::engine::general_purpose::STANDARD.encode(asset_bytes),
            "image/png".into(),
            Some("diagram.png".into()),
        ),
    )
    .await
    .expect("save note asset");
    let read_asset = with_caller(
        owner(),
        svc.read_asset(ws.clone(), saved_asset.asset_id.clone()),
    )
    .await
    .expect("read note asset");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(&read_asset.data)
            .unwrap(),
        asset_bytes
    );
    let updated_ws = with_caller(
        owner(),
        svc.update_workspace(
            ws.clone(),
            WorkspaceUpdate {
                status_image_asset_id: Some(Some(saved_asset.asset_id.clone())),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("set statusImageAssetId");
    assert_eq!(
        updated_ws.status_image_asset_id.as_deref(),
        Some(saved_asset.asset_id.as_str())
    );

    // 3. App bundle install via uploadId + readBundle; workspace path install refused (R8).
    let app_id = "sh-fs-demo-app";
    let manifest = app_manifest(app_id, "1.0.0");
    let index_html = b"<html><body>self-hosted fs app</body></html>";
    let zip = build_stored_zip(&[("intent-app.json", &manifest), ("index.html", index_html)]);
    let begun = with_caller(
        owner(),
        svc.file_app_package_upload_begin(
            "app.intentapp".into(),
            zip.len() as u64,
            sha256_hex(&zip),
        ),
    )
    .await
    .expect("begin app upload");
    let upload_id = begun["uploadId"].as_str().unwrap().to_owned();
    with_caller(
        owner(),
        svc.file_attachment_upload_chunk(
            upload_id.clone(),
            0,
            base64::engine::general_purpose::STANDARD.encode(&zip),
        ),
    )
    .await
    .expect("chunk app upload");
    with_caller(
        owner(),
        svc.app_call(
            "app.install".into(),
            params(&json!({ "uploadId": upload_id })),
        ),
    )
    .await
    .expect("install app bundle");

    let path_install_err = with_caller(
        owner(),
        svc.app_call(
            "app.install".into(),
            params(&json!({ "workspaceId": ws.as_str(), "path": "app" })),
        ),
    )
    .await
    .expect_err("workspace-path app.install must be refused in object mode");
    assert!(
        matches!(path_install_err, Error::InvalidParams(_)),
        "expected InvalidParams on self-hosted object mode, got {path_install_err:?}"
    );

    let bundle_res = with_caller(
        owner(),
        svc.app_call(
            "app.readBundle".into(),
            params(&json!({ "appId": app_id, "path": "index.html" })),
        ),
    )
    .await
    .expect("read installed app bundle file");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(bundle_res["contentBase64"].as_str().unwrap())
            .unwrap(),
        index_html
    );

    // 4. Script output snapshot round-trip.
    let script_bytes = b"line 1\nline 2\n";
    svc.script_output_archive()
        .put_snapshot(ws.as_str(), "scr-1", "run-1", script_bytes.to_vec())
        .await
        .expect("put script snapshot");
    let got_script = svc
        .script_output_archive()
        .get_snapshot(ws.as_str(), "scr-1", "run-1")
        .await
        .expect("get script snapshot");
    assert_eq!(got_script.as_deref(), Some(script_bytes.as_slice()));

    // 5. Orphan sweep: wanted == true, preserves live app bundle on `:` tenant (R5!),
    // deletes an injected unreferenced orphan object, and reconciles quota.
    assert!(
        ObjectOrphanSweepJob::default().wanted(svc).await,
        "ObjectOrphanSweepJob must be wanted on object-backed self-hosted tenant"
    );
    let obj_tid = ObjTenantId::from_postgres_tenant(&tenant).unwrap();
    assert!(obj_tid.key_segment().starts_with("=h="));
    let tenant_store = TenantStore::new(backend.object_store(), obj_tid.clone());
    let orphan_key = tenant_store
        .key(ObjectKind::NoteAssets, &[ws.as_str(), "orphan-asset-1"])
        .unwrap();
    tenant_store
        .put(
            &orphan_key,
            PutBody::from(b"stale-orphan".to_vec()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let maintenance = svc
        .object_storage_maintenance()
        .expect("maintenance port present");
    let future_now = SystemTime::now() + DEFAULT_ORPHAN_MIN_AGE + Duration::from_secs(60);
    let sweep = maintenance
        .sweep_orphan_objects(DEFAULT_ORPHAN_MIN_AGE, future_now)
        .await
        .expect("sweep orphans");
    assert_eq!(
        sweep.deleted, 1,
        "sweep must delete ONLY the unreferenced orphan and keep live `:`-tenant app bundle & blobs: {sweep:?}"
    );
    // Re-read the app bundle after sweep (bypassing LRU via FsObjectStore head) to
    // prove live app bundle files were NOT deleted on the `:`-containing tenant.
    let app_prefix = tenant_store.prefix(ObjectKind::Apps, &[app_id]).unwrap();
    let app_objs = tenant_store
        .list(&app_prefix, intent_object_store::ListOptions::default())
        .await
        .unwrap();
    assert!(
        !app_objs.objects.is_empty(),
        "live app bundle objects must survive orphan sweep on `:`-containing tenant"
    );

    // 6. Disk census: zero durable tenant files anywhere under `data_dir` outside
    // `<tenant>/scratch/` and `<data_dir>/repos-cache/`.
    let stray = collect_stray_files(&data_dir, &tenant);
    assert!(
        stray.is_empty(),
        "expected zero stray durable files under server data_dir, found: {stray:?}"
    );
    let tdir = intentd_server::tenant_dir(&data_dir, &tenant);
    for forbidden in ["workspaces", "assets", "apps", "script-output", "chief-cwd"] {
        assert!(
            !tdir.join(forbidden).exists(),
            "object-backed self-hosted tenant must not create {}",
            tdir.join(forbidden).display()
        );
    }

    served.drain(None).await;

    // 7. TenantObjectDeletionRunner configured for FsObjectStore (`include_cloud=false,
    // include_static=true`) discovers and cleans deleted Static tenants, never Cloud (R14),
    // and never touches `repos/`.
    let static_deleted = format!("org:sh-del-{}", run_id());
    let cloud_deleted = format!("cloud-del-{}", run_id());
    let static_pg = PgTenantId::new(&static_deleted).unwrap();
    let cloud_pg = PgTenantId::new(&cloud_deleted).unwrap();
    add_tenant_placement(&pool, &static_pg, PlacementKind::Static)
        .await
        .unwrap();
    set_tenant_placement_status(&pool, &static_pg, PlacementStatus::Deleted)
        .await
        .unwrap();
    add_tenant_placement(&pool, &cloud_pg, PlacementKind::Cloud)
        .await
        .unwrap();
    set_tenant_placement_status(&pool, &cloud_pg, PlacementStatus::Deleted)
        .await
        .unwrap();

    let static_obj_tid = ObjTenantId::from_postgres_tenant(&static_deleted).unwrap();
    let static_ts = TenantStore::new(backend.object_store(), static_obj_tid.clone());
    let static_att_key = static_ts
        .key(ObjectKind::Attachments, &["ws1", "att1"])
        .unwrap();
    let static_repo_key = static_ts
        .key(ObjectKind::Repos, &["repo1", "packs", "p1.pack"])
        .unwrap();
    static_ts
        .put(
            &static_att_key,
            PutBody::from(b"bye".to_vec()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    static_ts
        .put(
            &static_repo_key,
            PutBody::from(b"keep-repo".to_vec()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let fs_runner = TenantObjectDeletionRunner::new(
        pool.clone(),
        backend.clone(),
        TenantObjectDeletionConfig::new("fs-deleter").with_placement_kinds(false, true),
    );
    let discovered = fs_runner.discover_deleted_tenants().await.unwrap();
    assert!(
        discovered.contains(&static_obj_tid),
        "Fs runner must discover deleted Static tenant"
    );
    assert!(
        !discovered.iter().any(|t| t.raw_id() == cloud_deleted),
        "Fs runner must NEVER discover Cloud tenants (R14)"
    );
    let pass = fs_runner.run_tenant_deletion_pass(&[static_obj_tid]).await;
    assert_eq!(pass.leases_acquired, 1);
    assert_eq!(pass.deleted_objects, 1);
    assert_eq!(pass.errors, 0);
    assert!(static_ts.head(&static_att_key).await.is_err());
    assert!(
        static_ts.head(&static_repo_key).await.is_ok(),
        "TenantObjectDeletionRunner must never touch repos/"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn self_hosted_legacy_a7_preflight_refuses_unmigrated_rows_and_dirs() {
    let Some(url) = pg_url() else { return };
    let pool = pg::connect(&url, 4).await.unwrap();
    pg::migrate(&pool).await.unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let fs_backend = Arc::new(ObjectStorageBackend::from_fs_dir(
        tmp.path().join("objects"),
        ObjectStorageLimits::default(),
    ));

    // Case 1: unmigrated attachment row (`object_key IS NULL`).
    let t_att = format!("t-preflight-att-{}", run_id());
    let mut legacy = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &t_att,
        &tmp.path().join("d-att"),
        "srv-legacy-1",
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
    let ws = WorkspaceId::from_string(format!("ws-pf-{}", run_id()));
    legacy
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: ws.clone(),
            title: "pf".into(),
            branch: "main".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    legacy
        .services()
        .store()
        .insert_attachment(&AttachmentRecord {
            id: "att-legacy-1".into(),
            workspace_id: ws.clone(),
            file_name: "legacy.txt".into(),
            mime_type: Some("text/plain".into()),
            size: 12,
            uploaded_at: "2026-01-01T00:00:00Z".into(),
            stored_path: ".intent/attachments/legacy.txt".into(),
            object_key: None,
            sha256: None,
        })
        .await
        .unwrap();
    legacy.drain(None).await;
    legacy
        .fence()
        .fire("release legacy lease for preflight check");
    legacy.stopped().await;
    assert!(legacy
        .lease()
        .release()
        .await
        .expect("release legacy lease"));

    let err = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &t_att,
        &tmp.path().join("d-att-fresh"),
        "srv-obj-1",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        Some(fs_backend.clone()),
    )
    .await
    .err()
    .expect("object mode must refuse tenant with object_key IS NULL attachment");
    let msg = err.to_string();
    assert!(
        msg.contains("object_key IS NULL"),
        "unexpected error: {msg}"
    );
    assert!(
        msg.contains(ORCHESTRATOR_STORAGE_MODE_ENV),
        "unexpected error: {msg}"
    );

    // Lease must have been released so legacy mode opens immediately.
    let reopened = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &t_att,
        &tmp.path().join("d-att-fresh"),
        "srv-legacy-2",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        None,
    )
    .await
    .expect("legacy mode must still open after object-mode preflight refusal");
    reopened.drain(None).await;

    // Case 2: unmigrated installed app row without `bundleFiles`.
    let t_app = format!("t-preflight-app-{}", run_id());
    let mut legacy_app = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &t_app,
        &tmp.path().join("d-app"),
        "srv-app-1",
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
    legacy_app
        .services()
        .store()
        .put_app_record(
            "legacy-app",
            r#"{"id":"legacy-app","bundleHash":"sha256:abc"}"#,
            "2026-01-01T00:00:00Z",
        )
        .await
        .unwrap();
    legacy_app.drain(None).await;
    legacy_app.fence().fire("release legacy app lease");
    legacy_app.stopped().await;
    assert!(legacy_app
        .lease()
        .release()
        .await
        .expect("release legacy app lease"));

    let app_err = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &t_app,
        &tmp.path().join("d-app-fresh"),
        "srv-app-obj",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        Some(fs_backend.clone()),
    )
    .await
    .err()
    .expect("object mode must refuse tenant with legacy app lacking bundleFiles");
    assert!(
        app_err.to_string().contains("bundleFiles"),
        "unexpected error: {app_err}"
    );

    // Case 3: non-empty legacy disk directories (`assets`, `apps`, `script-output`,
    // `chief-cwd/.intent/attachments`).
    for rel in [
        "assets",
        "apps",
        "script-output",
        "chief-cwd/.intent/attachments",
    ] {
        let t_dir_name = format!("t-pf-dir-{}-{}", rel.replace(['/', '.'], "-"), run_id());
        let data_dir = tmp.path().join(format!("d-{t_dir_name}"));
        let legacy_dir = intentd_server::tenant_dir(&data_dir, &t_dir_name).join(rel);
        std::fs::create_dir_all(&legacy_dir).unwrap();
        std::fs::write(legacy_dir.join("file.bin"), b"legacy").unwrap();
        let dir_err = serve_tenant_with_kind_and_deps(
            pool.clone(),
            &t_dir_name,
            &data_dir,
            "srv-dir-obj",
            lease_timing(),
            TenantSweepTiming::default(),
            test_keyring(),
            OrchestratorOnly::for_tests(),
            TenantKind::SelfHosted,
            None,
            Some(fs_backend.clone()),
        )
        .await
        .err()
        .unwrap_or_else(|| panic!("object mode must refuse non-empty {rel}"));
        assert!(
            dir_err.to_string().contains("non-empty"),
            "expected non-empty preflight error for {rel}, got: {dir_err}"
        );
    }

    // Case 4: legacy directory inspection error (e.g. non-directory blocking
    // `read_dir`) fails closed and releases the tenant lease rather than
    // silently treating the directory as empty.
    let t_err_dir = format!("t-pf-err-{}", run_id());
    let err_data_dir = tmp.path().join(format!("d-{t_err_dir}"));
    let err_assets_path = intentd_server::tenant_dir(&err_data_dir, &t_err_dir).join("assets");
    std::fs::create_dir_all(err_assets_path.parent().unwrap()).unwrap();
    std::fs::write(&err_assets_path, b"not-a-directory").unwrap();
    let inspect_err = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &t_err_dir,
        &err_data_dir,
        "srv-err-obj",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        Some(fs_backend.clone()),
    )
    .await
    .err()
    .expect("object mode must fail closed when legacy dir inspection fails");
    assert!(
        inspect_err
            .to_string()
            .contains("inspect legacy storage directory"),
        "expected directory inspection error, got: {inspect_err}"
    );
    // Once the obstructing file is removed, object mode opens immediately —
    // proving the failed preflight released the tenant lease.
    std::fs::remove_file(&err_assets_path).unwrap();
    let recovered_open = serve_tenant_with_kind_and_deps(
        pool.clone(),
        &t_err_dir,
        &err_data_dir,
        "srv-err-obj-2",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        Some(fs_backend),
    )
    .await
    .expect("object mode must open after inspection error clears and lease was released");
    recovered_open.drain(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn self_hosted_fs_two_process_sigkill_failover_and_ready_health_e2e() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let work = tempfile::tempdir().unwrap();
    let shared_fs_dir = work.path().join("shared-fs-objects");
    let shared_fs_str = shared_fs_dir.to_string_lossy().into_owned();
    let secrets_key_bytes = [0x41u8; 32];
    let secrets_key_b64 = base64::engine::general_purpose::STANDARD.encode(secrets_key_bytes);

    // Phase 0: Seed one workspace + script output snapshot under the default
    // tenant in object mode, then cleanly hand off the lease to real child
    // holder 1 so holder 1 and holder 2 exercise all 4 A7 object kinds across
    // SIGKILL (attachments, note assets + status image, app bundle, script output).
    let ws = WorkspaceId::from_string(format!("ws-sigkill-{}", run_id()));
    let script_bytes = b"sigkill-script-line-1\nsigkill-script-line-2\n";
    let (seed_epoch, script_id) = {
        let seed_dir = work.path().join("seed-data");
        let seed_backend = Arc::new(ObjectStorageBackend::from_fs_dir(
            shared_fs_dir.clone(),
            ObjectStorageLimits::default(),
        ));
        let seed_keyring =
            Arc::new(SecretKeyring::new("k1", &secrets_key_bytes).expect("seed keyring"));
        let mut seed_served = serve_tenant_with_kind_and_deps(
            pool.clone(),
            "default",
            &seed_dir,
            "sh-seed",
            lease_timing(),
            TenantSweepTiming::default(),
            seed_keyring,
            OrchestratorOnly::for_tests(),
            TenantKind::SelfHosted,
            None,
            Some(seed_backend),
        )
        .await
        .expect("seed default tenant");
        let seed_svc = seed_served.services().clone();
        seed_svc
            .store()
            .insert_workspace(&Workspace {
                id: ws.clone(),
                title: "sigkill failover".into(),
                branch: "main".into(),
                created_at: "2026-01-01T00:00:00Z".into(),
                updated_at: "2026-01-01T00:00:00Z".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let created_script = with_caller(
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
        let script_id = created_script["id"].as_str().unwrap().to_owned();
        let script_run_id = format!("run-sigkill-{}", run_id());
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
        let (_, epoch) = common::tenant_lease_row(&pool, "default").await;
        seed_served.drain(None).await;
        seed_served.fence().fire("hand off to holder 1");
        seed_served.stopped().await;
        assert!(seed_served
            .lease()
            .release()
            .await
            .expect("release seed lease"));
        (epoch, script_id)
    };

    // Phase 1: Real `intentd-server` holder 1 writes attachment, note asset,
    // status image, and app bundle over UDS RPC; check GET /ready and census.
    let h1_data = work.path().join("holder1-data");
    let h1_sock = work.path().join("holder1.sock");
    let h1_tls = work.path().join("holder1-tls");
    let h1_log = work.path().join("holder1.log");
    let env = [
        (ORCHESTRATOR_STORAGE_MODE_ENV, "object"),
        (FS_DIR_ENV, shared_fs_str.as_str()),
    ];
    let mut holder1 = spawn_static_server_child(
        &db_url,
        "sh-holder-1",
        &h1_data,
        &h1_sock,
        &h1_tls,
        &h1_log,
        &secrets_key_b64,
        &env,
    );
    let epoch1 = common::wait_for_child_lease_claim(
        &pool,
        "default",
        "sh-holder-1",
        seed_epoch,
        Duration::from_secs(30),
        &mut holder1,
        &h1_log,
    )
    .await;
    let (mut uds1, ws_port1) = wait_for_uds_and_ws_port(&h1_sock, &mut holder1, &h1_log).await;

    // R12: GET /ready reports `"objectStorage":"ok"` for FsObjectStore.
    let (ready_status, ready_body) = http_get(ws_port1, "/ready").await;
    assert!(
        ready_status.contains("200"),
        "expected 200 OK on /ready, got {ready_status}: {ready_body}"
    );
    assert_eq!(ready_body["status"], "ready");
    assert_eq!(ready_body["objectStorage"], "ok");

    let att_bytes = b"two-process-sigkill-fs-attachment-payload";
    let placed = common::result(
        &uds1
            .rpc(
                1,
                "file.placeAttachment",
                json!({
                    "workspaceId": WorkspaceId::chief().as_str(),
                    "fileName": "failover.txt",
                    "data": base64::engine::general_purpose::STANDARD.encode(att_bytes),
                    "mimeType": "text/plain",
                }),
            )
            .await,
    )
    .clone();
    let att_id = placed["attachmentId"].as_str().unwrap().to_owned();
    let att_path = placed["path"].as_str().unwrap().to_owned();

    let note_img = b"\x89PNG\r\n\x1a\ntwo-process-sigkill-note-img";
    let saved_img = common::result(
        &uds1
            .rpc(
                2,
                "note.saveAsset",
                json!({
                    "workspaceId": ws.as_str(),
                    "data": base64::engine::general_purpose::STANDARD.encode(note_img),
                    "mimeType": "image/png",
                    "originalName": "sigkill.png",
                }),
            )
            .await,
    )
    .clone();
    let img_id = saved_img["assetId"].as_str().unwrap().to_owned();

    let status_img = b"\x89PNG\r\n\x1a\ntwo-process-sigkill-status-img";
    let saved_status = common::result(
        &uds1
            .rpc(
                3,
                "note.saveAsset",
                json!({
                    "workspaceId": ws.as_str(),
                    "data": base64::engine::general_purpose::STANDARD.encode(status_img),
                    "mimeType": "image/png",
                    "originalName": "status.png",
                }),
            )
            .await,
    )
    .clone();
    let status_img_id = saved_status["assetId"].as_str().unwrap().to_owned();
    common::result(
        &uds1
            .rpc(
                4,
                "workspace.update",
                json!({
                    "workspaceId": ws.as_str(),
                    "statusImageAssetId": status_img_id,
                }),
            )
            .await,
    );

    let app_id = "sigkill-sh-app";
    let manifest = app_manifest(app_id, "1.2.3");
    let bundle_html = b"<html><body>survived sigkill on FsObjectStore</body></html>";
    let zip = build_stored_zip(&[("intent-app.json", &manifest), ("index.html", bundle_html)]);
    let begun = common::result(
        &uds1
            .rpc(
                5,
                "file.attachmentUpload.begin",
                json!({
                    "purpose": "app-package",
                    "fileName": "app.intentapp",
                    "sizeBytes": zip.len(),
                    "sha256": sha256_hex(&zip),
                }),
            )
            .await,
    )
    .clone();
    let upload_id = begun["uploadId"].as_str().unwrap().to_owned();
    common::result(
        &uds1
            .rpc(
                6,
                "file.attachmentUpload.chunk",
                json!({
                    "uploadId": upload_id,
                    "seq": 0,
                    "data": base64::engine::general_purpose::STANDARD.encode(&zip),
                }),
            )
            .await,
    );
    common::result(
        &uds1
            .rpc(7, "app.install", json!({ "uploadId": upload_id }))
            .await,
    );

    // Confirm zero durable tenant files under holder1's data_dir outside scratch/repos-cache.
    let stray1 = collect_stray_files(&h1_data, "default");
    assert!(
        stray1.is_empty(),
        "holder 1 must not write durable tenant files under data_dir: {stray1:?}"
    );

    // Abruptly SIGKILL holder 1 and wipe its entire data_dir!
    drop(uds1);
    holder1.kill_tree().expect("SIGKILL holder 1");
    let _ = holder1.wait();
    std::fs::remove_dir_all(&h1_data).expect("wipe holder 1 data_dir");

    // Phase 2: Spawn holder 2 with a brand-new empty data_dir against the same
    // Postgres and shared `INTENTD_OBJECTS_FS_DIR`, waiting out holder 1's TTL.
    let h2_data = work.path().join("holder2-data");
    let h2_sock = work.path().join("holder2.sock");
    let h2_tls = work.path().join("holder2-tls");
    let h2_log = work.path().join("holder2.log");
    let claim_wait_secs = (LEASE_TTL.as_secs() + 30).to_string();
    let env2 = [
        (ORCHESTRATOR_STORAGE_MODE_ENV, "object"),
        (FS_DIR_ENV, shared_fs_str.as_str()),
        (intentd_server::CLAIM_WAIT_ENV, claim_wait_secs.as_str()),
    ];
    let mut holder2 = spawn_static_server_child(
        &db_url,
        "sh-holder-2",
        &h2_data,
        &h2_sock,
        &h2_tls,
        &h2_log,
        &secrets_key_b64,
        &env2,
    );
    let epoch2 = common::wait_for_child_lease_claim(
        &pool,
        "default",
        "sh-holder-2",
        epoch1,
        LEASE_TTL + Duration::from_secs(30),
        &mut holder2,
        &h2_log,
    )
    .await;
    assert!(epoch2 > epoch1);
    let (mut uds2, ws_port2) = wait_for_uds_and_ws_port(&h2_sock, &mut holder2, &h2_log).await;

    let (ready_status2, ready_body2) = http_get(ws_port2, "/ready").await;
    assert!(ready_status2.contains("200"));
    assert_eq!(ready_body2["objectStorage"], "ok");

    // Verify exact byte-for-byte parity on holder 2 for all 4 A7 kinds.
    let att_info = common::result(
        &uds2
            .rpc(
                10,
                "file.getAttachmentInfo",
                json!({ "attachmentId": att_id }),
            )
            .await,
    )
    .clone();
    assert_eq!(att_info["exists"], true);
    let att_after = common::result(
        &uds2
            .rpc(
                11,
                "file.read",
                json!({
                    "workspaceId": WorkspaceId::chief().as_str(),
                    "path": att_path,
                }),
            )
            .await,
    )
    .clone();
    assert_eq!(att_after.as_str().unwrap().as_bytes(), att_bytes);

    let img_after = common::result(
        &uds2
            .rpc(
                12,
                "note.readAsset",
                json!({
                    "workspaceId": ws.as_str(),
                    "asset": img_id,
                }),
            )
            .await,
    )
    .clone();
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(img_after["data"].as_str().unwrap())
            .unwrap(),
        note_img
    );

    let status_img_after = common::result(
        &uds2
            .rpc(
                13,
                "note.readAsset",
                json!({
                    "workspaceId": ws.as_str(),
                    "asset": status_img_id,
                }),
            )
            .await,
    )
    .clone();
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(status_img_after["data"].as_str().unwrap())
            .unwrap(),
        status_img
    );

    let bundle_after = common::result(
        &uds2
            .rpc(
                14,
                "app.readBundle",
                json!({
                    "appId": app_id,
                    "path": "index.html",
                }),
            )
            .await,
    )
    .clone();
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(bundle_after["contentBase64"].as_str().unwrap())
            .unwrap(),
        bundle_html
    );

    let script_out_after = common::result(
        &uds2
            .rpc(
                15,
                "script.output",
                json!({
                    "workspaceId": ws.as_str(),
                    "scriptId": script_id,
                    "maxLines": 50,
                }),
            )
            .await,
    )
    .clone();
    let output_text = script_out_after["output"]
        .as_str()
        .or_else(|| script_out_after.as_str())
        .unwrap_or_default();
    assert!(
        output_text.contains("sigkill-script-line-1")
            && output_text.contains("sigkill-script-line-2"),
        "expected script output snapshot after SIGKILL failover, got: {script_out_after}"
    );

    let fs_store = FsObjectStore::new(shared_fs_dir);
    let default_ts = TenantStore::new(
        Arc::new(fs_store),
        ObjTenantId::from_postgres_tenant("default").unwrap(),
    );
    let att_list = default_ts
        .list(
            &default_ts.prefix(ObjectKind::Attachments, &[]).unwrap(),
            intent_object_store::ListOptions::default(),
        )
        .await
        .unwrap();
    assert!(!att_list.objects.is_empty());

    let stray2 = collect_stray_files(&h2_data, "default");
    assert!(
        stray2.is_empty(),
        "holder 2 must not write durable tenant files under data_dir: {stray2:?}"
    );

    drop(uds2);
    holder2.kill_tree().expect("stop holder 2");
    let _ = holder2.wait();
    common::drop_isolated_db(&db_url, pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn self_hosted_multi_replica_object_mode_refuses_pod_local_default() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let work = tempfile::tempdir().unwrap();
    let data_dir = work.path().join("pod-data");
    let sock = work.path().join("pod.sock");
    let tls = work.path().join("pod-tls");
    let log = work.path().join("pod.log");
    let secrets_key_b64 = base64::engine::general_purpose::STANDARD.encode([0x42u8; 32]);

    // Multi-replica mode (`REPLICA=1` + `REQUEST_WRITES=1`) + `object` mode with
    // NEITHER S3 NOR `INTENTD_OBJECTS_FS_DIR`: must NEVER fall back to
    // `<data_dir>/objects`, and object-storage operations must fail closed with
    // `storage-unavailable` (R13).
    let env = [
        (ORCHESTRATOR_STORAGE_MODE_ENV, "object"),
        (intentd_server::REPLICA_ENV, "1"),
        (intentd_server::REQUEST_WRITES_ENV, "1"),
    ];
    let mut child = spawn_static_server_child(
        &db_url,
        "pod-unconfigured",
        &data_dir,
        &sock,
        &tls,
        &log,
        &secrets_key_b64,
        &env,
    );
    let _epoch = common::wait_for_child_lease_claim(
        &pool,
        "default",
        "pod-unconfigured",
        0,
        Duration::from_secs(30),
        &mut child,
        &log,
    )
    .await;
    let (mut uds, ws_port) = wait_for_uds_and_ws_port(&sock, &mut child, &log).await;

    // `/ready` omits `objectStorage` because no backend was installed.
    let (status, body) = http_get(ws_port, "/ready").await;
    assert!(status.contains("200"), "{status}: {body}");
    assert!(
        body.get("objectStorage").is_none(),
        "unexpected ready body: {body}"
    );

    // `file.placeAttachment` must fail closed without creating `<data_dir>/objects`.
    let resp = uds
        .rpc(
            1,
            "file.placeAttachment",
            json!({
                "workspaceId": WorkspaceId::chief().as_str(),
                "fileName": "blocked.txt",
                "data": base64::engine::general_purpose::STANDARD.encode(b"blocked"),
                "mimeType": "text/plain",
            }),
        )
        .await;
    assert!(
        resp.get("error").is_some(),
        "expected fail-closed error in unconfigured multi-replica object mode, got: {resp}"
    );
    let err_text = resp["error"].to_string();
    assert!(
        err_text.contains("object storage is not configured")
            || err_text.contains("storage-unavailable"),
        "expected unconfigured object storage error, got: {resp}"
    );
    assert!(
        !data_dir.join("objects").exists(),
        "multi-replica mode must NEVER create pod-local <data_dir>/objects (R13)"
    );

    drop(uds);
    child.kill_tree().expect("stop child");
    let _ = child.wait();
    common::drop_isolated_db(&db_url, pool).await;
}
