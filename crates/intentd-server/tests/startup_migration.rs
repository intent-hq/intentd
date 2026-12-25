//! End-to-end tests for one-off start-up storage migration (PR 2b, R22/R23/R25)
//! and the default `INTENTD_ORCHESTRATOR_STORAGE_MODE=object` switch:
//!
//! 1. `legacy_tenant_migrates_all_repos_and_a7_kinds_with_exact_quota_and_o1_fast_path`:
//!    - Uses a `:`-containing Postgres tenant ID (`org:team-mig-...`, R5).
//!    - Populates a full legacy `SelfHosted` tenant: two sibling workspaces
//!      sharing one GitHub repo (one backed by `.repo-cache` alternates, with
//!      `refs/heads/*`, `refs/tags/*`, `refs/remotes/origin/*`, and
//!      `refs/intent/ws/*/{home,agents,unapplied,orphaned}/*`), workspace +
//!      `__chief__` attachments, note assets + status image with `.meta.json`
//!      sidecars, an installed app bundle (including duplicate file contents to
//!      test deduplicated quota accounting), and percent-encoded script output
//!      logs (+ `.compact` leftover).
//!    - Reopens in object mode (`InProcessReposTransport` + `FsObjectStore`),
//!      proving both workspaces share one `repo_id` with `repository_path` and
//!      `worktree_path` cleared, all refs + objects (incl. alternates) survive
//!      `.repo-cache` deletion, all 4 A7 kinds read back byte-for-byte,
//!      `tenant_object_usage` is exact, `ObjectOrphanSweepJob` deletes 0 live
//!      migrated objects, disk census is clean, `storage.objectMigrationVersion = "1"`
//!      is stamped, and a subsequent check takes the O(1) fast path.
//! 2. `mid_migration_crash_and_restart_is_idempotent_with_exact_quota`:
//!    - Simulates an interrupted partial migration (one chief attachment already
//!      committed while a second remains unmigrated, one note asset already
//!      uploaded without its Postgres row, one repository committed in Tx 1 while
//!      `workspace.repo_id` is still `NULL`, plus a corrupted stale quota counter).
//!    - Reopens in object mode and proves crash-retry converges idempotently to
//!      exact byte parity, exact `tenant_object_usage`, clean disk census, and
//!      marker `"1"`.
//! 3. `missing_disk_fails_closed_and_releases_lease_and_fence_aborts_cleanly`:
//!    - Proves `maxSurge: 1` empty-disk fail-closed safety (unmigrated repo /
//!      attachment / app rows on a host lacking local files refuse to open, name
//!      `INTENTD_ORCHESTRATOR_STORAGE_MODE=legacy`, and release the lease so
//!      legacy mode reopens immediately) and proves a fired `TenantFence` aborts
//!      migration with `Error::NotOwner`.
//! 4. `two_process_default_object_mode_migrates_on_startup_and_survives_sigkill`:
//!    - Spawns two real `intentd-server` child processes with
//!      `INTENTD_ORCHESTRATOR_STORAGE_MODE` **unset** (proving `object` is the
//!      default): holder 1 migrates a populated legacy `data_dir` on startup,
//!      reports `GET /ready` `200 {"status":"ready","objectStorage":"ok"}`,
//!      cleans legacy disk dirs, is killed with `SIGKILL` + `data_dir` wiped,
//!      and holder 2 on a fresh `data_dir` serves every migrated artifact
//!      byte-for-byte.

#![cfg(all(unix, feature = "postgres"))]

mod common;
mod lease_timing;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use base64::Engine as _;
use intent_core::{Error, TenantKind, Workspace, WorkspaceId, WorkspaceStatus};
use intent_object_store::{ObjectKind, PutBody, PutOptions, TenantId as ObjTenantId, TenantStore};
use intent_repo_engine::{EnsureRepository, NewRepositoryPack, PostgresRefStore, RefStore as _};
use intent_services::jobs::JobHandler as _;
use intent_services::object_storage_jobs::{ObjectOrphanSweepJob, DEFAULT_ORPHAN_MIN_AGE};
use intent_services::retention::TenantSweepTiming;
use intent_store::postgres::{
    self as pg, ScriptOutputSnapshotRecord, SecretKeyring, TenantObjectStore, LEASE_TTL,
};
use intent_store::{AttachmentRecord, OrchestratorOnly};
use intentd_server::listen::{INSECURE_ENV, SOCKET_ENV, TLS_DIR_ENV, WS_PORT_ENV};
use intentd_server::object_storage::{
    ObjectStorageBackend, ObjectStorageLimits, FS_DIR_ENV, ORCHESTRATOR_STORAGE_MODE_ENV,
};
use intentd_server::repos::{InProcessReposConfig, InProcessReposTransport, ReposTransport};
use intentd_server::serve::serve_tenant_with_kind_and_transports;
use intentd_server::startup_migration::{
    migrate_tenant_on_startup, MigrationParams, MIGRATION_VERSION_CURRENT,
    MIGRATION_VERSION_SETTING_KEY,
};
use lease_timing::lease_timing;
use serde_json::{json, Value};
use sha2::Digest as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

#[track_caller]
fn test_keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x5au8; 32]).expect("test keyring"))
}

fn sha256_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let digest = sha2::Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        let _ = write!(out, "{b:02x}");
    }
    out
}

#[track_caller]
fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .output()
        .expect("spawn git");
    assert!(
        out.status.success(),
        "git -C {} {:?} failed: {}",
        dir.display(),
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// Walk `<tenant_dir>` and return every remaining file or symlink outside
/// `<tenant_dir>/scratch/`.
#[track_caller]
fn collect_tenant_stray_files(data_dir: &Path, tenant: &str) -> Vec<String> {
    let t_dir = intentd_server::tenant_dir(data_dir, tenant);
    let allowed_scratch = t_dir.join("scratch");
    let mut out = Vec::new();
    let mut stack: Vec<PathBuf> = vec![t_dir.clone()];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && dir == t_dir => continue,
            Err(e) => panic!("census read_dir {}: {e}", dir.display()),
        };
        for entry in entries {
            let entry = entry.expect("census entry");
            let path = entry.path();
            let meta = std::fs::symlink_metadata(&path)
                .unwrap_or_else(|e| panic!("census symlink_metadata {}: {e}", path.display()));
            if meta.file_type().is_dir() {
                if path == allowed_scratch {
                    continue;
                }
                stack.push(path);
            } else {
                out.push(
                    path.strip_prefix(&t_dir)
                        .unwrap_or(&path)
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
    }
    out.sort();
    out
}

fn encode_script_segment(raw: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

async fn http_get(port: u16, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect HTTP listener");
    let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let code = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    (code, body.to_owned())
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

#[track_caller]
#[expect(
    clippy::too_many_arguments,
    reason = "test child harness mirrors orchestrator server env wiring"
)]
fn spawn_default_mode_server_child(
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
        .env_remove(ORCHESTRATOR_STORAGE_MODE_ENV)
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
    intentd_test_support::GuardedChild::spawn(&mut cmd).expect("spawn intentd-server")
}

async fn wait_for_uds_and_ws_port(
    socket_path: &Path,
    child: &mut intentd_test_support::GuardedChild,
    log_path: &Path,
) -> (common::Uds, u16) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(45)),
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
                // timing-guard: poll interval waiting for server UDS + TLS listener startup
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

#[track_caller]
fn make_transport(
    pool: pg::PgPool,
    backend: &Arc<ObjectStorageBackend>,
    cache_root: PathBuf,
) -> Arc<dyn ReposTransport> {
    let mut cfg = InProcessReposConfig::from_env(&cache_root, |_| None).unwrap();
    cfg.cache_root = cache_root;
    cfg.pre_receive_bin = Some(PathBuf::from(env!("CARGO_BIN_EXE_intentd-server")));
    cfg.allow_file_urls_for_tests = true;
    Arc::new(
        InProcessReposTransport::new(pool, backend.object_store(), cfg)
            .expect("init InProcessReposTransport"),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_tenant_migrates_all_repos_and_a7_kinds_with_exact_quota_and_o1_fast_path() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let fs_objects_dir = tmp.path().join("fs-objects");
    // Use a `:`-containing Postgres tenant ID to verify R5 encoding parity end-to-end.
    let tenant = format!("org:team-mig-{}", run_id());
    let t_dir = intentd_server::tenant_dir(&data_dir, &tenant);

    // 1. Seed a legacy SelfHosted tenant with on-disk repos + all 4 A7 kinds.
    let mut legacy = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-legacy",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        None,
    )
    .await
    .expect("open legacy tenant");

    let ws1 = WorkspaceId::from_string(format!("ws-one-{}", run_id()));
    let ws2 = WorkspaceId::from_string(format!("ws-two-{}", run_id()));

    // Build a bare `.repo-cache/acme/widget` repo with an initial commit, then
    // hydrate `ws1` using `objects/info/alternates` pointing at `.repo-cache`
    // (proving migration packs alternate objects before deleting `.repo-cache`!).
    let repo_cache = t_dir.join("workspaces/.repo-cache/acme/widget");
    std::fs::create_dir_all(&repo_cache).unwrap();
    git(&repo_cache, &["init", "--bare", "-q", "-b", "main"]);
    let seed_work = tmp.path().join("seed-work");
    std::fs::create_dir_all(&seed_work).unwrap();
    git(&seed_work, &["init", "-q", "-b", "main"]);
    std::fs::write(seed_work.join("README.md"), b"hello from alternate cache\n").unwrap();
    git(&seed_work, &["add", "README.md"]);
    git(&seed_work, &["commit", "-q", "-m", "initial commit"]);
    git(
        &seed_work,
        &["remote", "add", "origin", &repo_cache.to_string_lossy()],
    );
    git(&seed_work, &["push", "-q", "origin", "main"]);
    let base_sha = git(&seed_work, &["rev-parse", "HEAD"]);

    // Workspace 1 checkout backed by `.repo-cache` alternates + extra local commit & refs.
    let ws1_repo = t_dir.join("workspaces").join(&ws1.0).join("widget");
    std::fs::create_dir_all(ws1_repo.parent().unwrap()).unwrap();
    let clone_out = Command::new("git")
        .args([
            "clone",
            "-q",
            "--shared",
            &repo_cache.to_string_lossy(),
            &ws1_repo.to_string_lossy(),
        ])
        .output()
        .unwrap();
    assert!(clone_out.status.success());
    git(
        &ws1_repo,
        &[
            "remote",
            "set-url",
            "origin",
            "https://github.com/acme/widget.git",
        ],
    );
    git(&ws1_repo, &["checkout", "-q", "-b", "feature-a"]);
    std::fs::write(ws1_repo.join("a.txt"), b"feature a payload\n").unwrap();
    git(&ws1_repo, &["add", "a.txt"]);
    git(&ws1_repo, &["commit", "-q", "-m", "feature a"]);
    let ws1_sha = git(&ws1_repo, &["rev-parse", "HEAD"]);
    git(&ws1_repo, &["tag", "v1.0", &base_sha]);
    for extra_ref in [
        format!("refs/intent/ws/{}/home/head", ws1.0),
        format!("refs/intent/ws/{}/home/wip", ws1.0),
        format!("refs/intent/ws/{}/home/rewritten/r1", ws1.0),
        format!("refs/intent/ws/{}/agents/agent-1/head", ws1.0),
        format!("refs/intent/ws/{}/unapplied/u1", ws1.0),
        format!("refs/intent/ws/{}/orphaned/o1", ws1.0),
    ] {
        git(&ws1_repo, &["update-ref", &extra_ref, &ws1_sha]);
    }

    // Sibling Workspace 2 sharing the SAME GitHub origin URL with its own branch & intent ref.
    let ws2_repo = t_dir.join("workspaces").join(&ws2.0).join("widget");
    std::fs::create_dir_all(ws2_repo.parent().unwrap()).unwrap();
    let clone2 = Command::new("git")
        .args([
            "clone",
            "-q",
            "--shared",
            &repo_cache.to_string_lossy(),
            &ws2_repo.to_string_lossy(),
        ])
        .output()
        .unwrap();
    assert!(clone2.status.success());
    git(
        &ws2_repo,
        &[
            "remote",
            "set-url",
            "origin",
            "https://github.com/acme/widget.git",
        ],
    );
    git(&ws2_repo, &["checkout", "-q", "-b", "feature-b"]);
    std::fs::write(ws2_repo.join("b.txt"), b"feature b payload\n").unwrap();
    git(&ws2_repo, &["add", "b.txt"]);
    git(&ws2_repo, &["commit", "-q", "-m", "feature b"]);
    let ws2_sha = git(&ws2_repo, &["rev-parse", "HEAD"]);
    git(
        &ws2_repo,
        &[
            "update-ref",
            &format!("refs/intent/ws/{}/home/head", ws2.0),
            &ws2_sha,
        ],
    );

    let now = intent_core::now_iso();
    for (id, path, branch) in [
        (&ws1, &ws1_repo, "feature-a"),
        (&ws2, &ws2_repo, "feature-b"),
    ] {
        legacy
            .services()
            .store()
            .insert_workspace(&Workspace {
                id: id.clone(),
                title: format!("Legacy {}", id.0),
                repository_path: Some(path.to_string_lossy().into_owned()),
                worktree_path: Some(path.to_string_lossy().into_owned()),
                repository_owner: Some("acme".into()),
                repository_name: Some("widget".into()),
                branch: branch.into(),
                created_at: now.clone(),
                updated_at: now.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    // A7 kind 1: Workspace attachment + __chief__ attachment (`object_key = None`).
    let ws_att_bytes = b"workspace legacy attachment bytes\n";
    let ws_att_path = ws1_repo.join(".intent/attachments/report.txt");
    std::fs::create_dir_all(ws_att_path.parent().unwrap()).unwrap();
    std::fs::write(&ws_att_path, ws_att_bytes).unwrap();
    legacy
        .services()
        .store()
        .insert_attachment(&AttachmentRecord {
            id: "att-ws-1".into(),
            workspace_id: ws1.clone(),
            file_name: "report.txt".into(),
            mime_type: Some("text/plain".into()),
            size: i64::try_from(ws_att_bytes.len()).unwrap(),
            uploaded_at: now.clone(),
            stored_path: ".intent/attachments/report.txt".into(),
            object_key: None,
            sha256: None,
        })
        .await
        .unwrap();

    let chief_att_bytes = b"%PDF-1.4 chief legacy attachment";
    let chief_att_dir = t_dir.join("chief-cwd/.intent/attachments");
    std::fs::create_dir_all(&chief_att_dir).unwrap();
    std::fs::write(chief_att_dir.join(".gitignore"), "*\n").unwrap();
    std::fs::write(chief_att_dir.join("brief.pdf"), chief_att_bytes).unwrap();
    legacy
        .services()
        .store()
        .insert_attachment(&AttachmentRecord {
            id: "att-chief-1".into(),
            workspace_id: WorkspaceId::chief(),
            file_name: "brief.pdf".into(),
            mime_type: Some("application/pdf".into()),
            size: i64::try_from(chief_att_bytes.len()).unwrap(),
            uploaded_at: now.clone(),
            stored_path: ".intent/attachments/brief.pdf".into(),
            object_key: None,
            sha256: None,
        })
        .await
        .unwrap();

    // A7 kind 2: Note asset + workspace status image with `.meta.json` sidecars.
    let asset_dir = t_dir.join("assets").join(&ws1.0);
    std::fs::create_dir_all(&asset_dir).unwrap();
    let note_png = b"\x89PNG\r\n\x1a\nlegacy-note-asset-bytes";
    std::fs::write(asset_dir.join("diagram.png"), note_png).unwrap();
    std::fs::write(
        asset_dir.join("diagram.png.meta.json"),
        json!({
            "mimeType": "image/png",
            "originalName": "Architecture Diagram.png",
            "createdAt": "2026-12-01T10:00:00Z"
        })
        .to_string(),
    )
    .unwrap();
    let status_webp = b"RIFFxxxxWEBPlegacy-status-image";
    std::fs::write(asset_dir.join("status.webp"), status_webp).unwrap();

    // A7 kind 3: Installed app bundle (with duplicate file content to test dedup quota).
    let app_hash_hex = "aabbccddeeff00112233445566778899";
    let app_bundle_dir = t_dir.join("apps/demo-app").join(app_hash_hex);
    std::fs::create_dir_all(app_bundle_dir.join("assets")).unwrap();
    let manifest_bytes = br#"{"manifestVersion":1,"id":"demo-app","name":"Demo","version":"1.0.0","permissions":{"level":1,"features":[]}}"#;
    let index_bytes = b"<h1>Legacy Migrated App</h1>";
    let dup_bytes = b"shared-duplicate-asset-bytes";
    std::fs::write(app_bundle_dir.join("intent-app.json"), manifest_bytes).unwrap();
    std::fs::write(app_bundle_dir.join("index.html"), index_bytes).unwrap();
    std::fs::write(app_bundle_dir.join("assets/dup1.txt"), dup_bytes).unwrap();
    std::fs::write(app_bundle_dir.join("assets/dup2.txt"), dup_bytes).unwrap();
    legacy
        .services()
        .store()
        .put_app_record(
            "demo-app",
            &json!({
                "id": "demo-app",
                "name": "Demo",
                "version": "1.0.0",
                "bundleHash": format!("sha256:{app_hash_hex}"),
                "installedAt": "2026-12-01T10:00:00Z"
            })
            .to_string(),
            "2026-12-01T10:00:00Z",
        )
        .await
        .unwrap();

    // A7 kind 4: Percent-encoded script output log (+ `.compact` crash leftover).
    let script_id = "script:build.1";
    let script_run_id = "run.001";
    let script_dir = t_dir
        .join("script-output")
        .join(encode_script_segment(&ws1.0))
        .join(encode_script_segment(script_id));
    std::fs::create_dir_all(&script_dir).unwrap();
    let script_log_bytes = b"legacy build line 1\nlegacy build line 2\n";
    std::fs::write(
        script_dir.join(format!("{}.log", encode_script_segment(script_run_id))),
        script_log_bytes,
    )
    .unwrap();
    std::fs::write(script_dir.join("stale.compact"), b"crash leftover").unwrap();

    // Close legacy holder and release its lease cleanly.
    legacy.drain(None).await;
    legacy.fence().fire("upgrade to object mode");
    legacy.stopped().await;
    assert!(legacy.lease().release().await.unwrap());

    // 2. Reopen the SAME tenant in object mode on the SAME data_dir.
    let fs_backend = Arc::new(ObjectStorageBackend::from_fs_dir(
        fs_objects_dir.clone(),
        ObjectStorageLimits::default(),
    ));
    let repos_transport = make_transport(pool.clone(), &fs_backend, data_dir.join("repos-cache"));

    let migrated = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-object-1",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .expect("start-up migration must succeed and open tenant in object mode");

    let svc = migrated.services();

    // Verify durable completion marker.
    assert_eq!(
        svc.store()
            .get_setting(MIGRATION_VERSION_SETTING_KEY)
            .await
            .unwrap()
            .as_deref(),
        Some(MIGRATION_VERSION_CURRENT)
    );

    // Verify both sibling workspaces share ONE repo_id and cleared legacy disk paths.
    let m_ws1 = svc.store().get_workspace(&ws1).await.unwrap();
    let m_ws2 = svc.store().get_workspace(&ws2).await.unwrap();
    let repo_id = m_ws1.repo_id.clone().expect("ws1 repo_id set");
    assert_eq!(m_ws2.repo_id.as_deref(), Some(repo_id.as_str()));
    assert_eq!(m_ws1.repository_path, None);
    assert_eq!(m_ws1.worktree_path, None);
    assert_eq!(m_ws2.repository_path, None);
    assert_eq!(m_ws2.worktree_path, None);

    // Verify ALL refs were migrated into PostgresRefStore (including `.repo-cache` objects).
    let ref_store = PostgresRefStore::new(pg::RepositoryStore::new(pool.clone()));
    let obj_tenant = ObjTenantId::from_postgres_tenant(&tenant).unwrap();
    let refs = ref_store
        .list_refs_by_prefix(&obj_tenant, &repo_id, "")
        .await
        .unwrap();
    let ref_map: std::collections::HashMap<String, String> =
        refs.into_iter().map(|r| (r.name, r.target)).collect();
    assert_eq!(
        ref_map.get("refs/heads/main").map(String::as_str),
        Some(base_sha.as_str())
    );
    assert_eq!(
        ref_map.get("refs/heads/feature-a").map(String::as_str),
        Some(ws1_sha.as_str())
    );
    assert_eq!(
        ref_map.get("refs/heads/feature-b").map(String::as_str),
        Some(ws2_sha.as_str())
    );
    assert_eq!(
        ref_map.get("refs/tags/v1.0").map(String::as_str),
        Some(base_sha.as_str())
    );
    assert_eq!(
        ref_map
            .get(&format!("refs/intent/ws/{}/home/head", ws1.0))
            .map(String::as_str),
        Some(ws1_sha.as_str())
    );
    assert_eq!(
        ref_map
            .get(&format!("refs/intent/ws/{}/home/rewritten/r1", ws1.0))
            .map(String::as_str),
        Some(ws1_sha.as_str())
    );
    assert_eq!(
        ref_map
            .get(&format!("refs/intent/ws/{}/agents/agent-1/head", ws1.0))
            .map(String::as_str),
        Some(ws1_sha.as_str())
    );
    assert_eq!(
        ref_map
            .get(&format!("refs/intent/ws/{}/unapplied/u1", ws1.0))
            .map(String::as_str),
        Some(ws1_sha.as_str())
    );
    assert_eq!(
        ref_map
            .get(&format!("refs/intent/ws/{}/orphaned/o1", ws1.0))
            .map(String::as_str),
        Some(ws1_sha.as_str())
    );
    assert_eq!(
        ref_map
            .get(&format!("refs/intent/ws/{}/home/head", ws2.0))
            .map(String::as_str),
        Some(ws2_sha.as_str())
    );

    // Verify objects from `.repo-cache` alternates actually survived `.repo-cache` deletion
    // by reading the base commit via ReposHost -> GitStorage!
    let repo_host_path = intent_git::node_git::cloud_repo_path(&repo_id);
    let git_storage = svc.repository_host().git_storage();
    let expected_base_oid = git2::Oid::from_str(&base_sha).unwrap();
    let expected_ws1_oid = git2::Oid::from_str(&ws1_sha).unwrap();
    let expected_ws2_oid = git2::Oid::from_str(&ws2_sha).unwrap();
    let (got_base, got_w1, got_w2) = tokio::task::spawn_blocking(move || {
        let repo = git_storage
            .open(&repo_host_path)
            .expect("open migrated repo");
        (
            repo.find_commit_ref("refs/heads/main").unwrap(),
            repo.find_commit_ref("refs/heads/feature-a").unwrap(),
            repo.find_commit_ref("refs/heads/feature-b").unwrap(),
        )
    })
    .await
    .unwrap();
    assert_eq!(got_base, Some(expected_base_oid));
    assert_eq!(got_w1, Some(expected_ws1_oid));
    assert_eq!(got_w2, Some(expected_ws2_oid));

    // Verify A7 kind 1: both attachments read byte-for-byte via ObjectAttachmentBlobs.
    let att_ws = svc.store().get_attachment("att-ws-1").await.unwrap();
    assert!(att_ws.object_key.is_some());
    assert_eq!(
        att_ws.sha256.as_deref(),
        Some(sha256_hex(ws_att_bytes).as_str())
    );
    let got_att_ws = svc
        .attachment_blobs()
        .read_range(&ws1, None, &att_ws, 1024 * 1024, None)
        .await
        .unwrap();
    assert_eq!(got_att_ws.bytes, ws_att_bytes);

    let att_chief = svc.store().get_attachment("att-chief-1").await.unwrap();
    assert!(att_chief.object_key.is_some());
    let got_att_chief = svc
        .attachment_blobs()
        .read_range(&WorkspaceId::chief(), None, &att_chief, 1024 * 1024, None)
        .await
        .unwrap();
    assert_eq!(got_att_chief.bytes, chief_att_bytes);

    // Verify A7 kind 2: note asset + status image read byte-for-byte with metadata.
    let got_diagram = svc.asset_blobs().read(&ws1, "diagram.png").await.unwrap();
    assert_eq!(got_diagram.bytes, note_png);
    assert_eq!(got_diagram.mime_type, "image/png");
    assert_eq!(
        got_diagram.original_name.as_deref(),
        Some("Architecture Diagram.png")
    );
    let got_status = svc.asset_blobs().read(&ws1, "status.webp").await.unwrap();
    assert_eq!(got_status.bytes, status_webp);
    assert_eq!(got_status.mime_type, "image/webp");

    // Verify A7 kind 3: app bundle `bundleFiles` populated + readable via ObjectAppBundles.
    let app_json = svc
        .store()
        .list_app_records()
        .await
        .unwrap()
        .into_iter()
        .find(|j| j.contains("\"demo-app\""))
        .expect("demo-app record");
    let app_val: Value = serde_json::from_str(&app_json).unwrap();
    let bundle_files = app_val["bundleFiles"].as_object().expect("bundleFiles map");
    assert_eq!(bundle_files.len(), 4);
    let idx_sha = bundle_files["index.html"].as_str().unwrap();
    let got_index = svc
        .app_bundles()
        .read_file(
            "demo-app",
            &format!("sha256:{app_hash_hex}"),
            "index.html",
            Some(idx_sha),
        )
        .await
        .unwrap();
    assert_eq!(got_index.as_deref(), Some(index_bytes.as_slice()));

    // Verify A7 kind 4: script output log readable via ObjectScriptOutputArchive.
    let got_log = svc
        .script_output_archive()
        .get_snapshot(&ws1.0, script_id, script_run_id)
        .await
        .unwrap();
    assert_eq!(got_log.as_deref(), Some(script_log_bytes.as_slice()));

    // Verify exact reconciled quota (`dup1.txt` + `dup2.txt` counted ONCE!).
    let expected_usage = (ws_att_bytes.len()
        + chief_att_bytes.len()
        + note_png.len()
        + status_webp.len()
        + manifest_bytes.len()
        + index_bytes.len()
        + dup_bytes.len()
        + script_log_bytes.len()) as u64;
    let obj_store = TenantObjectStore::new(svc.store()).unwrap();
    assert_eq!(obj_store.get_object_usage().await.unwrap(), expected_usage);

    // Verify ObjectOrphanSweepJob sees every migrated object as live (0 deleted).
    let sweep = svc
        .object_storage_maintenance()
        .expect("maintenance wired")
        .sweep_orphan_objects(
            Duration::ZERO,
            SystemTime::now() + DEFAULT_ORPHAN_MIN_AGE + Duration::from_secs(60),
        )
        .await
        .unwrap();
    assert_eq!(
        sweep.deleted, 0,
        "migrated objects must all be referenced: {sweep:?}"
    );
    assert!(sweep.skipped_referenced >= 8);
    assert!(ObjectOrphanSweepJob::default().wanted(svc).await);

    // Verify clean disk census (all legacy directories inside `<tenant_dir>` removed).
    let stray = collect_tenant_stray_files(&data_dir, &tenant);
    assert!(
        stray.is_empty(),
        "expected zero stray legacy files after migration, found: {stray:?}"
    );

    // Verify O(1) fast path on subsequent start-up migration check.
    let fast_report = migrate_tenant_on_startup(MigrationParams {
        pool: &pool,
        store: svc.store(),
        dir: &t_dir,
        scratch: &t_dir.join("scratch"),
        tenant: &tenant,
        lease_epoch: migrated.lease().epoch(),
        fence: migrated.fence(),
        migrate_repos: true,
        migrate_a7: true,
        object_storage: Some(&fs_backend),
    })
    .await
    .unwrap();
    assert!(
        fast_report.fast_path,
        "expected O(1) fast path after marker stamped"
    );

    migrated.drain(None).await;
    common::drop_isolated_db(&db_url, pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mid_migration_crash_and_restart_is_idempotent_with_exact_quota() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let fs_objects_dir = tmp.path().join("fs-objects");
    let tenant = format!("t-mig-crash-{}", run_id());
    let t_dir = intentd_server::tenant_dir(&data_dir, &tenant);

    // 1. Seed a legacy tenant with repo + 2 chief attachments + 2 note assets + app + script log.
    let mut legacy = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-crash-legacy",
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

    let ws1 = WorkspaceId::from_string(format!("ws-crash-{}", run_id()));
    let ws1_repo = t_dir.join("workspaces").join(&ws1.0).join("demo");
    std::fs::create_dir_all(&ws1_repo).unwrap();
    git(&ws1_repo, &["init", "-q", "-b", "main"]);
    git(
        &ws1_repo,
        &[
            "remote",
            "add",
            "origin",
            "https://github.com/acme/crash-demo.git",
        ],
    );
    std::fs::write(ws1_repo.join("file.txt"), b"crash test commit\n").unwrap();
    git(&ws1_repo, &["add", "file.txt"]);
    git(&ws1_repo, &["commit", "-q", "-m", "init"]);
    let commit_sha = git(&ws1_repo, &["rev-parse", "HEAD"]);

    let now = intent_core::now_iso();
    legacy
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: ws1.clone(),
            title: "Crash Retry".into(),
            repository_path: Some(ws1_repo.to_string_lossy().into_owned()),
            worktree_path: Some(ws1_repo.to_string_lossy().into_owned()),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .unwrap();

    let chief_att_dir = t_dir.join("chief-cwd/.intent/attachments");
    std::fs::create_dir_all(&chief_att_dir).unwrap();
    let att1_bytes = b"already-committed chief attachment";
    let att2_bytes = b"remaining chief attachment";
    std::fs::write(chief_att_dir.join("a1.txt"), att1_bytes).unwrap();
    std::fs::write(chief_att_dir.join("a2.txt"), att2_bytes).unwrap();
    legacy
        .services()
        .store()
        .insert_attachment(&AttachmentRecord {
            id: "att-1".into(),
            workspace_id: WorkspaceId::chief(),
            file_name: "a1.txt".into(),
            mime_type: Some("text/plain".into()),
            size: i64::try_from(att1_bytes.len()).unwrap(),
            uploaded_at: now.clone(),
            stored_path: ".intent/attachments/a1.txt".into(),
            object_key: None,
            sha256: None,
        })
        .await
        .unwrap();
    legacy
        .services()
        .store()
        .insert_attachment(&AttachmentRecord {
            id: "att-2".into(),
            workspace_id: WorkspaceId::chief(),
            file_name: "a2.txt".into(),
            mime_type: Some("text/plain".into()),
            size: i64::try_from(att2_bytes.len()).unwrap(),
            uploaded_at: now.clone(),
            stored_path: ".intent/attachments/a2.txt".into(),
            object_key: None,
            sha256: None,
        })
        .await
        .unwrap();

    let asset_dir = t_dir.join("assets").join(&ws1.0);
    std::fs::create_dir_all(&asset_dir).unwrap();
    let asset1 = b"pre-uploaded-before-crash-asset";
    let asset2 = b"unmigrated-asset-2";
    std::fs::write(asset_dir.join("img1.png"), asset1).unwrap();
    std::fs::write(asset_dir.join("img2.png"), asset2).unwrap();

    // Simulate a crash mid-migration:
    // (a) `att-1` was uploaded and its Postgres pointer committed, while `a1.txt` is still on disk.
    let fs_backend = Arc::new(ObjectStorageBackend::from_fs_dir(
        fs_objects_dir.clone(),
        ObjectStorageLimits::default(),
    ));
    let obj_tenant = ObjTenantId::from_postgres_tenant(&tenant).unwrap();
    let tenant_store = TenantStore::new(fs_backend.object_store(), obj_tenant.clone());
    let att1_key = tenant_store
        .key(
            ObjectKind::Attachments,
            &[WorkspaceId::chief().as_str(), "att-1"],
        )
        .unwrap();
    tenant_store
        .put(
            &att1_key,
            PutBody::from_bytes(att1_bytes.to_vec()),
            PutOptions::default().if_none_match_any(),
        )
        .await
        .unwrap();
    let legacy_obj_store = TenantObjectStore::new(legacy.services().store()).unwrap();
    legacy_obj_store
        .set_attachment_object_pointer(
            "att-1",
            att1_key.as_str(),
            &sha256_hex(att1_bytes),
            i64::try_from(att1_bytes.len()).unwrap(),
        )
        .await
        .unwrap();

    // (b) `img1.png` was uploaded to FsObjectStore, but crashed BEFORE inserting `note_assets`.
    let img1_key = tenant_store
        .key(ObjectKind::NoteAssets, &[&ws1.0, "img1.png"])
        .unwrap();
    tenant_store
        .put(
            &img1_key,
            PutBody::from_bytes(asset1.to_vec()),
            PutOptions::default().if_none_match_any(),
        )
        .await
        .unwrap();

    // (c) Repository Tx 1 committed (`repository` row exists for `github.com/acme/crash-demo`),
    //     but crashed BEFORE Tx 2 set `workspace.repo_id`!
    let pre_repo_id = uuid::Uuid::new_v4().to_string();
    let ref_store = PostgresRefStore::new(pg::RepositoryStore::new(pool.clone()));
    let _ = ref_store
        .create_repository_with_initial_state(
            &obj_tenant,
            &EnsureRepository {
                repo_id: pre_repo_id.clone(),
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "crash-demo".into(),
                hub_key: "github.com/acme/crash-demo".into(),
                remote_url: "https://github.com/acme/crash-demo.git".into(),
                default_branch: Some("main".into()),
            },
            None,
            legacy.lease().epoch(),
            &Vec::<NewRepositoryPack>::new(),
            None,
            &[],
        )
        .await
        .unwrap();

    // (d) Corrupt quota counter with a stale number to prove exact reconciliation.
    legacy_obj_store.set_object_usage(999_999).await.unwrap();

    legacy.drain(None).await;
    legacy.fence().fire("simulated mid-migration crash");
    legacy.stopped().await;
    assert!(legacy.lease().release().await.unwrap());

    // 2. Restart in object mode: must recover idempotently!
    let repos_transport = make_transport(pool.clone(), &fs_backend, data_dir.join("repos-cache"));
    let recovered = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-crash-retry",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .expect("restart after mid-migration crash must succeed idempotently");

    let svc = recovered.services();
    // Workspace must reuse `pre_repo_id` (no duplicate repo) and have paths cleared + refs merged.
    let ws = svc.store().get_workspace(&ws1).await.unwrap();
    assert_eq!(ws.repo_id.as_deref(), Some(pre_repo_id.as_str()));
    assert_eq!(ws.repository_path, None);
    assert_eq!(ws.worktree_path, None);
    let refs = ref_store
        .list_refs_by_prefix(&obj_tenant, &pre_repo_id, "")
        .await
        .unwrap();
    assert!(
        refs.iter()
            .any(|r| r.name == "refs/heads/main" && r.target == commit_sha),
        "missing main ref after crash retry: {refs:?}"
    );

    // Both attachments and both note assets read back byte-for-byte.
    let r_att2 = svc.store().get_attachment("att-2").await.unwrap();
    assert_eq!(
        svc.attachment_blobs()
            .read_range(&WorkspaceId::chief(), None, &r_att2, 1024, None)
            .await
            .unwrap()
            .bytes,
        att2_bytes
    );
    assert_eq!(
        svc.asset_blobs()
            .read(&ws1, "img1.png")
            .await
            .unwrap()
            .bytes,
        asset1
    );
    assert_eq!(
        svc.asset_blobs()
            .read(&ws1, "img2.png")
            .await
            .unwrap()
            .bytes,
        asset2
    );

    // Quota must be EXACT (not 999_999 and not double-counted).
    let expected = (att1_bytes.len() + att2_bytes.len() + asset1.len() + asset2.len()) as u64;
    let obj_store = TenantObjectStore::new(svc.store()).unwrap();
    assert_eq!(obj_store.get_object_usage().await.unwrap(), expected);

    // Clean disk census + marker stamped.
    let stray = collect_tenant_stray_files(&data_dir, &tenant);
    assert!(
        stray.is_empty(),
        "expected zero stray tenant files after crash-retry migration, found: {stray:?}"
    );
    assert_eq!(
        svc.store()
            .get_setting(MIGRATION_VERSION_SETTING_KEY)
            .await
            .unwrap()
            .as_deref(),
        Some(MIGRATION_VERSION_CURRENT)
    );

    recovered.drain(None).await;
    common::drop_isolated_db(&db_url, pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_disk_fails_closed_and_releases_lease_and_fence_aborts_cleanly() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let tmp = tempfile::tempdir().unwrap();
    let tenant = format!("t-mig-missing-{}", run_id());
    let fs_backend = Arc::new(ObjectStorageBackend::from_fs_dir(
        tmp.path().join("fs-objects"),
        ObjectStorageLimits::default(),
    ));
    let repos_transport = make_transport(pool.clone(), &fs_backend, tmp.path().join("repos-cache"));

    // Seed an unmigrated workspace pointing to a local path that does NOT exist on the surge pod.
    let old_dir = tmp.path().join("old-pod-data");
    let mut legacy = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &old_dir,
        "srv-old-pod",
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
    let now = intent_core::now_iso();
    legacy
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: WorkspaceId::from_string(format!("ws-surge-{}", run_id())),
            title: "Unmigrated on old pod".into(),
            repository_path: Some("/old-pod-only/workspaces/ws/repo".into()),
            worktree_path: Some("/old-pod-only/workspaces/ws/repo".into()),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now,
            ..Default::default()
        })
        .await
        .unwrap();

    // Also test that a fired TenantFence aborts `migrate_tenant_on_startup` with `NotOwner`.
    let fired_fence = intent_core::tenant_fence::TenantFence::new();
    fired_fence.fire("simulated lease loss");
    let fence_err = migrate_tenant_on_startup(MigrationParams {
        pool: &pool,
        store: legacy.services().store(),
        dir: &intentd_server::tenant_dir(&old_dir, &tenant),
        scratch: &intentd_server::tenant_dir(&old_dir, &tenant).join("scratch"),
        tenant: &tenant,
        lease_epoch: legacy.lease().epoch(),
        fence: &fired_fence,
        migrate_repos: true,
        migrate_a7: true,
        object_storage: Some(&fs_backend),
    })
    .await
    .expect_err("fired fence must abort migration");
    assert!(
        matches!(fence_err, Error::NotOwner(_)),
        "expected Error::NotOwner, got: {fence_err:?}"
    );

    legacy.drain(None).await;
    legacy.fence().fire("release for surge pod");
    legacy.stopped().await;
    assert!(legacy.lease().release().await.unwrap());

    // Brand-new emptyDir surge pod opens in object mode: MUST fail closed and release lease.
    let surge_dir = tmp.path().join("surge-empty-dir");
    let surge_err = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &surge_dir,
        "srv-surge",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(repos_transport),
        Some(fs_backend),
    )
    .await
    .err()
    .expect("surge pod without legacy disk files must fail closed");
    let msg = surge_err.to_string();
    assert!(
        msg.contains(ORCHESTRATOR_STORAGE_MODE_ENV) && msg.contains("legacy"),
        "expected error naming {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy, got: {msg}"
    );

    // Lease was released cleanly: legacy mode can reopen the tenant right away.
    let reopened = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &old_dir,
        "srv-reopen-legacy",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        None,
    )
    .await
    .expect("legacy mode must reopen immediately after surge pod released lease");
    reopened.drain(None).await;
    common::drop_isolated_db(&db_url, pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_process_default_object_mode_migrates_on_startup_and_survives_sigkill() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let work = tempfile::tempdir().unwrap();
    let shared_fs_dir = work.path().join("shared-fs-objects");
    let shared_fs_str = shared_fs_dir.to_string_lossy().into_owned();
    let data_dir_a = work.path().join("data-a");
    let data_dir_b = work.path().join("data-b");
    let secrets_key_bytes = [0x42u8; 32];
    let secrets_key_b64 = base64::engine::general_purpose::STANDARD.encode(secrets_key_bytes);

    let ws = WorkspaceId::from_string(format!("ws-e2e-mig-{}", run_id()));
    let att_bytes = b"e2e legacy attachment payload";
    let asset_bytes = b"\x89PNG\r\n\x1a\ne2e-legacy-asset-payload";
    let script_bytes = b"e2e-legacy-script-log\n";
    let t_dir_a = intentd_server::tenant_dir(&data_dir_a, "default");

    // Phase 0: Seed a legacy "default" tenant on `data_dir_a`.
    let (seed_epoch, commit_sha) = {
        let seed_keyring =
            Arc::new(SecretKeyring::new("k1", &secrets_key_bytes).expect("seed keyring"));
        let mut seed = serve_tenant_with_kind_and_transports(
            pool.clone(),
            "default",
            &data_dir_a,
            "sh-legacy-seed",
            lease_timing(),
            TenantSweepTiming::default(),
            seed_keyring,
            OrchestratorOnly::for_tests(),
            TenantKind::SelfHosted,
            None,
            None,
        )
        .await
        .expect("seed legacy default tenant");

        let ws_repo = t_dir_a.join("workspaces").join(&ws.0).join("app");
        std::fs::create_dir_all(&ws_repo).unwrap();
        git(&ws_repo, &["init", "-q", "-b", "main"]);
        git(
            &ws_repo,
            &[
                "remote",
                "add",
                "origin",
                "https://github.com/acme/e2e-mig.git",
            ],
        );
        std::fs::write(ws_repo.join("README.md"), b"e2e migrated repo\n").unwrap();
        git(&ws_repo, &["add", "README.md"]);
        git(&ws_repo, &["commit", "-q", "-m", "initial"]);
        let sha = git(&ws_repo, &["rev-parse", "HEAD"]);

        let now = intent_core::now_iso();
        seed.services()
            .store()
            .insert_workspace(&Workspace {
                id: ws.clone(),
                title: "E2E Migrated".into(),
                repository_path: Some(ws_repo.to_string_lossy().into_owned()),
                worktree_path: Some(ws_repo.to_string_lossy().into_owned()),
                branch: "main".into(),
                created_at: now.clone(),
                updated_at: now.clone(),
                ..Default::default()
            })
            .await
            .unwrap();

        let att_path = ws_repo.join(".intent/attachments/note.txt");
        std::fs::create_dir_all(att_path.parent().unwrap()).unwrap();
        std::fs::write(&att_path, att_bytes).unwrap();
        seed.services()
            .store()
            .insert_attachment(&AttachmentRecord {
                id: "att-e2e-1".into(),
                workspace_id: ws.clone(),
                file_name: "note.txt".into(),
                mime_type: Some("text/plain".into()),
                size: i64::try_from(att_bytes.len()).unwrap(),
                uploaded_at: now,
                stored_path: ".intent/attachments/note.txt".into(),
                object_key: None,
                sha256: None,
            })
            .await
            .unwrap();

        let asset_dir = t_dir_a.join("assets").join(&ws.0);
        std::fs::create_dir_all(&asset_dir).unwrap();
        std::fs::write(asset_dir.join("shot.png"), asset_bytes).unwrap();

        let script_dir = t_dir_a
            .join("script-output")
            .join(encode_script_segment(&ws.0))
            .join("sc1");
        std::fs::create_dir_all(&script_dir).unwrap();
        std::fs::write(script_dir.join("r1.log"), script_bytes).unwrap();

        let epoch = seed.lease().epoch();
        seed.drain(None).await;
        seed.fence().fire("hand off to upgraded process");
        seed.stopped().await;
        assert!(seed.lease().release().await.unwrap());
        (epoch, sha)
    };

    // Phase 1: Spawn real `intentd-server` holder 1 with `INTENTD_ORCHESTRATOR_STORAGE_MODE`
    // UNSET (default = object) on `data_dir_a` + shared `INTENTD_OBJECTS_FS_DIR`.
    let sock_first = work.path().join("holder1.sock");
    let tls_first = work.path().join("holder1-tls");
    let log_first = work.path().join("holder1.log");
    let env_first = [(FS_DIR_ENV, shared_fs_str.as_str())];
    let mut holder_first = spawn_default_mode_server_child(
        &db_url,
        "mig-holder-1",
        &data_dir_a,
        &sock_first,
        &tls_first,
        &log_first,
        &secrets_key_b64,
        &env_first,
    );
    let epoch_first = common::wait_for_child_lease_claim(
        &pool,
        "default",
        "mig-holder-1",
        seed_epoch,
        Duration::from_secs(45),
        &mut holder_first,
        &log_first,
    )
    .await;
    assert!(epoch_first > seed_epoch);
    let (uds_first, port_first) =
        wait_for_uds_and_ws_port(&sock_first, &mut holder_first, &log_first).await;
    let (code_first, body_first) = http_get(port_first, "/ready").await;
    assert_eq!(code_first, 200, "unexpected /ready: {body_first}");
    assert!(
        body_first.contains("\"objectStorage\":\"ok\""),
        "expected objectStorage ok in /ready, got: {body_first}"
    );

    // Verify holder 1 migrated and cleaned legacy dirs on `data_dir_a`.
    assert!(
        !t_dir_a.join("workspaces").exists()
            && !t_dir_a.join("assets").exists()
            && !t_dir_a.join("script-output").exists(),
        "holder 1 must clean legacy directories after migration"
    );

    // Phase 2: SIGKILL holder 1, wipe `data_dir_a`, start holder 2 on empty `data_dir_b`.
    drop(uds_first);
    holder_first.kill_tree().expect("SIGKILL holder 1");
    let _ = holder_first.wait();
    std::fs::remove_dir_all(&data_dir_a).unwrap();

    let sock_second = work.path().join("holder2.sock");
    let tls_second = work.path().join("holder2-tls");
    let log_second = work.path().join("holder2.log");
    let claim_wait_secs = (LEASE_TTL.as_secs() + 30).to_string();
    let env_second = [
        (FS_DIR_ENV, shared_fs_str.as_str()),
        (intentd_server::CLAIM_WAIT_ENV, claim_wait_secs.as_str()),
    ];
    let mut holder_second = spawn_default_mode_server_child(
        &db_url,
        "mig-holder-2",
        &data_dir_b,
        &sock_second,
        &tls_second,
        &log_second,
        &secrets_key_b64,
        &env_second,
    );
    let epoch_second = common::wait_for_child_lease_claim(
        &pool,
        "default",
        "mig-holder-2",
        epoch_first,
        LEASE_TTL + Duration::from_secs(30),
        &mut holder_second,
        &log_second,
    )
    .await;
    assert!(epoch_second > epoch_first);
    let (mut uds_second, port_second) =
        wait_for_uds_and_ws_port(&sock_second, &mut holder_second, &log_second).await;
    let (code_second, body_second) = http_get(port_second, "/ready").await;
    assert_eq!(code_second, 200, "unexpected /ready: {body_second}");
    assert!(
        body_second.contains("\"objectStorage\":\"ok\""),
        "expected objectStorage ok in /ready, got: {body_second}"
    );

    // Read migrated note asset via holder 2's UDS RPC to prove failover parity!
    let read_asset = common::result(
        &uds_second
            .rpc(
                1,
                "note.readAsset",
                json!({ "workspaceId": ws.0, "asset": "shot.png" }),
            )
            .await,
    )
    .clone();
    assert_eq!(
        read_asset["data"].as_str(),
        Some(
            base64::engine::general_purpose::STANDARD
                .encode(asset_bytes)
                .as_str()
        )
    );

    // Verify migrated workspace has cleared paths over RPC and repo_id + refs intact in Postgres.
    let ws_get = common::result(
        &uds_second
            .rpc(2, "workspace.get", json!({ "workspaceId": ws.0 }))
            .await,
    )
    .clone();
    let ws_obj = ws_get.get("workspace").unwrap_or(&ws_get);
    assert!(ws_obj["repositoryPath"].is_null(), "{ws_get}");
    assert!(ws_obj["worktreePath"].is_null(), "{ws_get}");
    let repo_id: String =
        sqlx::query_scalar("SELECT repo_id FROM workspace WHERE tenant_id = 'default' AND id = $1")
            .bind(&ws.0)
            .fetch_one(&pool)
            .await
            .expect("read migrated workspace.repo_id from Postgres");

    let ref_store = PostgresRefStore::new(pg::RepositoryStore::new(pool.clone()));
    let obj_tenant = ObjTenantId::from_postgres_tenant("default").unwrap();
    let refs = ref_store
        .list_refs_by_prefix(&obj_tenant, &repo_id, "refs/heads/main")
        .await
        .unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].target, commit_sha);

    // Read migrated attachment via holder 2's UDS RPC.
    let att_info = common::result(
        &uds_second
            .rpc(
                3,
                "file.getAttachmentInfo",
                json!({ "attachmentId": "att-e2e-1" }),
            )
            .await,
    )
    .clone();
    assert_eq!(att_info["exists"], true);
    let read_att = common::result(
        &uds_second
            .rpc(
                4,
                "file.read",
                json!({
                    "workspaceId": ws.0,
                    "path": ".intent/attachments/note.txt",
                }),
            )
            .await,
    )
    .clone();
    assert_eq!(read_att.as_str().unwrap().as_bytes(), att_bytes);

    drop(uds_second);
    holder_second.kill_tree().expect("stop holder 2");
    let _ = holder_second.wait();

    // Expire holder 2's lease so our verification handle can open immediately and
    // verify the migrated script output snapshot against the shared FsObjectStore.
    sqlx::query(
        "UPDATE lease SET expires_at = now() - interval '10 seconds' \
         WHERE tenant_id = 'default' AND scope = 'tenant' AND lease_key = ''",
    )
    .execute(&pool)
    .await
    .unwrap();

    let verify_backend = Arc::new(ObjectStorageBackend::from_fs_dir(
        shared_fs_dir,
        ObjectStorageLimits::default(),
    ));
    let verify_served = serve_tenant_with_kind_and_transports(
        pool.clone(),
        "default",
        &data_dir_b,
        "sh-verify-script",
        lease_timing(),
        TenantSweepTiming::default(),
        Arc::new(SecretKeyring::new("k1", &secrets_key_bytes).unwrap()),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        Some(verify_backend),
    )
    .await
    .unwrap();
    let got_script = verify_served
        .services()
        .script_output_archive()
        .get_snapshot(&ws.0, "sc1", "r1")
        .await
        .unwrap();
    assert_eq!(got_script.as_deref(), Some(script_bytes.as_slice()));
    verify_served.drain(None).await;
    common::drop_isolated_db(&db_url, pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dirty_worktree_staged_unstaged_and_untracked_fails_closed_preserving_disk() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let fs_backend = Arc::new(ObjectStorageBackend::from_fs_dir(
        tmp.path().join("fs-objects"),
        ObjectStorageLimits::default(),
    ));
    let repos_transport = make_transport(pool.clone(), &fs_backend, data_dir.join("repos-cache"));
    let tenant = format!("t-mig-dirty-{}", run_id());
    let t_dir = intentd_server::tenant_dir(&data_dir, &tenant);

    let ws = WorkspaceId::from_string(format!("ws-dirty-{}", run_id()));
    let ws_repo = t_dir.join("workspaces").join(&ws.0).join("app");
    std::fs::create_dir_all(&ws_repo).unwrap();
    git(&ws_repo, &["init", "-q", "-b", "main"]);
    git(
        &ws_repo,
        &[
            "remote",
            "add",
            "origin",
            "https://github.com/acme/dirty-check.git",
        ],
    );
    std::fs::write(ws_repo.join(".gitignore"), b".env\nignored-data/\n*.ign\n").unwrap();
    std::fs::write(ws_repo.join("tracked.txt"), b"clean v1\n").unwrap();
    git(&ws_repo, &["add", ".gitignore", "tracked.txt"]);
    git(&ws_repo, &["commit", "-q", "-m", "initial"]);

    let mut legacy = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-dirty-seed",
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
    let now = intent_core::now_iso();
    legacy
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: ws.clone(),
            title: "Dirty".into(),
            repository_path: Some(ws_repo.to_string_lossy().into_owned()),
            worktree_path: Some(ws_repo.to_string_lossy().into_owned()),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now,
            ..Default::default()
        })
        .await
        .unwrap();
    legacy.drain(None).await;
    legacy.fence().fire("seed done");
    legacy.stopped().await;
    assert!(legacy.lease().release().await.unwrap());

    // 1. Untracked file must fail closed and preserve source directory.
    let untracked_file = ws_repo.join("wip-untracked.txt");
    std::fs::write(&untracked_file, b"do not lose me").unwrap();
    let err_untracked = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-dirty-1",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .err()
    .expect("untracked file must fail closed");
    assert!(
        err_untracked
            .to_string()
            .contains("uncommitted or untracked")
            && err_untracked
                .to_string()
                .contains(ORCHESTRATOR_STORAGE_MODE_ENV),
        "unexpected error: {err_untracked}"
    );
    assert!(untracked_file.exists(), "untracked file must be preserved");
    std::fs::remove_file(&untracked_file).unwrap();

    // 2. Unstaged modification to tracked file must fail closed.
    std::fs::write(ws_repo.join("tracked.txt"), b"unstaged edit\n").unwrap();
    let err_unstaged = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-dirty-2",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .err()
    .expect("unstaged edit must fail closed");
    assert!(
        err_unstaged
            .to_string()
            .contains("uncommitted or untracked"),
        "unexpected error: {err_unstaged}"
    );
    assert_eq!(
        std::fs::read(ws_repo.join("tracked.txt")).unwrap(),
        b"unstaged edit\n"
    );
    std::fs::write(ws_repo.join("tracked.txt"), b"clean v1\n").unwrap();

    // 3. Staged (index-only) change must fail closed.
    let staged_file = ws_repo.join("staged.txt");
    std::fs::write(&staged_file, b"staged content\n").unwrap();
    git(&ws_repo, &["add", "staged.txt"]);
    let err_staged = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-dirty-3",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .err()
    .expect("staged file must fail closed");
    assert!(
        err_staged.to_string().contains("uncommitted or untracked"),
        "unexpected error: {err_staged}"
    );
    assert!(staged_file.exists(), "staged file must be preserved");

    // 4. Unreferenced stray file inside `.intent/attachments/` must also fail closed.
    git(&ws_repo, &["commit", "-q", "-m", "commit staged"]);
    let stray_att = ws_repo.join(".intent/attachments/unreferenced.bin");
    std::fs::create_dir_all(stray_att.parent().unwrap()).unwrap();
    std::fs::write(&stray_att, b"stray").unwrap();
    let err_stray_att = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-dirty-4",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .err()
    .expect("unreferenced workspace attachment file must fail closed");
    assert!(
        err_stray_att
            .to_string()
            .contains("unreferenced legacy entry"),
        "unexpected error: {err_stray_att}"
    );
    assert!(stray_att.exists());
    std::fs::remove_file(&stray_att).unwrap();

    // 5. Ignored user files (`.env` and `ignored-data/local.db` matching committed
    // `.gitignore`) MUST fail closed and preserve the files on disk! Also seed a
    // chief attachment row and prove hoisted Pre-pass fails before any A7 write.
    let mut seed_att = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-dirty-att-seed",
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
    seed_att
        .services()
        .store()
        .insert_attachment(&AttachmentRecord {
            id: "att-dirty-prepass".into(),
            workspace_id: WorkspaceId::chief(),
            file_name: "keep.txt".into(),
            mime_type: Some("text/plain".into()),
            size: 8,
            uploaded_at: intent_core::now_iso(),
            stored_path: ".intent/attachments/keep.txt".into(),
            object_key: None,
            sha256: None,
        })
        .await
        .unwrap();
    seed_att.drain(None).await;
    seed_att.fence().fire("seed att");
    seed_att.stopped().await;
    assert!(seed_att.lease().release().await.unwrap());
    let chief_att_dir = t_dir.join("chief-cwd/.intent/attachments");
    std::fs::create_dir_all(&chief_att_dir).unwrap();
    std::fs::write(chief_att_dir.join("keep.txt"), b"chief-a7").unwrap();

    let ignored_env = ws_repo.join(".env");
    let ignored_db = ws_repo.join("ignored-data/local.db");
    let ignored_nested = ws_repo.join("ignored-data/nested/extra.db");
    std::fs::create_dir_all(ignored_nested.parent().unwrap()).unwrap();
    std::fs::write(&ignored_env, b"API_SECRET=keep-me\n").unwrap();
    std::fs::write(&ignored_db, b"sqlite-data").unwrap();
    std::fs::write(&ignored_nested, b"nested-data").unwrap();
    for idx in 1..=5 {
        std::fs::write(ws_repo.join(format!("extra-{idx}.ign")), b"ign").unwrap();
    }
    let err_ignored = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-dirty-5",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .err()
    .expect("ignored user files in worktree must fail closed");
    let err_ignored_msg = err_ignored.to_string();
    assert!(
        err_ignored_msg.contains("ignored local files")
            && err_ignored_msg.contains(".env")
            && err_ignored_msg.contains("(+2 more)")
            && !err_ignored_msg.contains("ignored-data/local.db")
            && err_ignored_msg.contains(ORCHESTRATOR_STORAGE_MODE_ENV),
        "unexpected error: {err_ignored_msg}"
    );
    assert_eq!(
        std::fs::read(&ignored_env).unwrap(),
        b"API_SECRET=keep-me\n"
    );
    assert_eq!(std::fs::read(&ignored_db).unwrap(), b"sqlite-data");
    // Verify hoisted pre-pass prevented any A7 pointer write on dirty/ignored failure.
    let att_obj_key: Option<String> = sqlx::query_scalar(
        "SELECT object_key FROM attachments WHERE tenant_id = $1 AND id = 'att-dirty-prepass'",
    )
    .bind(&tenant)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        att_obj_key, None,
        "hoisted repo pre-pass must fail before committing any A7 attachment pointers"
    );
    std::fs::remove_file(&ignored_env).unwrap();
    for idx in 1..=5 {
        std::fs::remove_file(ws_repo.join(format!("extra-{idx}.ign"))).unwrap();
    }
    // Verify collapsed directory entry appears cleanly when it is the sole ignored item.
    let err_ignored_dir = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-dirty-5b",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .err()
    .expect("ignored directory must fail closed");
    let err_ignored_dir_msg = err_ignored_dir.to_string();
    assert!(
        err_ignored_dir_msg.contains("ignored-data/")
            && !err_ignored_dir_msg.contains("ignored-data/local.db"),
        "expected collapsed directory entry without per-file enumeration, got: {err_ignored_dir_msg}"
    );
    std::fs::remove_dir_all(ws_repo.join("ignored-data")).unwrap();

    // 6. Customized `.intent/.gitignore` MUST fail closed; verbatim daemon
    // boilerplate `.intent/.gitignore` MUST migrate cleanly (even when root
    // `.gitignore` ignores `.intent/` wholesale, while `.intent/extra.txt`
    // still fails closed).
    let intent_gitignore = ws_repo.join(".intent/.gitignore");
    std::fs::create_dir_all(intent_gitignore.parent().unwrap()).unwrap();
    std::fs::write(&intent_gitignore, b"# custom user rule\nsecret.txt\n").unwrap();
    let err_custom_gi = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-dirty-6",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .err()
    .expect("customized .intent/.gitignore must fail closed");
    assert!(
        err_custom_gi
            .to_string()
            .contains("uncommitted or untracked"),
        "unexpected error: {err_custom_gi}"
    );
    assert!(intent_gitignore.exists());

    // Replace with verbatim daemon boilerplate `.intent/.gitignore`, add
    // `.intent/` to root `.gitignore`, and verify an extra ignored file inside
    // `.intent/` still fails closed before removing it to confirm clean migration.
    std::fs::write(
        &intent_gitignore,
        intent_services::repo_config::REPO_INTENT_GITIGNORE,
    )
    .unwrap();
    std::fs::write(
        ws_repo.join(".gitignore"),
        b".env\nignored-data/\n*.ign\n.intent/\n",
    )
    .unwrap();
    git(&ws_repo, &["add", ".gitignore"]);
    git(&ws_repo, &["commit", "-q", "-m", "ignore .intent"]);
    let intent_extra = ws_repo.join(".intent/extra-local.txt");
    std::fs::write(&intent_extra, b"keep").unwrap();
    let err_intent_extra = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-dirty-6b",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .err()
    .expect("extra ignored file inside .intent/ must fail closed");
    assert!(
        err_intent_extra
            .to_string()
            .contains(".intent/extra-local.txt"),
        "unexpected error: {err_intent_extra}"
    );
    std::fs::remove_file(&intent_extra).unwrap();

    let migrated = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-dirty-ok",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(repos_transport),
        Some(fs_backend),
    )
    .await
    .expect("clean worktree with daemon boilerplate .intent/.gitignore must migrate");
    assert!(migrated
        .services()
        .store()
        .get_workspace(&ws)
        .await
        .unwrap()
        .repo_id
        .is_some());
    assert!(migrated
        .services()
        .store()
        .get_attachment("att-dirty-prepass")
        .await
        .unwrap()
        .object_key
        .is_some());
    migrated.drain(None).await;
    common::drop_isolated_db(&db_url, pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sibling_divergent_and_fast_forward_refs_and_conflicting_ws_ref() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let fs_backend = Arc::new(ObjectStorageBackend::from_fs_dir(
        tmp.path().join("fs-objects"),
        ObjectStorageLimits::default(),
    ));
    let repos_transport = make_transport(pool.clone(), &fs_backend, data_dir.join("repos-cache"));
    let tenant = format!("t-mig-siblings-{}", run_id());
    let t_dir = intentd_server::tenant_dir(&data_dir, &tenant);

    // Build a shared base repo, then clone 3 sibling checkouts with the SAME origin:
    // - ws1: `refs/heads/main` -> first_commit
    // - ws2: `refs/heads/main` -> diverged_commit (diverged from first_commit!)
    // - ws3: `refs/heads/main` -> fast_forward_commit (fast-forward descendant of first_commit!)
    let seed_bare = tmp.path().join("origin.git");
    std::fs::create_dir_all(&seed_bare).unwrap();
    git(&seed_bare, &["init", "--bare", "-q", "-b", "main"]);

    let ws1 = WorkspaceId::from_string(format!("ws-sib-1-{}", run_id()));
    let ws2 = WorkspaceId::from_string(format!("ws-sib-2-{}", run_id()));
    let ws3 = WorkspaceId::from_string(format!("ws-sib-3-{}", run_id()));

    let repo1 = t_dir.join("workspaces").join(&ws1.0).join("shared");
    std::fs::create_dir_all(&repo1).unwrap();
    git(&repo1, &["init", "-q", "-b", "main"]);
    std::fs::write(repo1.join("base.txt"), b"base\n").unwrap();
    git(&repo1, &["add", "base.txt"]);
    git(&repo1, &["commit", "-q", "-m", "base"]);
    git(
        &repo1,
        &["remote", "add", "origin", seed_bare.to_str().unwrap()],
    );
    git(&repo1, &["push", "-q", "origin", "main"]);

    let repo2 = t_dir.join("workspaces").join(&ws2.0).join("shared");
    git(
        tmp.path(),
        &[
            "clone",
            "-q",
            seed_bare.to_str().unwrap(),
            repo2.to_str().unwrap(),
        ],
    );

    // Advance ws1 on main -> first_commit.
    std::fs::write(repo1.join("a.txt"), b"commit a\n").unwrap();
    git(&repo1, &["add", "a.txt"]);
    git(&repo1, &["commit", "-q", "-m", "commit a"]);
    let first_commit = git(&repo1, &["rev-parse", "HEAD"]);

    // Clone ws3 FROM ws1 so fast_forward_commit is a strict fast-forward descendant of first_commit.
    let repo3 = t_dir.join("workspaces").join(&ws3.0).join("shared");
    git(
        tmp.path(),
        &[
            "clone",
            "-q",
            repo1.to_str().unwrap(),
            repo3.to_str().unwrap(),
        ],
    );
    std::fs::write(repo3.join("ff.txt"), b"commit ff\n").unwrap();
    git(&repo3, &["add", "ff.txt"]);
    git(&repo3, &["commit", "-q", "-m", "commit ff"]);
    let fast_forward_commit = git(&repo3, &["rev-parse", "HEAD"]);

    // Advance ws2 independently on main -> diverged_commit (diverged from first_commit AND fast_forward_commit!).
    std::fs::write(repo2.join("b.txt"), b"commit b\n").unwrap();
    git(&repo2, &["add", "b.txt"]);
    git(&repo2, &["commit", "-q", "-m", "commit b"]);
    let diverged_commit = git(&repo2, &["rev-parse", "HEAD"]);

    // Give all 3 checkouts the exact same GitHub origin so they merge into ONE repo_id.
    for r in [&repo1, &repo2, &repo3] {
        git(
            r,
            &[
                "remote",
                "set-url",
                "origin",
                "https://github.com/acme/shared-conflict.git",
            ],
        );
    }

    let mut legacy = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-sib-seed",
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
    for (idx, (ws, path)) in [(&ws1, &repo1), (&ws2, &repo2), (&ws3, &repo3)]
        .into_iter()
        .enumerate()
    {
        let ts = format!("2026-01-01T00:00:0{idx}Z");
        legacy
            .services()
            .store()
            .insert_workspace(&Workspace {
                id: ws.clone(),
                title: format!("Sibling {idx}"),
                repository_path: Some(path.to_string_lossy().into_owned()),
                worktree_path: Some(path.to_string_lossy().into_owned()),
                branch: "main".into(),
                created_at: ts.clone(),
                updated_at: ts,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    legacy.drain(None).await;
    legacy.fence().fire("seed siblings");
    legacy.stopped().await;
    assert!(legacy.lease().release().await.unwrap());

    let migrated = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-sib-mig",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .expect("sibling migration must preserve diverged and fast-forward commits");

    let svc = migrated.services();
    let r1 = svc
        .store()
        .get_workspace(&ws1)
        .await
        .unwrap()
        .repo_id
        .unwrap();
    let r2 = svc
        .store()
        .get_workspace(&ws2)
        .await
        .unwrap()
        .repo_id
        .unwrap();
    let r3 = svc
        .store()
        .get_workspace(&ws3)
        .await
        .unwrap()
        .repo_id
        .unwrap();
    assert_eq!(r1, r2);
    assert_eq!(r1, r3);

    let ref_store = PostgresRefStore::new(pg::RepositoryStore::new(pool.clone()));
    let obj_tenant = ObjTenantId::from_postgres_tenant(&tenant).unwrap();
    let refs = ref_store
        .list_refs_by_prefix(&obj_tenant, &r1, "")
        .await
        .unwrap();
    let ref_map: std::collections::HashMap<String, String> =
        refs.into_iter().map(|r| (r.name, r.target)).collect();

    // `refs/heads/main` fast-forwarded from first_commit -> fast_forward_commit, AND ws2's
    // diverged `diverged_commit` is durably preserved under `refs/intent/ws/<ws2>/migrated/refs/heads/main`!
    assert_eq!(
        ref_map.get("refs/heads/main").map(String::as_str),
        Some(fast_forward_commit.as_str())
    );
    let preserved_b_ref = format!("refs/intent/ws/{}/migrated/refs/heads/main", ws2.0);
    assert_eq!(
        ref_map.get(&preserved_b_ref).map(String::as_str),
        Some(diverged_commit.as_str()),
        "diverged sibling commit must be preserved: {ref_map:?}"
    );

    // Confirm first_commit, diverged_commit, AND fast_forward_commit are all readable after `workspaces/` deletion!
    let repo_host_path = intent_git::node_git::cloud_repo_path(&r1);
    let git_storage = svc.repository_host().git_storage();
    let first_oid = git2::Oid::from_str(&first_commit).unwrap();
    let diverged_oid = git2::Oid::from_str(&diverged_commit).unwrap();
    let fast_forward_oid = git2::Oid::from_str(&fast_forward_commit).unwrap();
    let preserved_ref_clone = preserved_b_ref.clone();
    let (got_ff, got_diverged, first_found) = tokio::task::spawn_blocking(move || {
        let repo = git_storage.open(&repo_host_path).unwrap();
        let ff = repo.find_commit_ref("refs/heads/main").unwrap();
        let div = repo.find_commit_ref(&preserved_ref_clone).unwrap();
        let has_first = repo.find_commit(first_oid).is_ok();
        (ff, div, has_first)
    })
    .await
    .unwrap();
    assert_eq!(got_ff, Some(fast_forward_oid));
    assert_eq!(got_diverged, Some(diverged_oid));
    assert!(
        first_found,
        "first_commit must remain reachable via fast_forward_commit"
    );
    migrated.drain(None).await;

    // Case C: conflicting `refs/intent/ws/*` across siblings MUST fail closed!
    let conflict_tenant = format!("t-mig-wsref-conflict-{}", run_id());
    let conflict_data_dir = tmp.path().join("conflict-data");
    let conflict_tenant_dir = intentd_server::tenant_dir(&conflict_data_dir, &conflict_tenant);
    let cw1 = WorkspaceId::from_string(format!("ws-c1-{}", run_id()));
    let cw2 = WorkspaceId::from_string(format!("ws-c2-{}", run_id()));
    let cr1 = conflict_tenant_dir
        .join("workspaces")
        .join(&cw1.0)
        .join("r");
    let cr2 = conflict_tenant_dir
        .join("workspaces")
        .join(&cw2.0)
        .join("r");
    for (r, msg) in [(&cr1, "one"), (&cr2, "two")] {
        std::fs::create_dir_all(r).unwrap();
        git(r, &["init", "-q", "-b", "main"]);
        git(
            r,
            &[
                "remote",
                "add",
                "origin",
                "https://github.com/acme/wsref-conflict.git",
            ],
        );
        std::fs::write(r.join("x.txt"), msg.as_bytes()).unwrap();
        git(r, &["add", "x.txt"]);
        git(r, &["commit", "-q", "-m", msg]);
        let sha = git(r, &["rev-parse", "HEAD"]);
        git(r, &["update-ref", "refs/intent/ws/shared/home/head", &sha]);
    }
    let mut c_legacy = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &conflict_tenant,
        &conflict_data_dir,
        "srv-c-seed",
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
    for (idx, (ws, path)) in [(&cw1, &cr1), (&cw2, &cr2)].into_iter().enumerate() {
        let ts = format!("2026-01-01T00:00:0{idx}Z");
        c_legacy
            .services()
            .store()
            .insert_workspace(&Workspace {
                id: ws.clone(),
                title: format!("C{idx}"),
                repository_path: Some(path.to_string_lossy().into_owned()),
                worktree_path: Some(path.to_string_lossy().into_owned()),
                branch: "main".into(),
                created_at: ts.clone(),
                updated_at: ts,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    c_legacy.drain(None).await;
    c_legacy.fence().fire("seed conflict");
    c_legacy.stopped().await;
    assert!(c_legacy.lease().release().await.unwrap());

    let c_err = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &conflict_tenant,
        &conflict_data_dir,
        "srv-c-mig",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(repos_transport),
        Some(fs_backend),
    )
    .await
    .err()
    .expect("conflicting refs/intent/ws/* must fail closed");
    assert!(
        c_err.to_string().contains("conflicting workspace ref"),
        "unexpected error: {c_err}"
    );
    assert!(
        cr2.exists(),
        "source workspaces must stay intact when ref conflict fails closed"
    );

    common::drop_isolated_db(&db_url, pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retired_workspaces_plain_folders_clones_and_downgrade_reupgrade() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let fs_backend = Arc::new(ObjectStorageBackend::from_fs_dir(
        tmp.path().join("fs-objects"),
        ObjectStorageLimits::default(),
    ));
    let repos_transport = make_transport(pool.clone(), &fs_backend, data_dir.join("repos-cache"));
    let tenant = format!("t-mig-edge-{}", run_id());
    let t_dir = intentd_server::tenant_dir(&data_dir, &tenant);

    // 1. Seed:
    // - Retired workspace whose checkout was ALREADY removed (matches retire.rs!).
    // - Retired workspace whose checkout is STILL on disk.
    // - Active workspace with `worktree_path = Some("")` and `repository_path = Some(repo)`.
    // - Plain-folder workspace outside `<tenant_dir>/workspaces`.
    // - Leftover `workspaces/clones/stale-clone` directory (crash-retry case).
    let ws_ret_gone = WorkspaceId::from_string(format!("ws-ret-gone-{}", run_id()));
    let ws_ret_disk = WorkspaceId::from_string(format!("ws-ret-disk-{}", run_id()));
    let ws_empty_wt = WorkspaceId::from_string(format!("ws-empty-wt-{}", run_id()));
    let ws_plain_ext = WorkspaceId::from_string(format!("ws-plain-ext-{}", run_id()));

    let ret_disk_repo = t_dir.join("workspaces").join(&ws_ret_disk.0).join("old");
    let empty_wt_repo = t_dir.join("workspaces").join(&ws_empty_wt.0).join("repo");
    for (r, slug) in [
        (&ret_disk_repo, "acme/ret-disk"),
        (&empty_wt_repo, "acme/empty-wt"),
    ] {
        std::fs::create_dir_all(r).unwrap();
        git(r, &["init", "-q", "-b", "main"]);
        git(
            r,
            &[
                "remote",
                "add",
                "origin",
                &format!("https://github.com/{slug}.git"),
            ],
        );
        std::fs::write(r.join("f.txt"), slug.as_bytes()).unwrap();
        git(r, &["add", "f.txt"]);
        git(r, &["commit", "-q", "-m", "init"]);
    }
    let ext_plain_dir = tmp.path().join("external-plain-folder");
    std::fs::create_dir_all(&ext_plain_dir).unwrap();
    std::fs::write(ext_plain_dir.join("notes.txt"), b"external").unwrap();

    // Leftover `workspaces/clones/` dir (as if a workspace under `workspaces/clones/` crashed after Tx 2).
    let clones_leftover = t_dir.join("workspaces/clones/already-migrated");
    std::fs::create_dir_all(&clones_leftover).unwrap();
    std::fs::write(clones_leftover.join("leftover"), b"ok").unwrap();

    let mut legacy = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-edge-seed",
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
    let now = intent_core::now_iso();
    legacy
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: ws_ret_gone.clone(),
            title: "Retired Gone".into(),
            status: WorkspaceStatus::Retired,
            repository_path: Some(
                t_dir
                    .join("workspaces")
                    .join(&ws_ret_gone.0)
                    .join("deleted-by-retire")
                    .to_string_lossy()
                    .into_owned(),
            ),
            worktree_path: Some(
                t_dir
                    .join("workspaces")
                    .join(&ws_ret_gone.0)
                    .join("deleted-by-retire")
                    .to_string_lossy()
                    .into_owned(),
            ),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    legacy
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: ws_ret_disk.clone(),
            title: "Retired On Disk".into(),
            status: WorkspaceStatus::Retired,
            repository_path: Some(ret_disk_repo.to_string_lossy().into_owned()),
            worktree_path: Some(ret_disk_repo.to_string_lossy().into_owned()),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    legacy
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: ws_empty_wt.clone(),
            title: "Empty Worktree Path".into(),
            repository_path: Some(empty_wt_repo.to_string_lossy().into_owned()),
            worktree_path: Some(String::new()),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    legacy
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: ws_plain_ext.clone(),
            title: "External Plain Folder".into(),
            plain_folder: true,
            repository_path: Some(ext_plain_dir.to_string_lossy().into_owned()),
            worktree_path: Some(ext_plain_dir.to_string_lossy().into_owned()),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    legacy.drain(None).await;
    legacy.fence().fire("seed edge");
    legacy.stopped().await;
    assert!(legacy.lease().release().await.unwrap());

    // Upgrade to object mode: MUST succeed cleanly!
    let mut migrated = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-edge-mig",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .expect(
        "retired, empty worktree_path, external plain_folder, and clones/ must migrate cleanly",
    );

    let svc = migrated.services();
    let r_gone = svc.store().get_workspace(&ws_ret_gone).await.unwrap();
    assert_eq!(r_gone.repo_id, None);
    assert_eq!(r_gone.repository_path, None);
    assert_eq!(r_gone.worktree_path, None);

    let r_disk = svc.store().get_workspace(&ws_ret_disk).await.unwrap();
    assert!(r_disk.repo_id.is_some());
    assert_eq!(r_disk.repository_path, None);
    assert_eq!(r_disk.worktree_path, None);

    let r_empty = svc.store().get_workspace(&ws_empty_wt).await.unwrap();
    assert!(r_empty.repo_id.is_some());
    assert_eq!(r_empty.repository_path, None);
    assert_eq!(r_empty.worktree_path, None);

    assert!(
        ext_plain_dir.join("notes.txt").exists(),
        "external plain folder untouched"
    );
    assert!(collect_tenant_stray_files(&data_dir, &tenant).is_empty());
    assert_eq!(
        svc.store()
            .get_setting(MIGRATION_VERSION_SETTING_KEY)
            .await
            .unwrap()
            .as_deref(),
        Some(MIGRATION_VERSION_CURRENT)
    );

    migrated.drain(None).await;
    migrated.fence().fire("test downgrade");
    migrated.stopped().await;
    assert!(migrated.lease().release().await.unwrap());

    // 2. Downgrade to legacy mode: MUST clear `storage.objectMigrationVersion`
    // so new legacy data written while downgraded is migrated on re-upgrade!
    let mut downgraded = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-edge-downgrade",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        None,
    )
    .await
    .expect("downgrade to legacy must succeed");
    assert_eq!(
        downgraded
            .services()
            .store()
            .get_setting(MIGRATION_VERSION_SETTING_KEY)
            .await
            .unwrap(),
        None,
        "legacy open must clear migration marker for safe downgrade-then-upgrade"
    );
    let new_att_bytes = b"written while downgraded to legacy";
    let chief_att_dir = t_dir.join("chief-cwd/.intent/attachments");
    std::fs::create_dir_all(&chief_att_dir).unwrap();
    std::fs::write(chief_att_dir.join("after-downgrade.txt"), new_att_bytes).unwrap();
    downgraded
        .services()
        .store()
        .insert_attachment(&AttachmentRecord {
            id: "att-after-downgrade".into(),
            workspace_id: WorkspaceId::chief(),
            file_name: "after-downgrade.txt".into(),
            mime_type: Some("text/plain".into()),
            size: i64::try_from(new_att_bytes.len()).unwrap(),
            uploaded_at: now,
            stored_path: ".intent/attachments/after-downgrade.txt".into(),
            object_key: None,
            sha256: None,
        })
        .await
        .unwrap();
    downgraded.drain(None).await;
    downgraded.fence().fire("re-upgrade");
    downgraded.stopped().await;
    assert!(downgraded.lease().release().await.unwrap());

    let reupgraded = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-edge-reupgrade",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(repos_transport),
        Some(fs_backend),
    )
    .await
    .expect("re-upgrade after downgrade must migrate new legacy attachment");
    let att_row = reupgraded
        .services()
        .store()
        .get_attachment("att-after-downgrade")
        .await
        .unwrap();
    assert!(att_row.object_key.is_some());
    let got_bytes = reupgraded
        .services()
        .attachment_blobs()
        .read_range(&WorkspaceId::chief(), None, &att_row, 1024, None)
        .await
        .unwrap();
    assert_eq!(got_bytes.bytes, new_att_bytes);
    reupgraded.drain(None).await;

    common::drop_isolated_db(&db_url, pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn script_output_mismatch_stale_row_stray_app_and_internal_plain_folder_fail_closed() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let tmp = tempfile::tempdir().unwrap();
    let fs_backend = Arc::new(ObjectStorageBackend::from_fs_dir(
        tmp.path().join("fs-objects"),
        ObjectStorageLimits::default(),
    ));

    // Case A & B: existing script_output_snapshot row whose object is missing
    // (stale row hazard) OR has mismatched content must fail closed and preserve `.log`!
    let tenant = format!("t-mig-script-fail-{}", run_id());
    let data_dir = tmp.path().join("data-script");
    let t_dir = intentd_server::tenant_dir(&data_dir, &tenant);
    let ws = WorkspaceId::from_string(format!("ws-scr-{}", run_id()));
    let local_bytes = b"real local script output\n";

    let mut legacy = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-scr-seed",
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
    let obj_tenant = ObjTenantId::from_postgres_tenant(&tenant).unwrap();
    let tenant_store = TenantStore::new(fs_backend.object_store(), obj_tenant);
    let expected_key = tenant_store
        .key(ObjectKind::ScriptOutput, &[&ws.0, "sc1", "r1", "1.log"])
        .unwrap();
    let obj_store = TenantObjectStore::new(legacy.services().store()).unwrap();
    // Seed a `seq = 1` row pointing to an object that DOES NOT EXIST in FsObjectStore.
    obj_store
        .move_script_output_snapshot(&ScriptOutputSnapshotRecord {
            workspace_id: ws.clone(),
            script_id: "sc1".into(),
            run_id: "r1".into(),
            seq: 1,
            bytes: i64::try_from(local_bytes.len()).unwrap(),
            object_key: expected_key.as_str().to_owned(),
            updated_at: intent_core::now_iso(),
        })
        .await
        .unwrap();
    legacy.drain(None).await;
    legacy.fence().fire("seed stale snapshot");
    legacy.stopped().await;
    assert!(legacy.lease().release().await.unwrap());

    // Write the legacy on-disk script log AFTER closing the legacy holder so
    // background sweepers on the seed handle cannot remove it before migration.
    let log_dir = t_dir.join("script-output").join(&ws.0).join("sc1");
    std::fs::create_dir_all(&log_dir).unwrap();
    let log_path = log_dir.join("r1.log");
    std::fs::write(&log_path, local_bytes).unwrap();

    let missing_err = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-scr-missing",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .err()
    .expect("existing script_output_snapshot pointing to missing object must fail closed");
    assert!(
        missing_err
            .to_string()
            .contains("refusing to delete local log"),
        "unexpected error: {missing_err}"
    );
    assert!(
        log_path.exists(),
        "local .log must NOT be deleted on failure"
    );

    // Upload WRONG content of the SAME byte length at `expected_key`: MUST still fail closed!
    let wrong_bytes = b"XXXX local script output\n";
    assert_eq!(wrong_bytes.len(), local_bytes.len());
    tenant_store
        .put(
            &expected_key,
            PutBody::from_bytes(wrong_bytes.to_vec()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let mismatch_err = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-scr-mismatch",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .err()
    .expect("script_output_snapshot with mismatched content digest must fail closed");
    assert!(
        mismatch_err
            .to_string()
            .contains("refusing to delete local log"),
        "unexpected error: {mismatch_err}"
    );
    assert!(
        log_path.exists(),
        "local .log must NOT be deleted on digest mismatch"
    );

    // Case C: unreferenced stray directory under `<tenant_dir>/apps/` must fail closed.
    let app_tenant = format!("t-mig-app-stray-{}", run_id());
    let app_data = tmp.path().join("data-app-stray");
    let stray_app_dir = intentd_server::tenant_dir(&app_data, &app_tenant).join("apps/unknown-app");
    std::fs::create_dir_all(&stray_app_dir).unwrap();
    std::fs::write(stray_app_dir.join("data.txt"), b"keep").unwrap();
    let app_err = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &app_tenant,
        &app_data,
        "srv-app-stray",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .err()
    .expect("unreferenced app directory must fail closed");
    assert!(
        app_err.to_string().contains("unreferenced app directory"),
        "unexpected error: {app_err}"
    );
    assert!(stray_app_dir.join("data.txt").exists());

    // Case D: plain-folder workspace with files INSIDE `<tenant_dir>/workspaces/` must fail closed.
    let plain_tenant = format!("t-mig-plain-in-{}", run_id());
    let plain_data = tmp.path().join("data-plain");
    let plain_t_dir = intentd_server::tenant_dir(&plain_data, &plain_tenant);
    let plain_ws = WorkspaceId::from_string(format!("ws-plain-in-{}", run_id()));
    let plain_ws_dir = plain_t_dir.join("workspaces").join(&plain_ws.0);
    std::fs::create_dir_all(&plain_ws_dir).unwrap();
    std::fs::write(plain_ws_dir.join("user.txt"), b"precious").unwrap();
    let mut plain_legacy = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &plain_tenant,
        &plain_data,
        "srv-plain-seed",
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
    let now = intent_core::now_iso();
    plain_legacy
        .services()
        .store()
        .insert_workspace(&Workspace {
            id: plain_ws.clone(),
            title: "Internal Plain".into(),
            plain_folder: true,
            repository_path: Some(plain_ws_dir.to_string_lossy().into_owned()),
            worktree_path: Some(plain_ws_dir.to_string_lossy().into_owned()),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now,
            ..Default::default()
        })
        .await
        .unwrap();
    plain_legacy.drain(None).await;
    plain_legacy.fence().fire("seed plain");
    plain_legacy.stopped().await;
    assert!(plain_legacy.lease().release().await.unwrap());

    let repos_transport = make_transport(pool.clone(), &fs_backend, plain_data.join("repos-cache"));
    let plain_err = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &plain_tenant,
        &plain_data,
        "srv-plain-mig",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(repos_transport),
        Some(fs_backend),
    )
    .await
    .err()
    .expect("plain-folder workspace with files inside workspaces/ must fail closed");
    assert!(
        plain_err.to_string().contains("plain-folder workspace"),
        "unexpected error: {plain_err}"
    );
    assert!(
        plain_ws_dir.join("user.txt").exists(),
        "plain-folder user files must NOT be deleted"
    );

    common::drop_isolated_db(&db_url, pool).await;
}
