//! End-to-end tests for T1: importing a workspace transfer archive carrying
//! `git/repo.bundle` directly into the repository service (`intentd-repos` or
//! `InProcessReposTransport`) on an object-mode orchestrator with head
//! execution disabled (`allow_head_execution == false`), without spawning any
//! `git` subprocess or writing any checkout on the orchestrator pod.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL`; skipped without
//! the URL unless `INTENT_STORE_REQUIRE_PG=1`.

#![cfg(all(unix, feature = "postgres"))]

mod common;
mod lease_timing;

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use intent_core::{
    with_caller, Caller, Error, HostRole, PrincipalId, TenantKind, WorkspaceApi as _,
    WorkspaceCreate, WorkspaceId,
};
use intent_git::node_git::{cloud_repo_path, AgentRemote, GitServiceSession};
use intent_object_store::{FsObjectStore, ObjectStore};
use intent_repo_engine::{EngineConfig, PostgresRefStore, RepoEngine};
use intent_services::retention::TenantSweepTiming;
use intent_services::{EventBus, Services, SubscriptionFilter};
use intent_store::postgres::{
    self as pg, PgPool, RepositoryStore, SecretKeyring, TenantId as PgTenantId,
};
use intent_store::{OrchestratorOnly, Store};
use intentd_repos::api::{serve_internal_h2, ReposApiState, ReposBackend};
use intentd_repos::backend::EngineBackend;
use intentd_repos::config::LimitsConfig;
use intentd_repos::metrics::ReposMetrics;
use intentd_repos::tls::{repos_tls_config, PEER_ROLE_REPOS, PEER_ROLE_SERVER};
use intentd_server::object_storage::{
    ObjectStorageBackend, DEFAULT_QUOTA_BYTES, DEFAULT_STAGING_BUDGET_BYTES,
};
use intentd_server::repos::{
    InProcessReposConfig, InProcessReposTransport, ReposServiceClient, ReposTransport,
};
use intentd_server::serve::{
    serve_tenant_with_kind_and_repos, serve_tenant_with_kind_and_repos_transport,
    serve_tenant_with_kind_and_transports,
};
use lease_timing::lease_timing;
use serde_json::Value;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;

async fn pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let pool = pg::connect(&url, 8).await.expect("connect");
    pg::migrate(&pool).await.expect("migrate");
    Some(pool)
}

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x55; 32]).unwrap())
}

fn owner() -> Caller {
    Caller::Wire {
        principal_id: PrincipalId("t1-test-owner".into()),
        host_role: HostRole::Owner,
    }
}

#[track_caller]
fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Transfer Test")
        .env("GIT_AUTHOR_EMAIL", "transfer@example.com")
        .env("GIT_COMMITTER_NAME", "Transfer Test")
        .env("GIT_COMMITTER_EMAIL", "transfer@example.com")
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// Temporarily replaces `PATH` with a directory containing a failing spy `git`
/// script that records any invocation to `log_file` and exits 99. Restores the
/// original `PATH` on drop.
struct NoGitPathGuard {
    previous_path: Option<std::ffi::OsString>,
    _dir: tempfile::TempDir,
    log_file: PathBuf,
}

impl NoGitPathGuard {
    fn activate() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let log_file = dir.path().join("git-invocations.log");
        let git_bin = dir.path().join("git");
        let script = format!(
            "#!/bin/sh\necho \"$@\" >> \"{}\"\nexit 99\n",
            log_file.display()
        );
        std::fs::write(&git_bin, script).unwrap();
        std::fs::set_permissions(&git_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let previous_path = std::env::var_os("PATH");
        // Safety: each integration test runs in its own process under nextest,
        // and this guard is held strictly during the single-threaded test phase.
        #[expect(unsafe_code)]
        unsafe {
            std::env::set_var("PATH", dir.path());
        }
        Self {
            previous_path,
            _dir: dir,
            log_file,
        }
    }

    #[track_caller]
    fn assert_zero_git_invocations(&self) {
        if let Ok(content) = std::fs::read_to_string(&self.log_file) {
            panic!("expected ZERO git subprocesses during import, but git was invoked:\n{content}");
        }
    }
}

impl Drop for NoGitPathGuard {
    fn drop(&mut self) {
        #[expect(unsafe_code)]
        unsafe {
            match &self.previous_path {
                Some(v) => std::env::set_var("PATH", v),
                None => std::env::remove_var("PATH"),
            }
        }
    }
}

fn generate_mtls_certs() -> (String, String, String, String, String) {
    let mut ca_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::new(ca_params, ca_key);

    let mut repos_p = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    repos_p
        .subject_alt_names
        .push(rcgen::SanType::URI(PEER_ROLE_REPOS.try_into().unwrap()));
    let repos_key = rcgen::KeyPair::generate().unwrap();
    let repos_cert = repos_p.signed_by(&repos_key, &issuer).unwrap();

    let mut srv_p = rcgen::CertificateParams::new(vec!["server".to_owned()]).unwrap();
    srv_p
        .subject_alt_names
        .push(rcgen::SanType::URI(PEER_ROLE_SERVER.try_into().unwrap()));
    let srv_key = rcgen::KeyPair::generate().unwrap();
    let srv_cert = srv_p.signed_by(&srv_key, &issuer).unwrap();

    (
        ca_cert.pem(),
        repos_cert.pem(),
        repos_key.serialize_pem(),
        srv_cert.pem(),
        srv_key.serialize_pem(),
    )
}

fn write_git_bridge(dir: &Path) -> PathBuf {
    let bridge = dir.join("bridge.py");
    let script = r"import os, selectors, socket, sys
port = int(os.environ['INTENT_TEST_GIT_PORT'])
sock = socket.create_connection(('127.0.0.1', port))
sock.setblocking(False)
stdin_fd, stdout_fd = sys.stdin.fileno(), sys.stdout.fileno()
os.set_blocking(stdin_fd, False)
sel = selectors.DefaultSelector()
sel.register(stdin_fd, selectors.EVENT_READ, 'in')
sel.register(sock, selectors.EVENT_READ, 'sock')
sock_open = True
while sock_open:
    for key, _ in sel.select():
        if key.data == 'in':
            try:
                chunk = os.read(stdin_fd, 65536)
            except BlockingIOError:
                continue
            if not chunk:
                sel.unregister(stdin_fd)
                try:
                    sock.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
            else:
                sock.setblocking(True)
                try:
                    sock.sendall(chunk)
                except OSError:
                    sock_open = False
                finally:
                    sock.setblocking(False)
        else:
            try:
                chunk = sock.recv(65536)
            except BlockingIOError:
                continue
            if not chunk:
                sel.unregister(sock)
                sock_open = False
            else:
                v = memoryview(chunk)
                while v:
                    try:
                        n = os.write(stdout_fd, v)
                        v = v[n:]
                    except BlockingIOError:
                        pass
";
    std::fs::write(&bridge, script).expect("write bridge.py");
    bridge
}

async fn run_git_over_stream(
    repo_dir: &Path,
    bridge: &Path,
    git_args: &[&str],
    session: GitServiceSession,
) -> std::process::Output {
    let GitServiceSession::Stream(mut stream) = session else {
        panic!("expected GitServiceSession::Stream for repository-service workspace");
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let pump = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.expect("accept bridge tcp");
        let (mut tcp_read, mut tcp_write) = tcp.into_split();

        let to_service = tokio::spawn(async move {
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                match tcp_read.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if stream.stdin.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = stream.stdin.shutdown().await;
        });

        let from_service = tokio::spawn(async move {
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                match stream.stdout.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if tcp_write.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = tcp_write.shutdown().await;
        });

        let finish_ok = stream.finish.await.expect("stream finish");
        let _ = to_service.await;
        let _ = from_service.await;
        finish_ok
    });

    let repo_dir_owned = repo_dir.to_path_buf();
    let bridge_owned = bridge.to_path_buf();
    let args_owned: Vec<String> = git_args.iter().map(|s| (*s).to_owned()).collect();
    let output = tokio::task::spawn_blocking(move || {
        Command::new("git")
            .current_dir(&repo_dir_owned)
            .args(&args_owned)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("INTENT_TEST_GIT_PORT", port.to_string())
            .env("GIT_SSH_VARIANT", "simple")
            .env(
                "GIT_SSH_COMMAND",
                format!("python3 {}", bridge_owned.display()),
            )
            .output()
            .expect("run git over stream")
    })
    .await
    .unwrap();
    let finish_ok = pump.await.expect("bridge pump");
    assert!(
        finish_ok,
        "remote git stream reported failure (stderr: {})",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

struct ExportedArchive {
    manifest: Value,
    archive_size: u64,
    archive_sha: String,
    chunks: Vec<(u64, String)>,
}

/// Export a workspace from a real `SQLite` `intentd` (`Services`) via the real
/// `workspace.export.start` / `workspace.export.read` / `workspace.export.finalize`
/// methods.
async fn export_from_sqlite(
    source_svc: &Services,
    source_bus: &EventBus,
    ws_id: &WorkspaceId,
) -> ExportedArchive {
    let mut rx = source_bus.subscribe(SubscriptionFilter::default());
    let exported = with_caller(owner(), source_svc.workspace_export_start(ws_id.clone()))
        .await
        .expect("workspace_export_start");
    let export_id = exported["exportId"].as_str().unwrap().to_owned();

    let (archive_size, archive_sha, manifest) = tokio::time::timeout(common::wait(), async {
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
        let part = with_caller(
            owner(),
            source_svc.workspace_export_read(export_id.clone(), seq),
        )
        .await
        .expect("workspace_export_read");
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
        source_svc.workspace_export_finalize(export_id, false, None),
    )
    .await
    .expect("workspace_export_finalize");

    ExportedArchive {
        manifest,
        archive_size,
        archive_sha,
        chunks,
    }
}

/// Run `workspace.import.begin` / `chunk` / `commit` against `target_svc`.
async fn import_into_target(
    target_svc: &Services,
    archive: &ExportedArchive,
) -> intent_core::Result<Value> {
    let begun = with_caller(
        owner(),
        target_svc.workspace_import_begin(
            archive.manifest.clone(),
            archive.archive_size,
            archive.archive_sha.clone(),
        ),
    )
    .await?;
    let import_id = begun["importId"].as_str().unwrap().to_owned();
    for (seq, data) in &archive.chunks {
        with_caller(
            owner(),
            target_svc.workspace_import_chunk(import_id.clone(), *seq, data.clone()),
        )
        .await?;
    }
    with_caller(owner(), target_svc.workspace_import_commit(import_id)).await
}

#[track_caller]
fn assert_no_checkout_under(workspaces_root: &Path, expect_empty_staging: bool) {
    if !workspaces_root.exists() {
        return;
    }
    for entry in std::fs::read_dir(workspaces_root).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        if name == ".import-staging" {
            if expect_empty_staging {
                // Staging directory should be empty after a committed import.
                let remaining: Vec<_> = std::fs::read_dir(entry.path())
                    .unwrap()
                    .map(|e| e.unwrap().file_name())
                    .collect();
                assert!(
                    remaining.is_empty(),
                    "expected empty .import-staging after commit, found {remaining:?}"
                );
            }
            continue;
        }
        panic!(
            "unexpected local checkout entry under orchestrator workspaces_root: {}",
            entry.path().display()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_export_imports_into_external_repos_service_without_spawning_git() {
    let Some(pool) = pool().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();

    // 1. Seed a real SQLite desktop `intentd` with two workspaces sharing the
    //    same portable GitHub remote (`https://github.com/acme/transfer-e2e.git`).
    let sqlite_db = dir.path().join("source.db");
    let sqlite_store = Store::open(&sqlite_db).await.expect("open sqlite store");
    let source_bus = EventBus::new(sqlite_store.clone());
    let source_ws_root = dir.path().join("source-workspaces");
    std::fs::create_dir_all(&source_ws_root).unwrap();
    let source_svc = intent_app::compose(
        Services::new_isolated(sqlite_store)
            .with_workspaces_root(source_ws_root.clone())
            .with_event_bus(source_bus.clone()),
    );

    // Build repo 1 with base branch `main`, feature branch `feat/transfer-e2e`
    // (2 commits), portable `origin` + tracking ref, and dirty WIP files.
    let repo1_dir = dir.path().join("src-repo-1");
    std::fs::create_dir_all(&repo1_dir).unwrap();
    git(&repo1_dir, &["init", "--initial-branch=main"]);
    std::fs::write(repo1_dir.join("README.md"), "base commit\n").unwrap();
    git(&repo1_dir, &["add", "README.md"]);
    git(&repo1_dir, &["commit", "-m", "initial base"]);
    let c0 = git(&repo1_dir, &["rev-parse", "HEAD"]);
    git(
        &repo1_dir,
        &[
            "remote",
            "add",
            "origin",
            "https://github.com/acme/transfer-e2e.git",
        ],
    );
    git(&repo1_dir, &["update-ref", "refs/remotes/origin/main", &c0]);
    git(&repo1_dir, &["checkout", "-b", "feat/transfer-e2e"]);
    std::fs::write(repo1_dir.join("feature.txt"), "commit 1\n").unwrap();
    git(&repo1_dir, &["add", "feature.txt"]);
    git(&repo1_dir, &["commit", "-m", "feature step 1"]);
    let c1 = git(&repo1_dir, &["rev-parse", "HEAD"]);
    std::fs::write(repo1_dir.join("feature.txt"), "commit 2\n").unwrap();
    git(&repo1_dir, &["add", "feature.txt"]);
    git(&repo1_dir, &["commit", "-m", "feature step 2"]);
    let c2 = git(&repo1_dir, &["rev-parse", "HEAD"]);
    // Dirty working tree: one staged file + one untracked WIP file.
    std::fs::write(repo1_dir.join("staged.txt"), "staged work\n").unwrap();
    git(&repo1_dir, &["add", "staged.txt"]);
    std::fs::write(repo1_dir.join("wip.txt"), "untracked wip\n").unwrap();

    let ws1 = with_caller(
        owner(),
        source_svc.create_workspace(
            WorkspaceCreate {
                title: Some("Transfer E2E 1".into()),
                repository_path: Some(repo1_dir.to_string_lossy().into_owned()),
                worktree_path: Some(repo1_dir.to_string_lossy().into_owned()),
                branch: Some("feat/transfer-e2e".into()),
                base_ref: Some("main".into()),
                base_commit_sha: Some(c0.clone()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("create ws1 in sqlite")
    .workspace;
    let archive1 = export_from_sqlite(&source_svc, &source_bus, &ws1.id).await;

    // Build repo 2 sharing the exact same portable remote on a second branch.
    let repo2_dir = dir.path().join("src-repo-2");
    git(
        dir.path(),
        &[
            "clone",
            "--branch",
            "main",
            repo1_dir.to_str().unwrap(),
            repo2_dir.to_str().unwrap(),
        ],
    );
    git(
        &repo2_dir,
        &[
            "remote",
            "set-url",
            "origin",
            "https://github.com/acme/transfer-e2e.git",
        ],
    );
    git(&repo2_dir, &["checkout", "-b", "feat/second-ws"]);
    std::fs::write(repo2_dir.join("second.txt"), "second workspace\n").unwrap();
    git(&repo2_dir, &["add", "second.txt"]);
    git(&repo2_dir, &["commit", "-m", "second ws commit"]);
    let c3 = git(&repo2_dir, &["rev-parse", "HEAD"]);

    let ws2 = with_caller(
        owner(),
        source_svc.create_workspace(
            WorkspaceCreate {
                title: Some("Transfer E2E 2".into()),
                repository_path: Some(repo2_dir.to_string_lossy().into_owned()),
                worktree_path: Some(repo2_dir.to_string_lossy().into_owned()),
                branch: Some("feat/second-ws".into()),
                base_ref: Some("main".into()),
                base_commit_sha: Some(c0.clone()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("create ws2 in sqlite")
    .workspace;
    let archive2 = export_from_sqlite(&source_svc, &source_bus, &ws2.id).await;

    // 2. Start real `intentd-repos` HTTP/2 mTLS service backed by Postgres + FsObjectStore.
    let object_store: Arc<dyn ObjectStore> =
        Arc::new(FsObjectStore::new(dir.path().join("objects")));
    let (ca_pem, repos_cert, repos_key, srv_cert, srv_key) = generate_mtls_certs();
    let server_tls = repos_tls_config(&repos_cert, &repos_key, &ca_pem).expect("repos tls");
    let ref_store = Arc::new(PostgresRefStore::new(RepositoryStore::new(pool.clone())));
    let engine_cfg = EngineConfig::new(
        dir.path().join("repos-cache"),
        std::env::current_exe().unwrap(),
    );
    let engine = Arc::new(RepoEngine::new(ref_store, engine_cfg).expect("init RepoEngine"));
    let backend: Arc<dyn ReposBackend> = Arc::new(EngineBackend::new(
        engine,
        object_store,
        LimitsConfig::default(),
        None,
    ));
    let api_state = Arc::new(ReposApiState::new(
        backend,
        LimitsConfig::default(),
        Arc::new(ReposMetrics::new()),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let repos_addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let repos_task = tokio::spawn(serve_internal_h2(
        listener,
        server_tls,
        api_state,
        async move {
            let _ = stop_rx.wait_for(|v| *v).await;
        },
    ));

    let client_tls =
        intent_transport::build_internal_client_tls_config(&srv_cert, &srv_key, &ca_pem)
            .expect("client tls");
    let repos_client = Arc::new(
        ReposServiceClient::new(
            &format!("https://localhost:{}", repos_addr.port()),
            client_tls,
        )
        .expect("build ReposServiceClient"),
    );

    // 3. Start an object-mode SelfHosted orchestrator with head execution OFF (default).
    let tenant = format!("t-t1-ext-{}", run_id());
    let orch_data = dir.path().join("orch-data");
    std::fs::create_dir_all(&orch_data).unwrap();
    let mut served = serve_tenant_with_kind_and_repos_transport(
        pool.clone(),
        &tenant,
        &orch_data,
        "srv-t1-ext",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_client) as Arc<dyn ReposTransport>),
    )
    .await
    .expect("serve object-mode self-hosted orchestrator");

    let target_svc = served.services();
    assert!(
        !target_svc.host_isolation_policy().allow_head_execution,
        "head execution must be OFF by default on self-hosted orchestrator"
    );
    assert!(
        !target_svc.repository_host().holds_local_mirror(),
        "object-mode orchestrator must use repository service (holds_local_mirror == false)"
    );

    // 4. Import BOTH archives while `PATH` points exclusively to our failing spy `git`.
    let (imported1, imported2) = {
        let no_git = NoGitPathGuard::activate();
        let imp1 = import_into_target(target_svc, &archive1)
            .await
            .expect("import archive1 into external intentd-repos without git");
        let imp2 = import_into_target(target_svc, &archive2)
            .await
            .expect("import archive2 into external intentd-repos without git");
        no_git.assert_zero_git_invocations();
        (imp1, imp2)
    };

    // 5. Verify workspace rows in Postgres.
    let imported_ws1 = target_svc
        .store()
        .get_workspace(&ws1.id)
        .await
        .expect("get imported ws1");
    let repo_id1 = imported_ws1
        .repo_id
        .clone()
        .expect("ws1 repo_id must be set");
    assert_eq!(imported1["workspace"]["id"].as_str(), Some(ws1.id.as_str()));
    assert!(imported_ws1.repository_path.is_none());
    assert!(imported_ws1.worktree_path.is_none());
    assert_eq!(imported_ws1.branch, "feat/transfer-e2e");
    assert_eq!(imported_ws1.base_ref.as_deref(), Some("main"));
    assert_eq!(imported_ws1.base_commit_sha.as_deref(), Some(c0.as_str()));
    assert_eq!(imported_ws1.repository_owner.as_deref(), Some("acme"));
    assert_eq!(
        imported_ws1.repository_name.as_deref(),
        Some("transfer-e2e")
    );

    let imported_ws2 = target_svc
        .store()
        .get_workspace(&ws2.id)
        .await
        .expect("get imported ws2");
    assert_eq!(imported2["workspace"]["id"].as_str(), Some(ws2.id.as_str()));
    assert_eq!(
        imported_ws2.repo_id.as_deref(),
        Some(repo_id1.as_str()),
        "second workspace for the same portable remote must reuse the same repo_id"
    );
    assert!(imported_ws2.repository_path.is_none());
    assert!(imported_ws2.worktree_path.is_none());
    assert_eq!(imported_ws2.branch, "feat/second-ws");

    // Verify ZERO checkout files landed under the orchestrator's workspaces_root.
    assert_no_checkout_under(
        &orch_data.join("tenants").join(&tenant).join("workspaces"),
        true,
    );

    // 6. Inspect refs in Postgres `repository_ref` via RepositoryStore.
    let repo_store = RepositoryStore::new(pool.clone());
    let pg_tenant = PgTenantId::new(&tenant).unwrap();
    let refs = repo_store
        .list_refs_by_prefix(&pg_tenant, &repo_id1, "")
        .await
        .expect("list refs");
    let ref_map: std::collections::BTreeMap<String, String> =
        refs.into_iter().map(|r| (r.name, r.target)).collect();
    assert_eq!(
        ref_map.get("HEAD").map(String::as_str),
        Some("ref: refs/heads/main")
    );
    assert_eq!(
        ref_map.get("refs/heads/main").map(String::as_str),
        Some(c0.as_str())
    );
    assert_eq!(
        ref_map
            .get("refs/heads/feat/transfer-e2e")
            .map(String::as_str),
        Some(c2.as_str()),
        "workspace branch must point to clean commit c2, not WIP snapshot"
    );
    assert_eq!(
        ref_map.get("refs/heads/feat/second-ws").map(String::as_str),
        Some(c3.as_str()),
        "second workspace branch must be added without clobbering existing branches"
    );
    assert_eq!(
        ref_map.get("refs/remotes/origin/main").map(String::as_str),
        Some(c0.as_str())
    );
    assert_eq!(
        ref_map
            .get(&format!("refs/intent/ws/{}/home/head", ws1.id.0))
            .map(String::as_str),
        Some(c2.as_str())
    );
    let wip_sha = ref_map
        .get(&format!("refs/intent/ws/{}/home/wip", ws1.id.0))
        .expect("dirty workspace must record home/wip ref")
        .clone();
    assert_ne!(wip_sha, c2, "WIP ref must point to the snapshot commit");
    assert_eq!(
        ref_map
            .get(&format!("refs/intent/ws/{}/home/head", ws2.id.0))
            .map(String::as_str),
        Some(c3.as_str())
    );

    // 7. Fetch branches + full commit history + WIP snapshot from `intentd-repos`
    //    via real `git fetch` over `open_forge_upload_pack_session` and
    //    `open_upload_pack_session`.
    let bridge = write_git_bridge(dir.path());
    let verify_repo = dir.path().join("verify-fetch");
    std::fs::create_dir_all(&verify_repo).unwrap();
    git(&verify_repo, &["init", "--bare"]);

    let cloud_path = cloud_repo_path(&repo_id1);
    let forge_session = target_svc
        .repository_host()
        .open_forge_upload_pack_session(&cloud_path)
        .await
        .expect("open forge upload-pack session");
    let fetch_out = run_git_over_stream(
        &verify_repo,
        &bridge,
        &[
            "fetch",
            "ssh://unused/repo",
            "+refs/heads/*:refs/heads/*",
            "+refs/remotes/origin/*:refs/remotes/origin/*",
        ],
        forge_session,
    )
    .await;
    assert!(
        fetch_out.status.success(),
        "forge fetch failed: {}",
        String::from_utf8_lossy(&fetch_out.stderr)
    );
    assert_eq!(git(&verify_repo, &["rev-parse", "refs/heads/main"]), c0);
    assert_eq!(
        git(&verify_repo, &["rev-parse", "refs/heads/feat/transfer-e2e"]),
        c2
    );
    assert_eq!(
        git(
            &verify_repo,
            &["rev-parse", "refs/heads/feat/transfer-e2e~1"]
        ),
        c1
    );
    assert_eq!(
        git(&verify_repo, &["rev-parse", "refs/heads/feat/second-ws"]),
        c3
    );

    let home_remote = AgentRemote::home(&ws1.id.0, "home-1").expect("build home remote");
    let home_session = target_svc
        .repository_host()
        .open_upload_pack_session(&cloud_path, &home_remote)
        .await
        .expect("open home upload-pack session");
    let home_fetch = run_git_over_stream(
        &verify_repo,
        &bridge,
        &[
            "fetch",
            "ssh://unused/repo",
            &format!(
                "+refs/intent/ws/{0}/home/*:refs/intent/ws/{0}/home/*",
                ws1.id.0
            ),
        ],
        home_session,
    )
    .await;
    assert!(
        home_fetch.status.success(),
        "home fetch failed: {}",
        String::from_utf8_lossy(&home_fetch.stderr)
    );
    assert_eq!(
        git(
            &verify_repo,
            &[
                "rev-parse",
                &format!("refs/intent/ws/{}/home/wip^", ws1.id.0)
            ]
        ),
        c2
    );
    assert_eq!(
        git(&verify_repo, &["show", &format!("{wip_sha}:wip.txt")]),
        "untracked wip"
    );
    assert_eq!(
        git(&verify_repo, &["show", &format!("{wip_sha}:staged.txt")]),
        "staged work"
    );

    served.fence().fire("test: done");
    served.stopped().await;
    stop_tx.send_replace(true);
    let _ = repos_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_export_imports_into_in_process_repos_without_spawning_git() {
    let Some(pool) = pool().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();

    // 1. Seed a SQLite workspace backed by a local-only git repo (no remotes).
    let sqlite_db = dir.path().join("source-local.db");
    let sqlite_store = Store::open(&sqlite_db).await.expect("open sqlite store");
    let source_bus = EventBus::new(sqlite_store.clone());
    let source_ws_root = dir.path().join("source-workspaces");
    std::fs::create_dir_all(&source_ws_root).unwrap();
    let source_svc = intent_app::compose(
        Services::new_isolated(sqlite_store)
            .with_workspaces_root(source_ws_root)
            .with_event_bus(source_bus.clone()),
    );

    let local_repo = dir.path().join("my-local-repo");
    std::fs::create_dir_all(&local_repo).unwrap();
    git(&local_repo, &["init", "--initial-branch=main"]);
    std::fs::write(local_repo.join("hello.txt"), "hello world\n").unwrap();
    git(&local_repo, &["add", "hello.txt"]);
    git(&local_repo, &["commit", "-m", "init"]);
    let c0 = git(&local_repo, &["rev-parse", "HEAD"]);
    git(&local_repo, &["checkout", "-b", "feat/local-only"]);
    std::fs::write(local_repo.join("hello.txt"), "local branch change\n").unwrap();
    git(&local_repo, &["add", "hello.txt"]);
    git(&local_repo, &["commit", "-m", "local change"]);
    let c1 = git(&local_repo, &["rev-parse", "HEAD"]);

    let ws = with_caller(
        owner(),
        source_svc.create_workspace(
            WorkspaceCreate {
                title: Some("Local-only Transfer".into()),
                repository_path: Some(local_repo.to_string_lossy().into_owned()),
                worktree_path: Some(local_repo.to_string_lossy().into_owned()),
                branch: Some("feat/local-only".into()),
                base_ref: Some("main".into()),
                base_commit_sha: Some(c0.clone()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("create local ws in sqlite")
    .workspace;
    let archive = export_from_sqlite(&source_svc, &source_bus, &ws.id).await;

    // 2. Wire an object-mode SelfHosted orchestrator with InProcessReposTransport.
    let object_store: Arc<dyn ObjectStore> =
        Arc::new(FsObjectStore::new(dir.path().join("objects")));
    let mut cfg = InProcessReposConfig::from_env(dir.path(), |_| None).expect("config");
    cfg.pre_receive_bin = Some(std::env::current_exe().unwrap());
    let in_proc = Arc::new(
        InProcessReposTransport::new(pool.clone(), Arc::clone(&object_store), cfg)
            .expect("init InProcessReposTransport"),
    );

    let tenant = format!("t-t1-inproc-{}", run_id());
    let orch_data = dir.path().join("orch-data");
    std::fs::create_dir_all(&orch_data).unwrap();
    let mut served = serve_tenant_with_kind_and_repos_transport(
        pool.clone(),
        &tenant,
        &orch_data,
        "srv-t1-inproc",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(in_proc as Arc<dyn ReposTransport>),
    )
    .await
    .expect("serve in-process object-mode orchestrator");

    let target_svc = served.services();
    assert!(!target_svc.host_isolation_policy().allow_head_execution);
    assert!(!target_svc.repository_host().holds_local_mirror());

    // 3. Import with spy `git` on PATH — even InProcessReposTransport spawns ZERO `git`!
    {
        let no_git = NoGitPathGuard::activate();
        import_into_target(target_svc, &archive)
            .await
            .expect("import local-only archive into InProcessReposTransport without git");
        no_git.assert_zero_git_invocations();
    }

    let imported_ws = target_svc
        .store()
        .get_workspace(&ws.id)
        .await
        .expect("get imported ws");
    let repo_id = imported_ws.repo_id.clone().expect("repo_id set");
    assert!(imported_ws.repository_path.is_none());
    assert!(imported_ws.worktree_path.is_none());
    assert_eq!(imported_ws.branch, "feat/local-only");
    assert_eq!(imported_ws.base_commit_sha.as_deref(), Some(c0.as_str()));
    assert_no_checkout_under(
        &orch_data.join("tenants").join(&tenant).join("workspaces"),
        true,
    );

    // Verify stored refs + fetchability via InProcessReposTransport's upload-pack.
    let repo_store = RepositoryStore::new(pool.clone());
    let pg_tenant = PgTenantId::new(&tenant).unwrap();
    let refs = repo_store
        .list_refs_by_prefix(&pg_tenant, &repo_id, "")
        .await
        .expect("list refs");
    let ref_map: std::collections::BTreeMap<String, String> =
        refs.into_iter().map(|r| (r.name, r.target)).collect();
    assert_eq!(
        ref_map
            .get("refs/heads/feat/local-only")
            .map(String::as_str),
        Some(c1.as_str())
    );
    assert_eq!(
        ref_map.get("refs/heads/main").map(String::as_str),
        Some(c0.as_str())
    );
    assert_eq!(
        ref_map
            .get(&format!("refs/intent/ws/{}/home/head", ws.id.0))
            .map(String::as_str),
        Some(c1.as_str())
    );

    let bridge = write_git_bridge(dir.path());
    let verify_repo = dir.path().join("verify-inproc-fetch");
    std::fs::create_dir_all(&verify_repo).unwrap();
    git(&verify_repo, &["init", "--bare"]);
    let session = target_svc
        .repository_host()
        .open_forge_upload_pack_session(&cloud_repo_path(&repo_id))
        .await
        .expect("open forge upload-pack");
    let fetch_out = run_git_over_stream(
        &verify_repo,
        &bridge,
        &["fetch", "ssh://unused/repo", "+refs/heads/*:refs/heads/*"],
        session,
    )
    .await;
    assert!(
        fetch_out.status.success(),
        "in-process forge fetch failed: {}",
        String::from_utf8_lossy(&fetch_out.stderr)
    );
    assert_eq!(
        git(&verify_repo, &["show", &format!("{c1}:hello.txt")]),
        "local branch change"
    );

    served.fence().fire("test: done");
    served.stopped().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unconfigured_and_local_mirror_orchestrators_refuse_git_bundle_import() {
    let Some(pool) = pool().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();

    // Seed a tiny SQLite workspace with a git repo and export it.
    let sqlite_db = dir.path().join("source-refused.db");
    let sqlite_store = Store::open(&sqlite_db).await.expect("open sqlite store");
    let source_bus = EventBus::new(sqlite_store.clone());
    let source_ws_root = dir.path().join("source-workspaces");
    std::fs::create_dir_all(&source_ws_root).unwrap();
    let source_svc = intent_app::compose(
        Services::new_isolated(sqlite_store)
            .with_workspaces_root(source_ws_root)
            .with_event_bus(source_bus.clone()),
    );

    let repo_dir = dir.path().join("refused-repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    git(&repo_dir, &["init", "--initial-branch=main"]);
    std::fs::write(repo_dir.join("a.txt"), "a\n").unwrap();
    git(&repo_dir, &["add", "a.txt"]);
    git(&repo_dir, &["commit", "-m", "a"]);

    let ws = with_caller(
        owner(),
        source_svc.create_workspace(
            WorkspaceCreate {
                title: Some("Refused Import".into()),
                repository_path: Some(repo_dir.to_string_lossy().into_owned()),
                worktree_path: Some(repo_dir.to_string_lossy().into_owned()),
                branch: Some("main".into()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("create ws")
    .workspace;
    let archive = export_from_sqlite(&source_svc, &source_bus, &ws.id).await;

    // 1. Multi-tenant `intentd-server` without a repository service fails closed
    //    via `UnconfiguredOrchestratorRepositoryHost` and spawns zero `git`.
    let tenant = format!("t-t1-unconf-{}", run_id());
    let orch_data = dir.path().join("orch-unconf");
    std::fs::create_dir_all(&orch_data).unwrap();
    let mut served = serve_tenant_with_kind_and_repos(
        pool.clone(),
        &tenant,
        &orch_data,
        "srv-t1-unconf",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
    )
    .await
    .expect("serve unconfigured orchestrator");

    assert!(!served.services().repository_host().holds_local_mirror());
    assert!(
        !served
            .services()
            .host_isolation_policy()
            .allow_head_execution
    );

    let unconf_err = {
        let no_git = NoGitPathGuard::activate();
        let err = import_into_target(served.services(), &archive)
            .await
            .expect_err("unconfigured orchestrator must refuse git bundle import");
        no_git.assert_zero_git_invocations();
        err
    };
    assert!(
        matches!(unconf_err, Error::InvalidParams(_)),
        "expected InvalidParams from UnconfiguredOrchestratorRepositoryHost, got {unconf_err:?}"
    );
    assert!(
        unconf_err.to_string().contains("INTENTD_REPOS_URL"),
        "expected error to name INTENTD_REPOS_URL, got: {unconf_err}"
    );
    assert_no_checkout_under(
        &orch_data.join("tenants").join(&tenant).join("workspaces"),
        true,
    );
    served.fence().fire("test: done");
    served.stopped().await;

    // 2. Standalone local-mirror orchestrator (`LocalRepositoryHost`) with head
    //    execution OFF still refuses bundled git import via `require_head_execution`.
    let local_orch_db = dir.path().join("local-orch.db");
    let local_orch_store = Store::open(&local_orch_db)
        .await
        .expect("open local orch db");
    let local_orch_ws = dir.path().join("local-orch-workspaces");
    std::fs::create_dir_all(&local_orch_ws).unwrap();
    let local_orch_svc = intent_app::compose(
        Services::new_isolated(local_orch_store)
            .with_workspaces_root(local_orch_ws.clone())
            .with_orchestrator_mode(true),
    );
    assert!(local_orch_svc.repository_host().holds_local_mirror());
    assert!(!local_orch_svc.host_isolation_policy().allow_head_execution);

    let local_err = {
        let no_git = NoGitPathGuard::activate();
        let err = import_into_target(&local_orch_svc, &archive)
            .await
            .expect_err(
                "local-mirror orchestrator with head execution OFF must refuse git bundle import",
            );
        no_git.assert_zero_git_invocations();
        err
    };
    assert!(
        matches!(local_err, Error::OrchestratorMode(_)),
        "expected OrchestratorMode refusal from require_head_execution, got {local_err:?}"
    );
    assert!(
        local_err
            .to_string()
            .contains("INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION"),
        "expected refusal to name INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION, got: {local_err}"
    );
    assert_no_checkout_under(&local_orch_ws, false);

    // 3. `TenantKind::Cloud` without a repository service fails closed via
    //    `UnconfiguredCloudRepositoryHost` with `Error::CloudManaged` and zero `git`.
    let cloud_tenant = format!("t-t1-cloud-unconf-{}", run_id());
    let cloud_data = dir.path().join("cloud-unconf");
    std::fs::create_dir_all(&cloud_data).unwrap();
    let mut served_cloud = serve_tenant_with_kind_and_repos(
        pool,
        &cloud_tenant,
        &cloud_data,
        "srv-t1-cloud-unconf",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
    )
    .await
    .expect("serve unconfigured cloud tenant");

    assert!(!served_cloud
        .services()
        .repository_host()
        .holds_local_mirror());
    let cloud_err = {
        let no_git = NoGitPathGuard::activate();
        let err = import_into_target(served_cloud.services(), &archive)
            .await
            .expect_err("unconfigured cloud tenant must refuse git bundle import");
        no_git.assert_zero_git_invocations();
        err
    };
    assert!(
        matches!(cloud_err, Error::CloudManaged(_)),
        "expected CloudManaged from UnconfiguredCloudRepositoryHost, got {cloud_err:?}"
    );
    assert_no_checkout_under(
        &cloud_data
            .join("tenants")
            .join(&cloud_tenant)
            .join("workspaces"),
        false,
    );
    served_cloud.fence().fire("test: done");
    served_cloud.stopped().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn post_import_rollback_cleans_workspace_refs_and_idempotent_retry_succeeds() {
    let Some(pool) = pool().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();

    // 1. Seed a SQLite workspace with a git repo AND a note asset so that a
    //    Cloud tenant with a configured repository service but unconfigured
    //    object asset store succeeds in `materialize_imported_git` and then
    //    fails in `place_imported_assets`, exercising `rollback_imported_git`.
    let sqlite_db = dir.path().join("source-rollback.db");
    let sqlite_store = Store::open(&sqlite_db).await.expect("open sqlite store");
    let source_bus = EventBus::new(sqlite_store.clone());
    let source_ws_root = dir.path().join("source-workspaces");
    let source_assets_root = dir.path().join("source-assets");
    std::fs::create_dir_all(&source_ws_root).unwrap();
    std::fs::create_dir_all(&source_assets_root).unwrap();
    let source_svc = intent_app::compose(
        Services::new_isolated(sqlite_store)
            .with_workspaces_root(source_ws_root)
            .with_assets_root(source_assets_root)
            .with_event_bus(source_bus.clone()),
    );

    let repo_dir = dir.path().join("rollback-repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    git(&repo_dir, &["init", "--initial-branch=main"]);
    git(
        &repo_dir,
        &[
            "remote",
            "add",
            "origin",
            "https://user:secret-tok@github.com/acme/rollback-e2e.git",
        ],
    );
    std::fs::write(repo_dir.join("README.md"), "rollback test\n").unwrap();
    git(&repo_dir, &["add", "README.md"]);
    git(&repo_dir, &["commit", "-m", "initial"]);
    let c0 = git(&repo_dir, &["rev-parse", "HEAD"]);
    git(&repo_dir, &["checkout", "-b", "feat/rollback-branch"]);
    std::fs::write(repo_dir.join("feature.txt"), "feature\n").unwrap();
    git(&repo_dir, &["add", "feature.txt"]);
    git(&repo_dir, &["commit", "-m", "feature commit"]);
    let c1 = git(&repo_dir, &["rev-parse", "HEAD"]);

    let ws = with_caller(
        owner(),
        source_svc.create_workspace(
            WorkspaceCreate {
                title: Some("Rollback & Retry".into()),
                repository_path: Some(repo_dir.to_string_lossy().into_owned()),
                worktree_path: Some(repo_dir.to_string_lossy().into_owned()),
                branch: Some("feat/rollback-branch".into()),
                base_ref: Some("main".into()),
                base_commit_sha: Some(c0.clone()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("create ws")
    .workspace;

    // Attach a tiny 1x1 PNG asset to the workspace so `place_imported_assets`
    // has an asset to upload during import.
    let png_1x1_b64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
    with_caller(
        owner(),
        source_svc.save_asset(
            ws.id.clone(),
            png_1x1_b64.to_owned(),
            "image/png".to_owned(),
            Some("dot.png".to_owned()),
        ),
    )
    .await
    .expect("save asset");

    let archive = export_from_sqlite(&source_svc, &source_bus, &ws.id).await;

    // 2. Wire an InProcessReposTransport shared across both phases on the SAME
    //    tenant. Phase 1 runs as `TenantKind::Cloud` (unconfigured object asset
    //    store -> fails right after `materialize_imported_git`).
    let object_store: Arc<dyn ObjectStore> =
        Arc::new(FsObjectStore::new(dir.path().join("objects")));
    let mut cfg = InProcessReposConfig::from_env(dir.path(), |_| None).expect("config");
    cfg.pre_receive_bin = Some(std::env::current_exe().unwrap());
    let in_proc = Arc::new(
        InProcessReposTransport::new(pool.clone(), Arc::clone(&object_store), cfg)
            .expect("init InProcessReposTransport"),
    );

    let tenant = format!("t-t1-rollback-{}", run_id());
    let orch_data = dir.path().join("orch-rollback");
    std::fs::create_dir_all(&orch_data).unwrap();
    let mut served_fail = serve_tenant_with_kind_and_repos_transport(
        pool.clone(),
        &tenant,
        &orch_data,
        "srv-t1-rollback-1",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        Some(Arc::clone(&in_proc) as Arc<dyn ReposTransport>),
    )
    .await
    .expect("serve cloud tenant for rollback test");

    let fail_err = {
        let no_git = NoGitPathGuard::activate();
        let err = import_into_target(served_fail.services(), &archive)
            .await
            .expect_err("unconfigured cloud asset store must fail import after git ingestion");
        no_git.assert_zero_git_invocations();
        err
    };
    assert!(
        matches!(fail_err, Error::CloudManaged(_)),
        "expected CloudManaged from place_imported_assets, got {fail_err:?}"
    );
    // Workspace row must NOT have been committed.
    assert!(
        matches!(
            served_fail.services().store().get_workspace(&ws.id).await,
            Err(Error::NotFound(_))
        ),
        "workspace row must not exist after failed commit"
    );

    // Repository was created with sanitized credential-free remote_url, and
    // rollback deleted all workspace-scoped refs (`refs/intent/ws/<ws_id>/`).
    let repo_store = RepositoryStore::new(pool.clone());
    let pg_tenant = PgTenantId::new(&tenant).unwrap();
    let repo = repo_store
        .get_repository_by_hub_key(&pg_tenant, "github.com/acme/rollback-e2e")
        .await
        .expect("query repo")
        .expect("repository must exist after materialize_imported_git");
    assert_eq!(
        repo.remote_url, "https://github.com/acme/rollback-e2e.git",
        "embedded credentials must be stripped from persisted remote_url"
    );
    let ws_prefix = format!("refs/intent/ws/{}/", ws.id.0);
    let leftover_ws_refs = repo_store
        .list_refs_by_prefix(&pg_tenant, &repo.repo_id, &ws_prefix)
        .await
        .expect("list ws refs after rollback");
    assert!(
        leftover_ws_refs.is_empty(),
        "rollback_imported_git must delete workspace refs, found {leftover_ws_refs:?}"
    );

    served_fail.drain(None).await;
    served_fail.fence().fire("test: phase 1 done");
    served_fail.stopped().await;
    served_fail
        .lease()
        .release()
        .await
        .expect("release phase 1 tenant lease");

    // 3. Phase 2: retry importing the exact same archive on the same tenant
    //    with object storage configured (`serve_tenant_with_kind_and_transports`)
    //    -> reuses the existing repository idempotently and recreates workspace
    //    refs + assets cleanly.
    let object_storage_backend = Arc::new(ObjectStorageBackend::new(
        object_store,
        DEFAULT_QUOTA_BYTES,
        DEFAULT_STAGING_BUDGET_BYTES,
    ));
    let mut served_retry = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant,
        &orch_data,
        "srv-t1-rollback-1",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        Some(in_proc as Arc<dyn ReposTransport>),
        Some(object_storage_backend),
    )
    .await
    .expect("serve cloud tenant with object storage for idempotent retry");

    {
        let no_git = NoGitPathGuard::activate();
        import_into_target(served_retry.services(), &archive)
            .await
            .expect("idempotent retry of same archive must succeed");
        no_git.assert_zero_git_invocations();
    }

    let imported_ws = served_retry
        .services()
        .store()
        .get_workspace(&ws.id)
        .await
        .expect("workspace committed on retry");
    assert_eq!(
        imported_ws.repo_id.as_deref(),
        Some(repo.repo_id.as_str()),
        "idempotent retry must reuse existing repo_id"
    );
    assert!(imported_ws.repository_path.is_none());
    assert!(imported_ws.worktree_path.is_none());

    let restored_ws_refs = repo_store
        .list_refs_by_prefix(&pg_tenant, &repo.repo_id, &ws_prefix)
        .await
        .expect("list ws refs after retry");
    assert!(
        restored_ws_refs.iter().any(|r| {
            r.name == format!("refs/intent/ws/{}/home/head", ws.id.0) && r.target == c1
        }),
        "expected restored home/head={c1}, got {restored_ws_refs:?}"
    );

    served_retry.fence().fire("test: phase 2 done");
    served_retry.stopped().await;
}
