//! End-to-end Postgres integration test wiring `intent_store::postgres::RepositoryStore`
//! into [`intent_repo_engine::RepoEngine`] via [`intent_repo_engine::PostgresRefStore`].

#![cfg(feature = "postgres")]

mod common;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use common::{clone_worktree, commit_in_worktree, git, init_bare_forge_repo};
use intent_git::hub::AgentRef;
use intent_git::node_git::AgentRemote;
use intent_object_store::{FsObjectStore, TenantId, TenantStore};
use intent_repo_engine::{
    EngineConfig, EngineError, EnsureRequest, ExpectedRemoteHead, FetchRequest, PostgresRefStore,
    PushToForgeRequest, ReceivePackRequest, RefStore as _, RepoEngine, UploadPackRequest,
};
use intent_store::postgres::{
    connect_with, migrate, PoolSettings, PostgresOptions, RepositoryStore, TenantId as PgTenantId,
};
use intent_store::{OrchestratorOnly, Store};
use tokio::net::TcpListener;
use tokio::process::Command as TokioCommand;

#[tokio::test]
async fn repo_engine_round_trip_against_real_postgres() {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").is_err(),
            "INTENT_STORE_REQUIRE_PG is set but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping postgres_engine test: INTENT_STORE_TEST_PG_URL not set");
        return;
    };

    let pool = connect_with(&url, PoolSettings::new(8))
        .await
        .expect("connect to test Postgres");
    migrate(&pool).await.expect("migrate Postgres schema");

    let tenant_str = format!("t-eng-{}", uuid::Uuid::new_v4().simple());
    let pg_tenant = PgTenantId::new(&tenant_str).unwrap();
    let obj_tenant = TenantId::new(&tenant_str).unwrap();

    // Acquire a real tenant lease so fenced writes succeed with its epoch.
    let (_store, epoch) = {
        let (store, lease) = Store::open_postgres_owned(
            pool.clone(),
            pg_tenant.clone(),
            PostgresOptions::default(),
            "engine-test-holder",
            Duration::from_secs(60),
            OrchestratorOnly::for_tests(),
        )
        .await
        .expect("open owned tenant store");
        (store, lease.epoch)
    };

    let root = tempfile::tempdir().unwrap();
    let (forge_bare, initial_sha) = init_bare_forge_repo(root.path());
    let bridge = root.path().join("bridge.py");
    std::fs::write(
        &bridge,
        "import os, selectors, socket, sys\n\
         port = int(os.environ['INTENT_TEST_GIT_PORT'])\n\
         sock = socket.create_connection(('127.0.0.1', port))\n\
         sock.setblocking(False)\n\
         stdin_fd, stdout_fd = sys.stdin.fileno(), sys.stdout.fileno()\n\
         os.set_blocking(stdin_fd, False)\n\
         sel = selectors.DefaultSelector()\n\
         sel.register(stdin_fd, selectors.EVENT_READ, 'in')\n\
         sel.register(sock, selectors.EVENT_READ, 'sock')\n\
         sock_open = True\n\
         while sock_open:\n\
           for key, _ in sel.select():\n\
             if key.data == 'in':\n\
               try: chunk = os.read(stdin_fd, 65536)\n\
               except BlockingIOError: continue\n\
               if not chunk:\n\
                 sel.unregister(stdin_fd)\n\
                 try: sock.shutdown(socket.SHUT_WR)\n\
                 except OSError: pass\n\
               else:\n\
                 sock.setblocking(True)\n\
                 try: sock.sendall(chunk)\n\
                 except OSError: sock_open = False\n\
                 finally: sock.setblocking(False)\n\
             else:\n\
               try: chunk = sock.recv(65536)\n\
               except BlockingIOError: continue\n\
               if not chunk: sel.unregister(sock); sock_open = False\n\
               else:\n\
                 v = memoryview(chunk)\n\
                 while v:\n\
                   try: n = os.write(stdout_fd, v); v = v[n:]\n\
                   except BlockingIOError: pass\n",
    )
    .unwrap();

    let backend = Arc::new(FsObjectStore::new(root.path().join("objects")));
    let tenant = TenantStore::new(backend, obj_tenant.clone());
    let pg_store = Arc::new(PostgresRefStore::new(RepositoryStore::new(pool)));

    let pre_receive_bin = PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive"));
    let mut cfg = EngineConfig::new(root.path().join("cache"), pre_receive_bin.clone());
    cfg.allow_file_protocol_for_tests = true;
    let engine = Arc::new(RepoEngine::new(Arc::clone(&pg_store), cfg).unwrap());

    let remote_url = format!("file://{}", forge_bare.display());

    // 1. Atomic rollback: byte quota exceeded on ensure leaves NO Ready repository row.
    let mut tiny_cfg = EngineConfig::new(root.path().join("cache-tiny"), pre_receive_bin);
    tiny_cfg.max_bytes_per_tenant = Some(1);
    tiny_cfg.allow_file_protocol_for_tests = true;
    let tiny_engine = RepoEngine::new(Arc::clone(&pg_store), tiny_cfg).unwrap();
    let quota_err = tiny_engine
        .ensure(
            &tenant,
            EnsureRequest {
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "pg-quota".into(),
                hub_key: "hub-pg-quota".into(),
                remote_url: remote_url.clone(),
                tenant_lease_epoch: epoch,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(quota_err, EngineError::QuotaExceeded { .. }),
        "got {quota_err:?}"
    );
    assert!(pg_store
        .get_repository_by_hub_key(&obj_tenant, "hub-pg-quota")
        .await
        .unwrap()
        .is_none());

    // 2. Normal ensure against Postgres.
    let ensured = engine
        .ensure(
            &tenant,
            EnsureRequest {
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "pg-demo".into(),
                hub_key: "hub-pg-demo".into(),
                remote_url: remote_url.clone(),
                tenant_lease_epoch: epoch,
            },
            None,
        )
        .await
        .expect("ensure against Postgres");
    assert!(ensured.created);
    assert_eq!(ensured.default_branch.as_deref(), Some("main"));

    // 3. Home push + rewrite pinning + upload_pack + push_to_forge against Postgres.
    let wt = root.path().join("wt");
    clone_worktree(&forge_bare, &wt);
    let c1 = commit_in_worktree(&wt, "pg.txt", "v1\n", "v1");
    let home = AgentRemote::home("ws-pg", "home-pg").unwrap();
    let head_ref = home.ref_name(AgentRef::Head);

    let push_via_engine = |refspec: String, use_epoch: i64| {
        let engine = Arc::clone(&engine);
        let tenant = tenant.clone();
        let repo_id = ensured.repo_id.clone();
        let policy = home.receive_policy();
        let wt = wt.clone();
        let bridge = bridge.clone();
        async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let srv = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                engine
                    .receive_pack(
                        &tenant,
                        ReceivePackRequest {
                            repo_id,
                            tenant_lease_epoch: use_epoch,
                            policy,
                        },
                        stream,
                    )
                    .await
            });
            let out = tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(30)),
                TokioCommand::new("git")
                    .arg("-C")
                    .arg(&wt)
                    .env("GIT_CONFIG_NOSYSTEM", "1")
                    .env("GIT_CONFIG_GLOBAL", "/dev/null")
                    .env("INTENT_TEST_GIT_PORT", port.to_string())
                    .env("GIT_SSH_VARIANT", "simple")
                    .env("GIT_SSH_COMMAND", format!("python3 {}", bridge.display()))
                    .args(["push", "ssh://dummy/repo", &refspec])
                    .output(),
            )
            .await
            .expect("git push timeout")
            .expect("spawn git push");
            let _ = srv.await.unwrap();
            out.status.success()
        }
    };

    // Stale epoch is fenced by Postgres.
    assert!(!push_via_engine(format!("{c1}:{head_ref}"), epoch - 1).await);
    // Current epoch succeeds.
    assert!(push_via_engine(format!("{c1}:{head_ref}"), epoch).await);

    // Push to forge with matching expected head succeeds.
    let pushed = engine
        .push_to_forge(
            &tenant,
            PushToForgeRequest {
                repo_id: ensured.repo_id.clone(),
                remote_url: remote_url.clone(),
                branch: "main".into(),
                from_ref_or_commit: head_ref.clone(),
                expected_remote_head: ExpectedRemoteHead::Exact(initial_sha),
            },
            None,
        )
        .await
        .expect("push_to_forge");
    assert_eq!(pushed.commit_oid, c1);
    assert_eq!(git(&forge_bare, &["rev-parse", "refs/heads/main"]), c1);

    // Fetch updates refs/remotes/origin/main in Postgres.
    let fetched = engine
        .fetch(
            &tenant,
            FetchRequest {
                repo_id: ensured.repo_id.clone(),
                remote_url,
                refspecs: vec![],
                tenant_lease_epoch: epoch,
                force: true,
            },
            None,
        )
        .await
        .expect("fetch");
    assert!(!fetched.coalesced);

    // upload_pack serves the ref from Postgres.
    let client = root.path().join("client");
    std::fs::create_dir_all(&client).unwrap();
    git(&client, &["init", "--bare", "--quiet"]);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let eng_up = Arc::clone(&engine);
    let ten_up = tenant.clone();
    let repo_id_up = ensured.repo_id.clone();
    let prefix_up = home.ref_prefix();
    let srv = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        eng_up
            .upload_pack(
                &ten_up,
                UploadPackRequest {
                    repo_id: repo_id_up,
                    visible_prefixes: vec![prefix_up],
                    visible_refs: vec![],
                },
                stream,
            )
            .await
    });
    let out = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(30)),
        TokioCommand::new("git")
            .arg("-C")
            .arg(&client)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("INTENT_TEST_GIT_PORT", port.to_string())
            .env("GIT_SSH_VARIANT", "simple")
            .env("GIT_SSH_COMMAND", format!("python3 {}", bridge.display()))
            .args(["fetch", "ssh://dummy/repo", &format!("{head_ref}:refs/pg")])
            .output(),
    )
    .await
    .expect("upload_pack fetch timeout")
    .expect("spawn fetch");
    srv.await.unwrap().unwrap();
    assert!(out.status.success());
    assert_eq!(git(&client, &["rev-parse", "refs/pg"]), c1);
}
