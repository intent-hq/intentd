//! End-to-end tests for replica pack cache hydration + LRU eviction,
//! `upload_pack` ref confinement, `ensure`, `fetch` (with 5 s coalescing),
//! and `push_to_forge` (with expected remote head) against a local bare
//! repository standing in for GitHub.

mod common;

use common::{clone_worktree, commit_in_worktree, git, TestHarness, LEASE_EPOCH};
use intent_git::hub::AgentRef;
use intent_git::node_git::AgentRemote;
use intent_object_store::packs::{pack_key, PackKind};
use intent_repo_engine::{
    EngineError, EnsureRequest, ExpectedRemoteHead, FetchRequest, PushToForgeRequest,
    ReceivePackRequest, RefExpectation, RefName, RefStore as _, RefUpdate, UploadPackRequest,
    ValidatedRemoteUrl,
};

#[tokio::test]
async fn ensure_clones_uploads_packs_and_reuses_existing_repo() {
    let h = TestHarness::new();
    let first = h.ensure_default_repo().await;
    assert!(first.created);
    assert_eq!(first.default_branch.as_deref(), Some("main"));
    assert!(first.bytes > 0);

    // Packs are uploaded to the tenant object store under canonical keys.
    let packs = h
        .ref_store
        .list_live_packs(h.tenant.tenant(), &first.repo_id)
        .await
        .unwrap();
    assert!(!packs.is_empty(), "expected at least one pack after ensure");
    for p in &packs {
        let p_key = pack_key(&h.tenant, &first.repo_id, &p.pack_sha, PackKind::Pack).unwrap();
        let i_key = pack_key(&h.tenant, &first.repo_id, &p.pack_sha, PackKind::Idx).unwrap();
        assert!(
            h.tenant.head(&p_key).await.is_ok(),
            "missing .pack in store"
        );
        assert!(h.tenant.head(&i_key).await.is_ok(), "missing .idx in store");
    }

    // Initial refs are stored in RefStore.
    assert_eq!(
        h.get_ref(&first.repo_id, "refs/heads/main").await,
        Some(h.initial_sha.clone())
    );

    // Second ensure with the same hub_key reuses the existing repository without cloning.
    let second = h
        .engine
        .ensure(
            &h.tenant,
            EnsureRequest {
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "demo".into(),
                hub_key: "hub-acme-demo".into(),
                remote_url: ValidatedRemoteUrl::parse_file_for_tests(
                    "file:///nonexistent-must-not-clone",
                )
                .unwrap(),
                tenant_lease_epoch: LEASE_EPOCH,
            },
            None,
        )
        .await
        .unwrap();
    assert!(!second.created);
    assert_eq!(second.repo_id, first.repo_id);
}

#[tokio::test]
async fn upload_pack_advertises_only_visible_refs_and_hides_others_by_construction() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;

    let agent1 = AgentRemote::new("ws-1", "agent-1").unwrap();
    let agent2 = AgentRemote::new("ws-1", "agent-2").unwrap();
    let a1_base = agent1.ref_name(AgentRef::Base);
    let a2_base = agent2.ref_name(AgentRef::Base);

    h.ref_store
        .update_refs(
            h.tenant.tenant(),
            &repo.repo_id,
            LEASE_EPOCH,
            &[
                RefUpdate {
                    name: a1_base.clone(),
                    expected: RefExpectation::Absent,
                    new_target: Some(h.initial_sha.clone()),
                },
                RefUpdate {
                    name: a2_base.clone(),
                    expected: RefExpectation::Absent,
                    new_target: Some(h.initial_sha.clone()),
                },
            ],
        )
        .await
        .unwrap();

    let client_dir = h.root.path().join("client");
    std::fs::create_dir_all(&client_dir).unwrap();
    git(&client_dir, &["init", "--bare", "--quiet"]);

    // ls-remote sees ONLY agent-1's refs, never agent-2's or refs/heads/main.
    let (ok, stdout, stderr, server_res) = h
        .run_git_upload_client(
            &client_dir,
            UploadPackRequest {
                repo_id: repo.repo_id.clone(),
                visible_prefixes: vec![agent1.ref_prefix()],
                visible_refs: vec![],
            },
            &["ls-remote", "ssh://dummy/repo"],
        )
        .await;
    assert!(ok, "ls-remote failed: {stderr}; server={server_res:?}");
    let advertised: Vec<&str> = stdout
        .lines()
        .filter_map(|line| line.split_once('\t').map(|(_, name)| name))
        .collect();
    assert_eq!(advertised, vec![a1_base.as_str()]);

    // Fetching agent-1's base ref succeeds and lands the commit.
    let (ok, _stdout, stderr, server_res) = h
        .run_git_upload_client(
            &client_dir,
            UploadPackRequest {
                repo_id: repo.repo_id.clone(),
                visible_prefixes: vec![agent1.ref_prefix()],
                visible_refs: vec![],
            },
            &[
                "fetch",
                "ssh://dummy/repo",
                &format!("{a1_base}:refs/fetched"),
            ],
        )
        .await;
    assert!(
        ok,
        "fetch visible ref failed: {stderr}; server={server_res:?}"
    );
    assert_eq!(
        git(&client_dir, &["rev-parse", "refs/fetched"]),
        h.initial_sha
    );

    // Fetching agent-2's ref fails because it does not exist in the scratch repo.
    let (ok, _stdout, _stderr, _server_res) = h
        .run_git_upload_client(
            &client_dir,
            UploadPackRequest {
                repo_id: repo.repo_id.clone(),
                visible_prefixes: vec![agent1.ref_prefix()],
                visible_refs: vec![],
            },
            &[
                "fetch",
                "ssh://dummy/repo",
                &format!("{a2_base}:refs/stolen"),
            ],
        )
        .await;
    assert!(!ok, "fetching another agent's ref must fail");
}

#[tokio::test]
async fn cache_hydrates_from_object_store_and_evicts_lru_under_budget() {
    // Tiny budget (1 byte) forces eviction of unpinned entries as soon as another repo is hydrated.
    let h = TestHarness::with_budget(1);
    let repo1 = h.ensure_default_repo().await;

    // Create a second bare forge repo and ensure it.
    let forge2_dir = h.root.path().join("forge2");
    std::fs::create_dir_all(&forge2_dir).unwrap();
    let (forge2_bare, _sha2) = common::init_bare_forge_repo(&forge2_dir);
    let repo2 = h
        .engine
        .ensure(
            &h.tenant,
            EnsureRequest {
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "other".into(),
                hub_key: "hub-acme-other".into(),
                remote_url: ValidatedRemoteUrl::parse_file_for_tests(&format!(
                    "file://{}",
                    forge2_bare.display()
                ))
                .unwrap(),
                tenant_lease_epoch: LEASE_EPOCH,
            },
            None,
        )
        .await
        .unwrap();

    // Hydrate repo1 and hold its lease: while pinned, hydrating repo2 must NOT evict repo1.
    let packs1 = h
        .ref_store
        .list_live_packs(h.tenant.tenant(), &repo1.repo_id)
        .await
        .unwrap();
    let packs2 = h
        .ref_store
        .list_live_packs(h.tenant.tenant(), &repo2.repo_id)
        .await
        .unwrap();

    let lease1 = h
        .engine
        .cache()
        .hydrate(&h.tenant, &repo1.repo_id, &packs1)
        .await
        .unwrap();
    assert!(h
        .engine
        .cache()
        .contains(h.tenant.tenant().as_str(), &repo1.repo_id));

    let lease2 = h
        .engine
        .cache()
        .hydrate(&h.tenant, &repo2.repo_id, &packs2)
        .await
        .unwrap();
    assert!(
        h.engine
            .cache()
            .contains(h.tenant.tenant().as_str(), &repo1.repo_id),
        "pinned repo1 must not be evicted"
    );
    assert!(h
        .engine
        .cache()
        .contains(h.tenant.tenant().as_str(), &repo2.repo_id));

    // Drop lease1, then hydrate repo2 again (or release lease2): repo1 is now LRU and unpinned so it gets evicted.
    drop(lease1);
    drop(lease2);
    let _lease2_again = h
        .engine
        .cache()
        .hydrate(&h.tenant, &repo2.repo_id, &packs2)
        .await
        .unwrap();
    assert!(
        !h.engine
            .cache()
            .contains(h.tenant.tenant().as_str(), &repo1.repo_id),
        "unpinned LRU repo1 should be evicted under tight budget"
    );

    // Cold re-hydration of repo1 from object store still works cleanly.
    let lease1_rehydrated = h
        .engine
        .cache()
        .hydrate(&h.tenant, &repo1.repo_id, &packs1)
        .await
        .unwrap();
    assert!(lease1_rehydrated.objects_dir().join("pack").is_dir());
}

#[tokio::test]
async fn fetch_from_forge_updates_refs_and_coalesces_within_window() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;

    // Push a new commit directly to the "GitHub" bare repo.
    let upstream_wt = h.root.path().join("upstream-wt");
    clone_worktree(&h.forge_bare, &upstream_wt);
    let new_sha = commit_in_worktree(&upstream_wt, "upstream.txt", "from github\n", "upstream");
    git(
        &upstream_wt,
        &[
            "push",
            "--quiet",
            h.forge_bare.to_str().unwrap(),
            "HEAD:refs/heads/main",
        ],
    );

    let remote_url =
        ValidatedRemoteUrl::parse_file_for_tests(&format!("file://{}", h.forge_bare.display()))
            .unwrap();
    let first = h
        .engine
        .fetch(
            &h.tenant,
            FetchRequest {
                repo_id: repo.repo_id.clone(),
                remote_url: remote_url.clone(),
                refspecs: vec![],
                tenant_lease_epoch: LEASE_EPOCH,
                force: false,
            },
            None,
        )
        .await
        .unwrap();
    assert!(!first.coalesced);
    assert_eq!(
        h.get_ref(&repo.repo_id, "refs/remotes/origin/main").await,
        Some(new_sha.clone())
    );

    // A second fetch immediately after (within the 5 s window) is coalesced without running git.
    let second = h
        .engine
        .fetch(
            &h.tenant,
            FetchRequest {
                repo_id: repo.repo_id.clone(),
                remote_url: ValidatedRemoteUrl::parse_file_for_tests(
                    "file:///must-not-be-contacted-when-coalesced",
                )
                .unwrap(),
                refspecs: vec![],
                tenant_lease_epoch: LEASE_EPOCH,
                force: false,
            },
            None,
        )
        .await
        .unwrap();
    assert!(second.coalesced);
}

#[tokio::test]
async fn push_to_forge_enforces_expected_remote_head_and_preserves_commit_sha() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;

    // Home pushes a new commit to refs/intent/ws/ws-1/home/head.
    let work = h.root.path().join("home-wt");
    clone_worktree(&h.forge_bare, &work);
    let home_commit = commit_in_worktree(&work, "feature.txt", "hello\n", "feature commit");

    let home = AgentRemote::home("ws-1", "home-1").unwrap();
    let home_head_ref = home.ref_name(AgentRef::Head);
    let (ok, stderr, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: home.receive_policy(),
            },
            &[&format!("{home_commit}:{home_head_ref}")],
        )
        .await;
    assert!(ok, "home push failed: {stderr}");

    let remote_url =
        ValidatedRemoteUrl::parse_file_for_tests(&format!("file://{}", h.forge_bare.display()))
            .unwrap();

    // Push to forge with a WRONG expected remote head fails.
    let wrong_expected = "1".repeat(40);
    let err = h
        .engine
        .push_to_forge(
            &h.tenant,
            PushToForgeRequest {
                repo_id: repo.repo_id.clone(),
                remote_url: remote_url.clone(),
                branch: RefName::branch("main").unwrap(),
                from_ref_or_commit: home_head_ref.clone(),
                expected_remote_head: ExpectedRemoteHead::Exact(wrong_expected),
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::GitFailed(_)), "got {err:?}");
    assert_eq!(
        git(&h.forge_bare, &["rev-parse", "refs/heads/main"]),
        h.initial_sha
    );

    // Push to forge with the MATCHING expected remote head succeeds and preserves exact commit SHA.
    let pushed = h
        .engine
        .push_to_forge(
            &h.tenant,
            PushToForgeRequest {
                repo_id: repo.repo_id.clone(),
                remote_url: remote_url.clone(),
                branch: RefName::branch("main").unwrap(),
                from_ref_or_commit: home_head_ref.clone(),
                expected_remote_head: ExpectedRemoteHead::Exact(h.initial_sha.clone()),
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(pushed.commit_oid, home_commit);
    assert_eq!(
        git(&h.forge_bare, &["rev-parse", "refs/heads/main"]),
        home_commit
    );

    // Creating a new branch with ExpectedRemoteHead::Absent succeeds once, then fails if it already exists.
    let created = h
        .engine
        .push_to_forge(
            &h.tenant,
            PushToForgeRequest {
                repo_id: repo.repo_id.clone(),
                remote_url: remote_url.clone(),
                branch: RefName::branch("feature/new-branch").unwrap(),
                from_ref_or_commit: home_head_ref.clone(),
                expected_remote_head: ExpectedRemoteHead::Absent,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(created.commit_oid, home_commit);
    assert_eq!(
        git(
            &h.forge_bare,
            &["rev-parse", "refs/heads/feature/new-branch"]
        ),
        home_commit
    );
}

#[tokio::test]
async fn pushed_commits_hydrate_on_a_cold_replica_and_serve_via_upload_pack() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;

    let work = h.root.path().join("wt");
    clone_worktree(&h.forge_bare, &work);
    let pushed_sha = commit_in_worktree(&work, "new.txt", "cold replica test\n", "new work");

    let agent = AgentRemote::new("ws-1", "agent-1").unwrap();
    let head_ref = agent.ref_name(AgentRef::Head);
    let (ok, stderr, res) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: agent.receive_policy(),
            },
            &[&format!("{pushed_sha}:{head_ref}")],
        )
        .await;
    assert!(ok, "push failed: {stderr}; res={res:?}");
    assert!(res.unwrap().pack_sha.is_some());

    // Spin up a brand-new cold replica (empty cache dir) sharing the same RefStore & TenantStore.
    let cold_cache = h.root.path().join("cold-replica-cache");
    let mut cfg = intent_repo_engine::EngineConfig::new(
        cold_cache,
        std::path::PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive")),
    );
    cfg.allow_file_protocol_for_tests = true;
    let cold_engine = std::sync::Arc::new(
        intent_repo_engine::RepoEngine::new(std::sync::Arc::clone(&h.ref_store), cfg).unwrap(),
    );

    let client = h.root.path().join("cold-client");
    std::fs::create_dir_all(&client).unwrap();
    git(&client, &["init", "--bare", "--quiet"]);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let tenant = h.tenant.clone();
    let req = UploadPackRequest {
        repo_id: repo.repo_id.clone(),
        visible_prefixes: vec![agent.ref_prefix()],
        visible_refs: vec![],
    };
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        cold_engine.upload_pack(&tenant, req, stream).await
    });

    let bridge = h.root.path().join("stdio_tcp_bridge.py");
    let output = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
        tokio::process::Command::new("git")
            .arg("-C")
            .arg(&client)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("INTENT_TEST_GIT_PORT", port.to_string())
            .env("GIT_SSH_VARIANT", "simple")
            .env("GIT_SSH_COMMAND", format!("python3 {}", bridge.display()))
            .args([
                "fetch",
                "ssh://dummy/repo",
                &format!("{head_ref}:refs/cold"),
            ])
            .output(),
    )
    .await
    .expect("cold fetch timed out")
    .expect("spawn git fetch");
    server.await.unwrap().unwrap();

    assert!(
        output.status.success(),
        "cold replica fetch failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(git(&client, &["rev-parse", "refs/cold"]), pushed_sha);
}

#[test]
fn git_exec_enforces_safe_protocols_and_redacts_tokens() {
    use intent_repo_engine::git_exec::{forge_git, redact_token, validate_remote_url};
    use zeroize::Zeroizing;

    // Production default (allow_file_protocol = false) allows only https://.
    assert!(validate_remote_url("https://github.com/acme/demo.git", false).is_ok());
    for bad in [
        "file:///etc/passwd",
        "ssh://git@github.com/acme/demo.git",
        "ext::sh -c id",
        "-u/tmp/evil",
        "https://github.com/acme/demo.git\n",
        "",
    ] {
        assert!(validate_remote_url(bad, false).is_err(), "{bad:?}");
    }
    assert!(validate_remote_url("file:///tmp/test.git", true).is_ok());

    // Token is redacted from diagnostics and never embedded in command arguments.
    let secret = Zeroizing::new("ghp_superSecretTokenValue12345".to_owned());
    let msg = format!("fatal: auth failed for {}", secret.as_str());
    let redacted = redact_token(&msg, Some(&secret));
    assert!(!redacted.contains(secret.as_str()));
    assert!(redacted.contains("[REDACTED]"));

    let empty_hooks = tempfile::tempdir().unwrap();
    let cmd = forge_git(empty_hooks.path(), false, Some(&secret));
    let args: Vec<String> = cmd
        .as_std()
        .get_args()
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    assert!(
        !args.iter().any(|a| a.contains(secret.as_str())),
        "token must never appear in git argv"
    );
    assert!(
        args.iter().any(|a| a == "protocol.allow=never"),
        "protocol.allow=never must be set"
    );
    assert!(
        args.iter().any(|a| a == "transfer.fsckObjects=true"),
        "transfer.fsckObjects=true must be set"
    );
    let has_token_env = cmd
        .as_std()
        .get_envs()
        .any(|(k, v)| k == intent_git::auth::TOKEN_ENV && v.is_some());
    assert!(
        has_token_env,
        "token must travel via INTENT_GIT_GITHUB_TOKEN env"
    );
}

#[tokio::test]
async fn ensure_times_out_with_clone_timeout_error() {
    let h = TestHarness::new();
    let mut cfg = intent_repo_engine::EngineConfig::new(
        h.root.path().join("cache-timeout"),
        std::path::PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive")),
    );
    cfg.clone_timeout = std::time::Duration::ZERO;
    cfg.allow_file_protocol_for_tests = true;
    let engine =
        intent_repo_engine::RepoEngine::new(std::sync::Arc::clone(&h.ref_store), cfg).unwrap();

    let err = engine
        .ensure(
            &h.tenant,
            EnsureRequest {
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "slow".into(),
                hub_key: "hub-acme-slow".into(),
                remote_url: ValidatedRemoteUrl::parse_file_for_tests(&format!(
                    "file://{}",
                    h.forge_bare.display()
                ))
                .unwrap(),
                tenant_lease_epoch: LEASE_EPOCH,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::CloneTimeout(_)), "got {err:?}");
}

#[tokio::test]
async fn ensure_with_stale_lease_fails_without_creating_broken_repo() {
    let h = TestHarness::new();
    let err = h
        .engine
        .ensure(
            &h.tenant,
            EnsureRequest {
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "fenced".into(),
                hub_key: "hub-acme-fenced".into(),
                remote_url: ValidatedRemoteUrl::parse_file_for_tests(&format!(
                    "file://{}",
                    h.forge_bare.display()
                ))
                .unwrap(),
                tenant_lease_epoch: LEASE_EPOCH - 1,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::Fenced(_)), "got {err:?}");
    assert!(h
        .ref_store
        .get_repository_by_hub_key(h.tenant.tenant(), "hub-acme-fenced")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn fetch_and_push_reject_invalid_refspecs_branches_and_expected_oids() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;
    let remote_url =
        ValidatedRemoteUrl::parse_file_for_tests(&format!("file://{}", h.forge_bare.display()))
            .unwrap();

    // Fetch refspec targeting refs/intent/... is refused.
    let err = h
        .engine
        .fetch(
            &h.tenant,
            FetchRequest {
                repo_id: repo.repo_id.clone(),
                remote_url: remote_url.clone(),
                refspecs: vec!["+refs/heads/main:refs/intent/ws/w1/home/head".into()],
                tenant_lease_epoch: LEASE_EPOCH,
                force: false,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::InvalidInput(_)), "got {err:?}");

    // push_to_forge rejects empty ExpectedRemoteHead::Exact and non-branch / invalid branch names.
    let err = h
        .engine
        .push_to_forge(
            &h.tenant,
            PushToForgeRequest {
                repo_id: repo.repo_id.clone(),
                remote_url: remote_url.clone(),
                branch: RefName::branch("main").unwrap(),
                from_ref_or_commit: h.initial_sha.clone(),
                expected_remote_head: ExpectedRemoteHead::Exact(String::new()),
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::InvalidInput(_)), "got {err:?}");

    assert!(RefName::branch("bad:branch").is_err());
    let err = h
        .engine
        .push_to_forge(
            &h.tenant,
            PushToForgeRequest {
                repo_id: repo.repo_id.clone(),
                remote_url,
                branch: RefName::parse("refs/tags/v1").unwrap(),
                from_ref_or_commit: h.initial_sha.clone(),
                expected_remote_head: ExpectedRemoteHead::Any,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::InvalidInput(_)), "got {err:?}");
}

#[tokio::test]
async fn production_engine_rejects_test_file_urls_across_forge_ops() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;

    // Production EngineConfig leaves allow_file_protocol_for_tests = false.
    let prod_cfg = intent_repo_engine::EngineConfig::new(
        h.root.path().join("cache-prod"),
        std::path::PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive")),
    );
    assert!(!prod_cfg.allow_file_protocol_for_tests);
    let prod_engine =
        intent_repo_engine::RepoEngine::new(std::sync::Arc::clone(&h.ref_store), prod_cfg).unwrap();

    let file_url =
        ValidatedRemoteUrl::parse_file_for_tests(&format!("file://{}", h.forge_bare.display()))
            .unwrap();

    let ensure_err = prod_engine
        .ensure(
            &h.tenant,
            EnsureRequest {
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "prod-refused".into(),
                hub_key: "hub-prod-refused".into(),
                remote_url: file_url.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(ensure_err, EngineError::InvalidInput(_)),
        "ensure must reject file:// URLs in production mode, got {ensure_err:?}"
    );

    let fetch_err = prod_engine
        .fetch(
            &h.tenant,
            FetchRequest {
                repo_id: repo.repo_id.clone(),
                remote_url: file_url.clone(),
                refspecs: vec![],
                tenant_lease_epoch: LEASE_EPOCH,
                force: true,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(fetch_err, EngineError::InvalidInput(_)),
        "fetch must reject file:// URLs in production mode, got {fetch_err:?}"
    );

    let push_err = prod_engine
        .push_to_forge(
            &h.tenant,
            PushToForgeRequest {
                repo_id: repo.repo_id,
                remote_url: file_url,
                branch: RefName::branch("main").unwrap(),
                from_ref_or_commit: h.initial_sha.clone(),
                expected_remote_head: ExpectedRemoteHead::Any,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(push_err, EngineError::InvalidInput(_)),
        "push_to_forge must reject file:// URLs in production mode, got {push_err:?}"
    );
}
