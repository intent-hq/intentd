//! Ported `UPDATE_HOOK` tests (from `crates/intent-git/src/node_git/tests.rs`)
//! plus `home/rewritten/<sha>` atomic pinning, lease fencing, and CAS conflict
//! tests, all driven end-to-end through real `git push` -> `RepoEngine::receive_pack`.

mod common;

use common::{clone_worktree, commit_in_worktree, TestHarness, LEASE_EPOCH};
use intent_git::hub::AgentRef;
use intent_git::node_git::{AgentRemote, ReceiveRefAllow, ReceiveRefPolicy, MAX_RECEIVE_BYTES};
use intent_repo_engine::{ReceivePackRequest, RefExpectation, RefStore as _, RefUpdate};

const WS: &str = "ws-1";
const AGENT: &str = "agent-1";
const OTHER: &str = "agent-2";

fn agent_remote(agent: &str) -> AgentRemote {
    AgentRemote::new(WS, agent).unwrap()
}

/// Port of `the_hook_allows_only_head_wip_and_well_formed_unapplied_refs`.
#[tokio::test]
async fn policy_allows_only_head_wip_and_well_formed_unapplied_refs() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;
    let work = h.root.path().join("wt");
    clone_worktree(&h.forge_bare, &work);
    let at = commit_in_worktree(&work, "work.txt", "work\n", "agent work");

    let remote = agent_remote(AGENT);
    let prefix = remote.ref_prefix();
    let policy = remote.receive_policy();

    for name in [
        format!("UNAPPLIED/{at}"),
        format!("unapplied/{}", at.to_uppercase()),
        format!("unapplied/x/{at}"),
        format!("unapplied/{}", &at[..12]),
        "unknown".to_owned(),
        "base".to_owned(),
        "head/extra".to_owned(),
    ] {
        let target = format!("{prefix}{name}");
        let (ok, _stderr, _res) = h
            .run_git_push(
                &work,
                ReceivePackRequest {
                    repo_id: repo.repo_id.clone(),
                    tenant_lease_epoch: LEASE_EPOCH,
                    policy: policy.clone(),
                },
                &[&format!("+HEAD:{target}")],
            )
            .await;
        assert!(!ok, "{name} should have been refused");
        assert_eq!(
            h.get_ref(&repo.repo_id, &target).await,
            None,
            "{name} written"
        );
    }

    for allowed in [
        format!("{prefix}head"),
        format!("{prefix}wip"),
        format!("{prefix}unapplied/{at}"),
    ] {
        let (ok, stderr, res) = h
            .run_git_push(
                &work,
                ReceivePackRequest {
                    repo_id: repo.repo_id.clone(),
                    tenant_lease_epoch: LEASE_EPOCH,
                    policy: policy.clone(),
                },
                &[&format!("+HEAD:{allowed}")],
            )
            .await;
        assert!(ok, "{allowed} should succeed: {stderr}; res={res:?}");
        assert_eq!(h.get_ref(&repo.repo_id, &allowed).await, Some(at.clone()));
    }
}

/// Port of `the_hook_stays_inside_the_sessions_prefix` and
/// `pushes_outside_the_agents_prefix_are_rejected`.
#[tokio::test]
async fn policy_stays_inside_sessions_prefix() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;
    let work = h.root.path().join("wt");
    clone_worktree(&h.forge_bare, &work);
    let sha = commit_in_worktree(&work, "f.txt", "x\n", "work");

    let home = AgentRemote::home("w1", "home-1").unwrap();
    let agent = AgentRemote::new("w1", "a1").unwrap();
    let home_prefix = home.ref_prefix();
    let agent_prefix = agent.ref_prefix();

    for refused in [
        format!("{home_prefix}rewritten/agents/x/head"),
        format!("{home_prefix}orphaned/agents/x/wip"),
        format!("{home_prefix}rewritten/{sha}"),
        format!("{home_prefix}head/extra"),
        format!("{agent_prefix}head"),
        "refs/intent/ws/w2/home/head".to_owned(),
        "refs/heads/main".to_owned(),
        "refs/heads/evil".to_owned(),
        "refs/tags/evil".to_owned(),
    ] {
        let (ok, _stderr, _res) = h
            .run_git_push(
                &work,
                ReceivePackRequest {
                    repo_id: repo.repo_id.clone(),
                    tenant_lease_epoch: LEASE_EPOCH,
                    policy: home.receive_policy(),
                },
                &[&format!("+HEAD:{refused}")],
            )
            .await;
        assert!(!ok, "home session should refuse {refused}");
    }

    for refused in [
        "refs/intent/ws/w1/agents/a2/head".to_owned(),
        format!("{home_prefix}head"),
        agent_remote(OTHER).ref_name(AgentRef::Head),
    ] {
        let (ok, _stderr, _res) = h
            .run_git_push(
                &work,
                ReceivePackRequest {
                    repo_id: repo.repo_id.clone(),
                    tenant_lease_epoch: LEASE_EPOCH,
                    policy: agent.receive_policy(),
                },
                &[&format!("+HEAD:{refused}")],
            )
            .await;
        assert!(!ok, "agent session should refuse {refused}");
    }

    // Invalid prefix outside refs/intent/ws/*/ is rejected.
    let bad_policy = ReceiveRefPolicy {
        prefix: "refs/".to_owned(),
        allow: ReceiveRefAllow::Standard,
        pin_rewritten: false,
        max_receive_bytes: MAX_RECEIVE_BYTES,
    };
    let (ok, _stderr, _res) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: bad_policy,
            },
            &["+HEAD:refs/heads/main"],
        )
        .await;
    assert!(!ok, "invalid prefix must be refused");
}

/// Port of `unapplied_refs_are_create_only_and_named_by_their_commit`,
/// `repinning_the_same_commit_succeeds`, and `a_pin_over_a_different_commit_is_refused`.
#[tokio::test]
async fn unapplied_refs_are_create_only_idempotent_and_named_by_commit() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;
    let work = h.root.path().join("wt");
    clone_worktree(&h.forge_bare, &work);
    let c1 = commit_in_worktree(&work, "a.txt", "1\n", "c1");
    let c2 = commit_in_worktree(&work, "a.txt", "2\n", "c2");

    let remote = agent_remote(AGENT);
    let policy = remote.receive_policy();
    let pinned_c1 = remote.unapplied_ref(&c1);

    // Create unapplied/<c1> pointing to c1 succeeds.
    let (ok, stderr, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[&format!("{c1}:{pinned_c1}")],
        )
        .await;
    assert!(ok, "create unapplied pin failed: {stderr}");
    assert_eq!(h.get_ref(&repo.repo_id, &pinned_c1).await, Some(c1.clone()));

    // Repinning the same commit succeeds (idempotent retry).
    let (ok, stderr, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[&format!("{c1}:{pinned_c1}")],
        )
        .await;
    assert!(ok, "repinning same commit should succeed: {stderr}");
    assert_eq!(h.get_ref(&repo.repo_id, &pinned_c1).await, Some(c1.clone()));

    // Force-updating or deleting an existing unapplied ref is refused.
    let (ok, _, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[&format!("+{c2}:{pinned_c1}")],
        )
        .await;
    assert!(!ok, "updating existing unapplied pin must be refused");

    let (ok, _, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[&format!(":{pinned_c1}")],
        )
        .await;
    assert!(!ok, "deleting unapplied pin must be refused");
    assert_eq!(h.get_ref(&repo.repo_id, &pinned_c1).await, Some(c1.clone()));

    // Misnamed unapplied ref (name != commit) is refused.
    let misnamed = remote.unapplied_ref(&h.initial_sha);
    let (ok, _, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[&format!("{c2}:{misnamed}")],
        )
        .await;
    assert!(!ok, "misnamed unapplied pin must be refused");
    assert_eq!(h.get_ref(&repo.repo_id, &misnamed).await, None);

    // Pinning over a ref that already holds a different commit (even fast-forward) is refused.
    let pinned_c2 = remote.unapplied_ref(&c2);
    h.ref_store
        .update_refs(
            h.tenant.tenant(),
            &repo.repo_id,
            LEASE_EPOCH,
            &[RefUpdate {
                name: pinned_c2.clone(),
                expected: RefExpectation::Absent,
                new_target: Some(c1.clone()),
            }],
        )
        .await
        .unwrap();
    let (ok, _, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[&format!("{c2}:{pinned_c2}")],
        )
        .await;
    assert!(!ok, "pin over different commit must be refused");
    assert_eq!(h.get_ref(&repo.repo_id, &pinned_c2).await, Some(c1));
}

/// Port of `a_moved_homes_last_push_creates_only_its_orphaned_refs`.
#[tokio::test]
async fn moved_homes_last_push_creates_only_its_orphaned_refs() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;
    let work = h.root.path().join("wt");
    clone_worktree(&h.forge_bare, &work);
    let c1 = commit_in_worktree(&work, "dirty.txt", "left behind\n", "wip1");
    let c2 = commit_in_worktree(&work, "dirty.txt", "changed\n", "wip2");

    let home = AgentRemote::home(WS, "home-1").unwrap();
    let orphaned = home.orphaned("20261114T140107Z").unwrap();
    let policy = orphaned.receive_policy();
    let orph_head = orphaned.ref_name(AgentRef::Head);
    let orph_wip = orphaned.ref_name(AgentRef::Wip);

    // Creating orphaned head and wip succeeds.
    let (ok, stderr, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[
                &format!("{}:{orph_head}", h.initial_sha),
                &format!("{c1}:{orph_wip}"),
            ],
        )
        .await;
    assert!(ok, "orphaned create failed: {stderr}");
    assert_eq!(
        h.get_ref(&repo.repo_id, &orph_head).await,
        Some(h.initial_sha.clone())
    );
    assert_eq!(h.get_ref(&repo.repo_id, &orph_wip).await, Some(c1.clone()));

    // Retrying the same commits succeeds.
    let (ok, stderr, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[
                &format!("{}:{orph_head}", h.initial_sha),
                &format!("{c1}:{orph_wip}"),
            ],
        )
        .await;
    assert!(ok, "orphaned idempotent retry failed: {stderr}");

    // Updating orphaned wip to a different commit is refused (create-only).
    let (ok, _, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[&format!("+{c2}:{orph_wip}")],
        )
        .await;
    assert!(!ok, "updating orphaned ref must be refused");
    assert_eq!(h.get_ref(&repo.repo_id, &orph_wip).await, Some(c1));

    // Any other ref is refused by an orphaned session.
    for target in [
        home.ref_name(AgentRef::Head),
        home.ref_name(AgentRef::Wip),
        format!("{}orphaned/20200101T000000Z/head", home.ref_prefix()),
        format!("{}orphaned/20261114T140107Z/other", home.ref_prefix()),
    ] {
        let (ok, _, _) = h
            .run_git_push(
                &work,
                ReceivePackRequest {
                    repo_id: repo.repo_id.clone(),
                    tenant_lease_epoch: LEASE_EPOCH,
                    policy: policy.clone(),
                },
                &[&format!("+HEAD:{target}")],
            )
            .await;
        assert!(!ok, "orphaned session should refuse {target}");
        assert_eq!(h.get_ref(&repo.repo_id, &target).await, None);
    }

    // Standard home session cannot write orphaned refs.
    let target = format!("{}orphaned/20261114T150000Z/head", home.ref_prefix());
    let (ok, _, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: home.receive_policy(),
            },
            &[&format!("HEAD:{target}")],
        )
        .await;
    assert!(!ok, "standard home session must refuse orphaned refs");
    assert_eq!(h.get_ref(&repo.repo_id, &target).await, None);
}

/// Move-target home before switch (`pins_only`) refuses `head`/`wip` and allows `unapplied/<sha>`.
#[tokio::test]
async fn pins_only_home_refuses_head_and_wip_and_allows_unapplied_pins() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;
    let work = h.root.path().join("wt");
    clone_worktree(&h.forge_bare, &work);
    let c1 = commit_in_worktree(&work, "pin.txt", "pin\n", "pin");

    let home = AgentRemote::home(WS, "home-2").unwrap().pins_only();
    let policy = home.receive_policy();

    for refused in [home.ref_name(AgentRef::Head), home.ref_name(AgentRef::Wip)] {
        let (ok, _, _) = h
            .run_git_push(
                &work,
                ReceivePackRequest {
                    repo_id: repo.repo_id.clone(),
                    tenant_lease_epoch: LEASE_EPOCH,
                    policy: policy.clone(),
                },
                &[&format!("+HEAD:{refused}")],
            )
            .await;
        assert!(!ok, "pins_only must refuse {refused}");
    }

    let pin = home.unapplied_ref(&c1);
    let (ok, stderr, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy,
            },
            &[&format!("{c1}:{pin}")],
        )
        .await;
    assert!(ok, "pins_only must allow unapplied pin: {stderr}");
    assert_eq!(h.get_ref(&repo.repo_id, &pin).await, Some(c1));
}

/// Superproject home push pins `home/rewritten/<old_sha>` in the same transaction
/// when `home/head` is rewritten (non-fast-forward), and does NOT pin on fast-forward.
#[tokio::test]
async fn superproject_home_push_pins_rewritten_head_atomically() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;
    let work = h.root.path().join("wt");
    clone_worktree(&h.forge_bare, &work);

    let home = AgentRemote::home(WS, "home-1").unwrap();
    let head_ref = home.ref_name(AgentRef::Head);
    let policy = home.receive_policy();
    assert!(policy.pin_rewritten);

    // 1. Initial push of c1 to home/head.
    let c1 = commit_in_worktree(&work, "a.txt", "c1\n", "c1");
    let (ok, stderr, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[&format!("{c1}:{head_ref}")],
        )
        .await;
    assert!(ok, "initial home push failed: {stderr}");

    // 2. Fast-forward push c1 -> c2: no rewritten pin created.
    let c2 = commit_in_worktree(&work, "a.txt", "c2\n", "c2");
    let (ok, stderr, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[&format!("{c2}:{head_ref}")],
        )
        .await;
    assert!(ok, "ff home push failed: {stderr}");
    assert_eq!(
        h.get_ref(
            &repo.repo_id,
            &format!("{}rewritten/{c1}", home.ref_prefix())
        )
        .await,
        None,
        "fast-forward should not create rewritten pin"
    );

    // 3. Rewrite (amend/reset back to initial_sha and create divergent c3) -> force push:
    //    home/rewritten/<c2> MUST be created atomically in the same transaction.
    common::git(&work, &["reset", "--hard", &h.initial_sha]);
    let c3 = commit_in_worktree(&work, "a.txt", "c3-rewritten\n", "c3");
    let (ok, stderr, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy,
            },
            &[&format!("+{c3}:{head_ref}")],
        )
        .await;
    assert!(ok, "rewrite home push failed: {stderr}");
    assert_eq!(h.get_ref(&repo.repo_id, &head_ref).await, Some(c3));
    assert_eq!(
        h.get_ref(
            &repo.repo_id,
            &format!("{}rewritten/{c2}", home.ref_prefix())
        )
        .await,
        Some(c2),
        "rewritten head must be pinned atomically"
    );
}

/// A stale tenant-lease epoch refuses the push and leaves refs unchanged.
#[tokio::test]
async fn stale_lease_epoch_refuses_receive_pack() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;
    let work = h.root.path().join("wt");
    clone_worktree(&h.forge_bare, &work);
    let c1 = commit_in_worktree(&work, "x.txt", "x\n", "x");

    let remote = agent_remote(AGENT);
    let head_ref = remote.ref_name(AgentRef::Head);
    let (ok, _stderr, _res) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH - 1, // stale!
                policy: remote.receive_policy(),
            },
            &[&format!("{c1}:{head_ref}")],
        )
        .await;
    assert!(!ok, "stale lease epoch must refuse push");
    assert_eq!(h.get_ref(&repo.repo_id, &head_ref).await, None);
}

/// Submodule home push does NOT pin `home/rewritten/<sha>` even on rewrite.
#[tokio::test]
async fn submodule_home_push_does_not_pin_rewritten_head() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;
    let work = h.root.path().join("wt");
    clone_worktree(&h.forge_bare, &work);

    let sub_home = AgentRemote::home(WS, "home-1")
        .unwrap()
        .with_module("sub-1")
        .unwrap();
    let head_ref = sub_home.ref_name(AgentRef::Head);
    let policy = sub_home.receive_policy();
    assert!(!policy.pin_rewritten);

    let c1 = commit_in_worktree(&work, "s.txt", "1\n", "c1");
    let (ok, stderr, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy: policy.clone(),
            },
            &[&format!("{c1}:{head_ref}")],
        )
        .await;
    assert!(ok, "initial sub push failed: {stderr}");

    common::git(&work, &["reset", "--hard", &h.initial_sha]);
    let c2 = commit_in_worktree(&work, "s.txt", "2\n", "c2");
    let (ok, stderr, _) = h
        .run_git_push(
            &work,
            ReceivePackRequest {
                repo_id: repo.repo_id.clone(),
                tenant_lease_epoch: LEASE_EPOCH,
                policy,
            },
            &[&format!("+{c2}:{head_ref}")],
        )
        .await;
    assert!(ok, "rewrite sub push failed: {stderr}");
    assert_eq!(h.get_ref(&repo.repo_id, &head_ref).await, Some(c2));
    assert_eq!(
        h.get_ref(
            &repo.repo_id,
            &format!("{}rewritten/{c1}", sub_home.ref_prefix())
        )
        .await,
        None,
        "submodule home push must not create rewritten pin"
    );
}

/// Byte quota refusal on `receive_pack` declines the push and leaves refs unchanged.
#[tokio::test]
async fn byte_quota_exceeded_refuses_receive_pack() {
    let h = TestHarness::new();
    let repo = h.ensure_default_repo().await;
    let work = h.root.path().join("wt");
    clone_worktree(&h.forge_bare, &work);
    let c1 = commit_in_worktree(&work, "big.txt", "quota-exceeding-content\n", "big");

    // Build a second engine sharing the same RefStore & TenantStore with a 1-byte tenant quota.
    let mut cfg = intent_repo_engine::EngineConfig::new(
        h.root.path().join("cache-quota"),
        std::path::PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive")),
    );
    cfg.max_bytes_per_tenant = Some(1);
    cfg.allow_file_protocol_for_tests = true;
    let quota_engine = std::sync::Arc::new(
        intent_repo_engine::RepoEngine::new(std::sync::Arc::clone(&h.ref_store), cfg).unwrap(),
    );

    let remote = agent_remote(AGENT);
    let head_ref = remote.ref_name(AgentRef::Head);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let tenant = h.tenant.clone();
    let req = ReceivePackRequest {
        repo_id: repo.repo_id.clone(),
        tenant_lease_epoch: LEASE_EPOCH,
        policy: remote.receive_policy(),
    };
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        quota_engine.receive_pack(&tenant, req, stream).await
    });

    let bridge = h.root.path().join("stdio_tcp_bridge.py");
    let output = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
        tokio::process::Command::new("git")
            .arg("-C")
            .arg(&work)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("INTENT_TEST_GIT_PORT", port.to_string())
            .env("GIT_SSH_VARIANT", "simple")
            .env("GIT_SSH_COMMAND", format!("python3 {}", bridge.display()))
            .args(["push", "ssh://dummy/repo", &format!("{c1}:{head_ref}")])
            .output(),
    )
    .await
    .expect("git push timed out")
    .expect("spawn git push");
    let _ = server.await.unwrap();

    assert!(
        !output.status.success(),
        "quota-exceeding push must be refused"
    );
    assert_eq!(h.get_ref(&repo.repo_id, &head_ref).await, None);
}
