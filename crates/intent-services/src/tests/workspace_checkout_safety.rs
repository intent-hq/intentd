//! Regression tests for shared checkout ownership, serialization, and deletion
//! safety (`intent-hq/intent#6229`).

use std::path::{Path, PathBuf};

use intent_core::{
    CheckoutMode, Error, Workspace, WorkspaceApi, WorkspaceCreate, WorkspaceGitRoot,
    WorkspaceGitRootId, WorkspaceGitRootSource, WorkspaceId, WorkspaceStatus, WorkspaceUpdate,
};
use intent_store::Store;

use super::{TempDb, WorkspacesRoot};
#[cfg(unix)]
use crate::checkout_ownership::CheckoutReferenceGuard;
use crate::checkout_ownership::{try_detach_dir_locked, DetachDirOutcome};
use crate::test_support::test_tempdir;
use crate::{EventBus, Services};

fn init_git_repo(dir: &Path, origin_url: Option<&str>) {
    std::fs::create_dir_all(dir).expect("mkdir repo");
    let repo = git2::Repository::init(dir).expect("git init");
    let mut cfg = repo.config().expect("config");
    cfg.set_str("user.name", "Test User").unwrap();
    cfg.set_str("user.email", "test@example.com").unwrap();
    std::fs::write(dir.join("README.md"), "initial content\n").unwrap();
    let mut idx = repo.index().unwrap();
    idx.add_path(Path::new("README.md")).unwrap();
    idx.write().unwrap();
    let tree_id = idx.write_tree().unwrap();
    let tree = repo.find_tree(tree_id).unwrap();
    let sig = git2::Signature::now("Test User", "test@example.com").unwrap();
    repo.commit(Some("HEAD"), &sig, &sig, "initial", &tree, &[])
        .unwrap();
    if let Some(url) = origin_url {
        repo.remote("origin", url).unwrap();
    }
}

fn make_workspace(id: &str) -> Workspace {
    let now = intent_core::now_iso();
    Workspace {
        id: WorkspaceId(id.to_string()),
        title: id.to_string(),
        branch: "main".to_string(),
        base_ref: Some("main".to_string()),
        status: WorkspaceStatus::Active,
        activity: intent_core::WorkspaceActivity::Idle,
        attention: intent_core::WorkspaceAttention::None,
        created_at: now.clone(),
        updated_at: now.clone(),
        last_activity: Some(now),
        ..Default::default()
    }
}

async fn new_harness() -> (TempDb, WorkspacesRoot, Store, Services) {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_root = WorkspacesRoot::new();
    let svc = Services::new_isolated(store.clone())
        .with_event_bus(EventBus::new(store.clone()))
        .with_workspaces_root(ws_root.path().to_path_buf());
    (tmp, ws_root, store, svc)
}

#[intent_test_macros::daemon_test]
async fn delete_keeps_checkout_and_parent_when_active_or_archived_workspace_references_it() {
    let (_tmp, ws_root, store, svc) = new_harness().await;

    // Seed workspace A in the legacy imported shape (`worktree_path = None`,
    // `repository_path = <root>/ws-a/ios`, `checkout_mode = Direct`).
    let a_checkout = ws_root.path().join("ws-a").join("ios");
    init_git_repo(&a_checkout, Some("https://github.com/intent-hq/ios.git"));
    std::fs::write(a_checkout.join("dirty.txt"), "keep my edits\n").unwrap();

    let mut ws_a = make_workspace("ws-a");
    ws_a.repository_path = Some(a_checkout.to_string_lossy().into_owned());
    ws_a.worktree_path = None;
    ws_a.checkout_mode = Some(CheckoutMode::Direct);
    store.insert_workspace(&ws_a).await.unwrap();

    // Archived workspace B references A's checkout via `repository_path` (e.g.
    // a linked worktree consumer whose source git repo lives in A's folder).
    let mut ws_b = make_workspace("ws-b");
    ws_b.repository_path = Some(a_checkout.to_string_lossy().into_owned());
    ws_b.worktree_path = Some(
        ws_root
            .path()
            .join("ws-b")
            .join("ios")
            .to_string_lossy()
            .into_owned(),
    );
    ws_b.checkout_mode = Some(CheckoutMode::Worktree);
    ws_b.archived = true;
    ws_b.status = WorkspaceStatus::Archived;
    store.insert_workspace(&ws_b).await.unwrap();

    svc.delete_workspace(WorkspaceId("ws-a".into()))
        .await
        .expect("delete ws-a");
    svc.store_tasks.drain_finite().await;

    assert!(
        a_checkout.is_dir(),
        "archived consumer referencing repository_path must protect A's checkout"
    );
    assert_eq!(
        std::fs::read_to_string(a_checkout.join("dirty.txt")).unwrap(),
        "keep my edits\n"
    );
    assert!(
        git2::Repository::open(&a_checkout).is_ok(),
        "git metadata must remain valid"
    );
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn delete_keeps_checkout_when_referenced_via_symlink_or_nested_path() {
    let (_tmp, ws_root, store, svc) = new_harness().await;

    // Symlink alias + nested path reference via `path`.
    let a_checkout = ws_root.path().join("ws-sym").join("repo");
    init_git_repo(&a_checkout, None);
    let nested = a_checkout.join("packages").join("app");
    std::fs::create_dir_all(&nested).unwrap();
    let alias_dir = test_tempdir("sym-alias");
    let alias = alias_dir.path().join("repo-link");
    std::os::unix::fs::symlink(&a_checkout, &alias).unwrap();

    let mut ws_a = make_workspace("ws-sym");
    ws_a.repository_path = Some(a_checkout.to_string_lossy().into_owned());
    ws_a.worktree_path = Some(a_checkout.to_string_lossy().into_owned());
    ws_a.checkout_mode = Some(CheckoutMode::Direct);
    store.insert_workspace(&ws_a).await.unwrap();

    let mut ws_b = make_workspace("ws-consumer");
    ws_b.path = Some(
        alias
            .join("packages")
            .join("app")
            .to_string_lossy()
            .into_owned(),
    );
    store.insert_workspace(&ws_b).await.unwrap();

    svc.delete_workspace(WorkspaceId("ws-sym".into()))
        .await
        .expect("delete ws-sym");
    svc.store_tasks.drain_finite().await;

    assert!(
        a_checkout.is_dir() && nested.is_dir(),
        "symlinked nested reference must protect checkout and parent sweep"
    );
}

#[intent_test_macros::daemon_test]
async fn delete_keeps_checkout_when_referenced_by_workspace_git_root_and_gates_registration() {
    let (_tmp, ws_root, store, svc) = new_harness().await;

    let c_checkout = ws_root.path().join("ws-root-owner").join("repo");
    init_git_repo(&c_checkout, None);
    let mut ws_c = make_workspace("ws-root-owner");
    ws_c.repository_path = Some(c_checkout.to_string_lossy().into_owned());
    ws_c.worktree_path = Some(c_checkout.to_string_lossy().into_owned());
    ws_c.checkout_mode = Some(CheckoutMode::Direct);
    store.insert_workspace(&ws_c).await.unwrap();

    let ws_consumer = make_workspace("ws-consumer");
    store.insert_workspace(&ws_consumer).await.unwrap();

    let now = intent_core::now_iso();
    // Registering another workspace's daemon-owned checkout via `register_git_root_existing`
    // is refused under `checkout_lifecycle`.
    let owned_root = WorkspaceGitRoot {
        id: WorkspaceGitRootId("root-owned".into()),
        workspace_id: ws_consumer.id.clone(),
        path: c_checkout.to_string_lossy().into_owned(),
        source: WorkspaceGitRootSource::Agent,
        repo_owner: None,
        repo_name: Some("repo".into()),
        registered_by_agent_ids: vec![],
        registered_commit_sha: None,
        pr_number: None,
        pr_url: None,
        pr_status: None,
        pull_requests: None,
        created_at: now.clone(),
        updated_at: now.clone(),
    };
    let err = svc
        .register_git_root_existing(&owned_root)
        .await
        .expect_err("registering another workspace's owned checkout must be rejected");
    assert!(matches!(err, Error::InvalidParams(_)), "got {err:?}");

    // Registering a path that was already detached from disk is refused under `checkout_lifecycle`.
    let missing_dir = ws_root.path().join("already-detached-repo");
    let mut missing_root = owned_root.clone();
    missing_root.id = WorkspaceGitRootId("root-missing".into());
    missing_root.path = missing_dir.to_string_lossy().into_owned();
    let err = svc
        .register_git_root_existing(&missing_root)
        .await
        .expect_err("registering a missing/detached path must be rejected");
    assert!(matches!(err, Error::InvalidParams(_)), "got {err:?}");

    // A pre-existing secondary `workspace_git_root` reference still protects
    // the checkout during deletion.
    let mut legacy_root = owned_root;
    legacy_root.id = WorkspaceGitRootId("root-1".into());
    store.upsert_workspace_git_root(&legacy_root).await.unwrap();

    svc.delete_workspace(WorkspaceId("ws-root-owner".into()))
        .await
        .expect("delete ws-root-owner");
    svc.store_tasks.drain_finite().await;

    assert!(
        c_checkout.is_dir(),
        "secondary workspace_git_root reference must protect checkout from deletion"
    );
}

#[intent_test_macros::daemon_test]
async fn cleanup_keeps_cache_dir_when_another_workspace_references_it() {
    let (_tmp, ws_root, store, svc) = new_harness().await;

    let a_dir = ws_root.path().join("ws-cache-a");
    let cache_dir = a_dir.join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();
    std::fs::write(cache_dir.join("keep.txt"), "protected\n").unwrap();

    let mut ws_a = make_workspace("ws-cache-a");
    ws_a.worktree_path = Some(a_dir.join("repo").to_string_lossy().into_owned());
    store.insert_workspace(&ws_a).await.unwrap();

    let mut ws_b = make_workspace("ws-cache-b");
    ws_b.path = Some(cache_dir.to_string_lossy().into_owned());
    store.insert_workspace(&ws_b).await.unwrap();

    svc.cleanup_workspace(WorkspaceId("ws-cache-a".into()))
        .await
        .expect("cleanup ws-cache-a");

    assert!(
        cache_dir.join("keep.txt").is_file(),
        "workspace.cleanup must not remove cache dir referenced by another workspace"
    );
}

#[intent_test_macros::daemon_test]
async fn retire_refuses_and_preserves_checkout_when_another_workspace_references_it() {
    let (_tmp, _ws_root, store, svc) = new_harness().await;

    let user_repo_dir = test_tempdir("retire-ref-user-repo");
    let user_repo = user_repo_dir.path().join("repo");
    init_git_repo(&user_repo, None);

    let ws_a = svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(user_repo.to_string_lossy().into_owned()),
                branch: Some("feat/retire-shared".into()),
                skip_base_refresh: Some(true),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("create ws_a")
        .workspace;
    let a_wt = PathBuf::from(ws_a.worktree_path.as_deref().unwrap());
    assert!(a_wt.is_dir());

    // Archive A and simulate a pre-existing row B still referencing A's checkout.
    svc.update_workspace(
        ws_a.id.clone(),
        WorkspaceUpdate {
            archived: Some(true),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut ws_b = make_workspace("ws-retire-consumer");
    ws_b.path = Some(a_wt.to_string_lossy().into_owned());
    store.insert_workspace(&ws_b).await.unwrap();

    let err = svc
        .retire_workspace(ws_a.id.clone(), None)
        .await
        .expect_err("retire must refuse when another workspace references the checkout");
    assert!(matches!(err, Error::InvalidParams(_)), "got {err:?}");
    assert!(
        a_wt.is_dir(),
        "refused retire must leave the shared checkout directory untouched"
    );
}

#[intent_test_macros::daemon_test]
async fn create_and_update_reject_direct_reuse_of_owned_checkout_before_disk_touch() {
    let (_tmp, ws_root, store, svc) = new_harness().await;

    // Seed imported workspace A (legacy `worktree_path = None` shape).
    let a_checkout = ws_root.path().join("ws-owned-a").join("ios");
    init_git_repo(&a_checkout, Some("https://github.com/intent-hq/ios.git"));
    std::fs::write(a_checkout.join("uncommitted.txt"), "untouched\n").unwrap();
    let head_before = intent_git::refs::rev_parse(&a_checkout, "HEAD").unwrap();

    let mut ws_a = make_workspace("ws-owned-a");
    ws_a.repository_path = Some(a_checkout.to_string_lossy().into_owned());
    ws_a.worktree_path = None;
    ws_a.checkout_mode = Some(CheckoutMode::Direct);
    store.insert_workspace(&ws_a).await.unwrap();

    // 1. skipIsolation: true on A's checkout -> rejected.
    let err = svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(a_checkout.to_string_lossy().into_owned()),
                skip_isolation: Some(true),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("skipIsolation reuse must be rejected");
    assert!(matches!(err, Error::InvalidParams(_)), "got {err:?}");

    // 2. isNewRepo: true on A's checkout -> rejected before checkout_branch.
    let err = svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(a_checkout.to_string_lossy().into_owned()),
                is_new_repo: Some(true),
                branch: Some("feat/should-not-switch".into()),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("isNewRepo reuse must be rejected");
    assert!(matches!(err, Error::InvalidParams(_)), "got {err:?}");

    // 3. Explicit worktreePath override pointing to A's checkout -> rejected.
    let user_repo_dir = test_tempdir("wt-override-repo");
    let user_repo = user_repo_dir.path().join("other");
    init_git_repo(&user_repo, None);
    let err = svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(user_repo.to_string_lossy().into_owned()),
                worktree_path: Some(a_checkout.to_string_lossy().into_owned()),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("worktreePath override into another owned checkout must be rejected");
    assert!(matches!(err, Error::InvalidParams(_)), "got {err:?}");

    // 4. Explicit `path` pointing to A's checkout -> rejected.
    let err = svc
        .create_workspace(
            WorkspaceCreate {
                path: Some(a_checkout.to_string_lossy().into_owned()),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("path override into another owned checkout must be rejected");
    assert!(matches!(err, Error::InvalidParams(_)), "got {err:?}");

    // 4b. `plainFolder: true` targeting another workspace's daemon-owned
    // checkout under a historical custom root (outside `ws_root`, so
    // `InsideWorkspacesRoot` does not catch it) -> rejected by
    // `admit_create_checkout` before touching disk.
    let hist_root = test_tempdir("hist-custom-root");
    let hist_checkout = hist_root.path().join("ws-hist-owner").join("checkout");
    std::fs::create_dir_all(&hist_checkout).unwrap();
    let mut ws_hist = make_workspace("ws-hist-owner");
    ws_hist.repository_path = Some(hist_checkout.to_string_lossy().into_owned());
    ws_hist.worktree_path = Some(hist_checkout.to_string_lossy().into_owned());
    ws_hist.checkout_mode = Some(CheckoutMode::Direct);
    store.insert_workspace(&ws_hist).await.unwrap();
    let err = svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(hist_checkout.to_string_lossy().into_owned()),
                plain_folder: Some(true),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err(
            "plainFolder reuse of another owned checkout under a historical root must be rejected",
        );
    assert!(matches!(err, Error::InvalidParams(_)), "got {err:?}");

    // 5. workspace.update attempting to repoint B to A's checkout -> rejected.
    let ws_b = make_workspace("ws-other-b");
    store.insert_workspace(&ws_b).await.unwrap();
    for upd in [
        WorkspaceUpdate {
            path: Some(a_checkout.to_string_lossy().into_owned()),
            ..Default::default()
        },
        WorkspaceUpdate {
            worktree_path: Some(a_checkout.to_string_lossy().into_owned()),
            ..Default::default()
        },
        WorkspaceUpdate {
            repository_path: Some(a_checkout.to_string_lossy().into_owned()),
            ..Default::default()
        },
    ] {
        let err = svc
            .update_workspace(ws_b.id.clone(), upd)
            .await
            .expect_err("workspace.update into another owned checkout must be rejected");
        assert!(matches!(err, Error::InvalidParams(_)), "got {err:?}");
    }

    // Verify A's repo was never modified (still on original branch & HEAD, dirty file intact).
    assert_eq!(
        intent_git::refs::rev_parse(&a_checkout, "HEAD").unwrap(),
        head_before
    );
    assert_eq!(
        std::fs::read_to_string(a_checkout.join("uncommitted.txt")).unwrap(),
        "untouched\n"
    );
}

#[intent_test_macros::daemon_test]
async fn isolated_create_from_owned_standalone_checkout_clones_independently_with_direct_fallback()
{
    let (_tmp, ws_root, store, svc) = new_harness().await;
    let svc = svc.with_force_standalone_direct_clone(true);

    // Seed imported standalone workspace A (`worktree_path = None` legacy shape).
    let a_checkout = ws_root.path().join("ws-standalone-a").join("ios");
    init_git_repo(&a_checkout, Some("https://github.com/intent-hq/ios.git"));

    let mut ws_a = make_workspace("ws-standalone-a");
    ws_a.repository_path = Some(a_checkout.to_string_lossy().into_owned());
    ws_a.worktree_path = None;
    ws_a.checkout_mode = Some(CheckoutMode::Direct);
    store.insert_workspace(&ws_a).await.unwrap();

    // Ordinary isolated create pointing at A's standalone checkout must produce
    // an independent clone (here hitting the unsupported-CoW Direct fallback).
    let ws_b = svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(a_checkout.to_string_lossy().into_owned()),
                branch: Some("feat/independent-b".into()),
                skip_base_refresh: Some(true),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("isolated create from standalone checkout")
        .workspace;

    let b_checkout = PathBuf::from(ws_b.worktree_path.as_deref().expect("worktree_path"));
    assert_eq!(
        ws_b.repository_path.as_deref(),
        ws_b.worktree_path.as_deref(),
        "independent clone owns its own repository_path == worktree_path"
    );
    assert_ne!(b_checkout, a_checkout);
    assert_eq!(ws_b.checkout_mode, Some(CheckoutMode::Direct));
    assert!(
        std::fs::symlink_metadata(b_checkout.join(".git"))
            .unwrap()
            .file_type()
            .is_dir(),
        "independent clone must have its own .git directory, not a linked worktree gitfile"
    );
    let b_repo = git2::Repository::open(&b_checkout).expect("open B repo");
    assert_eq!(
        b_repo.find_remote("origin").unwrap().url().ok(),
        Some("https://github.com/intent-hq/ios.git"),
        "origin must keep the portable remote, not point at A's checkout"
    );
    drop(b_repo);

    // Write uncommitted content in B, then delete A and drain cleanup.
    std::fs::write(b_checkout.join("b-work.txt"), "still alive\n").unwrap();
    svc.delete_workspace(WorkspaceId("ws-standalone-a".into()))
        .await
        .expect("delete A");
    svc.store_tasks.drain_finite().await;

    assert!(
        !ws_root.path().join("ws-standalone-a").exists(),
        "unreferenced A directory should be removed cleanly"
    );
    assert!(b_checkout.is_dir(), "B checkout must survive deleting A");
    assert_eq!(
        std::fs::read_to_string(b_checkout.join("b-work.txt")).unwrap(),
        "still alive\n"
    );
    assert!(
        git2::Repository::open(&b_checkout)
            .and_then(|r| r.statuses(None).map(|_| ()))
            .is_ok(),
        "B git operations must remain valid after A is deleted"
    );
}

#[intent_test_macros::daemon_test]
async fn user_owned_is_new_repo_and_skip_isolation_repos_remain_shareable_and_survive_delete() {
    let (_tmp, ws_root, store, svc) = new_harness().await;

    let user_dir = test_tempdir("user-owned-direct");
    let user_repo = user_dir.path().join("my-app");

    // Create A via `isNewRepo: true` (user-owned Direct checkout outside workspaces root).
    let ws_a = svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(user_repo.to_string_lossy().into_owned()),
                is_new_repo: Some(true),
                branch: Some("main".into()),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("create isNewRepo workspace A")
        .workspace;
    assert_eq!(ws_a.checkout_mode, Some(CheckoutMode::Direct));

    // Create B sharing the same user-owned repo with `skipIsolation: true` -> allowed!
    let ws_b = svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(user_repo.to_string_lossy().into_owned()),
                skip_isolation: Some(true),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("sharing user-owned repo with skipIsolation must remain allowed")
        .workspace;
    assert!(ws_b.skip_worktree);

    // Create C as a normal isolated linked worktree from the same user-owned repo -> allowed!
    let ws_c = svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(user_repo.to_string_lossy().into_owned()),
                branch: Some("feat/c".into()),
                skip_base_refresh: Some(true),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("linked worktree from user-owned isNewRepo must remain allowed")
        .workspace;
    assert_eq!(ws_c.checkout_mode, Some(CheckoutMode::Worktree));
    let c_wt = PathBuf::from(ws_c.worktree_path.as_deref().unwrap());
    assert!(c_wt.is_dir());

    // Delete A -> user_repo and C must survive!
    svc.delete_workspace(ws_a.id.clone()).await.unwrap();
    svc.store_tasks.drain_finite().await;
    assert!(
        user_repo.join(".git").is_dir(),
        "user-owned repo must survive"
    );
    assert!(c_wt.is_dir(), "linked worktree C must survive");

    // Delete C (fresh `Services` after drain) -> unreferenced linked worktree C
    // is removed, user_repo still survives!
    let svc2 = Services::new_isolated(store.clone())
        .with_event_bus(EventBus::new(store.clone()))
        .with_workspaces_root(ws_root.path().to_path_buf());
    svc2.delete_workspace(ws_c.id.clone()).await.unwrap();
    svc2.store_tasks.drain_finite().await;
    assert!(
        !c_wt.exists(),
        "unreferenced linked worktree should be deleted"
    );
    assert!(
        user_repo.join(".git").is_dir(),
        "user-owned repo still survives"
    );
}

#[intent_test_macros::daemon_test]
async fn active_reservation_blocks_concurrent_detach_until_dropped() {
    let (_tmp, ws_root, store, svc) = new_harness().await;

    let a_dir = ws_root.path().join("ws-race");
    let a_checkout = a_dir.join("repo");
    init_git_repo(&a_checkout, None);

    // Simulate an in-flight create/import holding an RAII reservation on
    // `a_checkout` BEFORE its DB row is inserted.
    let reservation = svc
        .checkout_lifecycle
        .reserve(
            WorkspaceId("ws-inflight".into()),
            vec![a_checkout.clone()],
            vec![ws_root.path().join("ws-inflight")],
        )
        .await;

    let outcome = try_detach_dir_locked(
        &svc.checkout_lifecycle,
        &store,
        None,
        None,
        &a_dir,
        "test-race",
    )
    .await;
    assert!(
        matches!(outcome, DetachDirOutcome::Protected),
        "live reservation must protect directory from concurrent detach: {outcome:?}"
    );
    assert!(a_checkout.is_dir());

    // Once the in-flight operation drops its reservation without inserting a row,
    // detaching succeeds atomically.
    drop(reservation);
    let outcome = try_detach_dir_locked(
        &svc.checkout_lifecycle,
        &store,
        None,
        None,
        &a_dir,
        "test-race",
    )
    .await;
    match outcome {
        DetachDirOutcome::Detached(trash) => {
            assert!(!a_dir.exists());
            assert!(trash.is_dir());
            intent_git::fs_remove::remove_dir_all_parallel(&trash).unwrap();
        }
        other => panic!("expected Detached after reservation dropped, got {other:?}"),
    }
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn guard_fails_closed_on_dangling_symlink_reference() {
    let dir = test_tempdir("dangling-ref");
    let dangling = dir.path().join("broken-link");
    std::os::unix::fs::symlink(dir.path().join("does-not-exist"), &dangling).unwrap();
    let candidate = dir.path().join("ws-target");
    std::fs::create_dir_all(&candidate).unwrap();

    let refs = intent_store::WorkspaceCheckoutReferences {
        workspaces: vec![intent_store::WorkspaceCheckoutReference {
            workspace_id: WorkspaceId("ws-other".into()),
            path: Some(dangling.to_string_lossy().into_owned()),
            worktree_path: None,
            repository_path: None,
            checkout_mode: None,
            skip_worktree: false,
            plain_folder: false,
        }],
        git_root_paths: vec![],
        plain_folder_paths: vec![],
    };
    let guard = CheckoutReferenceGuard::from_parts(&refs, &[], None);
    assert!(
        guard.protects_dir(&candidate),
        "unresolvable dangling-symlink reference must fail closed and protect candidate"
    );
}
