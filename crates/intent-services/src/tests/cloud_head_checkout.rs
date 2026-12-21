//! A cloud tenant (`TenantKind::Cloud`, monorepo cloud accounts design
//! §6.8) makes no repository checkout on the server host: a repository
//! `workspace.create` with no machine or sandbox home, and the revive of a
//! retired checkout with no home, are refused with `cloud-managed` before
//! anything is written. A self-hosted tenant is unchanged. The source lint
//! `tests/cloud_head_checkout_lint.rs` lists every checkout site.

use intent_core::{
    Error, TenantKind, WorkspaceApi, WorkspaceCreate, WorkspaceListFilter, WorkspaceStatus,
};

use crate::test_support::retire_workspace::{create_workspace, fixture, Fixture};
use crate::test_support::test_tempdir;

fn assert_cloud_managed<T: std::fmt::Debug>(result: &intent_core::Result<T>, what: &str) {
    match result {
        Err(e @ Error::CloudManaged(_)) => assert_eq!(e.code(), -32003, "{what}"),
        other => panic!("{what}: expected cloud-managed, got {other:?}"),
    }
}

/// Every entry under the workspaces root, recursively, by relative path.
fn tree(root: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            out.push(
                path.strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
            );
            if path.is_dir() {
                stack.push(path);
            }
        }
    }
    out.sort();
    out
}

async fn rows(f: &Fixture) -> usize {
    f.store
        .list_workspaces(WorkspaceListFilter::ALL)
        .await
        .unwrap()
        .len()
}

#[intent_test_macros::daemon_test]
async fn a_cloud_tenant_refuses_every_repository_create_without_a_home() {
    let f = fixture().await;
    let cloud = f.svc.clone().with_tenant_kind(TenantKind::Cloud);
    let elsewhere = test_tempdir("intentd-cloud-checkout-");
    let new_repo = elsewhere.path().join("new-project");
    let repo = f.repo.to_string_lossy().into_owned();
    let cases: Vec<(&str, WorkspaceCreate)> = vec![
        (
            "repositoryPath",
            WorkspaceCreate {
                repository_path: Some(repo.clone()),
                ..Default::default()
            },
        ),
        (
            "repositoryPath with skipIsolation",
            WorkspaceCreate {
                repository_path: Some(repo.clone()),
                skip_isolation: Some(true),
                ..Default::default()
            },
        ),
        (
            "githubUrl",
            WorkspaceCreate {
                github_url: Some("https://github.com/o/r".into()),
                ..Default::default()
            },
        ),
        (
            "githubUrl with clonePath",
            WorkspaceCreate {
                github_url: Some("https://github.com/o/r".into()),
                clone_path: Some(elsewhere.path().join("clone").to_string_lossy().into()),
                ..Default::default()
            },
        ),
        (
            "isNewRepo",
            WorkspaceCreate {
                repository_path: Some(new_repo.to_string_lossy().into_owned()),
                is_new_repo: Some(true),
                ..Default::default()
            },
        ),
        (
            "plainFolder",
            WorkspaceCreate {
                repository_path: Some(new_repo.to_string_lossy().into_owned()),
                plain_folder: Some(true),
                ..Default::default()
            },
        ),
        (
            "worktreePath",
            WorkspaceCreate {
                repository_path: Some(repo.clone()),
                worktree_path: Some(elsewhere.path().join("wt").to_string_lossy().into()),
                ..Default::default()
            },
        ),
        (
            "legacy path",
            WorkspaceCreate {
                path: Some(elsewhere.path().join("legacy").to_string_lossy().into()),
                ..Default::default()
            },
        ),
    ];
    let before = tree(&f.root);
    for (what, input) in cases {
        let result = cloud.create_workspace(input, None).await;
        assert_cloud_managed(&result, what);
        assert_eq!(rows(&f).await, 0, "{what}: no workspace row");
        assert_eq!(tree(&f.root), before, "{what}: nothing under the root");
        assert!(
            std::fs::read_dir(elsewhere.path())
                .unwrap()
                .next()
                .is_none(),
            "{what}: nothing at the caller's path"
        );
    }

    // A chat-only workspace (no repository) is not a checkout.
    let chat = cloud
        .create_workspace(WorkspaceCreate::default(), None)
        .await
        .expect("a chat-only workspace is allowed");
    assert!(chat.workspace.worktree_path.is_none(), "{chat:?}");
    assert!(chat.workspace.repository_path.is_none(), "{chat:?}");

    // A self-hosted tenant keeps creating checkouts on its own host.
    let ws = create_workspace(&f).await;
    assert!(std::path::Path::new(ws.worktree_path.as_deref().unwrap()).is_dir());
}

#[intent_test_macros::daemon_test]
async fn a_cloud_tenant_does_not_revive_a_retired_checkout_without_a_home() {
    let f = fixture().await;
    let ws = create_workspace(&f).await;
    let wt = std::path::PathBuf::from(ws.worktree_path.clone().unwrap());
    f.svc
        .retire_workspace(ws.id.clone(), None)
        .await
        .expect("retire");
    assert!(!wt.exists());

    let cloud = f.svc.clone().with_tenant_kind(TenantKind::Cloud);
    let result = cloud.unarchive_workspace(ws.id.clone()).await;
    assert_cloud_managed(&result, "workspace.unarchive revive");
    assert!(!wt.exists(), "no checkout is made again on the server");
    let row = f.store.get_workspace(&ws.id).await.unwrap();
    assert_eq!(
        row.status,
        WorkspaceStatus::Retired,
        "the row stays retired"
    );
}
