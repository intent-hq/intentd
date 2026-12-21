//! workspace.md "Local folders on an orchestrator": an orchestrator is a
//! server, so `workspace.create` never makes or adopts a folder on its disk.
//! A `githubUrl` create without a path, a `repositoryCheckout` create, and a
//! create from the exact `repositoryPath` of an existing workspace (a sibling
//! or an applied proposal) still work.

use std::path::{Path, PathBuf};

use intent_core::{Error, Result, WorkspaceCreate, WorkspaceListFilter};

use crate::Services;

fn non_blank(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|v| !v.is_empty())
}

/// Whether `input` makes a checkout or folder on the daemon that serves the
/// create when the workspace has no home: any repository source, folder or
/// path. A chat-only create names none.
pub(crate) fn names_checkout(input: &WorkspaceCreate) -> bool {
    input.repository_checkout.is_some()
        || input.plain_folder == Some(true)
        || input.is_new_repo == Some(true)
        || [
            &input.github_url,
            &input.repository_path,
            &input.clone_path,
            &input.worktree_path,
            &input.path,
        ]
        .into_iter()
        .any(|value| non_blank(value.as_deref()).is_some())
}

impl Services {
    /// Refuse a local-folder create on an orchestrator with
    /// [`Error::OrchestratorLocalFolder`], before any side effect, with or
    /// without `githubUrl` / `repositoryCheckout`. `Ok` on every other daemon.
    pub(crate) async fn refuse_local_folder_on_orchestrator(
        &self,
        input: &WorkspaceCreate,
    ) -> Result<()> {
        if !self.orchestrator_mode() {
            return Ok(());
        }
        if input.plain_folder == Some(true)
            || input.is_new_repo == Some(true)
            || non_blank(input.clone_path.as_deref()).is_some()
            || non_blank(input.worktree_path.as_deref()).is_some()
            // Legacy `path` is the workspace's on-disk root when set.
            || non_blank(input.path.as_deref()).is_some()
        {
            return Err(Error::OrchestratorLocalFolder);
        }
        let Some(path) = non_blank(input.repository_path.as_deref()) else {
            return Ok(());
        };
        // `~` first; then kernel semantics: the nearest existing ancestor is
        // canonicalized (symlinks followed) and the missing tail applied, so a
        // symlink inside the cache cannot lead outside it. An uncertain
        // resolution is refused. No git command runs.
        let path = PathBuf::from(intent_core::expand_tilde_string(path));
        let exists = path.exists();
        let Some(path) = crate::plain_folder::resolved(&path) else {
            return Err(Error::OrchestratorLocalFolder);
        };
        let root = self
            .configured_worktrees_location()
            .or_else(|| self.workspaces_root.clone())
            .unwrap_or_else(crate::default_workspaces_root);
        let cache_root = intent_git::repo_cache::cache_root_for(&root);
        let cache = crate::plain_folder::resolved(&cache_root)
            .unwrap_or_else(|| crate::plain_folder::comparable(&cache_root));
        if path.starts_with(&cache) {
            return Ok(());
        }
        if exists {
            // Exactly the repositoryPath of an existing git workspace row
            // (archived included; plain-folder, deleted and pending-delete
            // rows excluded); a folder inside one does not match.
            let known = self
                .store
                .list_workspaces(WorkspaceListFilter::WITH_ARCHIVED)
                .await?;
            for ws in &known {
                let Some(repo) = non_blank(ws.repository_path.as_deref()) else {
                    continue;
                };
                if ws.plain_folder
                    || ws.status == intent_core::WorkspaceStatus::Deleted
                    || crate::plain_folder::comparable(Path::new(repo)) != path
                {
                    continue;
                }
                let deleting = self.pending_workspace_deletes.deadline(
                    &crate::delete_grace::PendingDeleteSubject::Workspace(ws.id.clone()),
                )?;
                if deleting.is_none() {
                    return Ok(());
                }
            }
        }
        Err(Error::OrchestratorLocalFolder)
    }
}

#[cfg(test)]
mod tests {
    use intent_core::{WorkspaceApi, WorkspaceCreate, WorkspaceListFilter};

    #[cfg(unix)]
    use crate::test_support::retire_workspace::create_workspace;
    use crate::test_support::retire_workspace::fixture;
    use crate::test_support::test_tempdir;

    fn path_create(path: &std::path::Path) -> WorkspaceCreate {
        WorkspaceCreate {
            repository_path: Some(path.to_string_lossy().into_owned()),
            ..Default::default()
        }
    }

    // Unix only: the cache-escape case needs a symlink.
    #[cfg(unix)]
    #[intent_test_macros::daemon_test]
    async fn orchestrator_refuses_local_folders_but_keeps_forge_and_known_repositories() {
        let f = fixture().await;
        let existing = create_workspace(&f).await;
        let orchestrator = f.svc.clone().with_orchestrator_mode(true);
        let elsewhere = test_tempdir("intentd-orch-mode-folder-");
        let repo = std::path::PathBuf::from(existing.repository_path.clone().unwrap());
        std::fs::create_dir_all(repo.join("sub")).unwrap();
        // `<cache>/o/r/link/../x` with `link -> <elsewhere>`: the kernel
        // resolves it to `<elsewhere>/x`, outside the cache.
        let cached = intent_git::repo_cache::cache_root_for(&f.root).join("o/r");
        std::fs::create_dir_all(&cached).unwrap();
        std::os::unix::fs::symlink(elsewhere.path(), cached.join("link")).unwrap();
        let escape = cached.join("link").join("..").join("x");

        // Refused: plain folder, new repo, and a path no workspace knows.
        for input in [
            WorkspaceCreate {
                plain_folder: Some(true),
                ..path_create(elsewhere.path())
            },
            WorkspaceCreate {
                is_new_repo: Some(true),
                ..path_create(elsewhere.path())
            },
            path_create(elsewhere.path()),
            path_create(&elsewhere.path().join("new-project")),
            // A folder inside an existing workspace's repository no longer
            // matches, and a caller-chosen clone or worktree path is refused
            // even with a forge source.
            path_create(&repo.join("sub")),
            WorkspaceCreate {
                github_url: Some("https://github.com/o/r.git".into()),
                clone_path: Some(
                    elsewhere
                        .path()
                        .join("clone")
                        .to_string_lossy()
                        .into_owned(),
                ),
                ..Default::default()
            },
            WorkspaceCreate {
                worktree_path: Some(elsewhere.path().join("wt").to_string_lossy().into_owned()),
                ..path_create(&repo)
            },
            WorkspaceCreate {
                github_url: Some("https://github.com/o/r.git".into()),
                ..path_create(elsewhere.path())
            },
            // Legacy `path` is a caller-chosen on-disk root.
            WorkspaceCreate {
                github_url: Some("https://github.com/o/r".into()),
                path: Some(elsewhere.path().to_string_lossy().into_owned()),
                ..Default::default()
            },
            // A symlink inside the cache cannot lead outside it.
            path_create(&escape),
            // A relative path cannot be resolved with certainty.
            path_create(std::path::Path::new("relative/dir")),
        ] {
            let err = orchestrator
                .refuse_local_folder_on_orchestrator(&input)
                .await
                .unwrap_err();
            assert!(
                matches!(err, intent_core::Error::OrchestratorLocalFolder),
                "{err:?}"
            );
        }

        // Allowed: exactly an existing workspace's repository (canonical
        // spellings included), a GitHub URL without a path, the repository
        // cache, and no path at all.
        let cache = intent_git::repo_cache::cache_root_for(&f.root).join("o/r");
        for input in [
            path_create(&repo),
            path_create(&repo.join("sub").join("..")),
            path_create(&cache),
            WorkspaceCreate {
                github_url: Some("https://github.com/o/r.git".into()),
                ..Default::default()
            },
            WorkspaceCreate::default(),
        ] {
            orchestrator
                .refuse_local_folder_on_orchestrator(&input)
                .await
                .unwrap_or_else(|e| panic!("{input:?}: {e:?}"));
        }

        // A plain-folder workspace's folder is not a git workspace row.
        let plain = elsewhere.path().join("plain");
        std::fs::create_dir_all(&plain).unwrap();
        f.svc
            .create_workspace(
                WorkspaceCreate {
                    plain_folder: Some(true),
                    ..path_create(&plain)
                },
                None,
            )
            .await
            .expect("plain-folder workspace on a regular daemon");
        let err = orchestrator
            .refuse_local_folder_on_orchestrator(&path_create(&plain))
            .await
            .unwrap_err();
        assert!(
            matches!(err, intent_core::Error::OrchestratorLocalFolder),
            "{err:?}"
        );

        // A regular daemon never refuses.
        f.svc
            .refuse_local_folder_on_orchestrator(&WorkspaceCreate {
                plain_folder: Some(true),
                ..path_create(elsewhere.path())
            })
            .await
            .unwrap();
    }

    #[intent_test_macros::daemon_test]
    async fn orchestrator_create_refusal_has_no_side_effect() {
        let f = fixture().await;
        let orchestrator = f.svc.clone().with_orchestrator_mode(true);
        let elsewhere = test_tempdir("intentd-orch-mode-folder-");
        let target = elsewhere.path().join("brand-new");
        let err = orchestrator
            .create_workspace(
                WorkspaceCreate {
                    is_new_repo: Some(true),
                    ..path_create(&target)
                },
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, intent_core::Error::OrchestratorLocalFolder),
            "{err:?}"
        );
        assert_eq!(err.code(), -32003);
        assert_eq!(
            err.to_string(),
            "New workspaces on an orchestrator use a GitHub or GitLab repository"
        );
        assert!(!target.exists(), "no folder was made");
        assert!(f
            .store
            .list_workspaces(WorkspaceListFilter::ALL)
            .await
            .unwrap()
            .is_empty());
    }
}
