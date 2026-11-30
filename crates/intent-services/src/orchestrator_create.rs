//! workspace.md "Local folders on an orchestrator": an orchestrator is a
//! server, so `workspace.create` never makes or adopts a folder on its disk.
//! GitHub and GitLab sources, and the repository of an existing workspace (a
//! sibling or an applied proposal), still work.

use std::path::{Path, PathBuf};

use intent_core::{Error, Result, WorkspaceCreate, WorkspaceListFilter};

use crate::Services;

impl Services {
    /// Refuse a local-folder create on an orchestrator with
    /// [`Error::OrchestratorLocalFolder`], before any side effect. `Ok` on
    /// every other daemon and for every other source.
    pub(crate) async fn refuse_local_folder_on_orchestrator(
        &self,
        input: &WorkspaceCreate,
    ) -> Result<()> {
        if !self.orchestrator_mode() {
            return Ok(());
        }
        if input.plain_folder == Some(true) || input.is_new_repo == Some(true) {
            return Err(Error::OrchestratorLocalFolder);
        }
        let Some(path) = input
            .repository_path
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
        else {
            return Ok(());
        };
        let forge_source = input
            .github_url
            .as_deref()
            .is_some_and(|u| !u.trim().is_empty())
            || input.repository_checkout.is_some();
        if forge_source {
            return Ok(());
        }
        let path =
            crate::plain_folder::comparable(Path::new(&intent_core::expand_tilde_string(path)));
        let root = self
            .configured_worktrees_location()
            .or_else(|| self.workspaces_root.clone())
            .unwrap_or_else(crate::default_workspaces_root);
        let cache = crate::plain_folder::comparable(&intent_git::repo_cache::cache_root_for(&root));
        if path.starts_with(&cache) {
            return Ok(());
        }
        // A sibling or applied proposal names the repository of an existing
        // workspace, or a folder inside it (whose git top level it is).
        let known = self
            .store
            .list_workspaces(WorkspaceListFilter::WITH_ARCHIVED)
            .await?;
        let inside_known = known
            .iter()
            .filter_map(|ws| ws.repository_path.as_deref())
            .filter(|repo| !repo.trim().is_empty())
            .map(|repo| crate::plain_folder::comparable(&PathBuf::from(repo)))
            .any(|repo| path.starts_with(repo));
        if inside_known {
            return Ok(());
        }
        Err(Error::OrchestratorLocalFolder)
    }
}

#[cfg(test)]
mod tests {
    use intent_core::{WorkspaceApi, WorkspaceCreate, WorkspaceListFilter};

    use crate::test_support::retire_workspace::{create_workspace, fixture};
    use crate::test_support::test_tempdir;

    fn path_create(path: &std::path::Path) -> WorkspaceCreate {
        WorkspaceCreate {
            repository_path: Some(path.to_string_lossy().into_owned()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn orchestrator_refuses_local_folders_but_keeps_forge_and_known_repositories() {
        let f = fixture().await;
        let existing = create_workspace(&f).await;
        let orchestrator = f.svc.clone().with_orchestrator_mode(true);
        let elsewhere = test_tempdir("intentd-orchestrator-folder-");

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

        // Allowed: an existing workspace's repository (and a folder in it),
        // GitHub sources, the repository cache, and no path at all.
        let repo = std::path::PathBuf::from(existing.repository_path.clone().unwrap());
        let cache = intent_git::repo_cache::cache_root_for(&f.root).join("o/r");
        for input in [
            path_create(&repo),
            path_create(&repo.join("sub/dir")),
            path_create(&cache),
            WorkspaceCreate {
                github_url: Some("https://github.com/o/r.git".into()),
                ..path_create(elsewhere.path())
            },
            WorkspaceCreate::default(),
        ] {
            orchestrator
                .refuse_local_folder_on_orchestrator(&input)
                .await
                .unwrap_or_else(|e| panic!("{input:?}: {e:?}"));
        }

        // A regular daemon never refuses.
        f.svc
            .refuse_local_folder_on_orchestrator(&WorkspaceCreate {
                plain_folder: Some(true),
                ..path_create(elsewhere.path())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn orchestrator_create_refusal_has_no_side_effect() {
        let f = fixture().await;
        let orchestrator = f.svc.clone().with_orchestrator_mode(true);
        let elsewhere = test_tempdir("intentd-orchestrator-folder-");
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
