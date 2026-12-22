//! Red-first functional tests for A3d-R7b: hub operations, `accept-changes.*`,
//! attachment short-circuit, git-root maintenance, and metadata watcher routing
//! for cloud workspaces with a home (design §3.4, §4, §12 entries 6–9).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::node_link::HomeCallError;
use intent_core::placement::{AgentPlacement, PlatformAvailability};
use intent_core::remote_launch::{RemoteLaunchNeeds, RemoteLaunchRequest, RemotePlacementView};
use intent_core::{
    with_caller, AgentId, BoxFuture, Caller, Error, HomeId, HomeState, PullRequestInfo,
    PullRequestStatus, Result, TenantKind, Workspace, WorkspaceApi, WorkspaceHome, WorkspaceId,
};
use intent_git::node_git::{cloud_repo_path, AgentRemote, ReceiveRefPolicy};
use intent_git::push::PushOutcome;
use intent_git::ref_storage::{GitStorage, LocalGitStorage};
use intent_git::repo_cache::{CacheEnsureProgress, ProgressChunkFn};
use intent_services::feature_api::feature_ports::{RemoteLaunchPort, RemoteRuntime};
use intent_services::repository_host::RepositoryHost;
use intent_services::Services;
use intent_store::Store;
use serde_json::{json, Map, Value};

#[derive(Debug, Clone)]
struct RecordedPush {
    repo_path: PathBuf,
    remote: String,
    local_ref: String,
    remote_branch: String,
    force: bool,
}

#[derive(Default)]
struct FakeCloudRepositoryHost {
    remote_url: Mutex<Option<String>>,
    pushed: Mutex<Vec<RecordedPush>>,
    remove_lock_calls: Mutex<usize>,
    read_config_calls: Mutex<usize>,
}

impl FakeCloudRepositoryHost {
    fn new(url: &str) -> Self {
        Self {
            remote_url: Mutex::new(Some(url.to_owned())),
            ..Default::default()
        }
    }

    fn pushed(&self) -> Vec<RecordedPush> {
        self.pushed.lock().unwrap().clone()
    }
}

impl RepositoryHost for FakeCloudRepositoryHost {
    fn holds_local_mirror(&self) -> bool {
        false
    }

    fn git_storage(&self) -> Arc<dyn GitStorage> {
        Arc::new(LocalGitStorage)
    }

    fn ensure_cached_repo<'a>(
        &'a self,
        _cache_root: &'a Path,
        _url: &'a str,
        _owner: &'a str,
        _name: &'a str,
        _token: Option<&'a str>,
        _progress: Option<CacheEnsureProgress>,
        _follow_redirects: bool,
    ) -> BoxFuture<'a, Result<PathBuf>> {
        Box::pin(async { Err(Error::CloudManaged("no local disk".into())) })
    }

    fn provision_worktree(
        &self,
        _repo_path: &Path,
        _worktree_name: &str,
        _worktree_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(Error::CloudManaged("no local disk".into()))
    }

    fn provision_cow_checkout(
        &self,
        _source_repo: &Path,
        _checkout_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(Error::CloudManaged("no local disk".into()))
    }

    fn provision_direct_checkout(
        &self,
        _cache_path: &Path,
        _checkout_path: &Path,
        _origin_url: &str,
        _branch: &str,
        _base_ref: Option<&str>,
        _submodule_progress: Option<ProgressChunkFn>,
    ) -> Result<String> {
        Err(Error::CloudManaged("no local disk".into()))
    }

    fn provision_standalone_direct_checkout(
        &self,
        _source_repo: &Path,
        _checkout_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(Error::CloudManaged("no local disk".into()))
    }

    fn upload_pack_session(
        &self,
        _repository: &Path,
        _remote: &AgentRemote,
    ) -> Result<tokio::process::Command> {
        Err(Error::CloudManaged("no local disk".into()))
    }

    fn receive_pack_session(
        &self,
        _repository: &Path,
        _remote: &AgentRemote,
        _policy: &ReceiveRefPolicy,
    ) -> Result<tokio::process::Command> {
        Err(Error::CloudManaged("no local disk".into()))
    }

    fn forge_upload_pack_session(&self, repository: &Path) -> tokio::process::Command {
        intent_git::node_git::forge::upload_pack_command(repository)
    }

    fn forge_fetch<'a>(
        &'a self,
        _repository: &'a Path,
        _url: &'a str,
        _token: Option<&'a str>,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async { true })
    }

    fn follow_mirror(&self, _checkout: &Path, _head: git2::Oid) -> Result<()> {
        Ok(())
    }

    fn push_to_forge(
        &self,
        _worktree: &Path,
        _remote: &str,
        _branch: &str,
        _force: bool,
        _token: Option<&str>,
    ) -> Result<PushOutcome> {
        Err(Error::CloudManaged(
            "push_to_forge requires local worktree; use push_refspec_to_forge".into(),
        ))
    }

    fn push_refspec_to_forge(
        &self,
        worktree: &Path,
        remote: &str,
        local_ref: &str,
        remote_branch: &str,
        force: bool,
        _token: Option<&str>,
    ) -> Result<String> {
        self.pushed.lock().unwrap().push(RecordedPush {
            repo_path: worktree.to_path_buf(),
            remote: remote.to_owned(),
            local_ref: local_ref.to_owned(),
            remote_branch: remote_branch.to_owned(),
            force,
        });
        Ok("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned())
    }

    fn read_git_config<'a>(&'a self, _worktree: &'a Path) -> BoxFuture<'a, Result<String>> {
        *self.read_config_calls.lock().unwrap() += 1;
        let url = self.remote_url.lock().unwrap().clone();
        Box::pin(async move {
            let mut out = String::from(
                "[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = false\n",
            );
            if let Some(url) = url {
                use std::fmt::Write as _;
                let _ = write!(
                    out,
                    "[remote \"origin\"]\n\turl = {url}\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n"
                );
            }
            Ok(out)
        })
    }

    fn remote_url(&self, _repo_path: &Path, remote_name: &str) -> Result<Option<String>> {
        if remote_name != "origin" {
            return Ok(None);
        }
        Ok(self.remote_url.lock().unwrap().clone())
    }

    fn remove_lock_file(&self, _worktree: &Path) -> Result<bool> {
        *self.remove_lock_calls.lock().unwrap() += 1;
        Ok(false)
    }

    fn delete_workspace_refs(&self, _repository: &Path, _workspace_id: &str) -> Result<usize> {
        Ok(0)
    }

    fn create_home_push_sink(&self) -> Result<PathBuf> {
        Ok(PathBuf::from(intent_git::node_git::CLOUD_SINK_PATH))
    }
}

#[derive(Default)]
struct RecordingHomePort {
    calls: Mutex<Vec<(String, Map<String, Value>)>>,
    push_homes: Mutex<usize>,
}

impl RecordingHomePort {
    fn calls(&self) -> Vec<(String, Map<String, Value>)> {
        self.calls.lock().unwrap().clone()
    }
}

impl RemoteLaunchPort for RecordingHomePort {
    fn placements<'a>(&'a self, _svc: &'a Services) -> BoxFuture<'a, Result<PlatformAvailability>> {
        Box::pin(async { Ok(PlatformAvailability::none(intent_core::now_iso())) })
    }

    fn placement_help<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _render: intent_core::machine_selection::PlacementHelpRenderer,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async { None })
    }

    fn admit<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _placement: &'a AgentPlacement,
        _needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, Result<RemotePlacementView>> {
        Box::pin(async { Err(Error::Internal("not used".into())) })
    }

    fn launch<'a>(
        &'a self,
        _svc: &'a Services,
        _request: RemoteLaunchRequest,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn runtime<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Result<Arc<RemoteRuntime>>> {
        Box::pin(async { Err(Error::Internal("not used".into())) })
    }

    fn home_call<'a>(
        &'a self,
        _svc: &'a Services,
        _home: &'a WorkspaceHome,
        _workspace_id: &'a WorkspaceId,
        method: &'a str,
        params: Map<String, Value>,
        _timeout: Duration,
    ) -> BoxFuture<'a, Result<std::result::Result<Value, HomeCallError>>> {
        self.calls
            .lock()
            .unwrap()
            .push((method.to_owned(), params.clone()));
        let reply = match method {
            "file.read" => json!({ "content": "from-home-attachment" }),
            "accept-changes.getStatus" => json!({
                "branch": "feat/cloud",
                "trunkBranch": "main",
                "aheadOfTrunk": 1,
                "behindTrunk": 0,
                "hasRemote": false,
                "isPushed": false,
                "uncommittedCount": 2,
                "stagedCount": 1,
                "localCommits": [],
                "existingPR": null,
            }),
            "accept-changes.prepare" => json!({
                "valid": true,
                "summary": { "filesChanged": 2 },
            }),
            "accept-changes.execute" => {
                let action = params
                    .get("action")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                match action {
                    "commit" => json!({
                        "success": true,
                        "steps": [{ "id": "commit", "name": "Commit changes", "status": "completed" }],
                        "result": { "commitHash": "1111111111111111111111111111111111111111" },
                    }),
                    "undo-commit" => json!({
                        "success": true,
                        "steps": [{ "id": "undo-commit", "name": "Undo local commit", "status": "completed" }],
                    }),
                    "reset-to-trunk" => json!({
                        "success": true,
                        "steps": [{ "id": "reset-to-trunk", "name": "Reset to trunk", "status": "completed" }],
                        "result": { "newHeadSha": "2222222222222222222222222222222222222222" },
                    }),
                    "rebase-onto-trunk" => json!({
                        "success": true,
                        "steps": [{ "id": "rebase-onto-trunk", "name": "Rebase onto trunk", "status": "completed" }],
                        "result": { "autoRebased": true, "newBaseSha": "3333333333333333333333333333333333333333" },
                    }),
                    "merge" => json!({
                        "success": true,
                        "steps": [{ "id": "merge", "name": "Merge to trunk", "status": "completed" }],
                        "result": { "mergeCommitHash": "4444444444444444444444444444444444444444" },
                    }),
                    _ => json!({ "success": true, "steps": [] }),
                }
            }
            _ => json!({ "ok": true }),
        };
        Box::pin(async move { Ok(Ok(reply)) })
    }

    fn push_home<'a>(
        &'a self,
        _svc: &'a Services,
        _home: &'a WorkspaceHome,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<()>> {
        *self.push_homes.lock().unwrap() += 1;
        Box::pin(async { Ok(()) })
    }
}

async fn setup_cloud_workspace(
    dir: &Path,
) -> (
    Services,
    WorkspaceId,
    String,
    Arc<FakeCloudRepositoryHost>,
    Arc<RecordingHomePort>,
) {
    let store = Store::open(&dir.join("state.db")).await.unwrap();
    let repo_host = Arc::new(FakeCloudRepositoryHost::new(
        "https://github.com/acme/widget.git",
    ));
    let home_port = Arc::new(RecordingHomePort::default());
    let svc = Services::new(store)
        .with_tenant_kind(TenantKind::Cloud)
        .with_orchestrator_mode(true)
        .with_repository_host(repo_host.clone())
        .with_remote_launch_port(home_port.clone());

    let ws_id = WorkspaceId::from("ws-cloud-r7b");
    let repo_id = "repo-cloud-r7b".to_owned();
    let now = intent_core::now_iso();
    let ws = Workspace {
        id: ws_id.clone(),
        title: "Cloud R7b".into(),
        branch: "feat/cloud".into(),
        base_ref: Some("main".into()),
        // SQLite does not store the Postgres-only `repo_id` column; encode the
        // virtual `intent-repo://<id>` path here for the SQLite unit harness.
        // The Postgres `repo_id`-only path (`repository_path: None, worktree_path: None`)
        // is exercised end-to-end in `intentd-server/tests/repos_service_e2e.rs`.
        repository_path: Some(cloud_repo_path(&repo_id).to_string_lossy().into_owned()),
        worktree_path: None,
        repo_id: Some(repo_id.clone()),
        pr_number: Some(42),
        pr_url: Some("https://github.com/acme/widget/pull/42".into()),
        pr_status: Some(PullRequestStatus::Open),
        active_pull_request: Some(PullRequestInfo {
            id: "pr-42".into(),
            number: 42,
            url: "https://github.com/acme/widget/pull/42".into(),
            title: "Cloud PR".into(),
            status: PullRequestStatus::Open,
            created_at: now.clone(),
            updated_at: now.clone(),
            base_ref: Some("main".into()),
            head_ref: Some("feat/cloud".into()),
            head_sha: None,
            author: None,
            mergeable: None,
            mergeable_state: None,
            is_draft: None,
            is_in_merge_queue: None,
        }),
        created_at: now.clone(),
        updated_at: now,
        ..Default::default()
    };
    svc.store().insert_workspace(&ws).await.unwrap();
    svc.store()
        .set_workspace_home(
            &ws_id,
            &WorkspaceHome {
                home_id: HomeId::from("home-cloud-r7b"),
                node_id: None,
                cloud_machine_id: Some("cm-1".into()),
                name: "Cloud Sandbox".into(),
                state: HomeState::Attached,
                since: intent_core::now_iso(),
                last_backup_at: None,
                backup_warning: false,
                setup: None,
            },
        )
        .await
        .unwrap();
    (svc, ws_id, repo_id, repo_host, home_port)
}

#[tokio::test]
async fn cloud_git_get_config_returns_fixed_config_view_from_repository_host() {
    let dir = tempfile::tempdir().unwrap();
    let (svc, ws_id, _repo_id, repo_host, _home) = setup_cloud_workspace(dir.path()).await;

    let cfg = with_caller(Caller::Daemon, svc.git_get_config(ws_id))
        .await
        .expect("git.getConfig must succeed for cloud workspace");
    assert!(
        cfg.contains("https://github.com/acme/widget.git"),
        "expected fixed config view with remote URL, got: {cfg:?}"
    );
    assert_eq!(*repo_host.read_config_calls.lock().unwrap(), 1);
}

#[tokio::test]
async fn cloud_git_get_remote_url_resolves_cloud_repo_path_without_local_disk() {
    let dir = tempfile::tempdir().unwrap();
    let (svc, _ws_id, repo_id, _repo_host, _home) = setup_cloud_workspace(dir.path()).await;

    let virtual_path = cloud_repo_path(&repo_id).to_string_lossy().into_owned();
    let res = with_caller(Caller::Daemon, svc.git_get_remote_url(virtual_path, None))
        .await
        .expect("git.getRemoteUrl must accept cloud repo virtual path");
    assert_eq!(res["url"], "https://github.com/acme/widget.git");

    // Non-virtual filesystem paths must be rejected without probing the server host disk.
    for probe in ["/etc/passwd", "/nonexistent/intent-r7b-probe-path"] {
        let err = with_caller(
            Caller::Daemon,
            svc.git_get_remote_url(probe.to_owned(), None),
        )
        .await
        .expect_err("cloud git.getRemoteUrl must reject non-virtual host paths");
        assert_eq!(
            err.to_string(),
            "invalid params: Path is not a cloud repository",
            "error must not disclose host path existence for {probe}"
        );
    }
}

#[tokio::test]
async fn cloud_git_remove_lock_file_is_noop_without_worktree() {
    let dir = tempfile::tempdir().unwrap();
    let (svc, ws_id, _repo_id, repo_host, _home) = setup_cloud_workspace(dir.path()).await;

    let res = with_caller(Caller::Daemon, svc.git_remove_lock_file(ws_id))
        .await
        .expect("git.removeLockFile must be a no-op for cloud workspace");
    assert_eq!(res["removed"], false);
    assert_eq!(*repo_host.remove_lock_calls.lock().unwrap(), 1);
}

#[tokio::test]
async fn cloud_git_push_routes_home_head_through_repository_host() {
    let dir = tempfile::tempdir().unwrap();
    let (svc, ws_id, repo_id, repo_host, home_port) = setup_cloud_workspace(dir.path()).await;

    let res = with_caller(Caller::Daemon, svc.git_push(ws_id.clone(), false))
        .await
        .expect("git.push must route through RepositoryHost for cloud workspace");
    assert_eq!(res["branch"], "feat/cloud");
    assert_eq!(res["pushedSha"], "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    assert_eq!(
        *home_port.push_homes.lock().unwrap(),
        1,
        "cloud git.push must synchronize home/head before pushing to forge"
    );

    let pushed = repo_host.pushed();
    assert_eq!(pushed.len(), 1);
    assert_eq!(pushed[0].remote, "origin");
    assert_eq!(pushed[0].repo_path, cloud_repo_path(&repo_id));
    assert_eq!(
        pushed[0].local_ref,
        format!("refs/intent/ws/{}/home/head", ws_id.as_str())
    );
    assert_eq!(pushed[0].remote_branch, "feat/cloud");
    assert!(!pushed[0].force);
}

#[tokio::test]
async fn cloud_attachment_short_circuit_is_off_and_reads_route_to_home() {
    let dir = tempfile::tempdir().unwrap();
    let (svc, ws_id, _repo_id, _repo_host, home_port) = setup_cloud_workspace(dir.path()).await;

    let mut params = Map::new();
    params.insert("workspaceId".into(), json!(ws_id.as_str()));
    params.insert("path".into(), json!(".intent/attachments/sample.txt"));
    let routed = with_caller(Caller::Daemon, svc.home_route("file.read", &params))
        .await
        .expect("cloud attachment read must route to home, not short-circuit")
        .expect("home call must succeed");
    assert_eq!(routed["content"], "from-home-attachment");
    assert!(
        home_port.calls().iter().any(|(m, _)| m == "file.read"),
        "expected file.read home call"
    );
}

#[tokio::test]
async fn cloud_metadata_watcher_gate_skips_cloud_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let (svc, ws_id, _repo_id, _repo_host, _home) = setup_cloud_workspace(dir.path()).await;
    assert!(
        !svc.watches_checkout_here(ws_id).await,
        "cloud workspace must not be watched on the server"
    );
}

#[tokio::test]
async fn cloud_accept_changes_get_status_and_prepare_route_to_home_with_pr_state() {
    let dir = tempfile::tempdir().unwrap();
    let (svc, ws_id, _repo_id, _repo_host, home_port) = setup_cloud_workspace(dir.path()).await;

    let status = with_caller(Caller::Daemon, svc.accept_changes_get_status(ws_id.clone()))
        .await
        .expect("accept-changes.getStatus must succeed for cloud workspace");
    assert_eq!(status["branch"], "feat/cloud");
    assert_eq!(status["uncommittedCount"], 2);
    assert_eq!(status["stagedCount"], 1);
    assert_eq!(status["hasRemote"], true);
    assert_eq!(status["githubOwner"], "acme");
    assert_eq!(status["githubRepo"], "widget");
    assert_eq!(status["existingPR"]["number"], 42);
    assert!(home_port
        .calls()
        .iter()
        .any(|(m, _)| m == "accept-changes.getStatus"));

    let prepared = with_caller(
        Caller::Daemon,
        svc.accept_changes_prepare(ws_id, "commit".into(), None),
    )
    .await
    .expect("accept-changes.prepare must succeed for cloud workspace");
    assert_eq!(prepared["valid"], true);
    assert!(home_port
        .calls()
        .iter()
        .any(|(m, _)| m == "accept-changes.prepare"));
}

#[tokio::test]
async fn cloud_accept_changes_execute_routes_commit_push_undo_reset_rebase_merge() {
    let dir = tempfile::tempdir().unwrap();
    let (svc, ws_id, repo_id, repo_host, home_port) = setup_cloud_workspace(dir.path()).await;

    // 1. commit + pushAfterCommit
    let commit_push = with_caller(
        Caller::Daemon,
        svc.accept_changes_execute(
            ws_id.clone(),
            json!({
                "action": "commit",
                "commitMessage": "feat: cloud change",
                "options": { "stageUnstaged": true, "pushAfterCommit": true }
            }),
        ),
    )
    .await
    .expect("commit + push");
    assert_eq!(commit_push["success"], true, "got: {commit_push}");
    assert_eq!(
        commit_push["result"]["commitHash"],
        "1111111111111111111111111111111111111111"
    );
    assert_eq!(
        commit_push["result"]["pushedSha"],
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    );
    assert_eq!(*home_port.push_homes.lock().unwrap(), 1);

    // 2. undo-commit (home call)
    let undo_commit = with_caller(
        Caller::Daemon,
        svc.accept_changes_execute(
            ws_id.clone(),
            json!({
                "action": "undo-commit",
                "upToCommitHash": "1111111111111111111111111111111111111111"
            }),
        ),
    )
    .await
    .expect("undo-commit");
    assert_eq!(undo_commit["success"], true, "got: {undo_commit}");

    // 3. undo-push (forge push with lease)
    let undo_push = with_caller(
        Caller::Daemon,
        svc.accept_changes_execute(
            ws_id.clone(),
            json!({
                "action": "undo-push",
                "upToCommitHash": "0000000000000000000000000000000000000001"
            }),
        ),
    )
    .await
    .expect("undo-push");
    assert_eq!(undo_push["success"], true, "got: {undo_push}");

    // 4. reset-to-trunk (home call)
    let reset = with_caller(
        Caller::Daemon,
        svc.accept_changes_execute(ws_id.clone(), json!({ "action": "reset-to-trunk" })),
    )
    .await
    .expect("reset-to-trunk");
    assert_eq!(reset["success"], true, "got: {reset}");
    assert_eq!(
        reset["result"]["newHeadSha"],
        "2222222222222222222222222222222222222222"
    );

    // 5. rebase-onto-trunk (home call)
    let rebase = with_caller(
        Caller::Daemon,
        svc.accept_changes_execute(ws_id.clone(), json!({ "action": "rebase-onto-trunk" })),
    )
    .await
    .expect("rebase-onto-trunk");
    assert_eq!(rebase["success"], true, "got: {rebase}");
    assert_eq!(rebase["result"]["autoRebased"], true);

    // 6. merge (home local merge + push_home + forge push of mergeCommitHash to trunk)
    let merge = with_caller(
        Caller::Daemon,
        svc.accept_changes_execute(ws_id.clone(), json!({ "action": "merge" })),
    )
    .await
    .expect("merge");
    assert_eq!(merge["success"], true, "got: {merge}");
    assert_eq!(
        merge["result"]["mergeCommitHash"],
        "4444444444444444444444444444444444444444"
    );
    assert_eq!(
        *home_port.push_homes.lock().unwrap(),
        2,
        "expected push_home for commit+push and for remote merge"
    );

    // 7. remote squash merge fails cleanly instead of pushing an unuploaded OID
    let squash_remote = with_caller(
        Caller::Daemon,
        svc.accept_changes_execute(
            ws_id.clone(),
            json!({ "action": "merge", "mergeStrategy": "squash" }),
        ),
    )
    .await
    .expect("squash merge");
    assert_eq!(squash_remote["success"], false);

    let pushed = repo_host.pushed();
    assert_eq!(
        pushed.len(),
        3,
        "expected push + undo-push + merge trunk push"
    );
    assert_eq!(pushed[0].repo_path, cloud_repo_path(&repo_id));
    assert_eq!(pushed[0].remote_branch, "feat/cloud");
    assert!(!pushed[0].force);

    assert_eq!(
        pushed[1].local_ref,
        "0000000000000000000000000000000000000001"
    );
    assert_eq!(pushed[1].remote_branch, "feat/cloud");
    assert!(pushed[1].force);

    assert_eq!(
        pushed[2].local_ref,
        "4444444444444444444444444444444444444444"
    );
    assert_eq!(pushed[2].remote_branch, "main");
    assert!(!pushed[2].force);
}

#[tokio::test]
async fn self_hosted_workspace_keeps_local_mirror_and_watcher() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("state.db")).await.unwrap();
    let svc = Services::new(store).with_tenant_kind(TenantKind::SelfHosted);
    assert!(
        svc.repository_host().holds_local_mirror(),
        "self-hosted tenant must keep LocalRepositoryHost"
    );
    let ws_id = WorkspaceId::from("ws-self-hosted");
    assert!(
        svc.watches_checkout_here(ws_id).await,
        "self-hosted workspace must keep local checkout watching enabled"
    );
}
