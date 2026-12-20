//! A cloud tenant (`TenantKind::Cloud`, monorepo cloud accounts design
//! §6.8) runs no workload on the server host: a terminal, a saved script
//! run and a one-shot `host.exec` for a workspace with no machine home are
//! refused with `cloud-managed` before any process starts. A self-hosted
//! tenant keeps running them here.

use intent_core::{
    with_caller, Caller, Error, ScriptCreateParams, ScriptMode, TenantKind, WorkspaceApi,
};
use serde_json::json;

use super::test_fixtures::host_role::fixture;
use intent_services::feature_api::test_support::fixtures::{workspace, TempDb};
use intent_services::feature_api::Services;

async fn services(tmp: &TempDb, kind: TenantKind) -> (Services, intent_core::WorkspaceId) {
    let (svc, _, _) = fixture(tmp).await;
    let svc = svc.with_tenant_kind(kind);
    let ws = intent_core::WorkspaceId::from("cloud-head");
    svc.store().insert_workspace(&workspace(&ws)).await.unwrap();
    std::fs::create_dir_all(tmp.path.parent().unwrap().join("workspaces")).unwrap();
    (svc, ws)
}

fn assert_cloud_managed(result: &intent_core::Result<serde_json::Value>, what: &str) {
    assert!(
        matches!(result, Err(Error::CloudManaged(_))),
        "{what}: {result:?}"
    );
    assert_eq!(
        result.as_ref().unwrap_err().code(),
        -32003,
        "{what} is a -32003 refusal"
    );
}

#[tokio::test]
async fn a_cloud_tenant_refuses_a_terminal_without_a_machine() {
    let tmp = TempDb::new();
    let (svc, ws) = services(&tmp, TenantKind::Cloud).await;
    let result = with_caller(
        Caller::Daemon,
        svc.terminal_create(ws.clone(), 80, 24, None, Some("/bin/cat".into()), None),
    )
    .await;
    let spawned = svc.pty().list_scope(ws.as_str());
    for id in &spawned {
        svc.pty().kill(*id).await;
    }
    assert_cloud_managed(&result, "terminal.create");
    assert!(spawned.is_empty(), "no terminal may start: {spawned:?}");
}

#[tokio::test]
async fn a_cloud_tenant_refuses_a_saved_script_run_without_a_machine() {
    let tmp = TempDb::new();
    let (svc, ws) = services(&tmp, TenantKind::Cloud).await;
    let marker = tmp.path.parent().unwrap().join("cloud-script-ran");
    let created = with_caller(
        Caller::Daemon,
        svc.script_create(
            ws.clone(),
            ScriptCreateParams {
                name: "touch".into(),
                command: format!("touch {}", marker.display()),
                mode: ScriptMode::Command,
                ..Default::default()
            },
        ),
    )
    .await
    .expect("saving a script definition runs nothing and stays allowed");
    let id = created["id"].as_str().unwrap().to_owned();
    let started = with_caller(Caller::Daemon, svc.script_start(ws.clone(), id.clone())).await;
    assert_cloud_managed(&started, "script.start");
    let ran = with_caller(
        Caller::Daemon,
        svc.script_run(ws.clone(), id.clone(), None, Some(5)),
    )
    .await;
    assert_cloud_managed(&ran, "script.run");
    let restarted = with_caller(Caller::Daemon, svc.script_restart(ws.clone(), id)).await;
    assert_cloud_managed(&restarted, "script.restart");
    assert!(!marker.exists(), "the script must not have run");
}

#[tokio::test]
async fn a_cloud_tenant_refuses_host_exec_without_a_machine() {
    let tmp = TempDb::new();
    let (svc, ws) = services(&tmp, TenantKind::Cloud).await;
    let marker = tmp.path.parent().unwrap().join("cloud-exec-ran");
    let result = with_caller(
        Caller::Daemon,
        svc.host_exec(
            ws,
            json!({ "command": "touch", "args": [marker.display().to_string()] }),
        ),
    )
    .await;
    assert_cloud_managed(&result, "host.exec");
    assert!(!marker.exists(), "host.exec must not have run");
}

/// The control: a self-hosted tenant still runs a terminal, a saved script
/// and `host.exec` on its own host.
#[tokio::test]
async fn a_self_hosted_tenant_still_runs_terminals_scripts_and_exec() {
    let tmp = TempDb::new();
    let (svc, ws) = services(&tmp, TenantKind::SelfHosted).await;
    let terminal = with_caller(
        Caller::Daemon,
        svc.terminal_create(ws.clone(), 80, 24, None, Some("/bin/cat".into()), None),
    )
    .await
    .expect("a self-hosted terminal starts");
    with_caller(
        Caller::Daemon,
        svc.terminal_kill(terminal["terminalId"].as_str().unwrap().to_owned()),
    )
    .await
    .unwrap();
    let created = with_caller(
        Caller::Daemon,
        svc.script_create(
            ws.clone(),
            ScriptCreateParams {
                name: "echo".into(),
                command: "echo self-hosted".into(),
                mode: ScriptMode::Command,
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap();
    let id = created["id"].as_str().unwrap().to_owned();
    let ran = with_caller(
        Caller::Daemon,
        svc.script_run(ws.clone(), id, None, Some(30)),
    )
    .await
    .expect("a self-hosted script runs");
    assert_eq!(ran["exitCode"], 0, "{ran}");
    let exec = with_caller(
        Caller::Daemon,
        svc.host_exec(ws, json!({ "command": "echo", "args": ["ok"] })),
    )
    .await
    .expect("a self-hosted host.exec runs");
    assert_eq!(exec["exitCode"], 0, "{exec}");
}

/// A repository's setup and archive scripts (`.intent/config.json`) are
/// code from the repository: a cloud tenant never runs them on the server
/// host. The setup run reports "did not run" and the archive run `NotRun`.
#[tokio::test]
async fn a_cloud_tenant_runs_no_repository_setup_or_archive_script_here() {
    use intent_services::feature_api::feature_ports::{
        ArchiveScriptOutcome, ArchiveScriptRun, ArchiveScriptTrigger, RuntimePort as _,
        SetupScriptRun,
    };
    let tmp = TempDb::new();
    let (svc, ws) = services(&tmp, TenantKind::Cloud).await;
    let worktree = tmp
        .path
        .parent()
        .unwrap()
        .join("workspaces")
        .join("cloud-head");
    std::fs::create_dir_all(&worktree).unwrap();
    let setup_marker = worktree.join("setup-ran");
    let archive_marker = worktree.join("archive-ran");
    let port = crate::runtime::RuntimeFeature::default();
    let (ran, _) = port
        .run_setup_script(
            &svc,
            SetupScriptRun {
                workspace_id: ws.clone(),
                worktree: worktree.clone(),
                script: format!("touch {}", setup_marker.display()),
                repo_path: worktree.display().to_string(),
                branch_name: "main".into(),
                source_branch: "main".into(),
            },
        )
        .await;
    assert!(!ran, "the setup script must not start");
    let outcome = port
        .run_archive_script(
            &svc,
            ArchiveScriptRun {
                workspace_id: ws.clone(),
                trigger: ArchiveScriptTrigger::Archive,
                worktree: worktree.clone(),
                script: format!("touch {}", archive_marker.display()),
                repo_path: worktree.display().to_string(),
                branch_name: "main".into(),
                source_branch: "main".into(),
            },
        )
        .await;
    assert!(
        matches!(outcome, ArchiveScriptOutcome::NotRun),
        "{outcome:?}"
    );
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let spawned = svc.pty().list_scope(ws.as_str());
    for id in &spawned {
        svc.pty().kill(*id).await;
    }
    assert!(spawned.is_empty(), "no setup terminal: {spawned:?}");
    assert!(!setup_marker.exists(), "the setup script must not have run");
    assert!(
        !archive_marker.exists(),
        "the archive script must not have run"
    );
}

#[tokio::test]
async fn a_cloud_tenant_refuses_a_server_clone_from_a_non_https_or_private_url() {
    let tmp = TempDb::new();
    let (svc, _) = services(&tmp, TenantKind::Cloud).await;
    for url in [
        "http://github.com/o/r.git",
        "git@github.com:o/r.git",
        "https://127.0.0.1/o/r.git",
        "https://169.254.169.254/o/r.git",
    ] {
        let result = with_caller(
            Caller::Daemon,
            svc.create_workspace(
                intent_core::WorkspaceCreate {
                    github_url: Some(url.to_string()),
                    ..Default::default()
                },
                None,
            ),
        )
        .await;
        assert!(
            matches!(result, Err(Error::CloudManaged(_))),
            "{url}: {:?}",
            result.map(|r| r.workspace.id)
        );
    }
}
