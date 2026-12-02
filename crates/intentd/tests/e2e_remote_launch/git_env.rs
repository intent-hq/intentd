//! The test machine starts with a clean git environment: a credential
//! helper in the test runner's own environment (inside an Intent agent,
//! Intent's GitHub helpers, intentd#3992) never reaches the machine's
//! agents, so these tests behave the same locally and on CI.

use super::forge_push::{sh_ok, CREDENTIAL_DIGEST};
use super::forge_token::sha_hex;
use super::secrets::create_agent;
use super::*;

/// Distinctive, so the agent's environment cannot match it by accident.
const LEAKED: &str = "inherited-helper-Vb7Qm2Zx";

#[test]
fn a_credential_helper_in_the_runners_environment_never_reaches_a_machines_agent() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
        || intent_providers::resolve_on_path("sha256sum").is_none()
    {
        eprintln!("skipping git env e2e: node, git or sha256sum not on PATH");
        return;
    }
    // Both command-scope forms. nextest runs each test in its own process;
    // under plain `cargo test` the helper reaches only subprocesses that do
    // not clear it, and only for HTTP(S) credential prompts.
    let helper = format!("!f() {{ echo username=e2e; echo password={LEAKED}; }}; f");
    std::env::set_var(
        "GIT_CONFIG_PARAMETERS",
        format!("'credential.helper={helper}'"),
    );
    std::env::set_var("GIT_CONFIG_COUNT", "1");
    std::env::set_var("GIT_CONFIG_KEY_0", "credential.helper");
    std::env::set_var("GIT_CONFIG_VALUE_0", &helper);
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(scenario());
}

async fn scenario() {
    let here = Command::new("sh")
        .args(["-c", CREDENTIAL_DIGEST])
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&here.stdout).trim(),
        sha_hex(LEAKED),
        "the runner's helper must answer in the runner itself"
    );

    let scratch = common::test_tempdir_in("/tmp", "itd-git-env-");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "--quiet", "-m", "base"]);
    let head_dir = scratch.path().join("head");
    let (_head, port, cfg, ws_id) = start_backend(&head_dir, &repo).await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    let backend = ok(&mut rpc_ws, 1, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let node_dir = scratch.path().join("node");
    std::fs::create_dir_all(&node_dir).unwrap();
    let machine = start_machine(&node_dir, &backend_id).await;
    ok(
        &mut rpc_ws,
        2,
        "remoteMachines.add",
        add_params(&machine, "E2E node"),
    )
    .await;
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        3,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    let agent_id = create_agent(&mut rpc_ws, &ws_id, "Agent", 10).await;
    let agent = (ws_id.as_str(), agent_id.as_str());

    // A count: the agent's reply preview is too short for its whole `env`.
    let count = format!("env | grep -c {LEAKED}; true");
    let leaked = sh_ok(&mut rpc_ws, &mut events, agent, &count, 100).await;
    assert_eq!(
        leaked.trim(),
        "0",
        "the runner's git config reached the agent"
    );
    let digest = sh_ok(&mut rpc_ws, &mut events, agent, CREDENTIAL_DIGEST, 200).await;
    // No backend token, so no helper answers.
    assert_eq!(digest, sha_hex(""), "a helper answered");
}
