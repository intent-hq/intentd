//! Steering a remote agent (nodeProtocol 27): the machine reports that the
//! agent's adapter takes `_session/steering`, so the agent is `steerable`
//! on the head, and a `priority: "steer"` send during a running turn reaches
//! the machine's live provider session instead of queueing.

use super::orchestrator::orchestrator_config;
use super::*;

/// Poll `agent.get` until `check` holds for the agent row.
async fn agent_becomes(
    rpc_ws: &mut common::TlsWs,
    (ws_id, agent_id): (&str, &str),
    id: &mut i64,
    what: &str,
    check: impl Fn(&Value) -> bool,
) -> Value {
    let mut last = Value::Null;
    let reached = timeout(step(Duration::from_secs(10)), async {
        loop {
            *id += 1;
            last = ok(
                rpc_ws,
                *id,
                "agent.get",
                json!({ "workspaceId": ws_id, "agentId": agent_id }),
            )
            .await;
            if check(&last["agent"]) {
                return;
            }
            // timing-guard: poll interval for the agent row (no event is asserted here)
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(reached.is_ok(), "the agent never {what}: {last}");
    last
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_agent_takes_a_steer_mid_turn() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping remote steer e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-rsteer-");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "--quiet", "-m", "base"]);
    let head_dir = scratch.path().join("head");
    let (head, _, _, ws_id) = start_backend(&head_dir, &repo).await;
    drop(head);
    orchestrator_config(&head_dir);
    let (_head, port, cfg) = serve_backend(&head_dir, &[]).await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    ok(
        &mut rpc_ws,
        1,
        "client.hello",
        json!({ "clientId": "remote-steer-e2e", "name": "Remote steer E2E" }),
    )
    .await;
    let backend = ok(&mut rpc_ws, 2, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let node_dir = scratch.path().join("node");
    std::fs::create_dir_all(&node_dir).unwrap();
    let machine =
        start_machine_with(&node_dir, &backend_id, &[("NODE_TEST_AGENT_STEERING", "1")]).await;
    ok(
        &mut rpc_ws,
        3,
        "remoteMachines.add",
        add_params(&machine, "Runner"),
    )
    .await;
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        4,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*", "chat:*"], "workspaceId": ws_id }),
    )
    .await;

    let create = json!({
        "workspaceId": ws_id,
        "name": "Remote",
        "model": "default",
        "provider": "mock",
        "placement": { "target": "remote" },
    });
    let deadline = tokio::time::Instant::now() + wait();
    let mut id = 10;
    let created = loop {
        id += 1;
        let response = rpc(&mut rpc_ws, id, "agent.create", create.clone()).await;
        if response.get("error").is_none() {
            break response["result"].clone();
        }
        assert_eq!(
            response["error"]["data"]["code"], "placement-unavailable",
            "{response}"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "the runner never took the placement: {response}"
        );
        // timing-guard: poll interval while the runner binds to the orchestrator (no event exposes it)
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let agent_id = created["agent"]["id"].as_str().unwrap().to_owned();
    let agent = (ws_id.as_str(), agent_id.as_str());

    // A parked turn: the machine's provider waits for a steer or a cancel.
    let first = ok(
        &mut rpc_ws,
        100,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "@block first" }),
    )
    .await;
    let turn_id = first["turnId"].as_str().expect("turnId").to_owned();
    timeout(wait(), async {
        loop {
            let d = event(&mut events, "chat:stream:delta").await;
            if d["data"]["content"]
                .as_str()
                .unwrap_or_default()
                .contains("echo: @block first")
            {
                return;
            }
        }
    })
    .await
    .expect("the parked turn streams its first chunk");
    let mut id = 200;
    agent_becomes(&mut rpc_ws, agent, &mut id, "became steerable", |row| {
        row["steerable"] == json!(true)
    })
    .await;

    let steered = ok(
        &mut rpc_ws,
        300,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "ALSO_PINEAPPLE", "priority": "steer" }),
    )
    .await;
    assert_eq!(steered["queued"], json!(false), "{steered}");
    assert_eq!(
        steered["turnId"],
        json!(turn_id),
        "the running turn's id: {steered}"
    );
    let end = stream_end(&mut events, &agent_id).await;
    assert_eq!(end["data"]["turnId"], json!(turn_id), "{end}");
    agent_becomes(&mut rpc_ws, agent, &mut id, "replied to the steer", |row| {
        row["lastAgentResponse"]
            .as_str()
            .unwrap_or_default()
            .contains("STEERED:ALSO_PINEAPPLE")
    })
    .await;
    drop(machine);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_antigravity_agent_takes_a_steer_mid_turn() {
    use std::os::unix::fs::PermissionsExt;

    let Some(node) = intent_providers::resolve_on_path("node") else {
        eprintln!("skipping remote antigravity steer e2e: node not on PATH");
        return;
    };
    if intent_providers::resolve_on_path("git").is_none() {
        eprintln!("skipping remote antigravity steer e2e: git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-rsteer-agy-");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "--quiet", "-m", "base"]);

    let fixture = format!(
        "{}/tests/fixtures/node-test-agent.mjs",
        env!("CARGO_MANIFEST_DIR")
    );
    let agy_wrapper = scratch.path().join("agy");
    std::fs::write(
        &agy_wrapper,
        format!(
            "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then\n  echo \"agy 1.5.25\"\n  exit 0\nfi\nexec '{}' '{}' --concurrent-prompt-steering --antigravity-models \"$@\"\n",
            node.display(),
            fixture
        ),
    )
    .unwrap();
    std::fs::set_permissions(&agy_wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();

    let head_dir = scratch.path().join("head");
    let (head, _, _, ws_id) = start_backend(&head_dir, &repo).await;
    drop(head);
    orchestrator_config(&head_dir);
    let head_cfg_path = head_dir.join("config.toml");
    let mut head_cfg = std::fs::read_to_string(&head_cfg_path).unwrap_or_default();
    head_cfg.push_str("\n[providers.enabled]\nantigravity = true\n");
    std::fs::write(&head_cfg_path, head_cfg).unwrap();

    let (_head, port, cfg) = serve_backend(&head_dir, &[]).await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    ok(
        &mut rpc_ws,
        1,
        "client.hello",
        json!({ "clientId": "remote-agy-steer-e2e", "name": "Remote Antigravity steer E2E" }),
    )
    .await;
    let backend = ok(&mut rpc_ws, 2, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();

    let node_dir = scratch.path().join("node");
    std::fs::create_dir_all(&node_dir).unwrap();
    std::fs::write(
        node_dir.join("config.toml"),
        format!(
            "[providers.enabled]\nantigravity = true\n\n[providers.paths]\nantigravity = \"{}\"\n",
            agy_wrapper.display()
        ),
    )
    .unwrap();
    let machine = start_machine_with(&node_dir, &backend_id, &[]).await;
    ok(
        &mut rpc_ws,
        3,
        "remoteMachines.add",
        add_params(&machine, "Runner"),
    )
    .await;
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        4,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*", "chat:*"], "workspaceId": ws_id }),
    )
    .await;

    let create = json!({
        "workspaceId": ws_id,
        "name": "Remote Antigravity",
        "model": "gemini-4-neon",
        "provider": "antigravity",
        "placement": { "target": "remote" },
    });
    let deadline = tokio::time::Instant::now() + wait();
    let mut id = 10;
    let created = loop {
        id += 1;
        let response = rpc(&mut rpc_ws, id, "agent.create", create.clone()).await;
        if response.get("error").is_none() {
            break response["result"].clone();
        }
        // Until the runner lists Antigravity's models, the refusal is a
        // retryable `model-unavailable` rather than `placement-unavailable`.
        let data = &response["error"]["data"];
        assert!(
            data["code"] == "placement-unavailable"
                || (data["code"] == "model-unavailable" && data["retryable"] == true),
            "{response}"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "the runner never took the antigravity placement: {response}"
        );
        // timing-guard: poll interval while the runner binds to the orchestrator (no event exposes it)
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let agent_id = created["agent"]["id"].as_str().unwrap().to_owned();
    let agent = (ws_id.as_str(), agent_id.as_str());

    // A parked turn: the remote Antigravity adapter waits for a concurrent prompt.
    let first = ok(
        &mut rpc_ws,
        100,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "@block first" }),
    )
    .await;
    let turn_id = first["turnId"].as_str().expect("turnId").to_owned();
    timeout(wait(), async {
        loop {
            let d = event(&mut events, "chat:stream:delta").await;
            if d["data"]["content"]
                .as_str()
                .unwrap_or_default()
                .contains("echo: @block first")
            {
                return;
            }
        }
    })
    .await
    .expect("the parked turn streams its first chunk");
    let mut id = 200;
    agent_becomes(&mut rpc_ws, agent, &mut id, "became steerable", |row| {
        row["steerable"] == json!(true)
    })
    .await;

    let steered = ok(
        &mut rpc_ws,
        300,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "ALSO_MANGO", "priority": "steer" }),
    )
    .await;
    assert_eq!(steered["queued"], json!(false), "{steered}");
    assert_eq!(
        steered["turnId"],
        json!(turn_id),
        "the running turn's id: {steered}"
    );
    let end = stream_end(&mut events, &agent_id).await;
    assert_eq!(end["data"]["turnId"], json!(turn_id), "{end}");
    agent_becomes(&mut rpc_ws, agent, &mut id, "replied to the steer", |row| {
        row["lastAgentResponse"]
            .as_str()
            .unwrap_or_default()
            .contains("CONCURRENT_STEERED:ALSO_MANGO")
    })
    .await;
    drop(machine);
}
