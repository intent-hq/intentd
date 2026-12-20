//! A machine whose intentd shares no node-link protocol with the backend:
//! the backend shows it as `update-required`, keeps its agents (their turns
//! fail `machine-update-required`), and links again once the machine runs a
//! current build, where the same agent answers.

use super::cloud::failure_containing;
use super::*;

/// The machine's row in `remoteMachines.list`.
async fn machine_row(rpc_ws: &mut common::TlsWs, id: i64, machine_id: &str) -> Value {
    let listed = ok(rpc_ws, id, "remoteMachines.list", json!({})).await;
    listed["machines"]
        .as_array()
        .and_then(|rows| rows.iter().find(|m| m["id"] == machine_id))
        .cloned()
        .unwrap_or_else(|| panic!("machine {machine_id} not listed: {listed}"))
}

/// Restart the machine's daemon on `node_dir` and `port` with `env`.
async fn restart_machine(node_dir: &Path, port: u16, env: &[(&str, &str)]) -> common::DaemonGuard {
    let port_env = port.to_string();
    let mut all = vec![("INTENTD_TCP_PORT", port_env.as_str())];
    all.extend_from_slice(env);
    let (daemon, restarted, _) = spawn_machine(node_dir, &all).await;
    assert_eq!(restarted, port, "the machine must keep its saved WSS port");
    daemon
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_outdated_machine_is_update_required_until_it_is_updated() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping update_required e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-updreq-");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "--quiet", "-m", "base"]);

    // A turn on the outdated machine fails after the link-loss grace.
    let (_head, port, cfg, ws_id) = start_backend_with(
        &scratch.path().join("head"),
        &repo,
        &[("INTENTD_LINK_LOSS_GRACE_MS", "3000")],
    )
    .await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    let backend = ok(&mut rpc_ws, 1, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let node_dir = scratch.path().join("node");
    std::fs::create_dir_all(&node_dir).unwrap();
    let machine = start_machine(&node_dir, &backend_id).await;
    let machine_port = machine.port;
    let machine_id = machine.daemon_id.clone();
    ok(
        &mut rpc_ws,
        2,
        "remoteMachines.add",
        add_params(&machine, "Runner"),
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
    let created = create_remote(&mut rpc_ws, &ws_id, "Remote", 10).await;
    let agent_id = created["agent"]["id"].as_str().unwrap().to_owned();
    let agent = (ws_id.as_str(), agent_id.as_str());
    let reply = turn(&mut rpc_ws, &mut events, agent, "before-update", 100).await;
    assert!(reply.contains("echo: before-update"), "{reply}");
    let node_id = ok(
        &mut rpc_ws,
        102,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await["agent"]["nodeId"]
        .clone();
    assert_eq!(node_id, json!(machine_id), "the agent runs on the machine");

    // The machine is "downgraded" to a build that speaks only protocol 6,
    // older than anything this backend accepts.
    drop(machine);
    let old = restart_machine(
        &node_dir,
        machine_port,
        &[("INTENTD_TEST_NODE_LINK_PROTOCOL", "6")],
    )
    .await;

    let refused = rpc(
        &mut rpc_ws,
        200,
        "remoteMachines.refresh",
        json!({ "machineId": machine_id }),
    )
    .await;
    let data = &refused["error"]["data"];
    assert_eq!(data["code"], "machine-update-required", "{refused}");
    assert_eq!(data["update"], "machine", "{refused}");
    assert_eq!(
        data["backendVersion"],
        env!("CARGO_PKG_VERSION"),
        "{refused}"
    );
    let message = refused["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("Update Intent on Runner"), "{refused}");
    let row = machine_row(&mut rpc_ws, 201, &machine_id).await;
    assert_eq!(row["state"], "update-required", "{row}");

    // The agent is kept on its machine; its next turn fails with the update.
    ok(
        &mut rpc_ws,
        300,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "while-outdated" }),
    )
    .await;
    failure_containing(&mut events, &agent_id, "machine-update-required").await;
    let kept = ok(
        &mut rpc_ws,
        301,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    assert_eq!(kept["agent"]["nodeId"], json!(machine_id), "{kept}");

    // The machine is updated to this build: the backend links again on
    // demand, without waiting for its slow update-required retry.
    drop(old);
    let _updated = restart_machine(&node_dir, machine_port, &[]).await;
    let deadline = tokio::time::Instant::now() + wait();
    let mut id = 400;
    let refreshed = loop {
        id += 1;
        let response = rpc(
            &mut rpc_ws,
            id,
            "remoteMachines.refresh",
            json!({ "machineId": machine_id }),
        )
        .await;
        if response.get("error").is_none() {
            break response["result"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the updated machine never linked: {response}"
        );
        // timing-guard: poll interval while the updated machine's listener comes up
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(refreshed["machine"]["state"], "connected", "{refreshed}");

    let mut after = connect(port, cfg.clone()).await;
    ok(
        &mut after,
        500,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    ok(
        &mut rpc_ws,
        501,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "after-update" }),
    )
    .await;
    // The relaunch first waits out the lost agent's exit record (stop_wait,
    // 90 s), longer than wait() and than an unread socket stays open: wait
    // with a budget that covers it, then read the reply on a new socket.
    timeout(step(Duration::from_secs(120)), async {
        loop {
            match after.next().await {
                Some(Ok(Message::Text(text))) => {
                    let v: Value = serde_json::from_str(&text).unwrap();
                    let ev = &v["params"]["event"];
                    if v["method"] == "events.event"
                        && ev["type"] == "agent:stream:end"
                        && ev["data"]["agentId"] == agent_id
                    {
                        return;
                    }
                }
                Some(Ok(Message::Ping(p))) => {
                    let _ = after.send(Message::Pong(p)).await;
                }
                Some(Ok(_)) => {}
                other => panic!("event socket closed: {other:?}"),
            }
        }
    })
    .await
    .expect("no agent:stream:end after the machine was updated");
    let mut fresh = connect(port, cfg.clone()).await;
    let got = ok(
        &mut fresh,
        502,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let reply = got["agent"]["lastAgentResponse"]
        .as_str()
        .unwrap_or_default();
    assert!(reply.contains("after-update"), "{got}");
}
