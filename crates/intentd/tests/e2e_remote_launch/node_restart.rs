//! A remote agent running on an exposed node from an orchestrator survives a
//! node `intentd` restart (such as a node update): graceful shutdown of the
//! node enrolls the in-flight turn as interrupted (never failing terminally),
//! and when the node `intentd` starts back up the orchestrator reconnects and
//! automatically resumes the agent with the standard harness-interruption
//! continuation and tail recap.

use super::orchestrator::orchestrator_config;
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_agent_on_orchestrator_resumes_after_node_restart() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping node_restart e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-nrestart-");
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
        json!({ "clientId": "node-restart-e2e", "name": "Node restart E2E" }),
    )
    .await;

    let backend = ok(&mut rpc_ws, 2, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let node_dir = scratch.path().join("node");
    std::fs::create_dir_all(&node_dir).unwrap();
    let mut machine = start_machine(&node_dir, &backend_id).await;
    let first_port = machine.port;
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
        // timing-guard: poll interval while the runner binds to the orchestrator
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let agent_id = created["agent"]["id"].as_str().unwrap().to_owned();

    // Start a blocking turn on the node and wait until partial output streams.
    ok(
        &mut rpc_ws,
        100,
        "agent.sendMessage",
        json!({
            "workspaceId": ws_id,
            "agentId": agent_id,
            "content": "@block work-before-update",
        }),
    )
    .await;
    timeout(wait(), async {
        loop {
            let d = event(&mut events, "chat:stream:delta").await;
            if d["data"]["content"]
                .as_str()
                .unwrap_or_default()
                .contains("echo: @block work-before-update")
            {
                return;
            }
        }
    })
    .await
    .expect("initial turn streamed partial output on the node");

    // Gracefully shut down the node daemon (simulating a node intentd update).
    let shutdown = timeout(
        step(Duration::from_secs(30)),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_intentd"))
            .args(["call", "system.shutdown"])
            .env("INTENTD_DATA_DIR", &node_dir)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("node system.shutdown timed out")
    .unwrap();
    assert!(shutdown.status.success(), "{shutdown:?}");

    let exit_deadline = tokio::time::Instant::now() + step(Duration::from_secs(30));
    let exit_status = loop {
        if let Some(status) = machine.daemon.child_mut().try_wait().unwrap() {
            break status;
        }
        assert!(
            tokio::time::Instant::now() < exit_deadline,
            "node daemon did not exit cleanly after system.shutdown"
        );
        // timing-guard: poll interval for node daemon exit
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(
        exit_status.success(),
        "node daemon exited non-zero on graceful shutdown: {exit_status:?}"
    );
    drop(machine);

    // The orchestrator must enroll the turn as interrupted (NOT failed).
    let end = timeout(wait(), async {
        loop {
            match events.next().await {
                Some(Ok(Message::Text(text))) => {
                    let v: Value = serde_json::from_str(&text).unwrap();
                    if v["method"] != "events.event" {
                        continue;
                    }
                    let ev = &v["params"]["event"];
                    let ty = ev["type"].as_str().unwrap_or_default();
                    assert!(
                        !(ty == "agent:failed" && ev["data"]["agentId"] == agent_id),
                        "node shutdown must not fail the remote agent terminally: {ev}"
                    );
                    if ty == "agent:stream:end" && ev["data"]["agentId"] == agent_id {
                        return ev.clone();
                    }
                }
                Some(Ok(Message::Ping(p))) => {
                    let _ = events.send(Message::Pong(p)).await;
                }
                Some(Ok(_)) => {}
                other => panic!("event socket closed: {other:?}"),
            }
        }
    })
    .await
    .expect("interrupted agent:stream:end after node shutdown");
    assert_eq!(end["data"]["stopReason"], "interrupted", "{end}");
    assert_eq!(end["data"]["interruptReason"], "daemon_shutdown", "{end}");

    let listed = ok(&mut rpc_ws, 200, "agent.listInterrupted", json!({})).await;
    assert!(
        listed["agents"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|r| r["agentId"] == agent_id)),
        "interrupted agent should be listed while node is down: {listed}"
    );

    // Start the node daemon back up on the same data dir and port.
    let port_env = first_port.to_string();
    let (_restarted_node, restarted_port, _) =
        spawn_machine(&node_dir, &[("INTENTD_TCP_PORT", port_env.as_str())]).await;
    assert_eq!(
        restarted_port, first_port,
        "restarted node must reuse its saved WSS port"
    );

    // Without any manual retry, the orchestrator reconnects and automatically
    // resumes the agent with the harness-interruption continuation and recap.
    timeout(wait(), async {
        let mut req_id = 300;
        loop {
            req_id += 1;
            let got = ok(
                &mut rpc_ws,
                req_id,
                "agent.get",
                json!({ "workspaceId": ws_id, "agentId": agent_id }),
            )
            .await;
            assert_ne!(
                got["agent"]["status"], "error",
                "resumed remote agent must not enter error state: {got}"
            );
            let reply = got["agent"]["lastAgentResponse"]
                .as_str()
                .unwrap_or_default();
            if got["agent"]["status"] == "idle"
                && reply.contains("due to a harness shutdown and restart")
            {
                return;
            }
            // timing-guard: poll interval while orchestrator reconnects and resumes
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("remote agent never auto-resumed after node restarted");

    let convo = ok(
        &mut rpc_ws,
        500,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let messages = convo["messages"].as_array().expect("messages array");
    let resumed_assistant = messages
        .iter()
        .rev()
        .find(|m| m["role"] == "assistant")
        .expect("resumed assistant message")
        .to_string();
    assert!(
        resumed_assistant.contains("due to a harness shutdown and restart"),
        "resumed turn must carry the harness-restart continuation prompt: {resumed_assistant}"
    );
    assert!(
        resumed_assistant.contains("work-before-update"),
        "resumed turn must carry the interrupted turn tail recap: {resumed_assistant}"
    );
    assert!(
        messages.iter().any(|m| {
            m["role"] == "system"
                && m["contentBlocks"]
                    .to_string()
                    .contains("The previous turn was interrupted because the harness shut down")
        }),
        "missing interruption marker in transcript: {convo}"
    );
    assert!(
        messages.iter().any(|m| {
            m["role"] == "user"
                && m["contentBlocks"]
                    .to_string()
                    .contains("due to a harness shutdown and restart")
        }),
        "missing continuation prompt in transcript: {convo}"
    );

    let listed_after = ok(&mut rpc_ws, 501, "agent.listInterrupted", json!({})).await;
    assert!(
        listed_after["agents"]
            .as_array()
            .is_some_and(|rows| !rows.iter().any(|r| r["agentId"] == agent_id)),
        "interrupted row must be resolved after auto-resume: {listed_after}"
    );
}
