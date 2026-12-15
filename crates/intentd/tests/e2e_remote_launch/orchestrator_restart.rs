//! An in-flight remote agent running on an exposed runner survives an
//! orchestrator `intentd` update/restart: graceful shutdown of the orchestrator
//! closes remote links cleanly (without sending unawaited `Stop` frames mid-turn)
//! and checkpoints the turn as interrupted. When the updated orchestrator starts
//! back up (`INTENTD_UPDATE_RESTART=1`), it waits for the runner to reconnect,
//! stops any orphaned in-flight process on the runner cleanly (instead of
//! reattaching to a busy/dying process), and automatically resumes the agent
//! with the standard interruption marker, continuation prompt, and tail recap.

use super::orchestrator::orchestrator_config;
use super::*;

async fn shutdown_daemon(data_dir: &Path, guard: &mut common::DaemonGuard, label: &str) {
    let shutdown = timeout(
        step(Duration::from_secs(30)),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_intentd"))
            .args(["call", "system.shutdown"])
            .env("INTENTD_DATA_DIR", data_dir)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap_or_else(|_| panic!("{label} system.shutdown timed out"))
    .unwrap();
    assert!(
        shutdown.status.success(),
        "{label} system.shutdown failed: {shutdown:?}"
    );
    let exit_deadline = tokio::time::Instant::now() + step(Duration::from_secs(30));
    let exit_status = loop {
        if let Some(status) = guard.child_mut().try_wait().unwrap() {
            break status;
        }
        assert!(
            tokio::time::Instant::now() < exit_deadline,
            "{label} daemon did not exit cleanly after system.shutdown"
        );
        // timing-guard: poll interval for daemon exit
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(
        exit_status.success(),
        "{label} daemon exited non-zero on graceful shutdown: {exit_status:?}"
    );
}

async fn setup_orchestrator_and_runner(
    scratch: &Path,
) -> (
    PathBuf,
    common::DaemonGuard,
    u16,
    Arc<ClientConfig>,
    String,
    PathBuf,
    Machine,
    String,
) {
    let repo = scratch.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "--quiet", "-m", "base"]);

    let head_dir = scratch.join("head");
    let (head, _, _, ws_id) = start_backend(&head_dir, &repo).await;
    drop(head);
    orchestrator_config(&head_dir);
    let (head, port, cfg) = serve_backend(&head_dir, &[]).await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    ok(
        &mut rpc_ws,
        1,
        "client.hello",
        json!({ "clientId": "orch-restart-e2e", "name": "Orchestrator restart E2E" }),
    )
    .await;

    let backend = ok(&mut rpc_ws, 2, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let node_dir = scratch.join("node");
    std::fs::create_dir_all(&node_dir).unwrap();
    let machine = start_machine(&node_dir, &backend_id).await;
    ok(
        &mut rpc_ws,
        3,
        "remoteMachines.add",
        add_params(&machine, "Runner"),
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
    (
        head_dir, head, port, cfg, ws_id, node_dir, machine, agent_id,
    )
}

async fn assert_resumed_cleanly(
    rpc_ws: &mut common::TlsWs,
    ws_id: &str,
    agent_id: &str,
    work_marker: &str,
) {
    timeout(wait(), async {
        let mut req_id = 300;
        loop {
            req_id += 1;
            let got = ok(
                rpc_ws,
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
            // timing-guard: poll interval while updated orchestrator reconnects and resumes
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("remote agent never auto-resumed after orchestrator update");

    let convo = ok(
        rpc_ws,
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
        resumed_assistant.contains(work_marker),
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
    let listed_after = ok(rpc_ws, 501, "agent.listInterrupted", json!({})).await;
    assert!(
        listed_after["agents"]
            .as_array()
            .is_some_and(|rows| !rows.iter().any(|r| r["agentId"] == agent_id)),
        "interrupted row must be resolved after auto-resume: {listed_after}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_flight_remote_agent_resumes_after_orchestrator_update() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping orchestrator_restart e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-orestart-");
    let (head_dir, mut head, port, cfg, ws_id, _node_dir, _machine, agent_id) =
        setup_orchestrator_and_runner(scratch.path()).await;

    let mut rpc_ws = connect(port, cfg.clone()).await;
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        4,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*", "chat:*"], "workspaceId": ws_id }),
    )
    .await;

    // Start a blocking turn on the runner and wait until partial output streams.
    ok(
        &mut rpc_ws,
        100,
        "agent.sendMessage",
        json!({
            "workspaceId": ws_id,
            "agentId": agent_id,
            "content": "@block work-before-orchestrator-update",
        }),
    )
    .await;
    timeout(wait(), async {
        loop {
            let d = event(&mut events, "chat:stream:delta").await;
            if d["data"]["content"]
                .as_str()
                .unwrap_or_default()
                .contains("echo: @block work-before-orchestrator-update")
            {
                return;
            }
        }
    })
    .await
    .expect("initial turn streamed partial output on the runner");

    // Gracefully shut down the orchestrator (simulating `intentd update`) while
    // the runner stays up and the agent's turn is still in-flight there.
    drop(rpc_ws);
    drop(events);
    shutdown_daemon(&head_dir, &mut head, "orchestrator").await;
    drop(head);

    // Start the updated orchestrator (`INTENTD_UPDATE_RESTART=1`) on the same
    // data dir. It must reconnect to the runner, cleanly stop the orphaned
    // in-flight process instead of failing with stdout closed / busy, and
    // automatically resume the agent.
    let (_updated_head, new_port, new_cfg) =
        serve_backend(&head_dir, &[("INTENTD_UPDATE_RESTART", "1")]).await;
    let mut rpc_ws = connect(new_port, new_cfg).await;
    assert_resumed_cleanly(
        &mut rpc_ws,
        &ws_id,
        &agent_id,
        "work-before-orchestrator-update",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_flight_remote_agent_waits_for_runner_reconnect_after_orchestrator_update() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping orchestrator_restart delayed reconnect e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-orestart-delay-");
    let (head_dir, mut head, port, cfg, ws_id, node_dir, mut machine, agent_id) =
        setup_orchestrator_and_runner(scratch.path()).await;
    let runner_port = machine.port;

    let mut rpc_ws = connect(port, cfg.clone()).await;
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        4,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*", "chat:*"], "workspaceId": ws_id }),
    )
    .await;

    ok(
        &mut rpc_ws,
        100,
        "agent.sendMessage",
        json!({
            "workspaceId": ws_id,
            "agentId": agent_id,
            "content": "@block work-before-delayed-reconnect",
        }),
    )
    .await;
    timeout(wait(), async {
        loop {
            let d = event(&mut events, "chat:stream:delta").await;
            if d["data"]["content"]
                .as_str()
                .unwrap_or_default()
                .contains("echo: @block work-before-delayed-reconnect")
            {
                return;
            }
        }
    })
    .await
    .expect("initial turn streamed partial output on the runner");

    // Shut down orchestrator first, then take the runner offline before the
    // updated orchestrator starts (simulating concurrent updates or a runner
    // that takes longer to become reachable).
    drop(rpc_ws);
    drop(events);
    shutdown_daemon(&head_dir, &mut head, "orchestrator").await;
    drop(head);
    shutdown_daemon(&node_dir, &mut machine.daemon, "runner").await;
    drop(machine);

    let (_updated_head, new_port, new_cfg) =
        serve_backend(&head_dir, &[("INTENTD_UPDATE_RESTART", "1")]).await;
    let mut rpc_ws = connect(new_port, new_cfg).await;

    // Wait briefly while the runner is still offline: the agent must wait for
    // reconnect rather than failing into `error` state.
    // timing-guard: observation window proving startup resume defers while runner is offline
    tokio::time::sleep(Duration::from_secs(2)).await;
    let while_down = ok(
        &mut rpc_ws,
        200,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    assert_ne!(
        while_down["agent"]["status"], "error",
        "agent must wait for runner reconnect instead of failing while runner is offline: {while_down}"
    );

    // Bring the runner back up on its saved port: the orchestrator must
    // reconnect and resume the agent automatically.
    let port_env = runner_port.to_string();
    let (_restarted_runner, restarted_port, _) =
        spawn_machine(&node_dir, &[("INTENTD_TCP_PORT", port_env.as_str())]).await;
    assert_eq!(restarted_port, runner_port);

    assert_resumed_cleanly(
        &mut rpc_ws,
        &ws_id,
        &agent_id,
        "work-before-delayed-reconnect",
    )
    .await;
}
