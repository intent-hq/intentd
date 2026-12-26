//! A workspace transferred to an orchestrator (monorepo
//! `docs/protocol/methods/nodes.md`, "Workspace homes" → "Imported
//! workspaces"): a real full daemon exports a workspace with a local agent;
//! a real orchestrator with one real machine imports it. The workspace gets
//! the machine as its home, the agent gets the machine as its runner, and a
//! message to the agent runs there instead of being refused with
//! `orchestrator-mode`. An agent that finds no machine at import is placed
//! at its next message once one joins.

use super::orchestrator::orchestrator_config;
use super::*;

/// Relay the export of `ws_id` from `source` into `target`, as the app does.
async fn transfer(
    source: &mut common::TlsWs,
    source_events: &mut common::TlsWs,
    target: &mut common::TlsWs,
    ws_id: &str,
) {
    ok(
        source_events,
        1,
        "events.subscribe",
        json!({
            "workspaceId": ws_id,
            "eventTypes": ["workspace:transfer:ready", "workspace:transfer:failed"],
        }),
    )
    .await;
    let started = ok(
        source,
        100,
        "workspace.export.start",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    let export_id = started["exportId"].as_str().unwrap().to_owned();
    let ready = event(source_events, "workspace:transfer:ready").await;
    let data = &ready["data"];
    assert_eq!(data["exportId"], export_id.as_str(), "{ready}");
    let begin = ok(
        target,
        100,
        "workspace.import.begin",
        json!({
            "manifest": data["manifest"],
            "archiveSizeBytes": data["archiveSizeBytes"],
            "archiveSha256": data["archiveSha256"],
        }),
    )
    .await;
    let import_id = begin["importId"].as_str().unwrap().to_owned();
    let total = data["totalChunks"].as_u64().unwrap();
    for seq in 0..total {
        let id = 200 + i64::try_from(seq).unwrap() * 2;
        let chunk = ok(
            source,
            id,
            "workspace.export.read",
            json!({ "exportId": export_id, "seq": seq }),
        )
        .await;
        ok(
            target,
            id + 1,
            "workspace.import.chunk",
            json!({ "importId": import_id, "seq": seq, "data": chunk["data"] }),
        )
        .await;
    }
    let committed = ok(
        target,
        101,
        "workspace.import.commit",
        json!({ "importId": import_id }),
    )
    .await;
    assert_eq!(committed["workspace"]["id"], ws_id, "{committed}");
    ok(
        source,
        102,
        "workspace.export.abort",
        json!({ "exportId": export_id }),
    )
    .await;
}

/// Pair a real machine that offers `mock` with the orchestrator `target`,
/// and wait until it reports its providers.
async fn add_machine(target: &mut common::TlsWs, node_dir: &std::path::Path) -> Machine {
    let backend = ok(target, 1, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    std::fs::create_dir_all(node_dir).unwrap();
    let machine = start_machine(node_dir, &backend_id).await;
    ok(
        target,
        2,
        "remoteMachines.add",
        add_params(&machine, "Machine A"),
    )
    .await;
    let mut id = 1_000;
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        id += 1;
        let listed = ok(target, id, "remoteMachines.list", json!({})).await;
        let offers_mock = listed["machines"][0]["capabilities"]["providers"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["id"] == "mock"));
        if offers_mock {
            return machine;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the machine never reported its providers: {listed}"
        );
        // timing-guard: poll while the machine reports its providers (no event exposes it)
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transferred_workspace_gets_a_home_and_its_agents_a_runner() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping transfer-to-orchestrator e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-orch-xfer-");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "--quiet", "-m", "base"]);

    // The source: a full daemon with a local agent.
    let source_dir = scratch.path().join("source");
    let (_source, source_port, source_cfg, ws_id) = start_backend(&source_dir, &repo).await;
    let mut source = connect(source_port, source_cfg.clone()).await;
    let mut source_events = connect(source_port, source_cfg).await;
    let created = ok(
        &mut source,
        1,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Moved", "model": "default", "provider": "mock" }),
    )
    .await;
    let agent_id = created["agent"]["id"].as_str().unwrap().to_owned();
    assert!(created["agent"]["nodeId"].is_null(), "{created}");

    // The target: a single-host orchestrator with one machine that offers `mock`
    // (opted into head execution so local `git/repo.bundle` materialization is permitted).
    let target_dir = scratch.path().join("target");
    std::fs::create_dir_all(target_dir.join("workspaces")).unwrap();
    orchestrator_config(&target_dir);
    let (_target, target_port, target_cfg) = serve_backend(
        &target_dir,
        &[(intent_core::ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV, "1")],
    )
    .await;
    let mut target = connect(target_port, target_cfg).await;
    let node_dir = scratch.path().join("node-0");
    let machine = add_machine(&mut target, &node_dir).await;
    let mut id = 10;

    transfer(&mut source, &mut source_events, &mut target, &ws_id).await;

    // The import gives the workspace a home and the agent a runner.
    let deadline = tokio::time::Instant::now() + wait();
    let (home, agent) = loop {
        id += 1;
        let workspace = ok(
            &mut target,
            id,
            "workspace.get",
            json!({ "workspaceId": ws_id }),
        )
        .await;
        id += 1;
        let agent = ok(
            &mut target,
            id,
            "agent.get",
            json!({ "workspaceId": ws_id, "agentId": agent_id }),
        )
        .await;
        let home = workspace["workspace"]["home"].clone();
        if home["nodeId"].is_string() && agent["agent"]["nodeId"].is_string() {
            break (home, agent["agent"].clone());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the import never placed the workspace: {workspace} {agent}"
        );
        // timing-guard: poll while the import places the workspace in the background
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(home["nodeId"], machine.daemon_id.as_str(), "{home}");
    assert_eq!(agent["nodeId"], machine.daemon_id.as_str(), "{agent}");

    // A message runs on the machine. The launch on the machine can end a
    // turn too, so wait for this message's own reply, not the next stream end.
    id += 1;
    answered(&mut target, (&ws_id, &agent_id), "hello after the move", id).await;
}

/// Send `content` and wait for the agent's reply echoing it.
async fn answered(
    target: &mut common::TlsWs,
    (ws_id, agent_id): (&str, &str),
    content: &str,
    id: i64,
) {
    ok(
        target,
        id,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": content }),
    )
    .await;
    let reply = reply_containing(target, (ws_id, agent_id), content, id + 1).await;
    assert!(reply.contains("echo: "), "{reply}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transferred_agent_with_no_runner_is_placed_at_its_next_message() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping transfer-to-orchestrator e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-orch-xfer-late-");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "--quiet", "-m", "base"]);

    let source_dir = scratch.path().join("source");
    let (_source, source_port, source_cfg, ws_id) = start_backend(&source_dir, &repo).await;
    let mut source = connect(source_port, source_cfg.clone()).await;
    let mut source_events = connect(source_port, source_cfg).await;
    let created = ok(
        &mut source,
        1,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Moved", "model": "default", "provider": "mock" }),
    )
    .await;
    let agent_id = created["agent"]["id"].as_str().unwrap().to_owned();

    // A single-host orchestrator with no machine yet (opted into head execution
    // so local `git/repo.bundle` materialization is permitted).
    let target_dir = scratch.path().join("target");
    std::fs::create_dir_all(target_dir.join("workspaces")).unwrap();
    orchestrator_config(&target_dir);
    let (_target, target_port, target_cfg) = serve_backend(
        &target_dir,
        &[(intent_core::ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV, "1")],
    )
    .await;
    let mut target = connect(target_port, target_cfg).await;

    transfer(&mut source, &mut source_events, &mut target, &ws_id).await;

    // No runner: the agent says why and stays unplaced.
    let mut id = 10;
    let deadline = tokio::time::Instant::now() + wait();
    let agent = loop {
        id += 1;
        let agent = ok(
            &mut target,
            id,
            "agent.get",
            json!({ "workspaceId": ws_id, "agentId": agent_id }),
        )
        .await;
        if agent["agent"]["metadata"]["attentionRequestKind"] == "blocker" {
            break agent["agent"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the agent never said it has no runner: {agent}"
        );
        // timing-guard: poll while the import tries to place the agent in the background
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(agent["nodeId"].is_null(), "{agent}");

    // A machine joins; the next message places the agent and runs there.
    let node_dir = scratch.path().join("node-0");
    let machine = add_machine(&mut target, &node_dir).await;
    id += 1;
    answered(
        &mut target,
        (&ws_id, &agent_id),
        "hello once a machine joined",
        id,
    )
    .await;
    id += 1;
    let agent = ok(
        &mut target,
        id,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    assert_eq!(
        agent["agent"]["nodeId"],
        machine.daemon_id.as_str(),
        "{agent}"
    );
    assert!(
        agent["agent"]["metadata"]["attentionRequestKind"].is_null(),
        "{agent}"
    );
}
