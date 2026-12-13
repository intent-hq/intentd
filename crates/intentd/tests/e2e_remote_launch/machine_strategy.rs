//! The machine strategy (monorepo `docs/protocol/methods/nodes.md`,
//! "Machine strategy") against a real orchestrator and two real machines on
//! the same host, so their host figures match and agent slots decide:
//! under `order` an unplaced agent goes to the first machine although it is
//! busier; under `leastBusy` an unplaced agent and `target: "remote"`
//! without a `nodeId` go to the machine running fewer agents; the strategy
//! comes back from `remoteMachines.order` and the `{ order }` event; an
//! unknown strategy is refused; and switching back restores the order.

use super::orchestrator::orchestrator_config;
use super::*;

/// Create an agent, retrying while a machine's first report is not in yet
/// (its refusal is retryable until then).
async fn create_until_placed(
    rpc_ws: &mut common::TlsWs,
    ws_id: &str,
    name: &str,
    placement: Option<Value>,
    first_id: i64,
) -> Value {
    let deadline = tokio::time::Instant::now() + wait();
    let mut id = first_id;
    loop {
        id += 1;
        let mut params =
            json!({ "workspaceId": ws_id, "name": name, "model": "default", "provider": "mock" });
        if let Some(placement) = &placement {
            params["placement"] = placement.clone();
        }
        let response = rpc(rpc_ws, id, "agent.create", params).await;
        if response.get("error").is_none() {
            return response["result"]["agent"].clone();
        }
        assert_eq!(response["error"]["data"]["retryable"], true, "{response}");
        assert!(
            tokio::time::Instant::now() < deadline,
            "the agent was never placed: {response}"
        );
        // timing-guard: poll interval while the machine observes its providers (no event exposes it)
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Wait until `remoteMachines.models` shows each machine's pushed
/// `load.runningAgents` as `want` (`(nodeId, count)` pairs).
async fn loads_become(rpc_ws: &mut common::TlsWs, id: &mut i64, want: &[(&str, u64)]) {
    let mut last = Value::Null;
    let reached = timeout(wait(), async {
        loop {
            *id += 1;
            last = ok(rpc_ws, *id, "remoteMachines.models", json!({})).await;
            let rows = last["machines"].as_array().cloned().unwrap_or_default();
            let matches = want.iter().all(|(node, count)| {
                rows.iter().any(|row| {
                    row["nodeId"] == *node && row["load"]["runningAgents"].as_u64() == Some(*count)
                })
            });
            if matches {
                return;
            }
            // timing-guard: poll interval for the machines' next pushed reports
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await;
    assert!(reached.is_ok(), "loads never became {want:?}: {last}");
}

/// Wait for a `remoteMachine:changed { order }` carrying `want` as its
/// `strategy`, skipping older list events.
async fn strategy_event(events: &mut common::TlsWs, want: &str) {
    loop {
        let changed = event(events, "remoteMachine:changed").await;
        if changed["data"].get("order").is_some() && changed["data"]["strategy"] == want {
            return;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn least_busy_places_unplaced_agents_on_the_machine_with_free_slots() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping machine strategy e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-strategy-");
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
    let hello = ok(
        &mut rpc_ws,
        1,
        "client.hello",
        json!({ "clientId": "strategy-e2e", "name": "Strategy E2E" }),
    )
    .await;
    assert_eq!(
        hello["server"]["capabilities"]["machineStrategy"], 1,
        "{hello}"
    );
    assert_eq!(
        hello["server"]["capabilities"]["machineRoles"], 1,
        "{hello}"
    );
    let order = ok(&mut rpc_ws, 2, "remoteMachines.order", json!({})).await;
    assert_eq!(order["strategy"], "order", "the default: {order}");

    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        3,
        "events.subscribe",
        json!({ "eventTypes": ["remoteMachine:changed"] }),
    )
    .await;

    let backend = ok(&mut rpc_ws, 4, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let mut machines = Vec::new();
    for (i, name) in ["Machine A", "Machine B"].into_iter().enumerate() {
        let dir = scratch.path().join(format!("node-{i}"));
        std::fs::create_dir_all(&dir).unwrap();
        let machine = start_machine(&dir, &backend_id).await;
        let id = 5 + i64::try_from(i).unwrap();
        ok(
            &mut rpc_ws,
            id,
            "remoteMachines.add",
            add_params(&machine, name),
        )
        .await;
        machines.push(machine);
    }
    let a_id = machines[0].daemon_id.clone();
    let b_id = machines[1].daemon_id.clone();

    // Connect B and let it report (its agent is deleted again), and keep
    // one agent on A: A is first in the order but busier.
    let warm_b = create_until_placed(
        &mut rpc_ws,
        &ws_id,
        "Warm B",
        Some(json!({ "target": "remote", "nodeId": b_id })),
        10,
    )
    .await;
    ok(
        &mut rpc_ws,
        30,
        "agent.delete",
        json!({ "workspaceId": ws_id, "agentId": warm_b["id"] }),
    )
    .await;
    let on_a = create_until_placed(
        &mut rpc_ws,
        &ws_id,
        "On A",
        Some(json!({ "target": "remote", "nodeId": a_id })),
        40,
    )
    .await;
    assert_eq!(on_a["nodeId"], a_id.as_str(), "{on_a}");
    // The agent's process starts with its first turn: only then does A
    // count it.
    let mut agent_events = connect(port, cfg.clone()).await;
    ok(
        &mut agent_events,
        60,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    let on_a_id = on_a["id"].as_str().unwrap().to_owned();
    let reply = turn(
        &mut rpc_ws,
        &mut agent_events,
        (&ws_id, &on_a_id),
        "hello",
        61,
    )
    .await;
    assert!(reply.contains("echo:"), "{reply}");
    let mut id = 100;
    loads_become(&mut rpc_ws, &mut id, &[(&a_id, 1), (&b_id, 0)]).await;

    // `order`: the first machine, whatever its load.
    let ordered = create_until_placed(&mut rpc_ws, &ws_id, "Ordered", None, 200).await;
    assert_eq!(ordered["nodeId"], a_id.as_str(), "{ordered}");

    let refused = rpc(
        &mut rpc_ws,
        300,
        "remoteMachines.setStrategy",
        json!({ "strategy": "fastest" }),
    )
    .await;
    assert_eq!(refused["error"]["code"], -32602, "{refused}");

    let set = ok(
        &mut rpc_ws,
        301,
        "remoteMachines.setStrategy",
        json!({ "strategy": "leastBusy" }),
    )
    .await;
    assert_eq!(set["strategy"], "leastBusy", "{set}");
    assert_eq!(
        set["order"][0]["nodeId"],
        a_id.as_str(),
        "the order stays: {set}"
    );
    strategy_event(&mut events, "leastBusy").await;
    let order = ok(&mut rpc_ws, 302, "remoteMachines.order", json!({})).await;
    assert_eq!(order["strategy"], "leastBusy", "{order}");

    // `leastBusy`: B runs fewer agents, so unplaced and `target: "remote"`
    // agents go there.
    let walked = create_until_placed(&mut rpc_ws, &ws_id, "Walked", None, 400).await;
    assert_eq!(walked["nodeId"], b_id.as_str(), "{walked}");
    let remote = create_until_placed(
        &mut rpc_ws,
        &ws_id,
        "Remote",
        Some(json!({ "target": "remote" })),
        500,
    )
    .await;
    assert_eq!(remote["nodeId"], b_id.as_str(), "{remote}");

    // `machineRoles`: invalid role and stale row are refused.
    let bad_role = rpc(
        &mut rpc_ws,
        550,
        "remoteMachines.setRole",
        json!({ "row": { "kind": "machine", "nodeId": b_id }, "role": "bogus" }),
    )
    .await;
    assert_eq!(bad_role["error"]["code"], -32602, "{bad_role}");
    let stale_row = rpc(
        &mut rpc_ws,
        551,
        "remoteMachines.setRole",
        json!({ "row": { "kind": "machine", "nodeId": "no-such-node" }, "role": "onRequest" }),
    )
    .await;
    assert_eq!(stale_row["error"]["code"], -32602, "{stale_row}");
    assert_eq!(
        stale_row["error"]["data"]["code"], "order-stale",
        "{stale_row}"
    );

    // Mark B `onRequest`: unconstrained unplaced and `target: "remote"` skip B
    // and land on A, while an explicit `nodeId` still reaches B.
    let set_on_req = ok(
        &mut rpc_ws,
        552,
        "remoteMachines.setRole",
        json!({ "row": { "kind": "machine", "nodeId": b_id }, "role": "onRequest" }),
    )
    .await;
    assert_eq!(set_on_req["order"][1]["role"], "onRequest", "{set_on_req}");
    let skip_b = create_until_placed(&mut rpc_ws, &ws_id, "SkipB", None, 560).await;
    assert_eq!(skip_b["nodeId"], a_id.as_str(), "{skip_b}");
    let skip_b_remote = create_until_placed(
        &mut rpc_ws,
        &ws_id,
        "SkipBRemote",
        Some(json!({ "target": "remote" })),
        570,
    )
    .await;
    assert_eq!(skip_b_remote["nodeId"], a_id.as_str(), "{skip_b_remote}");
    let explicit_b = create_until_placed(
        &mut rpc_ws,
        &ws_id,
        "ExplicitB",
        Some(json!({ "target": "remote", "nodeId": b_id })),
        580,
    )
    .await;
    assert_eq!(explicit_b["nodeId"], b_id.as_str(), "{explicit_b}");

    // Mark A `onRequest` too: unconstrained create fails with no-agent-machine,
    // while a platform-constrained create still matches and picks the less busy
    // runner.
    ok(
        &mut rpc_ws,
        581,
        "remoteMachines.setRole",
        json!({ "row": { "kind": "machine", "nodeId": a_id }, "role": "onRequest" }),
    )
    .await;
    let none_auto = rpc(
        &mut rpc_ws,
        582,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "NoneAuto", "model": "default", "provider": "mock" }),
    )
    .await;
    assert_eq!(none_auto["error"]["code"], -32602, "{none_auto}");
    assert_eq!(
        none_auto["error"]["data"]["code"], "placement-unavailable",
        "{none_auto}"
    );
    let host_os = if cfg!(target_os = "macos") {
        "macos"
    } else {
        "linux"
    };
    let constrained = create_until_placed(
        &mut rpc_ws,
        &ws_id,
        "ConstrainedOnReq",
        Some(json!({ "os": host_os })),
        610,
    )
    .await;
    assert!(
        constrained["nodeId"] == b_id.as_str() || constrained["nodeId"] == a_id.as_str(),
        "{constrained}"
    );
    ok(
        &mut rpc_ws,
        640,
        "remoteMachines.setRole",
        json!({ "row": { "kind": "machine", "nodeId": a_id }, "role": "auto" }),
    )
    .await;

    // Mark B `overflow`: under `leastBusy`, non-busy `auto` A stays ahead of
    // `overflow` B.
    let set_overflow = ok(
        &mut rpc_ws,
        645,
        "remoteMachines.setRole",
        json!({ "row": { "kind": "machine", "nodeId": b_id }, "role": "overflow" }),
    )
    .await;
    assert_eq!(
        set_overflow["order"][1]["role"], "overflow",
        "{set_overflow}"
    );
    let prefer_auto = create_until_placed(&mut rpc_ws, &ws_id, "PreferAuto", None, 650).await;
    assert_eq!(prefer_auto["nodeId"], a_id.as_str(), "{prefer_auto}");

    // Restore B to `auto`.
    let set_auto = ok(
        &mut rpc_ws,
        690,
        "remoteMachines.setRole",
        json!({ "row": { "kind": "machine", "nodeId": b_id }, "role": "auto" }),
    )
    .await;
    assert_eq!(set_auto["order"][1]["role"], "auto", "{set_auto}");

    // Back to `order`: the first machine again.
    ok(
        &mut rpc_ws,
        700,
        "remoteMachines.setStrategy",
        json!({ "strategy": "order" }),
    )
    .await;
    strategy_event(&mut events, "order").await;
    let again = create_until_placed(&mut rpc_ws, &ws_id, "Again", None, 710).await;
    assert_eq!(again["nodeId"], a_id.as_str(), "{again}");
}
