//! Sub-agents of remote agents start from the parent's work
//! (nodeProtocol 13): on the parent's machine they share its checkout, on
//! another machine they start from its commits, pushed at creation,
//! and retiring the parent ends them there. Isolated sub-agents
//! (`isolated: true`) never share a checkout.
//! Head runs with the bound-caller assertion armed, so every frame the
//! machines forward runs as its agent.

use super::*;

/// The id of the workspace's agent named `name`.
async fn agent_named(rpc_ws: &mut common::TlsWs, ws_id: &str, name: &str, id: i64) -> String {
    let deadline = tokio::time::Instant::now() + wait();
    let mut id = id;
    loop {
        id += 1;
        let listed = ok(rpc_ws, id, "agent.list", json!({ "workspaceId": ws_id })).await;
        let found = listed["agents"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|agent| agent["name"] == name)
            .and_then(|agent| agent["id"].as_str())
            .map(str::to_owned);
        if let Some(found) = found {
            return found;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no agent named {name}: {listed}"
        );
        // timing-guard: poll interval for the forwarded create to be listed
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Poll the agent until it is idle: its reply is recorded just before its
/// turn ends, and retiring its parent is refused while that turn runs.
async fn idle(rpc_ws: &mut common::TlsWs, (ws_id, agent_id): (&str, &str), id: i64) {
    let mut id = id;
    let idle = timeout(wait(), async {
        loop {
            id += 1;
            let got = ok(
                rpc_ws,
                id,
                "agent.get",
                json!({ "workspaceId": ws_id, "agentId": agent_id }),
            )
            .await;
            if got["agent"]["status"] == "idle" {
                return;
            }
            // timing-guard: poll interval for the agent's turn to end (its end event may be consumed by another wait)
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(idle.is_ok(), "{agent_id} never went idle");
}

/// Poll `git show <rev>` in `repo` until it prints `want`.
async fn shows(repo: &Path, rev: &str, want: &str) {
    let found = timeout(wait(), async {
        loop {
            let output = Command::new("git")
                .arg("-C")
                .arg(repo)
                .args(["show", rev])
                .output()
                .unwrap();
            if output.status.success() && String::from_utf8_lossy(&output.stdout).trim() == want {
                return;
            }
            // timing-guard: poll interval for the machine's turn-end push to land
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(found.is_ok(), "{rev} never showed {want:?}");
}

fn repo_with_commit(root: &Path) -> std::path::PathBuf {
    let repo = root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet"]);
    // A local agent's `ws.git.commit` needs an identity, which CI has
    // no global one for.
    git(&repo, &["config", "user.name", "Intent Test"]);
    git(&repo, &["config", "user.email", "test@intent.local"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "--quiet", "-m", "base"]);
    repo
}

/// A remote parent and its sub-agent on the same machine see each other's
/// uncommitted edits at once; the child's work reaches head in the
/// parent's refs, and the child has no refs of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_agents_sub_agent_on_its_machine_shares_its_checkout() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping remote sub-agent e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-share-");
    let repo = repo_with_commit(scratch.path());
    let (_head, port, cfg, ws_id) = start_backend(&scratch.path().join("head"), &repo).await;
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
    let parent = create_remote(&mut rpc_ws, &ws_id, "Parent", 10).await;
    let parent_id = parent["agent"]["id"].as_str().unwrap().to_owned();

    let child_prompt = r#"wsapi const p = await ws.file.read("parent.txt"); await ws.file.write("child.txt", "from child"); const i = await ws.workspace.info(); return JSON.stringify({ marker: "child-1", p, path: i.path });"#;
    let code = format!(
        r#"wsapi await ws.file.write("parent.txt", "from parent"); const i = await ws.workspace.info(); const c = await ws.agent.create("Child", {child_prompt:?}, {{ provider: "mock", model: "default" }}); return JSON.stringify({{ marker: "parent-1", path: i.path, c }});"#
    );
    let reply = wsapi_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &parent_id),
        &code,
        "parent-1",
        40,
    )
    .await;
    let made = wsapi_value(&reply);
    let parent_path = made["path"].as_str().unwrap().to_owned();
    assert!(
        made["c"].to_string().contains("parent's checkout"),
        "the notice says where the child works: {made}"
    );
    let child_id = agent_named(&mut rpc_ws, &ws_id, "Child", 60).await;

    // The child's turn may end before or after the parent's, and the
    // parent's turn skips other agents' ends, so the child's reply is
    // polled instead.
    let seen = reply_containing(&mut rpc_ws, (&ws_id, &child_id), "child-1", 100).await;
    let seen: Value = serde_json::from_str(&seen).unwrap();
    let text = seen.to_string();
    assert!(
        text.contains("from parent"),
        "the child sees the parent's edit: {text}"
    );
    assert!(
        text.contains(&parent_path),
        "the child works in the parent's checkout {parent_path}: {text}"
    );
    let child = ok(
        &mut rpc_ws,
        200,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": child_id }),
    )
    .await;
    assert_eq!(
        child["agent"]["nodeId"],
        machine.daemon_id.as_str(),
        "{child}"
    );

    // The child's edit is in the parent's checkout on the machine.
    assert_eq!(
        std::fs::read_to_string(Path::new(&parent_path).join("child.txt")).unwrap(),
        "from child",
        "the parent sees the child's edit"
    );

    let parent_refs = format!("refs/intent/ws/{ws_id}/agents/{parent_id}");
    shows(&repo, &format!("{parent_refs}/wip:child.txt"), "from child").await;
    let child_refs = format!("refs/intent/ws/{ws_id}/agents/{child_id}");
    assert_eq!(try_rev(&repo, &format!("{child_refs}/head")), None);
    assert_eq!(try_rev(&repo, &format!("{child_refs}/wip")), None);
}

/// A remote parent's sub-agent on another machine starts from the
/// parent's commits, pushed at its creation (mid-turn, before the parent's
/// own turn-end push), in its own checkout; uncommitted changes stay out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_agents_sub_agent_on_another_machine_starts_from_its_work() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping remote sub-agent e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-copy-");
    let repo = repo_with_commit(scratch.path());
    let (_head, port, cfg, ws_id) = start_backend(&scratch.path().join("head"), &repo).await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    let backend = ok(&mut rpc_ws, 1, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let mut machines = Vec::new();
    for (index, name) in ["Near", "Far"].into_iter().enumerate() {
        let dir = scratch.path().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let machine = start_machine(&dir, &backend_id).await;
        ok(
            &mut rpc_ws,
            2 + i64::try_from(index).unwrap(),
            "remoteMachines.add",
            add_params(&machine, name),
        )
        .await;
        machines.push(machine);
    }
    let (near, far) = (&machines[0], &machines[1]);
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        5,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    let create = json!({
        "workspaceId": ws_id, "name": "Parent", "model": "default", "provider": "mock",
        "placement": { "target": "remote", "nodeId": near.daemon_id },
    });
    let deadline = tokio::time::Instant::now() + wait();
    let mut id = 10;
    let parent = loop {
        id += 1;
        let response = rpc(&mut rpc_ws, id, "agent.create", create.clone()).await;
        if response.get("error").is_none() {
            break response["result"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the machine never took the placement: {response}"
        );
        // timing-guard: poll interval while the machine daemon binds to head (no event exposes it)
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let parent_id = parent["agent"]["id"].as_str().unwrap().to_owned();

    let far_prompt = r#"wsapi const r = async (f) => { try { return await ws.file.read(f); } catch (e) { return "missing:" + f; } }; const c = await r("committed.txt"); const p = await r("parent.txt"); const i = await ws.workspace.info(); return JSON.stringify({ marker: "far-1", c, p, path: i.path });"#;
    let code = format!(
        r#"wsapi await ws.file.write("committed.txt", "from commit"); await ws.git.commit("parent commit", {{ files: ["committed.txt"], userRequested: true }}); await ws.file.write("parent.txt", "from parent"); const i = await ws.workspace.info(); const c = await ws.agent.create("Far", {far_prompt:?}, {{ provider: "mock", model: "default", placement: {{ target: "remote", nodeId: {far_id:?} }} }}); return JSON.stringify({{ marker: "parent-1", path: i.path, c }});"#,
        far_id = far.daemon_id,
    );
    let reply = wsapi_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &parent_id),
        &code,
        "parent-1",
        40,
    )
    .await;
    let made = wsapi_value(&reply);
    let parent_path = made["path"].as_str().unwrap().to_owned();
    assert!(
        made["c"]
            .to_string()
            .contains("Uncommitted changes are not copied"),
        "the notice says what the child starts from: {made}"
    );
    let child_id = agent_named(&mut rpc_ws, &ws_id, "Far", 60).await;

    let seen = reply_containing(&mut rpc_ws, (&ws_id, &child_id), "far-1", 100).await;
    let seen: Value = serde_json::from_str(&seen).unwrap();
    let text = seen.to_string();
    assert!(
        text.contains("from commit") && text.contains("missing:parent.txt"),
        "the child starts from the parent's commit, without its uncommitted edit: {text}"
    );
    assert!(
        !text.contains(&parent_path),
        "the child works in its own checkout: {text}"
    );
    let child = ok(
        &mut rpc_ws,
        200,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": child_id }),
    )
    .await;
    assert_eq!(child["agent"]["nodeId"], far.daemon_id.as_str(), "{child}");

    let parent_refs = format!("refs/intent/ws/{ws_id}/agents/{parent_id}");
    let child_refs = format!("refs/intent/ws/{ws_id}/agents/{child_id}");
    assert_eq!(
        try_rev(&repo, &format!("{child_refs}/base")),
        try_rev(&repo, &format!("{parent_refs}/head")),
        "the child's base is the parent's head"
    );
    assert_eq!(
        try_rev(&repo, &format!("{child_refs}/wip:parent.txt")),
        None,
        "the parent's uncommitted edit is not copied"
    );

    // Retiring the parent retires the child too: its final stop on the
    // other machine removes its checkout there.
    let far_dir = scratch.path().join("Far");
    let record = agent_record(&far_dir, &far.credential_id, &child_id);
    let checkout = agent_home(&far_dir, &far.credential_id, &child_id);
    assert!(checkout.exists(), "{}", checkout.display());
    idle(&mut rpc_ws, (&ws_id, &child_id), 250).await;
    ok(
        &mut rpc_ws,
        300,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Keeper", "model": "default", "provider": "mock" }),
    )
    .await;
    ok(
        &mut rpc_ws,
        301,
        "agent.retire",
        json!({ "workspaceId": ws_id, "agentId": parent_id }),
    )
    .await;
    let child = ok(
        &mut rpc_ws,
        302,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": child_id }),
    )
    .await;
    assert!(child["agent"]["retiredAt"].is_string(), "{child}");
    let removed = timeout(wait(), async {
        while checkout.exists() || record.exists() {
            // timing-guard: poll interval for the machine's checkout removal (no event exposes it)
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        removed.is_ok(),
        "the child's checkout on the other machine is removed"
    );
}

/// A remote parent's `target: "local"` sub-agent runs on the backend in the
/// workspace's shared checkout (per-agent copy-on-write checkouts are
/// retired): its instructions only say where the parent's work is, and the
/// checkout is not touched. Created or delegated, the child never gets its
/// own checkout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_agents_backend_sub_agent_gets_its_work() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping remote sub-agent e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-back-");
    let repo = repo_with_commit(scratch.path());
    let fixture = format!(
        "{}/tests/fixtures/node-test-agent.mjs",
        env!("CARGO_MANIFEST_DIR")
    );
    let (_head, port, cfg, ws_id) = start_backend_with(
        &scratch.path().join("head"),
        &repo,
        &[("MOCK_AGENT_SCRIPT_PATH", fixture.as_str())],
    )
    .await;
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
    let parent = create_remote(&mut rpc_ws, &ws_id, "Parent", 10).await;
    let parent_id = parent["agent"]["id"].as_str().unwrap().to_owned();

    let delegate = r#"const d = await ws.agent.delegate({ taskText: "Delegated", agentInstructions: "echo-raw", provider: "mock", model: "default", placement: { target: "local" } });"#;
    let code = format!(
        r#"wsapi await ws.file.write("parent.txt", "from parent"); const c = await ws.agent.create("Back", "echo-raw", {{ provider: "mock", model: "default", placement: {{ target: "local" }} }}); {delegate} return JSON.stringify({{ marker: "parent-1", c, d }});"#
    );
    let reply = wsapi_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &parent_id),
        &code,
        "parent-1",
        40,
    )
    .await;
    let made = wsapi_value(&reply);
    let parent_refs = format!("refs/intent/ws/{ws_id}/agents/{parent_id}");
    let notice = made["c"]["notice"].as_str().unwrap_or_default();
    assert!(
        notice.contains("does not have its parent's work") && notice.contains(&parent_refs),
        "the notice names the parent's refs: {made}"
    );

    // Shared checkout: the child runs on the backend in the workspace's
    // checkout, which is not touched; its instructions say where the
    // parent's work is.
    let back_id = agent_named(&mut rpc_ws, &ws_id, "Back", 60).await;
    let seen = reply_containing(&mut rpc_ws, (&ws_id, &back_id), "raw: ", 100).await;
    assert!(
        seen.contains("## Parent's work")
            && seen.contains("does not have its parent's work")
            && seen.contains(&format!("{parent_refs}/head"))
            && seen.contains(&format!("{parent_refs}/wip")),
        "the instructions name the parent's refs: {seen}"
    );
    assert!(
        !repo.join("parent.txt").exists(),
        "the checkout is untouched"
    );
    let back = ok(
        &mut rpc_ws,
        200,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": back_id }),
    )
    .await;
    assert!(back["agent"].get("nodeId").is_none(), "{back}");
    assert_eq!(
        Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["show", &format!("{parent_refs}/wip:parent.txt")])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
            .unwrap(),
        "from parent",
        "the work the instructions name holds the parent's edit"
    );

    // Delegated: the same shared checkout and notice, never its own copy.
    let notice = made["d"]["notice"].as_str().unwrap_or_default();
    assert!(
        notice.contains("does not have its parent's work") && notice.contains(&parent_refs),
        "the delegate notice names the parent's refs: {made}"
    );
    assert!(!notice.contains("its own checkout"), "{made}");
    assert!(made["d"].get("effectiveIsolation").is_none(), "{made}");
    let delegated_id = made["d"]["agentId"].as_str().map_or_else(
        || panic!("the delegate result names the child: {made}"),
        str::to_owned,
    );
    let session = ok(
        &mut rpc_ws,
        400,
        "agent.getSession",
        json!({ "workspaceId": ws_id, "agentId": delegated_id }),
    )
    .await;
    assert!(
        session["session"].get("sandboxPath").is_none(),
        "no own checkout: {session}"
    );
    assert!(
        !repo.join("parent.txt").exists(),
        "the checkout is untouched"
    );
}

/// Send `content` to the agent and return its reply carrying `marker`
/// (its parent's wake turns end in between, so no turn-end event is
/// awaited).
async fn child_turn(
    rpc_ws: &mut common::TlsWs,
    (ws_id, agent_id): (&str, &str),
    content: &str,
    marker: &str,
    id: i64,
) -> String {
    ok(
        rpc_ws,
        id,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": content }),
    )
    .await;
    reply_containing(rpc_ws, (ws_id, agent_id), marker, id + 1).await
}

/// A remote sub-agent answers a follow-up turn after its parent's turn
/// ended, and a turn in which it retires itself ends normally with its
/// reply: its machine stops it only once that turn is over, as a local
/// agent's self-retirement lets its turn finish (probe 3: the follow-up
/// failed with `node-agent-not-running`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_sub_agent_that_retires_itself_finishes_its_turn() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping remote self-retire e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-sret-");
    let repo = repo_with_commit(scratch.path());
    let (_head, port, cfg, ws_id) = start_backend(&scratch.path().join("head"), &repo).await;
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
    let parent = create_remote(&mut rpc_ws, &ws_id, "Parent", 10).await;
    let parent_id = parent["agent"]["id"].as_str().unwrap().to_owned();

    let child_prompt = r#"wsapi return JSON.stringify({ marker: "child-1" });"#;
    let code = format!(
        r#"wsapi const c = await ws.agent.create("Child", {child_prompt:?}, {{ provider: "mock", model: "default" }}); return JSON.stringify({{ marker: "parent-1", c }});"#
    );
    wsapi_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &parent_id),
        &code,
        "parent-1",
        40,
    )
    .await;
    let child_id = agent_named(&mut rpc_ws, &ws_id, "Child", 60).await;
    reply_containing(&mut rpc_ws, (&ws_id, &child_id), "child-1", 100).await;

    // A follow-up after the parent's turn ended.
    let reply = child_turn(
        &mut rpc_ws,
        (&ws_id, &child_id),
        r#"wsapi return JSON.stringify({ marker: "child-2" });"#,
        "child-2",
        200,
    )
    .await;
    assert!(reply.contains("child-2"), "{reply}");

    // The turn that retires the child ends with its reply, not an error.
    let reply = child_turn(
        &mut rpc_ws,
        (&ws_id, &child_id),
        r#"wsapi const r = await ws.agent.retire("done"); return JSON.stringify({ marker: "child-3", r });"#,
        "child-3",
        300,
    )
    .await;
    assert!(reply.contains("child-3"), "{reply}");
    let child = ok(
        &mut rpc_ws,
        400,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": child_id }),
    )
    .await;
    assert_ne!(child["agent"]["status"], "error", "{child}");
    assert!(child["agent"]["retiredAt"].is_string(), "{child}");

    // Then the machine stops it; the parent keeps running.
    let mut id = 500;
    timeout(wait(), async {
        loop {
            id += 1;
            let head = ok(&mut rpc_ws, id, "remoteMachines.list", json!({})).await;
            if head["machines"][0]["runningAgents"] == 1 {
                return;
            }
            // timing-guard: poll interval for the machine to stop the retired agent (no event exposes it)
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the machine stops the retired sub-agent after its turn");
}

/// `isolated: true` on a remote parent's sub-agent: it still runs on the
/// parent's machine, but in its own checkout. It starts from the parent's
/// commits (not its uncommitted changes), its edits never reach the
/// parent's checkout, and its work comes back on its own refs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_agents_isolated_sub_agent_gets_its_own_checkout_on_its_machine() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping remote sub-agent e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-iso-");
    let repo = repo_with_commit(scratch.path());
    let (_head, port, cfg, ws_id) = start_backend(&scratch.path().join("head"), &repo).await;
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
    let parent = create_remote(&mut rpc_ws, &ws_id, "Parent", 10).await;
    let parent_id = parent["agent"]["id"].as_str().unwrap().to_owned();

    let child_prompt = r#"wsapi const r = async (f) => { try { return await ws.file.read(f); } catch (e) { return "missing:" + f; } }; const c = await r("committed.txt"); const p = await r("parent.txt"); await ws.file.write("child.txt", "from child"); const i = await ws.workspace.info(); return JSON.stringify({ marker: "iso-1", c, p, path: i.path });"#;
    let code = format!(
        r#"wsapi await ws.file.write("committed.txt", "from commit"); await ws.git.commit("parent commit", {{ files: ["committed.txt"], userRequested: true }}); await ws.file.write("parent.txt", "from parent"); const i = await ws.workspace.info(); const c = await ws.agent.create("Child", {child_prompt:?}, {{ provider: "mock", model: "default", isolated: true }}); await ws.agent.create("Raw", "echo-raw", {{ provider: "mock", model: "default", isolated: true }}); return JSON.stringify({{ marker: "parent-1", path: i.path, c }});"#
    );
    let reply = wsapi_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &parent_id),
        &code,
        "parent-1",
        40,
    )
    .await;
    let made = wsapi_value(&reply);
    let parent_path = made["path"].as_str().unwrap().to_owned();
    assert!(
        made["c"].to_string().contains("in its own checkout"),
        "the notice says the child has its own checkout: {made}"
    );
    let child_id = agent_named(&mut rpc_ws, &ws_id, "Child", 60).await;

    let seen = reply_containing(&mut rpc_ws, (&ws_id, &child_id), "iso-1", 100).await;
    let seen: Value = serde_json::from_str(&seen).unwrap();
    let text = seen.to_string();
    assert!(
        text.contains("from commit") && text.contains("missing:parent.txt"),
        "the child starts from the parent's commit, without its uncommitted edit: {text}"
    );
    assert!(
        !text.contains(&parent_path),
        "the child works in its own checkout, not {parent_path}: {text}"
    );
    let child = ok(
        &mut rpc_ws,
        200,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": child_id }),
    )
    .await;
    assert_eq!(
        child["agent"]["nodeId"],
        machine.daemon_id.as_str(),
        "the child runs on its parent's machine: {child}"
    );
    assert!(
        !Path::new(&parent_path).join("child.txt").exists(),
        "the child's edit does not reach the parent's checkout"
    );

    let parent_refs = format!("refs/intent/ws/{ws_id}/agents/{parent_id}");
    let child_refs = format!("refs/intent/ws/{ws_id}/agents/{child_id}");
    assert_eq!(
        try_rev(&repo, &format!("{child_refs}/base")),
        try_rev(&repo, &format!("{parent_refs}/head")),
        "the child's base is the parent's head"
    );
    shows(&repo, &format!("{child_refs}/wip:child.txt"), "from child").await;

    // Its instructions say where its checkout starts.
    let raw_id = agent_named(&mut rpc_ws, &ws_id, "Raw", 400).await;
    let seen = reply_containing(&mut rpc_ws, (&ws_id, &raw_id), "raw: ", 500).await;
    assert!(
        seen.contains("## Parent's work")
            && seen.contains("your parent's uncommitted changes are not in it")
            && seen.contains(&format!("refs/intent/ws/{ws_id}/agents/{raw_id}/head")),
        "the child's instructions say it starts from the parent's commits: {seen}"
    );
}

/// An isolated sub-agent of a parent in the workspace's home checkout gets
/// its own checkout on the home's machine, started from the home's commits
/// as they are when the sub-agent starts (the home pushes them first), not
/// only the home's last backup, and without its uncommitted changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_home_agents_isolated_sub_agent_starts_from_the_homes_work() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping home isolated sub-agent e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-isohome-");
    let repo = repo_with_commit(scratch.path());
    let branch = git(&repo, &["rev-parse", "--abbrev-ref", "HEAD"]);
    let head_dir = scratch.path().join("head");
    let (head, _, _, _) = start_backend(&head_dir, &repo).await;
    drop(head);
    super::orchestrator::orchestrator_config(&head_dir);
    let (_head, port, cfg) = serve_backend(&head_dir, &[]).await;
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
        add_params(&machine, "Home machine"),
    )
    .await;

    let deadline = tokio::time::Instant::now() + wait();
    let mut id = 10;
    let created = loop {
        id += 1;
        let response = rpc(
            &mut rpc_ws,
            id,
            "workspace.create",
            json!({ "repositoryPath": repo.to_string_lossy(), "baseRef": branch }),
        )
        .await;
        if response.get("error").is_none() {
            break response["result"]["workspace"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the machine never became a home: {response}"
        );
        // timing-guard: retry while the new machine finishes its first bind
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let ws_id = created["id"].as_str().unwrap().to_owned();
    let home_id = created["home"]["homeId"].as_str().unwrap().to_owned();
    let mirror = PathBuf::from(created["worktreePath"].as_str().unwrap());
    let home_work =
        super::homes::opened_home(&mut rpc_ws, &mut id, &ws_id, &node_dir, &home_id).await;

    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        100,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    // With no placement, the agent works in the home checkout.
    let parent = ok(
        &mut rpc_ws,
        101,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Home parent", "model": "default", "provider": "mock" }),
    )
    .await;
    let parent_id = parent["agent"]["id"].as_str().unwrap().to_owned();

    let child_prompt = r#"wsapi const r = async (f) => { try { return await ws.file.read(f); } catch (e) { return "missing:" + f; } }; const c = await r("committed.txt"); const p = await r("parent.txt"); const i = await ws.workspace.info(); return JSON.stringify({ marker: "home-iso-1", c, p, path: i.path });"#;
    let code = format!(
        r#"wsapi await ws.file.write("committed.txt", "from commit"); await ws.git.commit("parent commit", {{ files: ["committed.txt"], userRequested: true }}); await ws.file.write("parent.txt", "from home parent"); const i = await ws.workspace.info(); const c = await ws.agent.create("Child", {child_prompt:?}, {{ provider: "mock", model: "default", isolated: true }}); return JSON.stringify({{ marker: "home-parent-1", path: i.path, c }});"#
    );
    let reply = wsapi_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &parent_id),
        &code,
        "home-parent-1",
        200,
    )
    .await;
    let made = wsapi_value(&reply);
    assert_eq!(
        intent_core::canonicalize(Path::new(made["path"].as_str().unwrap())).unwrap(),
        intent_core::canonicalize(&home_work).unwrap(),
        "the parent works in the home checkout: {made}"
    );
    let child_id = agent_named(&mut rpc_ws, &ws_id, "Child", 300).await;
    let seen = reply_containing(&mut rpc_ws, (&ws_id, &child_id), "home-iso-1", 400).await;
    let seen: Value = serde_json::from_str(&seen).unwrap();
    let seen = wsapi_value(
        seen["contentBlocks"][0]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("the child's reply has text: {seen}")),
    );
    assert!(
        seen["c"].to_string().contains("from commit")
            && seen["p"].to_string().contains("missing:parent.txt"),
        "the child starts from the home's commit, without its uncommitted edit: {seen}"
    );
    let child_path = intent_core::canonicalize(Path::new(seen["path"].as_str().unwrap())).unwrap();
    assert_ne!(
        child_path,
        intent_core::canonicalize(&home_work).unwrap(),
        "the child works in its own checkout"
    );
    let child = ok(
        &mut rpc_ws,
        500,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": child_id }),
    )
    .await;
    assert_eq!(
        child["agent"]["nodeId"],
        machine.daemon_id.as_str(),
        "the child runs on the home's machine: {child}"
    );
    let child_refs = format!("refs/intent/ws/{ws_id}/agents/{child_id}");
    assert_eq!(
        try_rev(&mirror, &format!("{child_refs}/base")),
        try_rev(&mirror, &format!("refs/intent/ws/{ws_id}/home/head")),
        "the child's base is the home's head"
    );
}

/// A local parent's isolated sub-agents run on this computer's local
/// runner, a second intentd the backend starts and pairs on first use: each
/// in its own checkout there, started from the workspace's commit; its
/// uncommitted changes stay in the workspace, not copied. Both use the same
/// runner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_agents_isolated_sub_agents_run_on_the_local_runner() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping local runner e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-runner-");
    let repo = repo_with_commit(scratch.path());
    let fixture = format!(
        "{}/tests/fixtures/node-test-agent.mjs",
        env!("CARGO_MANIFEST_DIR")
    );
    let head_dir = scratch.path().join("head");
    let (_head, port, cfg, ws_id) = start_backend_with(
        &head_dir,
        &repo,
        // A local mock reaches `ws.*` only through `session/new`'s
        // `mcpServers`, which it gets with this flag.
        &[
            ("MOCK_AGENT_SCRIPT_PATH", fixture.as_str()),
            ("MOCK_AGENT_SESSION_MCP", "1"),
        ],
    )
    .await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        3,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    let parent = ok(
        &mut rpc_ws,
        10,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Local parent", "model": "default", "provider": "mock" }),
    )
    .await;
    let parent_id = parent["agent"]["id"].as_str().unwrap().to_owned();
    assert!(parent["agent"]["nodeId"].is_null(), "{parent}");

    let child_prompt = |marker: &str| {
        format!(
            r#"wsapi const r = async (f) => {{ try {{ return await ws.file.read(f); }} catch (e) {{ return "missing:" + f; }} }}; const c = await r("committed.txt"); const p = await r("parent.txt"); const i = await ws.workspace.info(); return JSON.stringify({{ marker: "{marker}", c, p, path: i.path }});"#
        )
    };
    let code = format!(
        r#"wsapi await ws.file.write("committed.txt", "from commit"); await ws.git.commit("parent commit", {{ files: ["committed.txt"], userRequested: true }}); await ws.file.write("parent.txt", "from parent"); const i = await ws.workspace.info(); const a = await ws.agent.create("First", {first:?}, {{ provider: "mock", model: "default", isolated: true }}); const b = await ws.agent.create("Second", {second:?}, {{ provider: "mock", model: "default", isolated: true }}); return JSON.stringify({{ marker: "parent-1", path: i.path, a, b }});"#,
        first = child_prompt("first-1"),
        second = child_prompt("second-1"),
    );
    let reply = wsapi_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &parent_id),
        &code,
        "parent-1",
        40,
    )
    .await;
    let made = wsapi_value(&reply);
    let parent_path = made["path"].as_str().unwrap().to_owned();
    assert!(
        made["a"].to_string().contains("in its own checkout"),
        "the notice says the child has its own checkout: {made}"
    );

    let mut children = Vec::new();
    let mut nodes = Vec::new();
    for (name, marker, id) in [("First", "first-1", 100), ("Second", "second-1", 300)] {
        let child_id = agent_named(&mut rpc_ws, &ws_id, name, id).await;
        let seen = reply_containing(&mut rpc_ws, (&ws_id, &child_id), marker, id + 50).await;
        let seen: Value = serde_json::from_str(&seen).unwrap();
        let text = seen.to_string();
        assert!(
            text.contains("from commit") && text.contains("missing:parent.txt"),
            "{name} starts from the workspace's commit, without its uncommitted edit: {text}"
        );
        let child = ok(
            &mut rpc_ws,
            id + 150,
            "agent.get",
            json!({ "workspaceId": ws_id, "agentId": child_id }),
        )
        .await;
        assert_eq!(
            child["agent"]["nodeName"], "This computer (isolated)",
            "{name} runs on the local runner: {child}"
        );
        nodes.push(child["agent"]["nodeId"].as_str().unwrap().to_owned());
        assert!(
            !text.contains(&parent_path),
            "{name} has its own checkout: {text}"
        );
        children.push((child_id, text));
    }
    assert_eq!(nodes[0], nodes[1], "both children use the same runner");
    let runner_dir = head_dir.join("local-runner");
    assert!(
        runner_dir.join("runner.json").exists(),
        "the runner lives under the backend's data dir"
    );
    // One folder per credential (beside it, on macOS, its short socket).
    let credentials: Vec<_> = std::fs::read_dir(runner_dir.join("executor"))
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .filter_map(|entry| entry.file_name().into_string().ok())
        .collect();
    assert_eq!(credentials.len(), 1, "one credential: {credentials:?}");
    let homes: Vec<_> = children
        .iter()
        .map(|(child_id, text)| {
            // The runner inherits the backend's work base
            // (`INTENTD_EXECUTOR_WORK_DIR`, `<home>/.intentd/w` outside
            // tests), under its own credential's folder.
            let record = agent_record(&runner_dir, &credentials[0], child_id);
            let home =
                std::path::PathBuf::from(std::fs::read_to_string(record.join("home")).unwrap());
            assert!(home.starts_with(head_dir.join("w")), "{}", home.display());
            assert!(
                text.contains(&*home.to_string_lossy()),
                "{child_id} works in {}: {text}",
                home.display()
            );
            home
        })
        .collect();
    assert_ne!(
        homes[0], homes[1],
        "each child has its own checkout on the runner"
    );

    let machines = ok(&mut rpc_ws, 600, "remoteMachines.list", json!({})).await;
    let runners: Vec<&Value> = machines["machines"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["name"] == "This computer (isolated)")
        .collect();
    assert_eq!(runners.len(), 1, "the runner is paired once: {machines}");
    assert_eq!(runners[0]["id"], nodes[0].as_str(), "{machines}");
    assert_eq!(runners[0]["localRunner"], true, "{machines}");
    let listed = ok(&mut rpc_ws, 601, "remoteMachines.order", json!({})).await;
    let rows = listed["order"].as_array().unwrap();
    assert!(
        rows.iter().all(|row| row["nodeId"] != nodes[0].as_str())
            && rows.iter().any(|row| row["kind"] == "local"),
        "the runner is part of \"This computer\", not a row of its own: {listed}"
    );

    // The copy is a snapshot on the children's own refs: the workspace keeps
    // the edit, nothing is staged or changed in tracked files, and the
    // branch never carries the snapshot (the parent's turn-end auto-commit
    // may have committed `parent.txt`).
    let workspace = Path::new(&parent_path);
    assert_eq!(
        std::fs::read_to_string(workspace.join("parent.txt")).unwrap(),
        "from parent"
    );
    let status = git(workspace, &["status", "--porcelain"]);
    assert!(
        status.lines().all(|line| line.starts_with("?? ")),
        "the copy leaves the workspace checkout and its index as they were: {status}"
    );
    let branch = git(workspace, &["log", "--format=%s", "HEAD"]);
    assert!(
        !branch.lines().any(|subject| subject.starts_with("WIP")),
        "the snapshot stays off the branch: {branch}"
    );

    // A backend that shuts down asks its runner to shut down too.
    let shutdown = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_intentd"))
            .args(["call", "system.shutdown"])
            .env("INTENTD_DATA_DIR", &head_dir)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("the backend's shutdown call timed out")
    .unwrap();
    assert!(shutdown.status.success(), "{shutdown:?}");
    let runner_socket = runner_dir.join("intentd.sock");
    let deadline = tokio::time::Instant::now()
        + intentd_test_support::test_timeout(std::time::Duration::from_secs(30));
    while std::os::unix::net::UnixStream::connect(&runner_socket).is_ok() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the runner still answers after its backend shut down"
        );
        // timing-guard: the runner reports its exit only by closing its socket.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// A runner that just started reports its providers without models until
/// its first full report, which can outlast a capabilities request (a real
/// provider's sign-in probe and model listing). An isolated create waits
/// for it instead of passing the runner over (intent1: two creates went to
/// a cloud entry while the runner was starting).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_create_waits_for_a_starting_runners_report() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping local runner report e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-runwarm-");
    let repo = repo_with_commit(scratch.path());
    let head_dir = scratch.path().join("head");
    let fixture = format!(
        "{}/tests/fixtures/node-test-agent.mjs",
        env!("CARGO_MANIFEST_DIR")
    );
    // Keep only `mock` enabled on the runner so its full report waits for the
    // configured delay rather than also spawning npx probes for unrelated
    // providers on PATH under load.
    let runner_dir = head_dir.join("local-runner");
    std::fs::create_dir_all(&runner_dir).unwrap();
    std::fs::write(
        runner_dir.join("config.toml"),
        "[server]\nbindAddress = \"127.0.0.1\"\n\n[server.wsApi]\nenabled = true\n\n[providers.enabled]\nmock = true\n",
    )
    .unwrap();
    // The delay is longer than the backend's 10 s capabilities request and
    // well inside a create's 20 s budget; the runner inherits it.
    let (_head, port, cfg, ws_id) = start_backend_with(
        &head_dir,
        &repo,
        &[
            ("MOCK_AGENT_SCRIPT_PATH", fixture.as_str()),
            ("INTENTD_TEST_REPORT_DELAY_SECS", "11"),
            ("INTENTD_TEST_REPORT_MODELS", "mock=long-cache"),
        ],
    )
    .await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    // No model asked, so no full report is needed: this only starts and
    // pairs the runner, which a slow CI runner may spend most of a budget on.
    let warm = ok(
        &mut rpc_ws,
        2,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Warm", "model": "default", "provider": "mock", "isolated": true }),
    )
    .await;
    assert_eq!(
        warm["agent"]["nodeName"], "This computer (isolated)",
        "{warm}"
    );
    // A model only the full report lists: this create's own wait covers
    // the report's delay (about 11 s after pairing), not the start.
    let made = ok(
        &mut rpc_ws,
        3,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Iso", "model": "long-cache", "provider": "mock", "isolated": true }),
    )
    .await;
    assert_eq!(
        made["agent"]["nodeName"], "This computer (isolated)",
        "the create waited for the runner's first full report: {made}"
    );
}

/// Start a backend whose local runner's full report is held back
/// `delay_secs`, and a local parent agent there that runs `ws.*` scripts.
async fn backend_with_slow_runner(
    scratch: &Path,
    delay_secs: &str,
) -> (
    common::DaemonGuard,
    common::TlsWs,
    common::TlsWs,
    String,
    String,
) {
    let repo = repo_with_commit(scratch);
    let head_dir = scratch.join("head");
    let fixture = format!(
        "{}/tests/fixtures/node-test-agent.mjs",
        env!("CARGO_MANIFEST_DIR")
    );
    let (head, port, cfg, ws_id) = start_backend_with(
        &head_dir,
        &repo,
        &[
            ("MOCK_AGENT_SCRIPT_PATH", fixture.as_str()),
            ("MOCK_AGENT_SESSION_MCP", "1"),
            ("INTENTD_TEST_REPORT_DELAY_SECS", delay_secs),
        ],
    )
    .await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        3,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    let parent = ok(
        &mut rpc_ws,
        10,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Local parent", "model": "default", "provider": "mock" }),
    )
    .await;
    let parent_id = parent["agent"]["id"].as_str().unwrap().to_owned();
    (head, rpc_ws, events, ws_id, parent_id)
}

/// An isolated create on a runner whose report is slower than its budget
/// is refused as still starting. The parent's script call has a hard 30 s
/// limit: a create past it ends the script with a timeout instead of the
/// script's own result.
const STILL_STARTING_SCRIPT: &str = r#"wsapi const make = (name) => ws.agent.create(name, "hello", { provider: "mock", model: "long-cache", isolated: true }).then((r) => JSON.stringify(r), (e) => String(e)); const out = await Promise.all(MAKES); return JSON.stringify({ marker: "budget-1", out });"#;

#[track_caller]
fn assert_still_starting(reply: &str, creates: usize) {
    let made = wsapi_value(reply);
    let out = made["out"].as_array().cloned().unwrap_or_default();
    assert_eq!(
        out.len(),
        creates,
        "every create returned in the script's call: {made}"
    );
    for one in out {
        assert!(
            one.as_str().unwrap_or_default().contains("still starting"),
            "the runner is refused as still starting: {made}"
        );
    }
}

/// Parallel isolated creates by a local parent, on a runner whose report
/// is slower than one create's budget: each is refused within that budget
/// (its time queued behind the other's start included), so both return
/// inside the parent's single script call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parallel_isolated_creates_stay_inside_their_budget() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping local runner budget e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-runbudget-");
    let (_head, mut rpc_ws, mut events, ws_id, parent_id) =
        backend_with_slow_runner(scratch.path(), "60").await;
    let code = STILL_STARTING_SCRIPT.replace("MAKES", r#"[make("First"), make("Second")]"#);
    let reply = wsapi_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &parent_id),
        &code,
        "budget-1",
        40,
    )
    .await;
    assert_still_starting(&reply, 2);
}

/// A local parent's isolated child tries the runner once: as the parent's
/// place, not again as the walk's "This computer" row.
/// Two tries would outlast the parent's 30 s script call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_parents_isolated_create_tries_the_runner_once() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping local runner parent budget e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-runonce-");
    let (_head, mut rpc_ws, mut events, ws_id, parent_id) =
        backend_with_slow_runner(scratch.path(), "60").await;
    let code = STILL_STARTING_SCRIPT.replace("MAKES", r#"[make("Iso")]"#);
    let reply = wsapi_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &parent_id),
        &code,
        "budget-1",
        40,
    )
    .await;
    assert_still_starting(&reply, 1);
}

/// A local runner that cannot start refuses an isolated create, naming the
/// runner, and later creates get that refusal without another start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_runner_that_cannot_start_is_not_retried_at_once() {
    if intent_providers::resolve_on_path("git").is_none() {
        eprintln!("skipping local runner failure e2e: git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-runfail-");
    let repo = repo_with_commit(scratch.path());
    let head_dir = scratch.path().join("head");
    let (_head, port, cfg, ws_id) = start_backend(&head_dir, &repo).await;
    // A file where the runner's folder goes: the runner cannot start.
    let runner_dir = head_dir.join("local-runner");
    std::fs::write(&runner_dir, "not a folder").unwrap();
    let mut rpc_ws = connect(port, cfg.clone()).await;
    let create = json!({ "workspaceId": ws_id, "name": "Iso", "model": "default", "provider": "mock", "isolated": true });

    let refused = rpc(&mut rpc_ws, 2, "agent.create", create.clone()).await;
    assert_eq!(
        refused["error"]["data"]["code"], "placement-unavailable",
        "{refused}"
    );
    assert_eq!(
        refused["error"]["data"]["reason"], "machine-unreachable",
        "{refused}"
    );
    assert!(
        refused.to_string().contains("This computer (isolated)"),
        "the refusal names the runner: {refused}"
    );

    // The cause is gone, but the next create is refused without a start.
    std::fs::remove_file(&runner_dir).unwrap();
    let again = rpc(&mut rpc_ws, 3, "agent.create", create).await;
    assert_eq!(
        again["error"]["data"]["reason"], "machine-unreachable",
        "{again}"
    );
    assert!(
        !runner_dir.exists(),
        "no runner start while its failure is recent"
    );
}

/// With nowhere to give an agent its own checkout (a platform neither this
/// computer nor any machine has), `isolated: true` is refused before any
/// write, never placed in the shared checkout; and it is refused with
/// options that ask for sharing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_create_never_falls_back_to_a_shared_checkout() {
    if intent_providers::resolve_on_path("git").is_none() {
        eprintln!("skipping isolated create e2e: git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-isonone-");
    let repo = repo_with_commit(scratch.path());
    let head_dir = scratch.path().join("head");
    let (_head, port, cfg, ws_id) = start_backend(&head_dir, &repo).await;
    let mut rpc_ws = connect(port, cfg.clone()).await;

    let hello = ok(
        &mut rpc_ws,
        1,
        "client.hello",
        json!({ "clientId": "isolated-e2e", "name": "Isolated E2E" }),
    )
    .await;
    let capabilities = &hello["server"]["capabilities"];
    assert_eq!(capabilities["isolatedPlacement"], 1, "{hello}");
    assert_eq!(capabilities["localRunners"], 1, "{hello}");
    let count = |listed: &Value| listed["agents"].as_array().map_or(0, Vec::len);
    let before = count(
        &ok(
            &mut rpc_ws,
            90,
            "agent.list",
            json!({ "workspaceId": ws_id }),
        )
        .await,
    );

    let elsewhere = if cfg!(target_os = "linux") {
        "macos"
    } else {
        "linux"
    };
    let refused = rpc(
        &mut rpc_ws,
        2,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Iso", "model": "default", "provider": "mock", "isolated": true, "placement": { "os": elsewhere } }),
    )
    .await;
    assert_eq!(refused["error"]["code"], -32602, "{refused}");
    assert_eq!(
        refused["error"]["data"]["code"], "placement-unavailable",
        "{refused}"
    );
    assert_eq!(
        refused["error"]["data"]["reason"], "no-isolated-place",
        "{refused}"
    );

    for (id, method, params, what) in [
        (
            3,
            "agent.create",
            json!({ "workspaceId": ws_id, "name": "Iso", "model": "default", "provider": "mock", "isolated": true, "placement": { "target": "local" } }),
            "a local placement",
        ),
        (
            4,
            "agent.create",
            json!({ "workspaceId": ws_id, "name": "Iso", "model": "default", "provider": "mock", "isolated": true, "placement": { "checkout": "shared" } }),
            "a shared checkout",
        ),
        (
            5,
            "agent.delegate",
            json!({ "workspaceId": ws_id, "taskText": "Iso", "provider": "mock", "model": "default", "isolated": true, "isolation": "direct" }),
            "the retired isolation option",
        ),
    ] {
        let refused = rpc(&mut rpc_ws, id, method, params).await;
        assert_eq!(refused["error"]["code"], -32602, "{what}: {refused}");
        assert_eq!(
            refused["error"]["data"]["code"], "isolated-conflict",
            "{what}: {refused}"
        );
    }

    let listed = ok(
        &mut rpc_ws,
        6,
        "agent.list",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    assert_eq!(
        count(&listed),
        before,
        "no refused create wrote an agent: {listed}"
    );
    assert!(
        !head_dir.join("local-runner").exists(),
        "a refused create starts no local runner"
    );
}

/// Regression WSS e2e for intent-hq/intent#11505: when a provider (`mock`) is
/// available on the remote execution node but NOT on the head/orchestrator
/// daemon, placed remote `agent.delegate` (explicit remote or inherited from a
/// remote parent, via specialist `codingAgent` or `model.defaultProvider`) and
/// remote `agent.create` omitting `provider` must succeed over WSS and run on
/// the remote node, while local (`target: "local"`) calls still reject `-32602`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_delegate_and_create_omitting_provider_succeed_when_only_on_remote_node() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping remote provider resolution e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-rem-prov-");
    let repo = repo_with_commit(scratch.path());
    let specialists = scratch.path().join("specialists");
    std::fs::create_dir_all(&specialists).unwrap();
    std::fs::write(
        specialists.join("remote-mock-dev.md"),
        "---\nname: \"Remote Mock Dev\"\ndescription: \"Test specialist\"\ncodingAgent: \"mock\"\n---\n\nTest prompt\n",
    )
    .unwrap();

    // Head deliberately has NO `MOCK_AGENT_SCRIPT_PATH` (provider unavailable
    // locally), while `start_machine` gives the remote execution node `mock`.
    let head_dir = scratch.path().join("head");
    let (_head, port, cfg, ws_id) = start_backend_with(
        &head_dir,
        &repo,
        &[(
            "INTENTD_USER_SPECIALISTS_DIR",
            specialists.to_str().unwrap(),
        )],
    )
    .await;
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
        add_params(&machine, "Remote Node"),
    )
    .await;
    ok(
        &mut rpc_ws,
        3,
        "settings.update",
        json!({ "changes": [{ "path": "model.defaultProvider", "value": "mock" }] }),
    )
    .await;
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        4,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;

    // 1. Explicit remote `agent.delegate` omitting `provider` with a specialist
    //    pinning `mock` succeeds and actually runs on the remote node.
    let explicit_spec = ok(
        &mut rpc_ws,
        10,
        "agent.delegate",
        json!({
            "workspaceId": ws_id,
            "taskText": "Explicit Spec",
            "agentInstructions": "echo-raw",
            "specialist": "remote-mock-dev",
            "placement": { "target": "remote" },
        }),
    )
    .await;
    assert_eq!(explicit_spec["provider"], "mock", "{explicit_spec}");
    let explicit_spec_id = explicit_spec["agentId"].as_str().unwrap().to_owned();
    let got = ok(
        &mut rpc_ws,
        11,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": explicit_spec_id }),
    )
    .await;
    assert_eq!(got["agent"]["provider"], "mock", "{got}");
    assert_eq!(got["agent"]["nodeId"], machine.daemon_id, "{got}");
    let seen = reply_containing(&mut rpc_ws, (&ws_id, &explicit_spec_id), "raw: ", 20).await;
    assert!(seen.contains("raw: "), "{seen}");

    // 2. Explicit remote `agent.delegate` omitting `provider` and `specialist`
    //    (falls back to `model.defaultProvider = "mock"`).
    let explicit_default = ok(
        &mut rpc_ws,
        100,
        "agent.delegate",
        json!({
            "workspaceId": ws_id,
            "taskText": "Explicit Default",
            "agentInstructions": "echo-raw",
            "placement": { "target": "remote" },
        }),
    )
    .await;
    assert_eq!(explicit_default["provider"], "mock", "{explicit_default}");
    let explicit_default_id = explicit_default["agentId"].as_str().unwrap().to_owned();
    let got = ok(
        &mut rpc_ws,
        101,
        "agent.get",
        json!({ "workspaceId": ws_id, "agentId": explicit_default_id }),
    )
    .await;
    assert_eq!(got["agent"]["provider"], "mock", "{got}");
    assert_eq!(got["agent"]["nodeId"], machine.daemon_id, "{got}");

    // 3. Inherited remote `agent.delegate` from a remote parent via `ws.agent.delegate`
    //    omitting both `provider` and `placement` (specialist pin + default fallback).
    let parent = create_remote(&mut rpc_ws, &ws_id, "Remote Parent", 110).await;
    let parent_id = parent["agent"]["id"].as_str().unwrap().to_owned();
    let code = r#"wsapi const s = await ws.agent.delegate({ taskText: "Inherited Spec", agentInstructions: "echo-raw", specialist: "remote-mock-dev" }); const d = await ws.agent.delegate({ taskText: "Inherited Default", agentInstructions: "echo-raw" }); return JSON.stringify({ marker: "inherited-ok", s, d });"#;
    let reply = wsapi_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &parent_id),
        code,
        "inherited-ok",
        120,
    )
    .await;
    let delegated = wsapi_value(&reply);
    assert_eq!(delegated["s"]["provider"], "mock", "{delegated}");
    assert_eq!(delegated["d"]["provider"], "mock", "{delegated}");
    for (rpc_id, key) in [(200, "s"), (201, "d")] {
        let child_id = delegated[key]["agentId"].as_str().unwrap();
        let child = ok(
            &mut rpc_ws,
            rpc_id,
            "agent.get",
            json!({ "workspaceId": ws_id, "agentId": child_id }),
        )
        .await;
        assert_eq!(child["agent"]["provider"], "mock", "{child}");
        assert_eq!(child["agent"]["nodeId"], machine.daemon_id, "{child}");
    }

    // 4. Remote `agent.create` omitting `provider` and `model` with a specialist
    //    pinning `mock`.
    let remote_create = ok(
        &mut rpc_ws,
        210,
        "agent.create",
        json!({
            "workspaceId": ws_id,
            "name": "Remote Spec Create",
            "specialistId": "remote-mock-dev",
            "placement": { "target": "remote" },
        }),
    )
    .await;
    assert_eq!(
        remote_create["agent"]["provider"], "mock",
        "{remote_create}"
    );
    assert_eq!(
        remote_create["agent"]["metadata"]["specialist"], "remote-mock-dev",
        "{remote_create}"
    );
    assert_eq!(
        remote_create["agent"]["nodeId"], machine.daemon_id,
        "{remote_create}"
    );

    // 5. Local (`target: "local"`) `agent.delegate` and `agent.create` omitting
    //    `provider` still reject over WSS with `-32602` on head.
    for (rpc_id, method, params, label) in [
        (
            220,
            "agent.delegate",
            json!({
                "workspaceId": ws_id,
                "taskText": "Local Default",
                "placement": { "target": "local" },
            }),
            "local delegate default provider",
        ),
        (
            221,
            "agent.delegate",
            json!({
                "workspaceId": ws_id,
                "taskText": "Local Spec",
                "specialist": "remote-mock-dev",
                "placement": { "target": "local" },
            }),
            "local delegate specialist provider",
        ),
        (
            222,
            "agent.create",
            json!({
                "workspaceId": ws_id,
                "name": "Local Spec Create",
                "specialistId": "remote-mock-dev",
                "placement": { "target": "local" },
            }),
            "local create specialist provider",
        ),
    ] {
        let refused = rpc(&mut rpc_ws, rpc_id, method, params).await;
        assert_eq!(refused["error"]["code"], -32602, "{label}: {refused}");
        let msg = refused["error"]["message"].as_str().unwrap_or_default();
        assert!(
            msg.contains("mock") && msg.contains("is not available"),
            "{label}: expected unavailable mock error, got {refused}"
        );
    }
}
