//! Terminal targets on an orchestrator (monorepo
//! `docs/protocol/methods/nodes.md`, "Terminal targets"; `node-link.md`,
//! "Terminals on other targets (nodeProtocol 29)") against a real
//! orchestrator and two real machines: `terminal.targets` lists the home,
//! a remote agent on the other machine and that machine; `terminal.create`
//! with a machine target opens a shell in that machine user's home
//! directory, with an agent target in the agent's checkout there, and with
//! the home's machine in the home checkout; list rows off the home carry
//! `target`; an unknown target is refused.

use super::*;
use base64::Engine as _;

/// Type `line` in `terminal_id` and wait until its buffer holds `expected`.
async fn typed_until(
    rpc_ws: &mut common::TlsWs,
    id: &mut i64,
    terminal_id: &str,
    line: &str,
    expected: impl Fn(&str) -> Option<String>,
) -> String {
    let b64 = base64::engine::general_purpose::STANDARD;
    *id += 1;
    ok(
        rpc_ws,
        *id,
        "terminal.write",
        json!({ "terminalId": terminal_id, "data": b64.encode(line) }),
    )
    .await;
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        *id += 1;
        let buffer = ok(
            rpc_ws,
            *id,
            "terminal.getBuffer",
            json!({ "terminalId": terminal_id }),
        )
        .await;
        let text = String::from_utf8_lossy(&b64.decode(buffer["data"].as_str().unwrap()).unwrap())
            .into_owned();
        if let Some(found) = expected(&text) {
            return found;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{terminal_id} never printed what was expected: {text}"
        );
        // timing-guard: poll while the machine's shell runs the line
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The path after the last `at:` marker, up to the line end.
fn marked_path(text: &str) -> Option<String> {
    let rest = &text[text.rfind("at:/")? + 3..];
    let path = rest.lines().next()?.trim();
    path.ends_with(':')
        .then(|| path.trim_end_matches(':').to_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminals_open_on_the_home_another_machine_and_a_remote_agent() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping terminal targets e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-tt-");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "--quiet", "-m", "base"]);
    let branch = git(&repo, &["rev-parse", "--abbrev-ref", "HEAD"]);
    let head_dir = scratch.path().join("head");
    let (head, _, _, _) = start_backend(&head_dir, &repo).await;
    drop(head);
    super::orchestrator::orchestrator_config(&head_dir);
    let (_head, port, cfg) = serve_backend(&head_dir, &[]).await;
    let mut rpc_ws = connect(port, cfg).await;

    let backend = ok(&mut rpc_ws, 1, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let home_dir = scratch.path().join("node-a");
    std::fs::create_dir_all(&home_dir).unwrap();
    let home_machine = start_machine_with(&home_dir, &backend_id, &[]).await;
    ok(
        &mut rpc_ws,
        2,
        "remoteMachines.add",
        add_params(&home_machine, "Machine A"),
    )
    .await;

    // The workspace's home is Machine A, the only machine yet.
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
    let home_work =
        super::homes::opened_home(&mut rpc_ws, &mut id, &ws_id, &home_dir, &home_id).await;

    // Machine B, with its own user home directory.
    let other_dir = scratch.path().join("node-b");
    let other_home = scratch.path().join("user-b");
    std::fs::create_dir_all(&other_dir).unwrap();
    std::fs::create_dir_all(&other_home).unwrap();
    let other = start_machine_with(
        &other_dir,
        &backend_id,
        &[("HOME", other_home.to_str().unwrap())],
    )
    .await;
    id += 1;
    ok(
        &mut rpc_ws,
        id,
        "remoteMachines.add",
        add_params(&other, "Machine B"),
    )
    .await;

    // A remote agent on Machine B has its own checkout there.
    let create = json!({
        "workspaceId": ws_id,
        "name": "Sandbox agent",
        "model": "default",
        "provider": "mock",
        "placement": { "target": "remote", "nodeId": other.daemon_id },
    });
    let deadline = tokio::time::Instant::now() + wait();
    let agent_id = loop {
        id += 1;
        let response = rpc(&mut rpc_ws, id, "agent.create", create.clone()).await;
        if response.get("error").is_none() {
            break response["result"]["agent"]["id"]
                .as_str()
                .unwrap()
                .to_owned();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Machine B never took the agent: {response}"
        );
        // timing-guard: retry while Machine B finishes its first bind
        tokio::time::sleep(Duration::from_millis(200)).await;
    };

    // Its first turn makes its checkout on Machine B.
    id += 1;
    ok(
        &mut rpc_ws,
        id,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "echo-raw" }),
    )
    .await;
    id += 1;
    reply_containing(&mut rpc_ws, (&ws_id, &agent_id), "raw: ", id).await;
    id += 100;

    // The picker rows: the home, the agent, then Machine B.
    id += 1;
    let targets = ok(
        &mut rpc_ws,
        id,
        "terminal.targets",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    let rows = targets["targets"].as_array().unwrap();
    assert_eq!(rows.len(), 3, "{targets}");
    assert_eq!(rows[0]["kind"], "home", "{targets}");
    assert_eq!(rows[0]["label"], "Machine A", "{targets}");
    assert_eq!(rows[1]["kind"], "agent", "{targets}");
    assert_eq!(rows[1]["remoteAgentId"], agent_id.as_str(), "{targets}");
    assert_eq!(rows[1]["label"], "Sandbox agent", "{targets}");
    assert_eq!(rows[1]["machineName"], "Machine B", "{targets}");
    assert_eq!(rows[2]["kind"], "machine", "{targets}");
    assert_eq!(rows[2]["nodeId"], other.daemon_id.as_str(), "{targets}");
    assert_eq!(rows[2]["label"], "Machine B", "{targets}");
    for row in rows {
        assert_eq!(row["available"], true, "{targets}");
    }

    let open = |target: Value| json!({ "workspaceId": ws_id, "cols": 80, "rows": 24, "command": "/bin/sh", "target": target });
    let pwd = "echo at:$(pwd -P):\n";

    // A machine that is not the home: the machine user's home directory.
    id += 1;
    let on_machine = ok(
        &mut rpc_ws,
        id,
        "terminal.create",
        open(json!({ "kind": "machine", "nodeId": other.daemon_id })),
    )
    .await;
    let machine_term = on_machine["terminalId"].as_str().unwrap().to_owned();
    let at = typed_until(&mut rpc_ws, &mut id, &machine_term, pwd, marked_path).await;
    assert_eq!(
        PathBuf::from(&at),
        intent_core::canonicalize(&other_home).unwrap()
    );

    // An existing sandbox: the agent's checkout on Machine B.
    id += 1;
    let on_agent = ok(
        &mut rpc_ws,
        id,
        "terminal.create",
        open(json!({ "kind": "agent", "remoteAgentId": agent_id })),
    )
    .await;
    let agent_term = on_agent["terminalId"].as_str().unwrap().to_owned();
    let at = typed_until(&mut rpc_ws, &mut id, &agent_term, pwd, marked_path).await;
    let agent_work = PathBuf::from(&at);
    assert!(
        agent_work.starts_with(intent_core::canonicalize(&other_dir).unwrap()),
        "{at}"
    );
    assert!(agent_work.join("README.md").is_file(), "{at}");

    // The home's machine as a target is the home checkout.
    id += 1;
    let on_home = ok(
        &mut rpc_ws,
        id,
        "terminal.create",
        open(json!({ "kind": "machine", "nodeId": home_machine.daemon_id })),
    )
    .await;
    let home_term = on_home["terminalId"].as_str().unwrap().to_owned();
    let at = typed_until(&mut rpc_ws, &mut id, &home_term, pwd, marked_path).await;
    assert_eq!(
        PathBuf::from(&at),
        intent_core::canonicalize(&home_work).unwrap()
    );

    // Rows off the home carry their target; the home's does not.
    id += 1;
    let listed = ok(
        &mut rpc_ws,
        id,
        "terminal.list",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    let row = |terminal_id: &str| {
        listed["terminals"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == terminal_id)
            .cloned()
            .unwrap_or_else(|| panic!("{terminal_id} not listed: {listed}"))
    };
    assert_eq!(row(&machine_term)["target"]["kind"], "machine", "{listed}");
    assert_eq!(
        row(&machine_term)["target"]["label"],
        "Machine B",
        "{listed}"
    );
    assert_eq!(row(&agent_term)["target"]["kind"], "agent", "{listed}");
    assert_eq!(
        row(&agent_term)["target"]["remoteAgentId"],
        agent_id.as_str(),
        "{listed}"
    );
    assert!(row(&home_term).get("target").is_none(), "{listed}");

    // An unknown machine or agent is refused before anything opens.
    for target in [
        json!({ "kind": "machine", "nodeId": "no-such-machine" }),
        json!({ "kind": "agent", "remoteAgentId": "no-such-agent" }),
    ] {
        id += 1;
        let refused = rpc(&mut rpc_ws, id, "terminal.create", open(target)).await;
        assert_eq!(refused["error"]["code"], -32602, "{refused}");
        assert_eq!(
            refused["error"]["data"]["code"], "terminal-target-unknown",
            "{refused}"
        );
    }
    let malformed = rpc(
        &mut rpc_ws,
        id + 1,
        "terminal.create",
        open(json!({ "kind": "cloud" })),
    )
    .await;
    assert_eq!(malformed["error"]["code"], -32602, "{malformed}");

    // Off the home, cwd is relative to the target's directory.
    id += 2;
    let mut absolute = open(json!({ "kind": "agent", "remoteAgentId": agent_id }));
    absolute["cwd"] = json!(home_work.to_string_lossy());
    let refused = rpc(&mut rpc_ws, id, "terminal.create", absolute).await;
    assert_eq!(refused["error"]["code"], -32602, "{refused}");

    for terminal_id in [machine_term, agent_term, home_term] {
        id += 1;
        ok(
            &mut rpc_ws,
            id,
            "terminal.kill",
            json!({ "terminalId": terminal_id }),
        )
        .await;
    }
    drop(home_machine);
    drop(other);
}
