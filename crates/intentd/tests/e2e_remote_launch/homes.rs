//! Workspace homes on an orchestrator (monorepo
//! `docs/protocol/methods/nodes.md`, "Workspace homes"; `node-link.md`,
//! "Workspace homes (nodeProtocol 19)") against a real orchestrator and a
//! real machine: `workspace.create` chooses the
//! machine as the workspace's home and the row carries `home`; the machine
//! makes the home checkout from `home/head`; a commit there reaches the
//! hub's `home/head`, moves `lastBackupAt` and the orchestrator's mirror
//! worktree; a rewrite keeps the old tip pinned at `home/rewritten/<sha>`,
//! and a fast-forward pins nothing; an agent placed on the home's machine
//! works in the home checkout; a terminal opened from the app runs in the
//! home checkout; after an orchestrator restart the
//! home's machine is dialed again and backups keep arriving.

use super::*;
use base64::Engine as _;

/// The home checkout `home_id` on the machine whose data dir is `node_dir`.
pub(super) fn home_checkout(node_dir: &Path, home_id: &str) -> Option<PathBuf> {
    std::fs::read_dir(node_dir.join("w"))
        .ok()?
        .filter_map(Result::ok)
        .map(|entry| entry.path().join("homes").join(home_id).join("work"))
        .find(|work| work.join(".git").exists())
}

/// Poll `check` until it gives a value; `what` names the wait.
pub(super) async fn until<T>(what: &str, mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        if let Some(found) = check() {
            return found;
        }
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        // timing-guard: poll interval while the machine's watcher pushes (no event exposes the ref)
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// `home_id`'s checkout on the machine in `node_dir`, once the machine has
/// opened the home of `ws_id`: its setup finished (`skipped` without a
/// setup script). The checkout's `HEAD` is no signal: `git worktree add`
/// sets it before its own `reset --hard` writes the files and the index,
/// so a test's git command there races the machine's. Only for a new
/// workspace's first open in this backend run: the setup state is kept in
/// the backend's memory and is not set for a moved home.
pub(super) async fn opened_home(
    rpc_ws: &mut common::TlsWs,
    id: &mut i64,
    ws_id: &str,
    node_dir: &Path,
    home_id: &str,
) -> PathBuf {
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        *id += 1;
        let got = ok(
            rpc_ws,
            *id,
            "workspace.get",
            json!({ "workspaceId": ws_id }),
        )
        .await;
        let setup = got["workspace"]["home"]["setup"]["state"].as_str();
        if matches!(setup, Some("skipped" | "completed")) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the home never opened: {got}"
        );
        // timing-guard: poll while the machine opens the home
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    home_checkout(node_dir, home_id).expect("an opened home has its checkout")
}

pub(super) fn commit_on(work: &Path, file: &str, text: &str, message: &str) -> String {
    std::fs::write(work.join(file), text).unwrap();
    git(work, &["add", file]);
    git(
        work,
        &[
            "-c",
            "user.name=Home",
            "-c",
            "user.email=home@example.invalid",
            "commit",
            "--quiet",
            "-m",
            message,
        ],
    );
    git(work, &["rev-parse", "HEAD"])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_workspace_gets_a_home_that_is_backed_up_and_mirrored() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping homes e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-homes-");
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
    let (head, port, cfg) = serve_backend(&head_dir, &[]).await;
    let mut rpc_ws = connect(port, cfg).await;

    let backend = ok(&mut rpc_ws, 1, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let node_dir = scratch.path().join("node-0");
    std::fs::create_dir_all(&node_dir).unwrap();
    let machine = start_machine_with(&node_dir, &backend_id, &[]).await;
    ok(
        &mut rpc_ws,
        2,
        "remoteMachines.add",
        add_params(&machine, "Machine A"),
    )
    .await;

    // The new workspace's home is the machine.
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
    let home = &created["home"];
    assert_eq!(home["name"], "Machine A", "{created}");
    assert_eq!(home["nodeId"], machine.daemon_id.as_str(), "{created}");
    assert_eq!(home["state"], "attached", "{created}");
    let home_id = home["homeId"].as_str().unwrap().to_owned();
    let mirror = PathBuf::from(created["worktreePath"].as_str().unwrap());
    let base = git(&mirror, &["rev-parse", "HEAD"]);
    let home_ref = |name: &str| format!("refs/intent/ws/{ws_id}/home/{name}");
    // The home opens in the background: home/head is seeded first.
    until("home/head at the base", || {
        (try_rev(&mirror, &home_ref("head")).as_deref() == Some(base.as_str())).then_some(())
    })
    .await;

    // The machine made the home checkout at the workspace's base.
    let work = opened_home(&mut rpc_ws, &mut id, &ws_id, &node_dir, &home_id).await;
    assert_eq!(try_rev(&work, "HEAD").as_deref(), Some(base.as_str()));
    assert!(work.join("README.md").is_file());

    // A terminal opened from the app runs in the home checkout on the
    // machine: typing reaches it, its output is served by the orchestrator,
    // it is listed, and a kill ends it there.
    let b64 = base64::engine::general_purpose::STANDARD;
    id += 1;
    let terminal = ok(
        &mut rpc_ws,
        id,
        "terminal.create",
        json!({ "workspaceId": ws_id, "cols": 80, "rows": 24, "command": "/bin/sh" }),
    )
    .await;
    let terminal_id = terminal["terminalId"].as_str().unwrap().to_owned();
    id += 1;
    ok(
        &mut rpc_ws,
        id,
        "terminal.resize",
        json!({ "terminalId": terminal_id, "cols": 132, "rows": 50 }),
    )
    .await;
    id += 1;
    ok(
        &mut rpc_ws,
        id,
        "terminal.write",
        json!({ "terminalId": terminal_id, "data": b64.encode("echo $$ > .term-pid; echo at:$(pwd -P):$(stty size)\n") }),
    )
    .await;
    let expected = format!(
        "at:{}:50 132",
        intent_core::canonicalize(&work).unwrap().display()
    );
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        id += 1;
        let buffer = ok(
            &mut rpc_ws,
            id,
            "terminal.getBuffer",
            json!({ "terminalId": terminal_id }),
        )
        .await;
        let text = String::from_utf8_lossy(&b64.decode(buffer["data"].as_str().unwrap()).unwrap())
            .into_owned();
        if text.contains(&expected) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the home terminal never answered {expected:?}: {text:?}"
        );
        // timing-guard: poll while the machine streams the terminal's output
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    id += 1;
    let listed = ok(
        &mut rpc_ws,
        id,
        "terminal.list",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    assert!(
        listed["terminals"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["id"] == terminal_id.as_str()),
        "{listed}"
    );
    id += 1;
    ok(
        &mut rpc_ws,
        id,
        "terminal.kill",
        json!({ "terminalId": terminal_id }),
    )
    .await;
    // The kill reached the machine: the shell there is gone.
    let pid = std::fs::read_to_string(work.join(".term-pid"))
        .unwrap()
        .trim()
        .to_owned();
    until("the home shell ended", || {
        (!std::process::Command::new("kill")
            .args(["-0", &pid])
            .status()
            .unwrap()
            .success())
        .then_some(())
    })
    .await;
    std::fs::remove_file(work.join(".term-pid")).unwrap();

    // A commit there reaches home/head, the mirror and lastBackupAt.
    let first = commit_on(&work, "notes.txt", "one\n", "first");
    until("home/head at the first commit", || {
        (try_rev(&mirror, &home_ref("head")).as_deref() == Some(first.as_str())).then_some(())
    })
    .await;
    until("the mirror at the first commit", || {
        (git(&mirror, &["rev-parse", "HEAD"]) == first).then_some(())
    })
    .await;
    assert_eq!(
        std::fs::read_to_string(mirror.join("notes.txt")).unwrap(),
        "one\n"
    );
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        id += 1;
        let got = ok(
            &mut rpc_ws,
            id,
            "workspace.get",
            json!({ "workspaceId": ws_id }),
        )
        .await;
        if got["workspace"]["home"]["lastBackupAt"].is_string()
            || got["home"]["lastBackupAt"].is_string()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no lastBackupAt: {got}"
        );
        // timing-guard: poll while the backup record is ingested
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // A fast-forward pins nothing; a rewrite pins the old tip.
    let second = commit_on(&work, "notes.txt", "two\n", "second");
    until("home/head at the second commit", || {
        (try_rev(&mirror, &home_ref("head")).as_deref() == Some(second.as_str())).then_some(())
    })
    .await;
    // The pin is settled before the mirror moves: wait for the mirror.
    until("the mirror at the second commit", || {
        (git(&mirror, &["rev-parse", "HEAD"]) == second).then_some(())
    })
    .await;
    assert_eq!(
        try_rev(&mirror, &home_ref(&format!("rewritten/{first}"))),
        None
    );
    git(
        &work,
        &[
            "-c",
            "user.name=Home",
            "-c",
            "user.email=home@example.invalid",
            "commit",
            "--quiet",
            "--amend",
            "-m",
            "second, amended",
        ],
    );
    let amended = git(&work, &["rev-parse", "HEAD"]);
    until("home/head at the amended commit", || {
        (try_rev(&mirror, &home_ref("head")).as_deref() == Some(amended.as_str())).then_some(())
    })
    .await;
    assert_eq!(
        try_rev(&mirror, &home_ref(&format!("rewritten/{second}"))).as_deref(),
        Some(second.as_str()),
        "the rewritten tip is pinned"
    );
    until("the mirror at the amended commit", || {
        (git(&mirror, &["rev-parse", "HEAD"]) == amended).then_some(())
    })
    .await;

    // The list row carries the home too.
    id += 1;
    let list = ok(&mut rpc_ws, id, "workspace.list", json!({})).await;
    let row = list["workspaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == ws_id.as_str())
        .unwrap_or_else(|| panic!("{list}"))
        .clone();
    assert_eq!(row["home"]["homeId"], home_id.as_str(), "{row}");

    // An agent placed on the home's machine with no checkout of its own
    // works in the home checkout: the fixture's start file lands there.
    id += 1;
    let agent = ok(
        &mut rpc_ws,
        id,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Sharer", "model": "default", "provider": "mock" }),
    )
    .await;
    let agent_id = agent["agent"]["id"].as_str().unwrap().to_owned();
    // A remote agent starts on its machine with its first message.
    id += 1;
    ok(
        &mut rpc_ws,
        id,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "hello" }),
    )
    .await;
    until("the sharing agent started in the home checkout", || {
        work.join("agent.pid").is_file().then_some(())
    })
    .await;

    // After an orchestrator restart, the home's machine is dialed again on
    // its own: a commit there still reaches home/head.
    drop(rpc_ws);
    drop(head);
    let (_head, _, _) = serve_backend(&head_dir, &[]).await;
    let third = commit_on(&work, "notes.txt", "three\n", "third");
    until("home/head at the third commit after a restart", || {
        (try_rev(&mirror, &home_ref("head")).as_deref() == Some(third.as_str())).then_some(())
    })
    .await;
}

/// The `scripts` row named `name` of a `script.list` reply.
fn script_row<'a>(list: &'a Value, name: &str) -> Option<&'a Value> {
    list["scripts"]
        .as_array()?
        .iter()
        .find(|row| row["name"] == name)
}

/// Whether process `pid` is gone, or a zombie its parent has yet to reap
/// (it holds nothing then: no ports, no files).
pub(super) fn process_gone(pid: &str) -> bool {
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        // The state follows the parenthesised command name.
        return stat
            .rsplit_once(')')
            .is_some_and(|(_, rest)| rest.trim_start().starts_with('Z'));
    }
    if std::path::Path::new("/proc/self/stat").exists() {
        return true;
    }
    !std::process::Command::new("kill")
        .args(["-0", pid])
        .status()
        .unwrap()
        .success()
}

/// Home runs on an orchestrator (node-link.md § Home runs and setup): a
/// saved `autoStart` service starts in the home checkout on the machine
/// once the new home's setup has finished; a script started from the app
/// runs there too, its output and exit code reach the orchestrator's
/// `script.run` / `script.output`, and `script.stop` ends the process on
/// the machine.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn home_runs_and_autostart_run_in_the_home_checkout() {
    if intent_providers::resolve_on_path("git").is_none() {
        eprintln!("skipping home runs e2e: git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-home-runs-");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(repo.join(".intent")).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    std::fs::write(
        repo.join(".intent/config.json"),
        serde_json::to_string_pretty(&json!({
            "scripts": [{
                "name": "auto",
                // Ignores SIGTERM, so its end comes only after the machine's
                // kill escalates: a restart must wait for that slow end.
                // timing-guard: a long-lived service process for the run to stop, not a wait
                "command": "trap '' TERM; echo $$ > auto.pid; echo auto:$(pwd -P) > auto.txt; while :; do sleep 1; done",
                "mode": "service",
                "autoStart": true,
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    git(&repo, &["add", "README.md", ".intent/config.json"]);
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
    let node_dir = scratch.path().join("node-0");
    std::fs::create_dir_all(&node_dir).unwrap();
    let machine = start_machine_with(&node_dir, &backend_id, &[]).await;
    ok(
        &mut rpc_ws,
        2,
        "remoteMachines.add",
        add_params(&machine, "Machine A"),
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
    let work = until("the home checkout", || {
        home_checkout(&node_dir, &home_id).filter(|work| work.join("README.md").is_file())
    })
    .await;
    let work = intent_core::canonicalize(&work).unwrap();

    // The autoStart service started on create, in the home checkout on the
    // machine, not in the orchestrator's mirror.
    let auto = until("the autoStart service ran in the home checkout", || {
        std::fs::read_to_string(work.join("auto.txt")).ok()
    })
    .await;
    assert_eq!(auto.trim(), format!("auto:{}", work.display()));
    assert!(!mirror.join("auto.txt").exists());
    let deadline = tokio::time::Instant::now() + wait();
    let auto_id = loop {
        id += 1;
        let list = ok(
            &mut rpc_ws,
            id,
            "script.list",
            json!({ "workspaceId": ws_id }),
        )
        .await;
        if let Some(row) =
            script_row(&list, "auto").filter(|row| row["runtime"]["status"] == "running")
        {
            break row["id"].as_str().unwrap().to_owned();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the autoStart service is not running: {list}"
        );
        // timing-guard: poll while the start reaches the machine
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    // A command started from the app runs there; its output and exit code
    // reach the orchestrator.
    id += 1;
    let created_script = ok(
        &mut rpc_ws,
        id,
        "script.create",
        json!({
            "workspaceId": ws_id,
            "name": "where",
            "command": "echo at:$(pwd -P):$WHERE_VAR; exit 3",
            "mode": "command",
            "purpose": "saved",
            "env": { "WHERE_VAR": "saved-env" },
        }),
    )
    .await;
    let where_id = created_script["id"].as_str().unwrap().to_owned();
    id += 1;
    let ran = ok(
        &mut rpc_ws,
        id,
        "script.run",
        json!({ "workspaceId": ws_id, "scriptId": where_id, "timeoutSeconds": 60 }),
    )
    .await;
    let expected = format!("at:{}:saved-env", work.display());
    assert_eq!(ran["exitCode"], 3, "{ran}");
    assert!(ran["output"].as_str().unwrap().contains(&expected), "{ran}");
    id += 1;
    let output = ok(
        &mut rpc_ws,
        id,
        "script.output",
        json!({ "workspaceId": ws_id, "scriptId": where_id }),
    )
    .await;
    assert!(output.to_string().contains(&expected), "{output}");
    id += 1;
    let status = ok(
        &mut rpc_ws,
        id,
        "script.status",
        json!({ "workspaceId": ws_id, "scriptId": where_id }),
    )
    .await;
    assert_eq!(status["status"], "exited", "{status}");
    assert_eq!(status["exitCode"], 3, "{status}");

    // A restart from the app waits for the machine to end the old process
    // (which ignores SIGTERM, so it ends only at the kill's escalation)
    // before it starts the next one: never two at once.
    let old = std::fs::read_to_string(work.join("auto.pid"))
        .unwrap()
        .trim()
        .to_owned();
    assert!(!process_gone(&old), "the autoStart service runs");
    id += 1;
    ok(
        &mut rpc_ws,
        id,
        "script.restart",
        json!({ "workspaceId": ws_id, "scriptId": auto_id }),
    )
    .await;
    assert!(
        process_gone(&old),
        "the old process ended before the restart replied"
    );
    let pid = until("the restarted service runs", || {
        std::fs::read_to_string(work.join("auto.pid"))
            .ok()
            .map(|pid| pid.trim().to_owned())
            .filter(|pid| !pid.is_empty() && pid != &old)
    })
    .await;

    // Stopping the service from the app ends its process on the machine.
    assert!(!process_gone(&pid), "the restarted service runs");
    id += 1;
    ok(
        &mut rpc_ws,
        id,
        "script.stop",
        json!({ "workspaceId": ws_id, "scriptId": auto_id }),
    )
    .await;
    until("the autoStart service ended on the machine", || {
        process_gone(&pid).then_some(())
    })
    .await;
    id += 1;
    let status = ok(
        &mut rpc_ws,
        id,
        "script.status",
        json!({ "workspaceId": ws_id, "scriptId": auto_id }),
    )
    .await;
    assert_ne!(status["status"], "running", "{status}");
    // A stop is not a loss: the run carries no error.
    assert!(status.get("error").is_none(), "{status}");
}

/// nodes.md "Opening the home": a new machine home reports its open as
/// `home.setup`, from `pending` at create to how its setup script ended,
/// with the checkout and setup output on `workspace.get` only. A failed
/// setup script leaves the home attached.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_home_reports_its_opening_until_the_setup_script_ends() {
    if intent_providers::resolve_on_path("git").is_none() {
        eprintln!("skipping home setup e2e: git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-home-setup-");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(repo.join(".intent")).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    std::fs::write(
        repo.join(".intent/config.json"),
        serde_json::to_string_pretty(&json!({
            "setupScript": "echo home-setup-ran; exit 3",
        }))
        .unwrap(),
    )
    .unwrap();
    git(&repo, &["add", "README.md", ".intent/config.json"]);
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
    let node_dir = scratch.path().join("node-0");
    std::fs::create_dir_all(&node_dir).unwrap();
    let machine = start_machine_with(&node_dir, &backend_id, &[]).await;
    ok(
        &mut rpc_ws,
        2,
        "remoteMachines.add",
        add_params(&machine, "Machine A"),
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
    // Recorded as opening; the open itself runs in the background.
    assert_eq!(created["home"]["state"], "attached", "{created}");
    let opening = created["home"]["setup"]["state"]
        .as_str()
        .unwrap_or_default();
    assert!(
        ["pending", "running", "failed"].contains(&opening),
        "a new home reports its opening: {created}"
    );

    let deadline = tokio::time::Instant::now() + wait();
    let home = loop {
        id += 1;
        let got = ok(
            &mut rpc_ws,
            id,
            "workspace.get",
            json!({ "workspaceId": ws_id }),
        )
        .await;
        let workspace = got.get("workspace").unwrap_or(&got).clone();
        if workspace["home"]["setup"]["state"] == "failed" {
            break workspace["home"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the home's setup never finished: {workspace}"
        );
        // timing-guard: poll while the machine runs the home's setup
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let setup = &home["setup"];
    assert_eq!(setup["exitCode"], 3, "{home}");
    assert!(setup["startedAt"].is_string(), "{home}");
    assert!(setup["finishedAt"].is_string(), "{home}");
    assert!(
        setup["output"]
            .as_str()
            .unwrap_or_default()
            .contains("home-setup-ran"),
        "the setup output is on the detail read: {home}"
    );
    assert_eq!(
        home["state"], "attached",
        "a failed setup leaves the home attached"
    );

    // List rows carry the state without the output.
    id += 1;
    let list = ok(&mut rpc_ws, id, "workspace.list", json!({})).await;
    let rows = list
        .get("workspaces")
        .and_then(Value::as_array)
        .or_else(|| list.as_array())
        .unwrap();
    let row = rows.iter().find(|row| row["id"] == ws_id.as_str()).unwrap();
    assert_eq!(row["home"]["setup"]["state"], "failed", "{row}");
    assert!(row["home"]["setup"].get("output").is_none(), "{row}");
}

/// An initial agent created by `workspace.create` on a machine home (without an
/// explicit `checkout`) shares the home checkout: it runs inside the home
/// worktree, creates no second per-agent checkout, and the workspace setup
/// script runs only once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_initial_agent_on_a_machine_home_shares_the_home_checkout_and_runs_setup_once() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping initial agent machine home e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-init-home-");
    let setup_log = scratch.path().join("setup.log");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(repo.join(".intent")).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    std::fs::write(
        repo.join(".intent/config.json"),
        serde_json::to_string_pretty(&json!({
            "setupScript": format!("echo ran >> '{}'", setup_log.display()),
        }))
        .unwrap(),
    )
    .unwrap();
    git(&repo, &["add", "README.md", ".intent/config.json"]);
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
    let node_dir = scratch.path().join("node-0");
    std::fs::create_dir_all(&node_dir).unwrap();
    let machine = start_machine_with(&node_dir, &backend_id, &[]).await;
    ok(
        &mut rpc_ws,
        2,
        "remoteMachines.add",
        add_params(&machine, "Machine A"),
    )
    .await;

    let deadline = tokio::time::Instant::now() + wait();
    let mut id = 10;
    let result = loop {
        id += 1;
        let response = rpc(
            &mut rpc_ws,
            id,
            "workspace.create",
            json!({
                "repositoryPath": repo.to_string_lossy(),
                "baseRef": branch,
                "initialAgent": {
                    "name": "Developer",
                    "model": "default",
                    "provider": "mock",
                    "prompt": "hello",
                },
            }),
        )
        .await;
        if response.get("error").is_none() {
            break response["result"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the machine never became a home: {response}"
        );
        // timing-guard: retry while the new machine finishes its first bind
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let ws_id = result["workspace"]["id"].as_str().unwrap().to_owned();
    let home_id = result["workspace"]["home"]["homeId"]
        .as_str()
        .unwrap()
        .to_owned();
    let agent_id = result["initialAgent"]["id"].as_str().unwrap().to_owned();

    let work = opened_home(&mut rpc_ws, &mut id, &ws_id, &node_dir, &home_id).await;
    // The mock provider fixture writes `agent.pid` in its cwd on session start.
    until("the initial agent started in the home checkout", || {
        work.join("agent.pid").is_file().then_some(())
    })
    .await;

    // Wait for the initial agent's first turn to settle so any second checkout or
    // setup script would have had a chance to run.
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        id += 1;
        let session = ok(
            &mut rpc_ws,
            id,
            "agent.getSession",
            json!({ "agentId": agent_id }),
        )
        .await;
        let messages = session["session"]["messages"]
            .as_array()
            .or_else(|| session["messages"].as_array())
            .map(Vec::len)
            .unwrap_or_default();
        if messages >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the initial agent turn never settled: {session}"
        );
        // timing-guard: poll while the initial agent answers its first turn
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let agent_work = |target_agent_id: &str| {
        std::fs::read_dir(node_dir.join("w"))
            .ok()?
            .filter_map(Result::ok)
            .flat_map(|repo_entry| {
                std::fs::read_dir(repo_entry.path())
                    .ok()
                    .into_iter()
                    .flatten()
            })
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|dir| {
                std::fs::read_to_string(dir.join(".agent"))
                    .is_ok_and(|id| id.trim() == target_agent_id)
                    && dir.join("work").exists()
            })
            .map(|dir| dir.join("work"))
    };

    // No separate per-agent checkout was created on the machine.
    assert!(
        agent_work(&agent_id).is_none(),
        "initial agent should share the machine home instead of creating a second checkout"
    );

    // Setup ran exactly once (for the home checkout), not a second time for the agent.
    let runs: Vec<String> = std::fs::read_to_string(&setup_log)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(runs, vec!["ran"], "setup script should run exactly once");

    // Explicit `checkout: "isolated"` still opts out of sharing the home checkout.
    id += 1;
    let isolated = ok(
        &mut rpc_ws,
        id,
        "workspace.create",
        json!({
            "repositoryPath": repo.to_string_lossy(),
            "baseRef": branch,
            "initialAgent": {
                "name": "Isolated",
                "model": "default",
                "provider": "mock",
                "placement": { "target": "remote", "checkout": "isolated" },
                "prompt": "hello isolated",
            },
        }),
    )
    .await;
    let iso_ws_id = isolated["workspace"]["id"].as_str().unwrap().to_owned();
    let iso_home_id = isolated["workspace"]["home"]["homeId"]
        .as_str()
        .unwrap()
        .to_owned();
    let iso_agent_id = isolated["initialAgent"]["id"].as_str().unwrap().to_owned();
    let iso_home_work =
        opened_home(&mut rpc_ws, &mut id, &iso_ws_id, &node_dir, &iso_home_id).await;
    until(
        "the isolated initial agent created its own checkout",
        || agent_work(&iso_agent_id).filter(|work| work.join("agent.pid").is_file()),
    )
    .await;
    assert!(
        !iso_home_work.join("agent.pid").exists(),
        "isolated initial agent must not run in the home checkout"
    );

    // An explicit `workspace.create` `setupScript` overrides `.intent/config.json`
    // for the shared machine home and still runs only once.
    let override_log = scratch.path().join("override-setup.log");
    let before_repo_runs = std::fs::read_to_string(&setup_log)
        .unwrap_or_default()
        .lines()
        .count();
    id += 1;
    let overridden = ok(
        &mut rpc_ws,
        id,
        "workspace.create",
        json!({
            "repositoryPath": repo.to_string_lossy(),
            "baseRef": branch,
            "setupScript": format!("echo explicit >> '{}'", override_log.display()),
            "initialAgent": {
                "name": "Developer",
                "model": "default",
                "provider": "mock",
                "prompt": "hello override",
            },
        }),
    )
    .await;
    let ov_ws_id = overridden["workspace"]["id"].as_str().unwrap().to_owned();
    let ov_home_id = overridden["workspace"]["home"]["homeId"]
        .as_str()
        .unwrap()
        .to_owned();
    let ov_agent_id = overridden["initialAgent"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let ov_work = opened_home(&mut rpc_ws, &mut id, &ov_ws_id, &node_dir, &ov_home_id).await;
    until(
        "the overridden initial agent started in the home checkout",
        || ov_work.join("agent.pid").is_file().then_some(()),
    )
    .await;
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        id += 1;
        let session = ok(
            &mut rpc_ws,
            id,
            "agent.getSession",
            json!({ "agentId": ov_agent_id }),
        )
        .await;
        let messages = session["session"]["messages"]
            .as_array()
            .or_else(|| session["messages"].as_array())
            .map(Vec::len)
            .unwrap_or_default();
        if messages >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the overridden initial agent turn never settled: {session}"
        );
        // timing-guard: poll while the overridden initial agent answers its first turn
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        agent_work(&ov_agent_id).is_none(),
        "overridden initial agent should still share the machine home"
    );
    let override_runs: Vec<String> = std::fs::read_to_string(&override_log)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        override_runs,
        vec!["explicit"],
        "explicit workspace.create setupScript should run once on the shared home"
    );
    let after_repo_runs = std::fs::read_to_string(&setup_log)
        .unwrap_or_default()
        .lines()
        .count();
    assert_eq!(
        after_repo_runs, before_repo_runs,
        "repo config setupScript must not run when an explicit workspace.create setupScript overrides it"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_checkout_defaults_to_worktrees_location_w_when_work_dir_unset() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping worktreesLocation default runner workDir e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-wt-runner-");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet", "--initial-branch=main"]);
    std::fs::write(repo.join("README.md"), "hello\n").unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "--quiet", "-m", "initial"]);

    let head_dir = scratch.path().join("head");
    std::fs::create_dir_all(&head_dir).unwrap();
    let (_head, port, cfg, ws_id) =
        start_backend_seeded(&head_dir, &repo, &[], true, async |_, _| {}).await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    let backend = ok(&mut rpc_ws, 1, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        2,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;

    let node_dir = scratch.path().join("node");
    let machine_home = scratch.path().join("machine-home");
    let custom_wt = scratch.path().join("ext drive").join("worktrees");
    std::fs::create_dir_all(&node_dir).unwrap();
    std::fs::create_dir_all(&machine_home).unwrap();
    // Un-pin `INTENTD_EXECUTOR_WORK_DIR` so the machine resolves its runner
    // work dir from settings, and configure `workspace.worktreesLocation`
    // without setting `remoteAgents.workDir`.
    let machine = start_machine_with(
        &node_dir,
        &backend_id,
        &[
            ("INTENTD_EXECUTOR_WORK_DIR", ""),
            ("HOME", machine_home.to_str().unwrap()),
        ],
    )
    .await;
    let mut machine_ws = connect(machine.port, client_config(&machine.fingerprint)).await;
    ok(
        &mut machine_ws,
        10,
        "settings.update",
        json!({
            "changes": [{
                "path": "workspace.worktreesLocation",
                "value": custom_wt.to_string_lossy(),
            }]
        }),
    )
    .await;

    ok(
        &mut rpc_ws,
        3,
        "remoteMachines.add",
        add_params(&machine, "WT Default Node"),
    )
    .await;

    let agent_id = super::secrets::create_agent(&mut rpc_ws, &ws_id, "Check workDir", 20).await;
    super::forge_push::sh_ok(&mut rpc_ws, &mut events, (&ws_id, &agent_id), "true", 100).await;

    let expected_base = custom_wt.join("w");
    let has_checkout_under = |base: &Path| -> bool {
        std::fs::read_dir(base)
            .ok()
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .any(|cred_dir| {
                std::fs::read_dir(cred_dir.path())
                    .ok()
                    .into_iter()
                    .flatten()
                    .filter_map(Result::ok)
                    .any(|agent_dir| agent_dir.path().join("work").join(".git").exists())
            })
    };
    assert!(
        has_checkout_under(&expected_base),
        "remote agent checkout must land under <worktreesLocation>/w ({})",
        expected_base.display()
    );
    assert!(
        !has_checkout_under(&machine_home.join(".intentd").join("w")),
        "remote agent checkout must not fall back to ~/.intentd/w when workspace.worktreesLocation is set"
    );
    drop(machine);
}

/// A remote agent working in a shared workspace home checkout runs saved and
/// one-off command scripts via `ws.script.start` in that home checkout,
/// streams their output, wakes on monitor completion, and reports exit codes
/// cleanly without failing `node-script-agent-unknown`.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_agent_in_home_checkout_runs_saved_and_one_off_scripts() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping home-agent script e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-home-agent-scripts-");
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
    let mut rpc_ws = connect(port, cfg.clone()).await;

    let backend = ok(&mut rpc_ws, 1, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let node_dir = scratch.path().join("node-0");
    std::fs::create_dir_all(&node_dir).unwrap();
    let machine = start_machine_with(&node_dir, &backend_id, &[]).await;
    ok(
        &mut rpc_ws,
        2,
        "remoteMachines.add",
        add_params(&machine, "Machine A"),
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
    let work = opened_home(&mut rpc_ws, &mut id, &ws_id, &node_dir, &home_id).await;
    let sub = work.join("sub");
    std::fs::create_dir_all(&sub).unwrap();
    let canonical_work = intent_core::canonicalize(&work).unwrap();
    let canonical_sub = intent_core::canonicalize(&sub).unwrap();

    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        3,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    let agent_id = super::secrets::create_agent(&mut rpc_ws, &ws_id, "Home Agent", 50).await;

    // 1. Saved command script with relative `cwd` inside the home checkout.
    let saved_gate = scratch.path().join("saved.go");
    let saved_cmd = format!(
        // timing-guard: the saved script waits for the test's gate file before exiting
        "while [ ! -f {} ]; do sleep 0.05; done; echo saved:$(pwd -P)",
        saved_gate.display()
    );
    let saved_wsapi = format!(
        r#"wsapi const c = await ws.script.create("home-saved", {saved_cmd:?}, "command", {{ cwd: "sub", purpose: "saved" }}); const id = c.id ?? c.script.id; const st = await ws.script.start(id); const m = await ws.script.monitor(id, {{ ttlMs: 600000 }}); return JSON.stringify({{ marker: "turn-saved", id, st, m }});"#
    );
    let saved_reply = super::secrets::agent_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &agent_id),
        &saved_wsapi,
        "turn-saved",
        100,
    )
    .await;
    let saved_body = wsapi_value(&saved_reply);
    let saved_id = saved_body["id"]
        .as_str()
        .unwrap_or_else(|| panic!("{saved_body}"))
        .to_owned();
    assert!(
        matches!(
            saved_body["st"]["status"].as_str(),
            Some("starting" | "running")
        ),
        "{saved_body}"
    );
    machine_run_until(&mut rpc_ws, (&ws_id, &saved_id, &agent_id), 150, |run| {
        run["runtime"]["status"] == "running"
    })
    .await;
    std::fs::write(&saved_gate, "go").unwrap();

    stream_end(&mut events, &agent_id).await;
    let saved_run = machine_run_until(&mut rpc_ws, (&ws_id, &saved_id, &agent_id), 200, |run| {
        run["runtime"]["status"] == "exited"
    })
    .await;
    assert_eq!(saved_run["runtime"]["exitCode"], 0, "{saved_run}");
    assert!(
        saved_run["runtime"]["error"].is_null(),
        "saved script must not fail: {saved_run}"
    );
    let saved_out = ok(
        &mut rpc_ws,
        250,
        "script.output",
        json!({ "workspaceId": ws_id, "scriptId": saved_id, "remoteAgentId": agent_id }),
    )
    .await;
    let saved_text = saved_out.to_string();
    assert!(
        saved_text.contains(&format!("saved:{}", canonical_sub.display())),
        "expected output from home checkout sub dir ({}): {saved_out}",
        canonical_sub.display()
    );

    // 2. One-off command script at the home checkout root with non-zero exit status.
    let oneoff_gate = scratch.path().join("oneoff.go");
    let oneoff_cmd = format!(
        // timing-guard: the one-off script waits for the test's gate file before exiting
        "while [ ! -f {} ]; do sleep 0.05; done; echo oneoff:$(pwd -P); exit 4",
        oneoff_gate.display()
    );
    let oneoff_wsapi = format!(
        r#"wsapi const c = await ws.script.create("home-oneoff", {oneoff_cmd:?}, "command", {{ purpose: "oneOff" }}); const id = c.id ?? c.script.id; const st = await ws.script.start(id); return JSON.stringify({{ marker: "turn-oneoff", id, st }});"#
    );
    let oneoff_reply = super::secrets::agent_turn(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &agent_id),
        &oneoff_wsapi,
        "turn-oneoff",
        300,
    )
    .await;
    let oneoff_body = wsapi_value(&oneoff_reply);
    let oneoff_id = oneoff_body["id"]
        .as_str()
        .unwrap_or_else(|| panic!("{oneoff_body}"))
        .to_owned();
    machine_run_until(&mut rpc_ws, (&ws_id, &oneoff_id, &agent_id), 330, |run| {
        run["runtime"]["status"] == "running"
    })
    .await;
    std::fs::write(&oneoff_gate, "go").unwrap();
    let oneoff_run = machine_run_until(&mut rpc_ws, (&ws_id, &oneoff_id, &agent_id), 350, |run| {
        run["runtime"]["status"] == "exited"
    })
    .await;
    assert_eq!(oneoff_run["runtime"]["exitCode"], 4, "{oneoff_run}");
    assert!(
        oneoff_run["runtime"]["error"].is_null(),
        "one-off script must not report an internal error: {oneoff_run}"
    );
    let oneoff_out = ok(
        &mut rpc_ws,
        390,
        "script.output",
        json!({ "workspaceId": ws_id, "scriptId": oneoff_id, "remoteAgentId": agent_id }),
    )
    .await;
    let oneoff_text = oneoff_out.to_string();
    assert!(
        oneoff_text.contains(&format!("oneoff:{}", canonical_work.display())),
        "expected output from home checkout root ({}): {oneoff_out}",
        canonical_work.display()
    );

    drop(machine);
}
