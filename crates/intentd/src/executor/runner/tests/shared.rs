//! Sub-agents in their parent's checkout (nodeProtocol 13): a launch with
//! `checkoutOf` works in the owner's checkout, pushes go to the owner's
//! refs, and the owner's checkout outlives every agent that shares it.

use intent_core::node_link::{FinalPush, LaunchLabels, StopOutcome};

use super::*;

fn sharing(id: &str, owner: &str) -> LaunchCommand {
    LaunchCommand {
        is_sub_agent: true,
        checkout_of: Some(AgentId::from(owner).into()),
        forge: None,
        forge_fetch: None,
        forge_fetch_modules: Vec::new(),
        forge_modules: Vec::new(),
        git_identity: None,
        new_machine: None,
        resumed_from_disk: false,
        load_recorded_session: None,
        harness_version: None,
        session_meta: None,
        warm: None,
        labels: LaunchLabels::default(),
        ..launch(id)
    }
}

/// Launch `owner`, then `child` in its checkout; both started.
async fn owner_and_child(h: &Harness, owner: &str, child: &str) {
    h.runner.launch(launch(owner)).await;
    wait_for(&h.runner, "owner started", started(owner)).await;
    h.runner.launch(sharing(child, owner)).await;
    wait_for(&h.runner, "child started", started(child)).await;
}

/// The child sees the owner's uncommitted file, writes into the same
/// checkout, and its turn end pushes the owner's refs, never its own.
#[tokio::test]
async fn a_sharing_agent_works_in_the_owners_checkout_and_pushes_the_owners_refs() {
    let Some(h) = harness(2, &[]) else { return };
    owner_and_child(&h, "o1", "c1").await;
    let checkout = h
        .storage
        .existing_agent_dir(&AgentId::from("o1"))
        .expect("the owner's checkout");
    std::fs::write(checkout.join("parent.txt"), "from parent").unwrap();

    h.runner
        .prompt(
            &AgentId::from("c1"),
            "t1".into(),
            text(r#"wsapi const p = await ws.file.read("parent.txt"); await ws.file.write("child.txt", "from child"); const i = await ws.workspace.info(); return JSON.stringify({ p, path: i.path });"#),
        )
        .await;
    let all = wait_for(&h.runner, "child turn end", turn_ended("c1", "t1")).await;
    let line = wsapi_line(&all, "t1");
    assert!(line.contains("from parent"), "{line}");
    assert!(
        line.contains(&*checkout.to_string_lossy()),
        "the child's workspace is the owner's checkout: {line}"
    );
    assert_eq!(
        std::fs::read_to_string(checkout.join("child.txt")).unwrap(),
        "from child"
    );
    assert_eq!(wait_pushes(&h, 1).await, vec![AgentId::from("o1")]);
    assert!(h.storage.existing_agent_dir(&AgentId::from("c1")).is_none());
}

/// Without the owner's checkout on the machine the launch fails as a
/// checkout failure, naming the owner, and starts nothing.
#[tokio::test]
async fn a_sharing_launch_without_the_owners_checkout_fails() {
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(sharing("c1", "gone")).await;
    let all = wait_for(&h.runner, "exit", exited("c1")).await;
    let error = exit_error(find(&all, exited("c1"))).unwrap();
    assert!(error.starts_with(codes::CHECKOUT), "{error}");
    assert!(
        error.contains("the checkout of agent gone is not on this machine"),
        "{error}"
    );
    assert!(!all.iter().any(started("c1")), "{all:#?}");
    assert!(h.runner.running().is_empty());
}

/// An owner's partial checkout, still `pending` after a stop mid-checkout,
/// is not ready to share: a sharing launch fails as without one, so the
/// owner's next launch can replace it with no agent working there.
#[tokio::test]
async fn a_sharing_launch_refuses_the_owners_partial_checkout() {
    let Some(h) = harness(2, &[]) else { return };
    stop_mid_checkout(&h, "o1", "true\n").await;
    h.runner.launch(sharing("c1", "o1")).await;
    let all = wait_for(&h.runner, "exit", exited("c1")).await;
    let error = exit_error(find(&all, exited("c1"))).unwrap();
    assert!(
        error.contains("the checkout of agent o1 is not on this machine"),
        "{error}"
    );
    assert!(!all.iter().any(started("c1")), "{all:#?}");
}

/// A sharing agent's final stop pushes the owner's refs and leaves the
/// owner's checkout; the owner's final stop stops the agents sharing it
/// first, then removes the checkout.
#[tokio::test]
async fn final_stops_keep_a_shared_checkout_until_its_owner_ends() {
    let Some(h) = harness(3, &[]) else { return };
    owner_and_child(&h, "o1", "c1").await;
    let owner = AgentId::from("o1");
    let checkout = h.storage.existing_agent_dir(&owner).unwrap();

    assert_eq!(
        h.runner.final_stop(&AgentId::from("c1")).await,
        Some((StopOutcome::Stopped, FinalPush::Pushed))
    );
    assert_eq!(
        h.checkouts.pushes.lock().unwrap().as_slice(),
        std::slice::from_ref(&owner)
    );
    assert!(checkout.is_dir(), "the owner's checkout stays");

    h.runner.launch(sharing("c2", "o1")).await;
    wait_for(&h.runner, "second child started", started("c2")).await;
    assert_eq!(
        h.runner.final_stop(&owner).await,
        Some((StopOutcome::Stopped, FinalPush::Pushed))
    );
    let all = records(&h.runner).await;
    let child_exit = all.iter().position(exited("c2")).expect("c2 stopped");
    let owner_exit = all.iter().position(exited("o1")).expect("o1 stopped");
    assert!(child_exit < owner_exit, "{all:#?}");
    assert!(!checkout.exists());
    assert!(h.runner.running().is_empty());

    h.runner.launch(sharing("c3", "o1")).await;
    let all = wait_for(&h.runner, "late child exit", exited("c3")).await;
    let error = exit_error(find(&all, exited("c3"))).unwrap();
    assert!(error.starts_with(codes::CHECKOUT), "{error}");
}

/// A sharing agent's script runs outlive its plain stop (the backend's
/// idle reap), and the owner's final stop still ends them before the
/// shared checkout is removed (intent-hq/intent#10384).
#[cfg(unix)]
#[tokio::test]
async fn the_owners_final_stop_ends_a_stopped_sharers_script_runs() {
    use intent_core::node_link::{LinkFrame, ScriptStartCommand};
    use intent_transport::node_link::LinkEvent;
    let alive = |pid: i32| nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok();
    let Some(h) = harness(2, &[]) else { return };
    owner_and_child(&h, "o1", "c1").await;
    let owner = AgentId::from("o1");
    let child = AgentId::from("c1");
    let checkout = h.storage.existing_agent_dir(&owner).unwrap();
    let link_dir = tempfile::tempdir().unwrap();
    let (link, mut head, _served) = crate::executor::test_link::bound_link(link_dir.path()).await;

    h.runner
        .script_start(
            &link,
            intent_core::nodes::NodeCounter(1),
            ScriptStartCommand {
                owner: child.clone().into(),
                script_id: "s1".into(),
                spawn_id: "spawn-1".into(),
                command: "while :; do sleep 1; done".into(),
                mode: intent_core::ScriptMode::Command,
                cwd: None,
                env: vec![],
                secret_env: vec![],
            },
        )
        .await;
    let pid = loop {
        match tokio::time::timeout(wait(), head.events.recv())
            .await
            .expect("timed out waiting for scriptStarted")
            .expect("link closed")
        {
            LinkEvent::Frame(LinkFrame::ScriptStarted(started)) => {
                break i32::try_from(started.pid).unwrap();
            }
            LinkEvent::Frame(LinkFrame::ScriptExited(exited)) => {
                panic!("script did not start: {exited:?}")
            }
            _ => {}
        }
    };

    h.runner.stop(&child).wait().await.unwrap();
    assert!(alive(pid), "the sharer's plain stop ended its script");

    assert_eq!(
        h.runner.final_stop(&owner).await,
        Some((StopOutcome::Stopped, FinalPush::Pushed))
    );
    assert!(!alive(pid), "the owner's final stop left a sharer's script");
    assert!(!checkout.exists());
}

/// The bind sweep keeps a stopped owner's checkout while an agent sharing
/// it runs, or is on the lease.
#[tokio::test]
async fn the_sweep_keeps_a_checkout_its_sharers_use() {
    let Some(h) = harness(2, &[]) else { return };
    owner_and_child(&h, "o1", "c1").await;
    let owner = AgentId::from("o1");
    let child = AgentId::from("c1");
    h.runner.stop(&owner).wait().await.unwrap();

    assert!(h.runner.sweep(&[]).await.is_empty());
    h.runner.stop(&child).wait().await.unwrap();
    assert!(h
        .runner
        .sweep(std::slice::from_ref(&child))
        .await
        .is_empty());
    assert!(h.storage.existing_agent_dir(&owner).is_some());
    assert_eq!(
        h.runner.sweep(&[]).await,
        vec![child.clone(), owner.clone()]
    );
    assert!(h.storage.existing_agent_dir(&owner).is_none());
}

/// `pushWip`: the owner's checkout is pushed now, also through a sharing
/// agent's id; an agent with no checkout here is skipped.
#[tokio::test]
async fn a_push_request_pushes_the_owners_checkout_now() {
    let Some(h) = harness(2, &[]) else { return };
    owner_and_child(&h, "o1", "c1").await;
    let owner = AgentId::from("o1");
    assert_eq!(h.runner.push_now(&owner).await, (FinalPush::Pushed, None));
    assert_eq!(
        h.runner.push_now(&AgentId::from("c1")).await,
        (FinalPush::Pushed, None)
    );
    assert_eq!(
        h.checkouts.pushes.lock().unwrap().as_slice(),
        [owner.clone(), owner.clone()]
    );
    assert_eq!(
        h.runner.push_now(&AgentId::from("nobody")).await,
        (FinalPush::Skipped, None)
    );
    h.checkouts
        .fail_pushes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (outcome, error) = h.runner.push_now(&owner).await;
    assert_eq!(outcome, FinalPush::Failed);
    assert!(
        error
            .as_deref()
            .unwrap_or_default()
            .contains("head refused the push"),
        "{error:?}"
    );
}

/// A stopped sharing agent's final stop pushes the shared checkout to the
/// owner's refs, not "skipped" for want of a checkout of its own.
#[tokio::test]
async fn a_stopped_sharers_final_stop_pushes_the_owners_checkout() {
    let Some(h) = harness(2, &[]) else { return };
    owner_and_child(&h, "o1", "c1").await;
    let child = AgentId::from("c1");
    h.runner.stop(&child).wait().await.unwrap();
    let pushes = h.checkouts.pushes.lock().unwrap().len();
    assert_eq!(
        h.runner.final_stop(&child).await,
        Some((StopOutcome::NotRunning, FinalPush::Pushed))
    );
    let all = h.checkouts.pushes.lock().unwrap().clone();
    assert_eq!(all.len(), pushes + 1);
    assert_eq!(all.last(), Some(&AgentId::from("o1")));
    assert!(h.storage.existing_agent_dir(&AgentId::from("o1")).is_some());
}

/// A push request that arrives while the owner's final stop pushes waits,
/// then is skipped: it never pushes a checkout being removed over the
/// final push.
#[tokio::test]
async fn a_push_request_during_the_owners_final_stop_is_skipped() {
    let Some(h) = harness(1, &[]) else { return };
    let owner = AgentId::from("o1");
    h.runner.launch(launch("o1")).await;
    wait_for(&h.runner, "started", started("o1")).await;
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));
    let stopping = tokio::spawn(h.runner.final_stop(&owner));
    entered_rx.await.unwrap();
    let request = {
        let runner = h.runner.clone();
        let owner = owner.clone();
        tokio::spawn(async move { runner.push_now(&owner).await })
    };
    release_tx.send(()).unwrap();
    assert_eq!(
        stopping.await.unwrap(),
        Some((StopOutcome::Stopped, FinalPush::Pushed))
    );
    assert_eq!(request.await.unwrap(), (FinalPush::Skipped, None));
    assert_eq!(h.checkouts.pushes.lock().unwrap().as_slice(), [owner]);
}

/// A sharing agent's provider gets its own private temp folder, in its
/// own agent directory, never the owner's; its final stop removes that
/// folder and leaves the owner's checkout.
#[tokio::test]
async fn a_sharing_agent_gets_its_own_temp_folder() {
    let Some(h) = harness(2, &["--dump-env"]) else {
        return;
    };
    h.runner.launch(launch("o1")).await;
    let owner_env = agent_env(&h.storage, "o1").await;
    let checkout = h.storage.agent_dir(&AgentId::from("o1")).unwrap();
    std::fs::remove_file(checkout.join("agent.env.json")).unwrap();
    h.runner.launch(sharing("c1", "o1")).await;
    // The child's provider runs in the owner's checkout, so its dump lands there.
    let child_env = agent_env(&h.storage, "o1").await;
    let child_tmp = checkout
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("c1")
        .join("tmp");
    assert_eq!(
        child_env.get("TMPDIR").and_then(Value::as_str),
        Some(child_tmp.to_string_lossy().as_ref())
    );
    assert_ne!(child_env.get("TMPDIR"), owner_env.get("TMPDIR"));
    assert!(child_tmp.is_dir());

    h.runner.final_stop(&AgentId::from("c1")).await.unwrap();
    assert!(!child_tmp.exists(), "removed with the sharing agent");
    assert!(checkout.is_dir(), "the owner's checkout stays");
}

/// An agent running in a workspace home checkout starts saved/one-off scripts
/// in that home checkout (honoring relative `cwd` and env), refuses escaping
/// `cwd`, and cannot start scripts after its final stop while the home stays.
#[cfg(unix)]
#[tokio::test]
async fn a_home_sharing_agent_runs_scripts_in_the_home_checkout() {
    use intent_core::node_link::{
        CheckoutOf, CheckoutOwner, HomeOpen, HomeOpenOutcome, HomeRef, LinkFrame, LinkId,
        PreparedCheckout, ScriptEnvVar, ScriptStartCommand, StopOutcome,
    };
    use intent_transport::node_link::LinkEvent;

    let Some(h) = harness(1, &[]) else { return };
    let ws = WorkspaceId::from("ws-1");
    let home_id = intent_core::HomeId::from("home-script-1");
    let home_ref = HomeRef {
        workspace_id: ws.clone(),
        home_id: home_id.clone(),
    };
    let reply = h
        .runner
        .home_open(HomeOpen {
            request_id: LinkId::new_v4(),
            workspace_id: ws.clone(),
            home_id: home_id.clone(),
            base_commit: "base".into(),
            repo_key: "repo".into(),
            checkout: PreparedCheckout::default(),
            restore: None,
        })
        .await;
    assert_eq!(reply.outcome, HomeOpenOutcome::Ready, "{reply:?}");
    let opened = h.runner.leased_home(&ws, &home_id).expect("home opened");
    let mut setup_done = opened.setup_done.subscribe();
    let _ = setup_done.wait_for(|done| *done).await;
    let home_worktree = intent_core::canonicalize(&opened.worktree).unwrap();
    std::fs::create_dir_all(home_worktree.join("sub")).unwrap();

    let agent = AgentId::from("a-home");
    let mut cmd = launch(&agent.0);
    cmd.workspace_id = ws.clone();
    cmd.checkout_of = Some(CheckoutOf::Home(home_ref.clone()));
    h.runner.launch(cmd).await;
    wait_for(&h.runner, "home agent started", started(&agent.0)).await;
    assert!(
        h.storage.existing_agent_dir(&agent).is_none(),
        "home-sharing agent has no per-agent checkout"
    );

    let link_dir = tempfile::tempdir().unwrap();
    let (link, mut head, _served) = crate::executor::test_link::bound_link(link_dir.path()).await;

    h.runner
        .script_start(
            &link,
            intent_core::nodes::NodeCounter(1),
            ScriptStartCommand {
                owner: agent.clone().into(),
                script_id: "s1".into(),
                spawn_id: "spawn-1".into(),
                command: "echo at:$(pwd -P):$HOME_SCRIPT_VAR; exit 5".into(),
                mode: intent_core::ScriptMode::Command,
                cwd: Some("sub".into()),
                env: vec![ScriptEnvVar {
                    key: "HOME_SCRIPT_VAR".into(),
                    value: "ok".into(),
                }],
                secret_env: vec![],
            },
        )
        .await;

    let mut saw_started = false;
    let mut output = String::new();
    let exited = loop {
        match tokio::time::timeout(wait(), head.events.recv())
            .await
            .expect("timed out waiting for home-agent script")
            .expect("link closed")
        {
            LinkEvent::Frame(LinkFrame::ScriptStarted(s)) if s.spawn_id == "spawn-1" => {
                assert_eq!(s.owner, CheckoutOwner::Agent(agent.clone()));
                saw_started = true;
            }
            LinkEvent::Frame(LinkFrame::ScriptOutput(o)) if o.spawn_id == "spawn-1" => {
                assert_eq!(o.owner, CheckoutOwner::Agent(agent.clone()));
                output.push_str(&o.data);
            }
            LinkEvent::Frame(LinkFrame::ScriptExited(e)) if e.spawn_id == "spawn-1" => {
                assert_eq!(e.owner, CheckoutOwner::Agent(agent.clone()));
                break e;
            }
            _ => {}
        }
    };
    assert!(saw_started, "scriptStarted must precede exit");
    assert!(
        output.contains(&format!("at:{}:ok", home_worktree.join("sub").display())),
        "script output did not run in home checkout sub dir: {output}"
    );
    assert_eq!(exited.exit_code, Some(5), "{exited:?}");
    assert_eq!(exited.error, None, "{exited:?}");

    // Escaping cwd is refused inside the home checkout.
    h.runner
        .script_start(
            &link,
            intent_core::nodes::NodeCounter(1),
            ScriptStartCommand {
                owner: agent.clone().into(),
                script_id: "s1".into(),
                spawn_id: "spawn-bad-cwd".into(),
                command: "echo nope".into(),
                mode: intent_core::ScriptMode::Command,
                cwd: Some("../outside".into()),
                env: vec![],
                secret_env: vec![],
            },
        )
        .await;
    let bad_cwd = loop {
        if let LinkEvent::Frame(LinkFrame::ScriptExited(e)) =
            tokio::time::timeout(wait(), head.events.recv())
                .await
                .expect("timed out waiting for bad-cwd refusal")
                .expect("link closed")
        {
            if e.spawn_id == "spawn-bad-cwd" {
                break e;
            }
        }
    };
    assert!(
        bad_cwd
            .error
            .as_deref()
            .is_some_and(|e| e.starts_with("node-script-invalid-cwd")),
        "{bad_cwd:?}"
    );

    // Final stop ends the agent and blocks further scripts while keeping the home checkout.
    let final_outcome = h.runner.final_stop(&agent).await.expect("final stop");
    assert_eq!(final_outcome.0, StopOutcome::Stopped);
    assert!(
        opened.worktree.is_dir(),
        "home checkout stays after agent final stop"
    );

    h.runner
        .script_start(
            &link,
            intent_core::nodes::NodeCounter(1),
            ScriptStartCommand {
                owner: agent.clone().into(),
                script_id: "s1".into(),
                spawn_id: "spawn-after-final".into(),
                command: "echo nope".into(),
                mode: intent_core::ScriptMode::Command,
                cwd: None,
                env: vec![],
                secret_env: vec![],
            },
        )
        .await;
    let refused = loop {
        if let LinkEvent::Frame(LinkFrame::ScriptExited(e)) =
            tokio::time::timeout(wait(), head.events.recv())
                .await
                .expect("timed out waiting for finalized refusal")
                .expect("link closed")
        {
            if e.spawn_id == "spawn-after-final" {
                break e;
            }
        }
    };
    assert!(
        refused
            .error
            .as_deref()
            .is_some_and(|e| e.starts_with("node-script-agent-unknown")),
        "{refused:?}"
    );
}

/// A home-sharing agent's script outlives its plain stop, keeps the workspace
/// home busy against idle purge, and is stopped and reaped by `home_stop`
/// before the home checkout is removed.
#[cfg(unix)]
#[tokio::test]
async fn a_stopped_home_sharers_script_blocks_idle_purge_and_ends_on_home_stop() {
    use intent_core::node_link::{
        CheckoutOf, HomeOpen, HomeOpenOutcome, HomeRef, HomeStop, HomeStopOutcome, HomeStopReason,
        LinkFrame, LinkId, PreparedCheckout, ScriptStartCommand,
    };
    use intent_transport::node_link::LinkEvent;

    let alive = |pid: i32| nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok();
    let Some(h) = harness(1, &[]) else { return };
    let ws = WorkspaceId::from("ws-1");
    let home_id = intent_core::HomeId::from("home-script-lifecycle");
    let home_ref = HomeRef {
        workspace_id: ws.clone(),
        home_id: home_id.clone(),
    };
    let reply = h
        .runner
        .home_open(HomeOpen {
            request_id: LinkId::new_v4(),
            workspace_id: ws.clone(),
            home_id: home_id.clone(),
            base_commit: "base".into(),
            repo_key: "repo".into(),
            checkout: PreparedCheckout::default(),
            restore: None,
        })
        .await;
    assert_eq!(reply.outcome, HomeOpenOutcome::Ready, "{reply:?}");
    let opened = h.runner.leased_home(&ws, &home_id).expect("home opened");
    let mut setup_done = opened.setup_done.subscribe();
    let _ = setup_done.wait_for(|done| *done).await;
    let checkout = opened.worktree.clone();

    let agent = AgentId::from("a-home-stop");
    let mut cmd = launch(&agent.0);
    cmd.workspace_id = ws.clone();
    cmd.checkout_of = Some(CheckoutOf::Home(home_ref.clone()));
    h.runner.launch(cmd).await;
    wait_for(&h.runner, "home agent started", started(&agent.0)).await;

    let link_dir = tempfile::tempdir().unwrap();
    let (link, mut head, _served) = crate::executor::test_link::bound_link(link_dir.path()).await;

    h.runner
        .script_start(
            &link,
            intent_core::nodes::NodeCounter(1),
            ScriptStartCommand {
                owner: agent.clone().into(),
                script_id: "s1".into(),
                spawn_id: "spawn-1".into(),
                command: "while :; do sleep 1; done".into(),
                mode: intent_core::ScriptMode::Command,
                cwd: None,
                env: vec![],
                secret_env: vec![],
            },
        )
        .await;
    let pid = loop {
        match tokio::time::timeout(wait(), head.events.recv())
            .await
            .expect("timed out waiting for scriptStarted")
            .expect("link closed")
        {
            LinkEvent::Frame(LinkFrame::ScriptStarted(started)) => {
                break i32::try_from(started.pid).unwrap();
            }
            LinkEvent::Frame(LinkFrame::ScriptExited(exited)) => {
                panic!("script did not start: {exited:?}")
            }
            _ => {}
        }
    };

    // Plain stop ends only the provider; the script stays alive.
    h.runner.stop(&agent).wait().await.unwrap();
    assert!(
        alive(pid),
        "plain stop must not kill the home sharer's script"
    );

    // Running script keeps the home busy against idle purge.
    let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let cutoff = old + std::time::Duration::from_secs(86_400);
    h.checkouts.touch_home(&home_id, old);
    let report = h
        .runner
        .purge_idle_homes(cutoff, "2026-12-16T00:00:00Z")
        .await;
    assert_eq!(
        report.purged_homes, 0,
        "running script of plain-stopped home agent must block idle home purge"
    );
    assert!(
        checkout.is_dir(),
        "home checkout must stay while script runs"
    );
    assert!(alive(pid), "script must still run after skipped idle purge");

    // Home stop ends the plain-stopped home sharer's script before removing the checkout.
    let ack = h
        .runner
        .home_stop(HomeStop {
            stop_id: "stop-1".into(),
            workspace_id: ws,
            home_id,
            reason: HomeStopReason::Retired,
            orphaned_at: None,
        })
        .await
        .expect("home stop ack");
    assert_eq!(ack.outcome, HomeStopOutcome::Removed, "{ack:?}");
    assert!(
        !alive(pid),
        "home_stop left a plain-stopped home sharer's script running"
    );
    assert!(!checkout.exists(), "home checkout was removed");
}

/// A final stop arriving while a home-sharing agent's script is waiting for
/// its leased home to reopen cancels the pending start, finishes promptly
/// without waiting for the reopen, and prevents any late process from spawning
/// once the home reopens.
#[cfg(unix)]
#[tokio::test]
async fn final_stop_while_home_agent_script_waits_for_reopen_cancels_start() {
    use intent_core::node_link::{
        CheckoutOf, FinalPush, HomeOpen, HomeOpenOutcome, HomeRef, LinkFrame, LinkId,
        PreparedCheckout, ScriptStartCommand, StopOutcome,
    };
    use intent_transport::node_link::LinkEvent;

    let Some(h) = harness(1, &[]) else { return };
    let ws = WorkspaceId::from("ws-1");
    let home_id = intent_core::HomeId::from("home-reopen-final-stop");
    let home_ref = HomeRef {
        workspace_id: ws.clone(),
        home_id: home_id.clone(),
    };
    let reply = h
        .runner
        .home_open(HomeOpen {
            request_id: LinkId::new_v4(),
            workspace_id: ws.clone(),
            home_id: home_id.clone(),
            base_commit: "base".into(),
            repo_key: "repo".into(),
            checkout: PreparedCheckout::default(),
            restore: None,
        })
        .await;
    assert_eq!(reply.outcome, HomeOpenOutcome::Ready, "{reply:?}");
    let opened = h.runner.leased_home(&ws, &home_id).expect("home opened");
    let mut setup_done = opened.setup_done.subscribe();
    let _ = setup_done.wait_for(|done| *done).await;
    let checkout = opened.worktree.clone();

    let agent = AgentId::from("a-home-reopen");
    let mut cmd = launch(&agent.0);
    cmd.workspace_id = ws.clone();
    cmd.checkout_of = Some(CheckoutOf::Home(home_ref.clone()));
    h.runner.launch(cmd).await;
    wait_for(&h.runner, "home agent started", started(&agent.0)).await;
    h.runner.stop(&agent).wait().await.unwrap();

    // Mark the home leased-but-unopened so script_start takes the async reopen
    // path, and hold the home's lock to pause the reopen deterministically.
    lock(&h.runner.inner.homes).open.remove(&home_id);
    assert!(
        !h.runner.home_run_checkout_now(&home_ref),
        "home must require async reopen"
    );
    let hold_open = h.runner.inner.home_opens.lock(&home_id, "test").await;

    let link_dir = tempfile::tempdir().unwrap();
    let (link, mut head, _served) = crate::executor::test_link::bound_link(link_dir.path()).await;

    h.runner
        .script_start(
            &link,
            intent_core::nodes::NodeCounter(1),
            ScriptStartCommand {
                owner: agent.clone().into(),
                script_id: "s1".into(),
                spawn_id: "spawn-reopen".into(),
                command: "echo ran > ran.txt".into(),
                mode: intent_core::ScriptMode::Command,
                cwd: None,
                env: vec![],
                secret_env: vec![],
            },
        )
        .await;
    assert!(
        h.runner.inner.scripts.has_agent(&agent),
        "script start must be reserved while waiting for reopen"
    );

    // Final stop cancels the pending start without blocking on `home_opens`.
    let final_outcome = tokio::time::timeout(wait(), h.runner.final_stop(&agent))
        .await
        .expect("final_stop blocked on home reopen");
    assert_eq!(
        final_outcome,
        Some((StopOutcome::NotRunning, FinalPush::Skipped))
    );

    // Release the reopen lock: the continuation must refuse and spawn nothing.
    drop(hold_open);
    let exited = loop {
        match tokio::time::timeout(wait(), head.events.recv())
            .await
            .expect("timed out waiting for cancelled scriptExited")
            .expect("link closed")
        {
            LinkEvent::Frame(LinkFrame::ScriptStarted(started))
                if started.spawn_id == "spawn-reopen" =>
            {
                panic!("script started after final_stop: {started:?}");
            }
            LinkEvent::Frame(LinkFrame::ScriptExited(exited))
                if exited.spawn_id == "spawn-reopen" =>
            {
                break exited;
            }
            _ => {}
        }
    };
    assert_eq!(exited.exit_code, None, "{exited:?}");
    assert!(
        exited
            .error
            .as_deref()
            .is_some_and(|e| e.starts_with("node-script-not-running")),
        "{exited:?}"
    );
    assert!(
        !checkout.join("ran.txt").exists(),
        "cancelled script must not execute in the home checkout"
    );
    assert!(
        !h.runner.inner.scripts.has_agent(&agent),
        "no pending or running script may remain after cancellation"
    );
}
