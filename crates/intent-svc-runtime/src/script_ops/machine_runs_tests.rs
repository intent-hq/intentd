//! Machine runs: a remote agent's run of a saved script on its machine,
//! driven over the executor link's script frames.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::node_link::{
    LinkFrame, ScriptExited, ScriptOutput, ScriptStartCommand, ScriptStarted,
};
use intent_core::{AgentId, Script, ScriptMode, ScriptPurpose, ScriptStatus, WorkspaceId};
use intent_services::feature_api::feature_ports::MachineScriptLink;

use super::{Hooks, MachineRuns, RunPlace};

#[derive(Default)]
struct Recorded {
    frames: Mutex<Vec<LinkFrame>>,
    changed: Mutex<Vec<String>>,
    wakes: Mutex<Vec<(AgentId, String, Option<serde_json::Value>)>>,
    monitor_events: Mutex<Vec<(String, serde_json::Value)>>,
    /// Wakes and monitor-ended re-checks, in call order.
    order: Mutex<Vec<&'static str>>,
    unreachable: std::sync::atomic::AtomicBool,
    protocol: std::sync::atomic::AtomicU32,
    /// Link lookups so far; the lookup numbered `park_link` (1-based)
    /// holds at `link_pause`.
    link_calls: std::sync::atomic::AtomicU32,
    park_link: std::sync::atomic::AtomicU32,
    link_pause: Mutex<Option<Arc<intentd_test_support::PausePoint>>>,
}

fn hooks(rec: &Arc<Recorded>) -> Hooks {
    let links = rec.clone();
    let changed = rec.clone();
    let wakes = rec.clone();
    let monitors = rec.clone();
    let ended = rec.clone();
    Hooks {
        link: Arc::new(move |_agent| {
            let rec = links.clone();
            Box::pin(async move {
                // A real link lookup awaits the connector: let racing
                // callers interleave here.
                tokio::task::yield_now().await;
                let call = rec
                    .link_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    + 1;
                if call == rec.park_link.load(std::sync::atomic::Ordering::SeqCst) {
                    let pause = rec.link_pause.lock().unwrap().clone();
                    if let Some(pause) = pause {
                        pause.pause().await;
                    }
                }
                if rec.unreachable.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(intent_core::Error::Internal("machine-unreachable".into()));
                }
                let sender = rec.clone();
                let protocol = match rec.protocol.load(std::sync::atomic::Ordering::SeqCst) {
                    0 => 8,
                    p => p,
                };
                Ok(MachineScriptLink {
                    node_id: "mac".into(),
                    protocol,
                    machine_name: "Mac".into(),
                    machine_version: "0.11.0".into(),
                    send: Arc::new(move |frame| {
                        sender.frames.lock().unwrap().push(frame);
                        Box::pin(async { Ok(()) })
                    }),
                })
            })
        }),
        changed: Arc::new(move |_ws, script| {
            changed.changed.lock().unwrap().push(script);
            Box::pin(async {})
        }),
        wake: Arc::new(move |_ws, agent, content, metadata| {
            wakes.wakes.lock().unwrap().push((agent, content, metadata));
            wakes.order.lock().unwrap().push("wake");
            Box::pin(async {})
        }),
        monitor: Arc::new(move |_ws, kind, row| {
            monitors.monitor_events.lock().unwrap().push((kind, row));
            Box::pin(async {})
        }),
        ended: Arc::new(move |_agent| {
            ended.order.lock().unwrap().push("ended");
            Box::pin(async {})
        }),
        restart_backoff: Duration::from_millis(20),
        stop_wait: Duration::from_millis(500),
    }
}

fn ws() -> WorkspaceId {
    WorkspaceId::from("ws-1")
}

fn script(mode: ScriptMode, command: &str) -> Script {
    Script {
        purpose: ScriptPurpose::Saved,
        archived_at: None,
        last_run: None,
        id: "s1".into(),
        workspace_id: "ws-1".into(),
        name: "build".into(),
        command: command.into(),
        cwd: Some("web".into()),
        env: Some([("A".to_string(), "1".to_string())].into()),
        mode,
        category: None,
        source: "user".into(),
        auto_start: None,
        created_at: "t".into(),
        updated_at: None,
        remote_author: None,
        health_url: None,
        ready_pattern: None,
    }
}

fn place(agent: &AgentId) -> RunPlace {
    RunPlace {
        workspace_id: ws(),
        script_id: "s1".into(),
        agent_id: agent.clone(),
    }
}

fn last_start(rec: &Recorded) -> ScriptStartCommand {
    rec.frames
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find_map(|f| match f {
            LinkFrame::ScriptStart(s) => Some(s.clone()),
            _ => None,
        })
        .expect("a scriptStart was sent")
}

async fn frame(runs: &MachineRuns, frame: LinkFrame) {
    runs.on_frame("mac", frame).await;
}

fn started(start: &ScriptStartCommand) -> LinkFrame {
    LinkFrame::ScriptStarted(ScriptStarted {
        owner: start.owner.clone(),
        script_id: start.script_id.clone(),
        spawn_id: start.spawn_id.clone(),
        pid: 42,
    })
}

fn output(start: &ScriptStartCommand, seq: u64, data: &str) -> LinkFrame {
    LinkFrame::ScriptOutput(ScriptOutput {
        owner: start.owner.clone(),
        script_id: start.script_id.clone(),
        spawn_id: start.spawn_id.clone(),
        seq,
        data: data.into(),
    })
}

fn exited(start: &ScriptStartCommand, code: Option<i32>, error: Option<&str>) -> LinkFrame {
    LinkFrame::ScriptExited(ScriptExited {
        owner: start.owner.clone(),
        script_id: start.script_id.clone(),
        spawn_id: start.spawn_id.clone(),
        exit_code: code,
        error: error.map(str::to_owned),
        exit_reason: None,
    })
}

#[tokio::test]
async fn a_command_run_starts_on_the_machine_and_settles_from_its_frames() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let state = runs
        .start(&place(&agent), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap();
    assert_eq!(state.status, ScriptStatus::Starting);
    let start = last_start(&rec);
    assert_eq!(start.owner, agent.clone().into());
    assert_eq!(start.command, "make");
    assert_eq!(start.cwd.as_deref(), Some("web"));
    assert_eq!(start.env.len(), 1);
    assert_ne!(
        Some(start.spawn_id.clone()),
        state.run_id,
        "spawnId is not the runId"
    );

    frame(&runs, started(&start)).await;
    assert_eq!(
        runs.state(&place(&agent)).unwrap().status,
        ScriptStatus::Running
    );
    assert_eq!(runs.state(&place(&agent)).unwrap().pid, Some(42));
    frame(&runs, output(&start, 0, "hello\n")).await;
    frame(&runs, exited(&start, Some(2), None)).await;
    let state = runs.state(&place(&agent)).unwrap();
    assert_eq!(state.status, ScriptStatus::Exited);
    assert_eq!(state.exit_code, Some(2));
    let entries = runs.entries(&ws(), "s1");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["remoteAgentId"], agent.as_str());
    assert_eq!(entries[0]["nodeId"], "mac");
    assert_eq!(entries[0]["runtime"]["status"], "exited");
    assert_eq!(entries[0]["lastRun"]["outcome"], "failed");
    assert!(runs.output(&place(&agent)).unwrap().contains("hello"));
    assert!(
        rec.changed.lock().unwrap().len() >= 3,
        "each transition is published"
    );
}

/// intent-hq/intent#9809: a run the machine's memory limit killed reports
/// `memoryLimit` on its runtime and `lastRun`.
#[tokio::test]
async fn a_machine_run_killed_by_the_memory_limit_reports_why() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    frame(&runs, started(&start)).await;
    let mut killed = exited(&start, Some(137), None);
    if let LinkFrame::ScriptExited(exited) = &mut killed {
        exited.exit_reason = Some(intent_core::ExitReason::MemoryLimit);
    }
    frame(&runs, killed).await;
    let state = runs.state(&place(&agent)).unwrap();
    assert_eq!(
        state.exit_reason,
        Some(intent_core::ExitReason::MemoryLimit)
    );
    assert_eq!(
        state.error.as_deref(),
        Some("killed: workload memory limit")
    );
    let entries = runs.entries(&ws(), "s1");
    assert_eq!(entries[0]["runtime"]["exitReason"], "memoryLimit");
    assert_eq!(entries[0]["lastRun"]["exitReason"], "memoryLimit");
    assert_eq!(entries[0]["lastRun"]["outcome"], "failed");
}

#[tokio::test]
async fn frames_of_another_spawn_or_machine_are_ignored() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    let mut stale = start.clone();
    stale.spawn_id = "old".into();
    frame(&runs, exited(&stale, Some(0), None)).await;
    runs.on_frame("other-machine", exited(&start, Some(0), None))
        .await;
    assert_eq!(
        runs.state(&place(&agent)).unwrap().status,
        ScriptStatus::Starting
    );
}

#[tokio::test]
async fn a_service_that_exits_is_restarted_with_a_new_spawn_and_the_same_run() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let by = intent_core::ScriptStartedBy::Agent {
        agent_id: agent.clone(),
    };
    let first = runs
        .start(
            &place(&agent),
            &script(ScriptMode::Service, "serve"),
            Some(by.clone()),
        )
        .await
        .unwrap();
    let start = last_start(&rec);
    frame(&runs, started(&start)).await;
    frame(&runs, exited(&start, Some(1), None)).await;
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while last_start(&rec).spawn_id == start.spawn_id {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("restarted");
    let state = runs.state(&place(&agent)).unwrap();
    assert_eq!(state.run_id, first.run_id, "the runId spans restarts");
    assert_eq!(state.restart_count, 1);
    assert_eq!(state.started_by, Some(by), "the respawn keeps the starter");
}

#[tokio::test]
async fn stop_waits_for_the_ack_and_a_second_stop_dismisses_the_run() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Service, "serve"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    frame(&runs, started(&start)).await;
    let acker = {
        let runs = runs.clone();
        let rec = rec.clone();
        let start = start.clone();
        tokio::spawn(async move {
            loop {
                if rec
                    .frames
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|f| matches!(f, LinkFrame::ScriptStop(_)))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            runs.on_frame("mac", exited(&start, Some(143), None)).await;
        })
    };
    let stopped = runs.stop(&place(&agent)).await.unwrap();
    acker.await.unwrap();
    assert_eq!(stopped.status, ScriptStatus::Idle);
    assert_eq!(
        runs.entries(&ws(), "s1").len(),
        1,
        "the stopped run is still listed"
    );
    runs.stop(&place(&agent)).await.unwrap();
    assert!(
        runs.entries(&ws(), "s1").is_empty(),
        "a stop of a stopped run dismisses it"
    );
}

/// The archive's stop: only live runs of the workspace are listed and
/// stopped; a run that already ended keeps its entry and `lastRun`.
#[tokio::test]
async fn stop_live_stops_live_runs_and_keeps_ended_ones() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let (live, ended) = (AgentId::new(), AgentId::new());
    let def = script(ScriptMode::Command, "make");
    runs.start(&place(&ended), &def, None).await.unwrap();
    let start = last_start(&rec);
    frame(&runs, started(&start)).await;
    frame(&runs, exited(&start, Some(0), None)).await;
    runs.start(&place(&live), &def, None).await.unwrap();
    frame(&runs, started(&last_start(&rec))).await;

    assert_eq!(runs.live_in(&ws()), vec![place(&live)]);
    assert!(runs.live_in(&WorkspaceId::from("ws-2")).is_empty());
    assert!(runs
        .stop_live(&place(&ended), "archived")
        .await
        .unwrap()
        .is_none());
    // Unacknowledged: settled after the bounded wait.
    let stopped = runs
        .stop_live(&place(&live), "archived")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stopped.status, ScriptStatus::Idle);
    assert!(runs.live_in(&ws()).is_empty());
    let entries = runs.entries(&ws(), "s1");
    assert_eq!(entries.len(), 2, "{entries:?}");
    let kept = entries
        .iter()
        .find(|e| e["remoteAgentId"] == ended.as_str())
        .unwrap();
    assert_eq!(kept["lastRun"]["outcome"], "succeeded", "{kept}");
}

#[tokio::test]
async fn a_lost_link_settles_live_runs_and_monitors_wake_their_agent() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    frame(&runs, started(&start)).await;
    let monitor = runs
        .monitor(&place(&agent), &serde_json::json!({ "ttlMs": 60000 }))
        .await
        .unwrap();
    assert_eq!(monitor["monitor"]["remoteAgentId"], agent.as_str());
    assert_eq!(monitor["monitor"]["nodeId"], "mac");
    assert!(runs.live_on("mac"));
    runs.link_lost("mac", "remote-script-lost: the machine disconnected")
        .await;
    assert!(!runs.live_on("mac"));
    let state = runs.state(&place(&agent)).unwrap();
    assert_eq!(state.status, ScriptStatus::Exited);
    assert_eq!(state.exit_code, Some(-1));
    assert_eq!(
        state.error.as_deref(),
        Some("remote-script-lost: the machine disconnected")
    );
    assert_eq!(
        runs.entries(&ws(), "s1")[0]["lastRun"]["outcome"],
        "interrupted"
    );
    let wakes = rec.wakes.lock().unwrap();
    assert_eq!(wakes.len(), 1);
    assert_eq!(wakes[0].0, agent);
    assert!(wakes[0].1.contains("remote-script-lost"), "{}", wakes[0].1);
}

#[tokio::test]
async fn an_output_pattern_monitor_wakes_once_on_a_matching_line() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Service, "serve"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    runs.monitor(
        &place(&agent),
        &serde_json::json!({ "ttlMs": 60000, "outputPattern": "ready on \\d+" }),
    )
    .await
    .unwrap();
    frame(&runs, output(&start, 0, "booting\nready on 3000\n")).await;
    frame(&runs, output(&start, 1, "ready on 3001\n")).await;
    let wakes = rec.wakes.lock().unwrap();
    assert_eq!(wakes.len(), 1, "{wakes:?}");
    assert!(wakes[0].1.contains("ready on 3000"), "{}", wakes[0].1);
}

#[tokio::test]
async fn ending_an_agent_stops_its_runs_and_reports_unacknowledged_stops() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Service, "serve"), None)
        .await
        .unwrap();
    runs.monitor(&place(&agent), &serde_json::json!({ "ttlMs": 60000 }))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now()
        + intentd_test_support::test_timeout(Duration::from_millis(100));
    let acked = runs
        .end_agent(
            &agent,
            deadline,
            "remote-script-lost: the machine was removed",
        )
        .await;
    assert!(!acked, "nobody acknowledged the stop");
    // Nobody saw the run end: it is settled as lost with the lease end's
    // reason (an ordinary stop would end it idle and wake nobody).
    {
        let wakes = rec.wakes.lock().unwrap();
        assert_eq!(wakes.len(), 1, "{wakes:?}");
        assert!(
            wakes[0]
                .1
                .contains("exited with code -1: remote-script-lost: the machine was removed"),
            "{}",
            wakes[0].1
        );
    }
    assert!(rec
        .frames
        .lock()
        .unwrap()
        .iter()
        .any(|f| matches!(f, LinkFrame::ScriptStop(_))));
    assert!(
        runs.entries(&ws(), "s1").is_empty(),
        "its entries are dropped"
    );
    // No live run: nothing to wait for.
    assert!(runs.end_agent(&agent, deadline, "x").await);
}

#[tokio::test]
async fn changing_the_definition_cancels_and_drops_every_machine_run() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let a = AgentId::new();
    let b = AgentId::new();
    runs.start(&place(&a), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap();
    runs.start(&place(&b), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap();
    assert_eq!(runs.entries(&ws(), "s1").len(), 2);
    runs.cancel_script(&ws(), "s1", "script replaced").await;
    assert!(runs.entries(&ws(), "s1").is_empty());
    let stops = rec
        .frames
        .lock()
        .unwrap()
        .iter()
        .filter(|f| matches!(f, LinkFrame::ScriptStop(_)))
        .count();
    assert_eq!(stops, 2);
}

#[tokio::test]
async fn start_fails_when_the_machine_is_unreachable_or_too_old_for_a_restart() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    rec.unreachable
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let error = runs
        .start(&place(&agent), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("machine-unreachable"), "{error}");
    assert!(runs.entries(&ws(), "s1").is_empty());

    rec.unreachable
        .store(false, std::sync::atomic::Ordering::SeqCst);
    runs.start(&place(&agent), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    frame(&runs, exited(&start, Some(0), None)).await;
    rec.protocol.store(7, std::sync::atomic::Ordering::SeqCst);
    let error = runs
        .restart(&place(&agent), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("machine-update-required"),
        "{error}"
    );
    // A protocol 9 link still runs scripts.
    rec.protocol.store(9, std::sync::atomic::Ordering::SeqCst);
    runs.restart(&place(&agent), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap();
}

/// Review of intentd#3945: a run removed while a restart awaits the link
/// (here a stop of the ended run) is gone; the restart must not start a
/// fresh one on the machine.
#[tokio::test]
async fn a_restart_of_a_run_removed_during_the_link_lookup_starts_nothing() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let here = place(&agent);
    let def = script(ScriptMode::Command, "make");
    runs.start(&here, &def, None).await.unwrap();
    frame(&runs, exited(&last_start(&rec), Some(0), None)).await;

    // join! polls the restart first: it parks in the link lookup, then the
    // stop removes the ended run before the restart resumes.
    let (restarted, stopped) = tokio::join!(runs.restart(&here, &def, None), runs.stop(&here));
    stopped.unwrap();
    let error = restarted.unwrap_err();
    assert!(error.to_string().contains("has no machine run"), "{error}");
    assert!(runs.entries(&ws(), "s1").is_empty());
    assert_eq!(
        script_starts(&rec),
        1,
        "no new scriptStart after the removal"
    );
}

/// Review of intentd#3947: the restart's own start looks the link up again
/// (here after stopping the live run); a removal during that lookup must
/// not be undone by a fresh run either.
#[tokio::test]
async fn a_restart_of_a_run_removed_during_its_start_lookup_starts_nothing() {
    use std::sync::atomic::Ordering::SeqCst;
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let here = place(&agent);
    let def = script(ScriptMode::Command, "make");
    runs.start(&here, &def, None).await.unwrap();
    frame(&runs, started(&last_start(&rec))).await;
    // Lookups: 1 the first start, 2 the restart's check, 3 its start.
    let pause = intentd_test_support::PausePoint::new("restart's start link lookup");
    *rec.link_pause.lock().unwrap() = Some(pause.clone());
    rec.park_link.store(3, SeqCst);

    let mut restart = Box::pin(runs.restart(&here, &def, None));
    pause.reached(&mut restart).await;
    runs.stop(&here).await.unwrap();
    pause.release();
    let error = restart.await.unwrap_err();
    assert!(error.to_string().contains("has no machine run"), "{error}");
    assert!(runs.entries(&ws(), "s1").is_empty());
    assert_eq!(
        script_starts(&rec),
        1,
        "no new scriptStart after the removal"
    );
}

/// Review of intentd#3005: two starts of the same place racing across the
/// link lookup send one `scriptStart` and track one process.
#[tokio::test]
async fn concurrent_starts_of_one_place_send_one_script_start() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let def = script(ScriptMode::Service, "serve");
    let here = place(&agent);
    let (a, b) = tokio::join!(runs.start(&here, &def, None), runs.start(&here, &def, None));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.run_id, b.run_id, "both callers see the same run");
    let starts = rec
        .frames
        .lock()
        .unwrap()
        .iter()
        .filter(|f| matches!(f, LinkFrame::ScriptStart(_)))
        .count();
    assert_eq!(starts, 1);
}

/// Review of intentd#3005: a lease end for several agents sends every
/// script stop first and waits once, so an agent that never acknowledges
/// does not cost another agent its acknowledgement.
#[tokio::test]
async fn ending_several_agents_waits_once_for_all_their_stops() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let silent = AgentId::new();
    let prompt = AgentId::new();
    runs.start(&place(&silent), &script(ScriptMode::Service, "serve"), None)
        .await
        .unwrap();
    runs.start(&place(&prompt), &script(ScriptMode::Service, "serve"), None)
        .await
        .unwrap();
    // The machine acknowledges `prompt`'s stop as soon as it is sent.
    let acker = {
        let runs = runs.clone();
        let rec = rec.clone();
        let prompt = prompt.clone();
        tokio::spawn(async move {
            loop {
                let stop = rec.frames.lock().unwrap().iter().find_map(|f| match f {
                    LinkFrame::ScriptStop(s) if s.owner.agent() == Some(&prompt) => Some(s.clone()),
                    _ => None,
                });
                if let Some(stop) = stop {
                    runs.on_frame(
                        "mac",
                        LinkFrame::ScriptExited(ScriptExited {
                            owner: stop.owner,
                            script_id: stop.script_id,
                            spawn_id: stop.spawn_id,
                            exit_code: Some(143),
                            error: None,
                            exit_reason: None,
                        }),
                    )
                    .await;
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let deadline = tokio::time::Instant::now()
        + intentd_test_support::test_timeout(Duration::from_millis(300));
    let unacked = runs
        .end_agents(
            &[silent.clone(), prompt.clone()],
            deadline,
            "remote-script-lost: the machine was removed",
        )
        .await;
    acker.await.unwrap();
    assert_eq!(unacked, vec![silent]);
    assert!(runs.entries(&ws(), "s1").is_empty());
}

/// The bytes `value` takes on the wire.
fn wire_len(value: &serde_json::Value) -> usize {
    serde_json::to_string(value).unwrap().len()
}

/// Review of intentd#3005: a machine run's output replies follow the
/// "Bounded output reads" contract like the home run's: `script.output`
/// fits 480,000 JSON-escaped bytes under a `[showing last …]` header, and
/// `script.run` keeps the newest bytes with `outputTruncated: true`.
#[tokio::test]
async fn machine_run_output_replies_are_bounded() {
    // ASCII, and output that doubles when JSON-escaped.
    for (label, line) in [("ascii", "x".repeat(99)), ("escaped", "\"".repeat(99))] {
        let rec = Arc::new(Recorded::default());
        let runs = MachineRuns::new(hooks(&rec));
        let agent = AgentId::new();
        let def = script(ScriptMode::Command, "make");
        let here = place(&agent);
        let waiter = {
            let runs = runs.clone();
            let here = here.clone();
            let def = def.clone();
            tokio::spawn(async move {
                runs.run(
                    &here,
                    &def,
                    intentd_test_support::test_timeout(Duration::from_secs(10)),
                    10_000,
                    None,
                )
                .await
            })
        };
        let start = loop {
            let start = rec.frames.lock().unwrap().iter().find_map(|f| match f {
                LinkFrame::ScriptStart(s) => Some(s.clone()),
                _ => None,
            });
            if let Some(start) = start {
                break start;
            }
            tokio::task::yield_now().await;
        };
        // 5,000 lines of 100 bytes: within the 512 KiB the run keeps, over
        // the 480,000-byte reply budget (twice over once escaped).
        let chunk = format!("{line}\n").repeat(1000);
        for seq in 0..5 {
            frame(&runs, output(&start, seq, &chunk)).await;
        }
        frame(&runs, exited(&start, Some(0), None)).await;

        let reply = waiter.await.unwrap().unwrap();
        // The budget covers the output text; the reply's other members and
        // `script.output`'s header line ride on top, as for the home run.
        assert!(
            wire_len(&reply) <= 480_000 + 256,
            "{label}: script.run reply is {} bytes",
            wire_len(&reply)
        );
        assert_eq!(reply["outputTruncated"], true, "{label}");

        let text = runs.output_reply(&here, 10_000).unwrap();
        assert!(
            wire_len(&text) <= 480_000 + 256,
            "{label}: script.output is {} bytes",
            wire_len(&text)
        );
        let text = text.as_str().unwrap();
        assert!(
            text.starts_with("[showing last "),
            "{label}: {}",
            &text[..80]
        );
        assert!(text.contains("older output omitted"), "{label}");
    }
}

/// Review of intentd#3005: output without a newline (a progress bar, `yes |
/// tr -d '\n'`) keeps the run's output bounded instead of growing an
/// unfinished line without limit.
#[tokio::test]
async fn output_without_newlines_stays_bounded() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Service, "serve"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    let chunk = "y".repeat(64 * 1024);
    for seq in 0..20 {
        frame(&runs, output(&start, seq, &chunk)).await;
    }
    let kept = runs.output(&place(&agent)).unwrap();
    assert!(
        kept.len() <= 512 * 1024 + 64 * 1024,
        "kept {} bytes of 1.25 MiB without a newline",
        kept.len()
    );
}

/// Review of intentd#3005: monitors match lines as the home run's do (one
/// line kept up to the shared decoder's bound, an oversized line counts but
/// cannot match), so a wake never carries a huge line.
#[tokio::test]
async fn a_monitor_wake_never_carries_a_huge_line() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Service, "serve"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    runs.monitor(
        &place(&agent),
        &serde_json::json!({ "ttlMs": 60000, "outputPattern": "needle" }),
    )
    .await
    .unwrap();
    let huge = format!("{}needle{}\n", "a".repeat(200_000), "b".repeat(200_000));
    frame(&runs, output(&start, 0, &huge)).await;
    frame(&runs, output(&start, 1, "short needle\n")).await;
    let wakes = rec.wakes.lock().unwrap();
    assert_eq!(wakes.len(), 1, "one wake");
    assert!(
        wakes[0].1.len() <= 4096 + 512,
        "wake text is {} bytes",
        wakes[0].1.len()
    );
    assert!(
        wakes[0].1.contains("short needle"),
        "{}",
        &wakes[0].1[..200.min(wakes[0].1.len())]
    );
}

/// Review of intentd#3005: like a home-run monitor, a machine run's monitor
/// checks the final line when the run exits without a trailing newline, so
/// `printf READY; exit` wakes with the match, not the exit.
#[tokio::test]
async fn a_final_line_without_a_newline_matches_before_the_exit() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    runs.monitor(
        &place(&agent),
        &serde_json::json!({ "ttlMs": 60000, "outputPattern": "READY" }),
    )
    .await
    .unwrap();
    frame(&runs, output(&start, 0, "READY")).await;
    frame(&runs, exited(&start, Some(0), None)).await;
    let wakes = rec.wakes.lock().unwrap();
    assert_eq!(wakes.len(), 1, "{wakes:?}");
    assert!(wakes[0].1.contains("output matched"), "{}", wakes[0].1);
    assert!(wakes[0].1.contains("READY"), "{}", wakes[0].1);
}

/// Review of intentd#3005: the final-line check runs only on the process's
/// real exit. A line cut off by a lost link is a stream gap, not EOF: the
/// monitor wakes with `remote-script-lost`, never a match on the fragment.
#[tokio::test]
async fn a_line_cut_off_by_a_lost_link_does_not_match() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Service, "serve"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    runs.monitor(
        &place(&agent),
        &serde_json::json!({ "ttlMs": 60000, "outputPattern": "Listening" }),
    )
    .await
    .unwrap();
    frame(&runs, output(&start, 0, "Listening on port 30")).await;
    runs.link_lost("mac", "remote-script-lost: the machine disconnected")
        .await;
    let wakes = rec.wakes.lock().unwrap();
    assert_eq!(wakes.len(), 1, "{wakes:?}");
    assert!(wakes[0].1.contains("remote-script-lost"), "{}", wakes[0].1);
    assert!(!wakes[0].1.contains("output matched"), "{}", wakes[0].1);
}

fn script_starts(rec: &Recorded) -> usize {
    rec.frames
        .lock()
        .unwrap()
        .iter()
        .filter(|f| matches!(f, LinkFrame::ScriptStart(_)))
        .count()
}

/// Docs K (final stop): the machine stops an agent's scripts itself during
/// a final stop (a retire sends no lease-end `scriptStop`), so once a final
/// stop is under way a service's exit settles it instead of restarting it.
#[tokio::test]
async fn a_service_ended_by_a_final_stop_is_not_restarted() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Service, "serve"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    frame(&runs, started(&start)).await;
    runs.final_stop_begun(&agent);
    frame(&runs, exited(&start, Some(143), None)).await;
    // timing-guard: longer than the 20 ms restart backoff, so a restart would have been sent
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(script_starts(&rec), 1, "no restart after a final stop");
    assert_ne!(
        runs.state(&place(&agent)).map(|s| s.status),
        Some(ScriptStatus::Restarting)
    );
}

/// Docs K (final stop): once the machine acknowledges an agent's final stop,
/// the backend settles that agent's machine runs it never saw end, as the
/// lease end settles them, without sending any frame.
#[tokio::test]
async fn a_final_stop_ack_settles_the_runs_never_seen_ending() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Service, "serve"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    frame(&runs, started(&start)).await;
    runs.monitor(&place(&agent), &serde_json::json!({ "ttlMs": 60000 }))
        .await
        .unwrap();
    let frames_before = rec.frames.lock().unwrap().len();
    runs.final_stop_acked(&agent, "remote-script-lost: the agent was stopped for good")
        .await;
    assert_eq!(
        rec.frames.lock().unwrap().len(),
        frames_before,
        "no frame sent"
    );
    assert!(
        runs.entries(&ws(), "s1").is_empty(),
        "its entries are dropped"
    );
    let wakes = rec.wakes.lock().unwrap();
    assert_eq!(wakes.len(), 1, "{wakes:?}");
    assert!(wakes[0].1.contains("remote-script-lost"), "{}", wakes[0].1);
}

/// Review of intentd#3005: a final stop that begins while a service waits
/// out its restart backoff fences that respawn: no new process starts after
/// the machine's cleanup began.
#[tokio::test]
async fn a_final_stop_fences_a_pending_service_respawn() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Service, "serve"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    frame(&runs, started(&start)).await;
    // The service exits on its own: a respawn is scheduled after the backoff.
    frame(&runs, exited(&start, Some(1), None)).await;
    assert_eq!(
        runs.state(&place(&agent)).map(|s| s.status),
        Some(ScriptStatus::Restarting)
    );
    runs.final_stop_begun(&agent);
    // timing-guard: longer than the 20 ms restart backoff, so the respawn has had its chance
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        script_starts(&rec),
        1,
        "no respawn after a final stop began"
    );
    assert_ne!(
        runs.state(&place(&agent)).map(|s| s.status),
        Some(ScriptStatus::Restarting)
    );
}

/// Review of intentd#3005: like the home run's, a monitor registered after
/// the run already finished is refused `run-finished` instead of returning
/// an active watch that could never wake.
#[tokio::test]
async fn a_monitor_on_a_finished_run_is_refused() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap();
    let start = last_start(&rec);
    frame(&runs, exited(&start, Some(0), None)).await;
    let reply = runs
        .monitor(&place(&agent), &serde_json::json!({ "ttlMs": 60000 }))
        .await
        .unwrap();
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["refused"], true, "{reply}");
    assert_eq!(reply["reason"], "run-finished", "{reply}");
    assert!(runs.monitors_of(&agent).is_empty());
}

/// Review of intentd#3005: stopping a run retires its monitor, and a
/// monitor only ever matches its own run's output, so a watch on run A
/// never wakes on run B after a restart.
#[tokio::test]
async fn a_stopped_runs_monitor_never_wakes_on_the_next_run() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let def = script(ScriptMode::Service, "serve");
    runs.start(&place(&agent), &def, None).await.unwrap();
    let a = last_start(&rec);
    frame(&runs, started(&a)).await;
    let reply = runs
        .monitor(
            &place(&agent),
            &serde_json::json!({ "ttlMs": 60000, "outputPattern": "ready" }),
        )
        .await
        .unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    // An acknowledged stop of run A.
    let acker = {
        let runs = runs.clone();
        let rec = rec.clone();
        let a = a.clone();
        tokio::spawn(async move {
            while !rec
                .frames
                .lock()
                .unwrap()
                .iter()
                .any(|f| matches!(f, LinkFrame::ScriptStop(_)))
            {
                tokio::task::yield_now().await;
            }
            runs.on_frame("mac", exited(&a, Some(143), None)).await;
        })
    };
    runs.stop(&place(&agent)).await.unwrap();
    acker.await.unwrap();
    assert!(
        runs.monitors_of(&agent).is_empty(),
        "run A's monitor is retired"
    );
    // Run B prints what run A's monitor waited for.
    runs.start(&place(&agent), &def, None).await.unwrap();
    let b = last_start(&rec);
    assert_ne!(a.spawn_id, b.spawn_id);
    frame(&runs, started(&b)).await;
    frame(&runs, output(&b, 0, "ready\n")).await;
    // Run A's monitor settled cancelled at its stop; it never matches run B.
    let wakes = rec.wakes.lock().unwrap();
    assert_eq!(wakes.len(), 1, "{wakes:?}");
    assert!(
        wakes[0].1.contains("was cancelled"),
        "run A's watch woke on run B: {wakes:?}"
    );
}

/// Stop `place`'s live run, acknowledging the machine's stop at once.
async fn stop_acked(runs: &MachineRuns, rec: &Arc<Recorded>, here: &RunPlace) {
    let acker = {
        let runs = runs.clone();
        let rec = rec.clone();
        tokio::spawn(async move {
            loop {
                let stop = rec
                    .frames
                    .lock()
                    .unwrap()
                    .iter()
                    .rev()
                    .find_map(|f| match f {
                        LinkFrame::ScriptStop(s) => Some(s.clone()),
                        _ => None,
                    });
                if let Some(stop) = stop {
                    runs.on_frame(
                        "mac",
                        LinkFrame::ScriptExited(ScriptExited {
                            owner: stop.owner,
                            script_id: stop.script_id,
                            spawn_id: stop.spawn_id,
                            exit_code: Some(143),
                            error: None,
                            exit_reason: None,
                        }),
                    )
                    .await;
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
    };
    runs.stop(here).await.unwrap();
    acker.await.unwrap();
}

/// Review of intentd#3005: as the home run's, a monitored run that is
/// stopped settles its monitor as cancelled and wakes its owner exactly
/// once; a manual restart does the same for the old run's monitor.
#[tokio::test]
async fn stopping_or_restarting_a_monitored_run_wakes_once_cancelled() {
    for restart in [false, true] {
        let rec = Arc::new(Recorded::default());
        let runs = MachineRuns::new(hooks(&rec));
        let agent = AgentId::new();
        let def = script(ScriptMode::Service, "serve");
        let here = place(&agent);
        runs.start(&here, &def, None).await.unwrap();
        frame(&runs, started(&last_start(&rec))).await;
        runs.monitor(&here, &serde_json::json!({ "ttlMs": 60000 }))
            .await
            .unwrap();
        if restart {
            let acker = {
                let runs = runs.clone();
                let rec = rec.clone();
                tokio::spawn(async move {
                    loop {
                        let stop = rec
                            .frames
                            .lock()
                            .unwrap()
                            .iter()
                            .rev()
                            .find_map(|f| match f {
                                LinkFrame::ScriptStop(s) => Some(s.clone()),
                                _ => None,
                            });
                        if let Some(stop) = stop {
                            runs.on_frame(
                                "mac",
                                LinkFrame::ScriptExited(ScriptExited {
                                    owner: stop.owner,
                                    script_id: stop.script_id,
                                    spawn_id: stop.spawn_id,
                                    exit_code: Some(143),
                                    error: None,
                                    exit_reason: None,
                                }),
                            )
                            .await;
                            return;
                        }
                        tokio::task::yield_now().await;
                    }
                })
            };
            runs.restart(&here, &def, None).await.unwrap();
            acker.await.unwrap();
        } else {
            stop_acked(&runs, &rec, &here).await;
        }
        let wakes = rec.wakes.lock().unwrap();
        assert_eq!(wakes.len(), 1, "restart={restart}: {wakes:?}");
        assert!(
            wakes[0].1.contains("cancelled"),
            "restart={restart}: {}",
            wakes[0].1
        );
    }
}

/// Review of intentd#3005: as on the home path, a `runId` that is not the
/// run's own is rejected `-32602` before the finished check.
#[tokio::test]
async fn a_stale_run_id_is_invalid_even_on_a_finished_run() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    runs.start(&place(&agent), &script(ScriptMode::Command, "make"), None)
        .await
        .unwrap();
    frame(&runs, exited(&last_start(&rec), Some(0), None)).await;
    let error = runs
        .monitor(
            &place(&agent),
            &serde_json::json!({ "ttlMs": 60000, "runId": "not-this-run" }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, intent_core::Error::InvalidParams(_)),
        "{error:?}"
    );
}

/// Review of intentd#3005: while an agent's final stop is under way no
/// start or restart of its machine runs sends a new process to the machine.
#[tokio::test]
async fn no_start_or_restart_while_a_final_stop_is_under_way() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let def = script(ScriptMode::Service, "serve");
    runs.start(&place(&agent), &def, None).await.unwrap();
    frame(&runs, started(&last_start(&rec))).await;
    runs.final_stop_begun(&agent);
    for result in [
        runs.restart(&place(&agent), &def, None).await,
        runs.start(&place(&agent), &def, None).await,
    ] {
        let error = result.unwrap_err();
        assert!(
            error.to_string().contains("remote-script-agent-ending"),
            "{error}"
        );
    }
    assert_eq!(script_starts(&rec), 1);
    runs.final_stop_acked(&agent, "remote-script-lost: the agent was stopped for good")
        .await;
    // The final stop is over: a later start (a reused id) is not refused.
    runs.start(&place(&agent), &def, None).await.unwrap();
    assert_eq!(script_starts(&rec), 2);
}

/// Review of intentd#3005: a lease end that leaves the final stop queued
/// (a failed `remoteMachines.remove`: stops unacknowledged) keeps refusing the
/// agent's scripts; only the final stop's ack (or its expiry) ends that.
#[tokio::test]
async fn a_failed_removal_keeps_refusing_until_the_final_stop_ends() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let def = script(ScriptMode::Command, "make");
    runs.final_stop_begun(&agent);
    let deadline =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_millis(50));
    runs.end_agents(
        std::slice::from_ref(&agent),
        deadline,
        "remote-script-lost: the machine was removed",
    )
    .await;
    let timeout = Duration::from_secs(1);
    for error in [
        runs.start(&place(&agent), &def, None).await.unwrap_err(),
        runs.restart(&place(&agent), &def, None).await.unwrap_err(),
        runs.run(&place(&agent), &def, timeout, 10, None)
            .await
            .unwrap_err(),
    ] {
        assert!(
            error.to_string().contains("remote-script-agent-ending"),
            "{error}"
        );
    }
    assert_eq!(script_starts(&rec), 0);
    runs.final_stop_acked(&agent, "remote-script-lost: the agent was stopped for good")
        .await;
    runs.start(&place(&agent), &def, None).await.unwrap();
    assert_eq!(script_starts(&rec), 1);
}

fn monitor_events(rec: &Recorded) -> Vec<(String, serde_json::Value)> {
    rec.monitor_events.lock().unwrap().clone()
}

/// Start `place`'s command run, mark it running and watch it with `options`;
/// returns the start frame and the monitor id.
async fn watched(
    runs: &MachineRuns,
    rec: &Arc<Recorded>,
    here: &RunPlace,
    mode: ScriptMode,
    options: serde_json::Value,
) -> (ScriptStartCommand, String) {
    runs.start(here, &script(mode, "make"), None).await.unwrap();
    let start = last_start(rec);
    frame(runs, started(&start)).await;
    let reply = runs.monitor(here, &options).await.unwrap();
    let id = reply["monitor"]["monitorId"].as_str().unwrap().to_owned();
    (start, id)
}

/// The workspace sees a machine-run monitor as it sees a home-run one: its
/// row (plus `remoteAgentId` and `nodeId`) in the list, `scriptMonitor:registered` on
/// registration, and a terminal event that clears it when the run ends.
#[tokio::test]
async fn a_machine_monitor_is_listed_and_published_until_its_run_ends() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let here = place(&agent);
    let (start, id) = watched(
        &runs,
        &rec,
        &here,
        ScriptMode::Command,
        serde_json::json!({ "ttlMs": 60000 }),
    )
    .await;

    let listed = runs.monitors_in(&ws(), None);
    assert_eq!(listed.len(), 1, "{listed:?}");
    let row = &listed[0];
    assert_eq!(row["monitorId"], id.as_str());
    assert_eq!(row["workspaceId"], "ws-1");
    assert_eq!(row["agentId"], agent.as_str());
    assert_eq!(row["scriptId"], "s1");
    assert_eq!(row["scriptName"], "build");
    assert_eq!(row["mode"], "command");
    assert_eq!(row["state"], "active");
    assert_eq!(
        row["runId"],
        runs.state(&here).unwrap().run_id.unwrap().as_str()
    );
    assert_eq!(row["remoteAgentId"], agent.as_str());
    assert_eq!(row["nodeId"], "mac");
    assert_eq!(runs.monitor_in(&ws(), &id).as_ref(), Some(row));
    assert!(runs
        .monitors_in(&WorkspaceId::from("other"), None)
        .is_empty());
    assert!(runs.monitors_in(&ws(), Some(&AgentId::new())).is_empty());
    let waiting = runs.waiting(Some(&ws()));
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[0].1, agent);
    assert_eq!(waiting[0].2["monitorId"], id.as_str());
    assert_eq!(waiting[0].2["scriptName"], "build");

    let events = monitor_events(&rec);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].0, "registered");
    assert_eq!(&events[0].1, row);

    frame(&runs, exited(&start, Some(0), None)).await;
    assert!(runs.monitors_in(&ws(), None).is_empty());
    assert!(runs.monitor_in(&ws(), &id).is_none());
    assert!(runs.waiting(None).is_empty());
    let events = monitor_events(&rec);
    assert_eq!(events.len(), 2, "{events:?}");
    let (kind, done) = &events[1];
    assert_eq!(kind, "completed");
    assert_eq!(done["monitorId"], id.as_str());
    assert_eq!(done["state"], "completed");
    assert_eq!(done["reason"], "finished");
    assert_eq!(done["result"]["outcome"], "succeeded");
    assert_eq!(done["result"]["exitCode"], 0);
    assert!(done["settledAt"].is_string(), "{done}");
    // The owner is still woken, told the machine by name.
    let wakes = rec.wakes.lock().unwrap();
    assert_eq!(wakes.len(), 1);
    assert_eq!(wakes[0].0, agent);
    assert!(
        wakes[0].1.contains("(machine run on Mac)"),
        "{}",
        wakes[0].1
    );
}

#[tokio::test]
async fn a_failed_or_lost_run_clears_its_monitor() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let failing = AgentId::new();
    let (start, _) = watched(
        &runs,
        &rec,
        &place(&failing),
        ScriptMode::Command,
        serde_json::json!({ "ttlMs": 60000 }),
    )
    .await;
    frame(&runs, exited(&start, Some(3), None)).await;
    let (kind, row) = monitor_events(&rec).pop().unwrap();
    assert_eq!(kind, "completed");
    assert_eq!(row["result"]["outcome"], "failed");
    assert_eq!(row["result"]["exitCode"], 3);

    let lost = AgentId::new();
    watched(
        &runs,
        &rec,
        &place(&lost),
        ScriptMode::Service,
        serde_json::json!({ "ttlMs": 60000 }),
    )
    .await;
    assert_eq!(runs.monitors_in(&ws(), None).len(), 1);
    runs.link_lost("mac", "remote-script-lost: the machine disconnected")
        .await;
    assert!(runs.monitors_in(&ws(), None).is_empty());
    let (kind, row) = monitor_events(&rec).pop().unwrap();
    assert_eq!(kind, "completed");
    assert_eq!(row["agentId"], lost.as_str());
    assert_eq!(row["result"]["outcome"], "interrupted");
    assert_eq!(
        row["result"]["error"],
        "remote-script-lost: the machine disconnected"
    );
    assert_eq!(rec.wakes.lock().unwrap().len(), 2, "both owners are woken");
}

#[tokio::test]
async fn a_matching_line_triggers_and_clears_the_monitor() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let (start, id) = watched(
        &runs,
        &rec,
        &place(&agent),
        ScriptMode::Service,
        serde_json::json!({ "ttlMs": 60000, "outputPattern": "ready" }),
    )
    .await;
    assert_eq!(runs.monitors_in(&ws(), None)[0]["outputPattern"], "ready");
    frame(&runs, output(&start, 0, "boot\nready\n")).await;
    assert!(runs.monitors_in(&ws(), None).is_empty());
    let (kind, row) = monitor_events(&rec).pop().unwrap();
    assert_eq!(kind, "triggered");
    assert_eq!(row["monitorId"], id.as_str());
    assert_eq!(row["reason"], "output-match");
    assert_eq!(row["trigger"]["matchedLine"], "ready");
    assert_eq!(row["trigger"]["observedLineCount"], 2);
    assert_eq!(rec.wakes.lock().unwrap().len(), 1);
}

/// `scriptMonitor.cancel` from the app: the monitor ends `cancelled`
/// without a wake and the run keeps going; `cancelRun` also stops the run.
#[tokio::test]
async fn the_app_cancels_a_machine_monitor_or_its_run() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let here = place(&agent);
    let (start, id) = watched(
        &runs,
        &rec,
        &here,
        ScriptMode::Service,
        serde_json::json!({ "ttlMs": 60000 }),
    )
    .await;
    assert!(
        runs.cancel_monitor(&ws(), &id, Some(&AgentId::new()), false)
            .await
            .unwrap()
            .is_none(),
        "another owner's id is unknown"
    );
    assert!(runs
        .cancel_monitor(&WorkspaceId::from("other"), &id, None, false)
        .await
        .unwrap()
        .is_none());
    let reply = runs
        .cancel_monitor(&ws(), &id, None, false)
        .await
        .unwrap()
        .expect("a machine monitor");
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["monitorId"], id.as_str());
    assert!(runs.monitors_in(&ws(), None).is_empty());
    let (kind, row) = monitor_events(&rec).pop().unwrap();
    assert_eq!(kind, "cancelled");
    assert_eq!(row["reason"], "unmonitored");
    assert!(rec.wakes.lock().unwrap().is_empty());
    assert_eq!(runs.state(&here).unwrap().status, ScriptStatus::Running);

    let again = runs
        .monitor(&here, &serde_json::json!({ "ttlMs": 60000 }))
        .await
        .unwrap();
    let id = again["monitor"]["monitorId"].as_str().unwrap().to_owned();
    let stopping = {
        let runs = runs.clone();
        let id = id.clone();
        tokio::spawn(async move { runs.cancel_monitor(&ws(), &id, None, true).await })
    };
    // The machine acknowledges the stop.
    timeout_until(|| {
        rec.frames
            .lock()
            .unwrap()
            .iter()
            .any(|f| matches!(f, LinkFrame::ScriptStop(_)))
    })
    .await;
    frame(&runs, exited(&start, None, None)).await;
    let reply = stopping.await.unwrap().unwrap().expect("a machine monitor");
    assert_eq!(reply["runStopped"], true);
    assert_eq!(runs.state(&here).unwrap().status, ScriptStatus::Idle);
    let (kind, row) = monitor_events(&rec).pop().unwrap();
    assert_eq!(kind, "completed");
    assert_eq!(row["monitorId"], id.as_str());
    assert_eq!(row["result"]["outcome"], "cancelled");
}

#[tokio::test]
async fn a_replaced_monitor_leaves_the_list() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let here = place(&agent);
    let (_, first) = watched(
        &runs,
        &rec,
        &here,
        ScriptMode::Service,
        serde_json::json!({ "ttlMs": 60000 }),
    )
    .await;
    let second = runs
        .monitor(
            &here,
            &serde_json::json!({ "ttlMs": 60000, "outputPattern": "x" }),
        )
        .await
        .unwrap();
    let listed = runs.monitors_in(&ws(), None);
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["monitorId"], second["monitor"]["monitorId"]);
    let events = monitor_events(&rec);
    let kinds: Vec<&str> = events.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(
        kinds,
        ["registered", "cancelled", "registered"],
        "{events:?}"
    );
    assert_eq!(events[1].1["monitorId"], first.as_str());
}

#[tokio::test(start_paused = true)]
async fn an_expired_monitor_leaves_the_list() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let (_, id) = watched(
        &runs,
        &rec,
        &place(&agent),
        ScriptMode::Service,
        serde_json::json!({ "ttlMs": 1000 }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(runs.monitors_in(&ws(), None).is_empty());
    let (kind, row) = monitor_events(&rec).pop().unwrap();
    assert_eq!(kind, "expired");
    assert_eq!(row["monitorId"], id.as_str());
    assert_eq!(row["reason"], "ttl-expired");
    // As a home-run monitor's expiry, the owner is told once.
    let wakes = rec.wakes.lock().unwrap();
    assert_eq!(wakes.len(), 1, "{wakes:?}");
    assert_eq!(wakes[0].0, agent);
    assert!(wakes[0].1.contains("expired"), "{}", wakes[0].1);
}

/// Review of intentd#3177: a lease end while a watched service waits out
/// its restart backoff settles the monitor too, not only drops the run.
#[tokio::test]
async fn a_lease_end_between_service_processes_settles_its_monitor() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let here = place(&agent);
    let (start, id) = watched(
        &runs,
        &rec,
        &here,
        ScriptMode::Service,
        serde_json::json!({ "ttlMs": 60000 }),
    )
    .await;
    frame(&runs, exited(&start, Some(1), None)).await;
    assert_eq!(runs.state(&here).unwrap().status, ScriptStatus::Restarting);
    runs.end_agents(
        std::slice::from_ref(&agent),
        tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_millis(100)),
        "remote-script-lost: the lease ended",
    )
    .await;
    assert!(runs.monitors_in(&ws(), None).is_empty());
    let (kind, row) = monitor_events(&rec).pop().unwrap();
    assert_eq!(kind, "completed", "{row}");
    assert_eq!(row["monitorId"], id.as_str());
    assert_eq!(row["result"]["outcome"], "interrupted");
    assert_eq!(rec.wakes.lock().unwrap().len(), 1);
}

async fn timeout_until(done: impl Fn() -> bool) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !done() {
                tokio::task::yield_now().await;
            }
        },
    )
    .await
    .expect("condition reached");
}

/// The wakes `rec` recorded, each with its card metadata.
fn card_wakes(rec: &Recorded) -> Vec<(String, serde_json::Value)> {
    rec.wakes
        .lock()
        .unwrap()
        .iter()
        .map(|(_, text, md)| (text.clone(), md.clone().expect("card metadata")))
        .collect()
}

/// A machine-run wake renders as a script-run card: it carries the home-run
/// wake's `script_monitor_wake` metadata plus `remoteAgentId` and `nodeId`,
/// keeps the text naming the machine for older clients, and is not a
/// durable monitor wake (the store-backed delivery gates skip it).
#[tokio::test]
async fn a_finished_machine_run_wakes_with_the_script_card_metadata() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let here = place(&agent);
    let (start, id) = watched(
        &runs,
        &rec,
        &here,
        ScriptMode::Command,
        serde_json::json!({ "ttlMs": 60000 }),
    )
    .await;
    let run_id = runs.state(&here).unwrap().run_id.unwrap();
    frame(&runs, exited(&start, Some(65), None)).await;

    assert_eq!(rec.wakes.lock().unwrap()[0].0, agent);
    let wakes = card_wakes(&rec);
    assert_eq!(wakes.len(), 1, "{wakes:?}");
    let (text, md) = &wakes[0];
    assert!(
        text.contains("Script \"build\" (machine run on Mac) exited with code 65"),
        "{text}"
    );
    let keys: std::collections::BTreeSet<&str> =
        md.as_object().unwrap().keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        std::collections::BTreeSet::from([
            "type",
            "source",
            "monitorId",
            "workspaceId",
            "agentId",
            "scriptId",
            "runId",
            "scriptName",
            "mode",
            "reason",
            "expiresAt",
            "settledAt",
            "result",
            "remoteAgentId",
            "nodeId",
        ]),
        "{md}"
    );
    assert_eq!(md["type"], "script_monitor_wake");
    assert_eq!(md["source"], "system");
    assert_eq!(md["monitorId"], id.as_str());
    assert_eq!(md["workspaceId"], "ws-1");
    assert_eq!(md["agentId"], agent.as_str());
    assert_eq!(md["scriptId"], "s1");
    assert_eq!(md["runId"], run_id.as_str());
    assert_eq!(md["scriptName"], "build");
    assert_eq!(md["mode"], "command");
    assert_eq!(md["reason"], "finished");
    assert_eq!(md["result"]["outcome"], "failed");
    assert_eq!(md["result"]["exitCode"], 65);
    assert_eq!(md["remoteAgentId"], agent.as_str());
    assert_eq!(md["nodeId"], "mac");
    assert!(
        md["expiresAt"].is_string() && md["settledAt"].is_string(),
        "{md}"
    );
    assert_eq!(
        intent_services::feature_api::feature_ports::monitor_id(Some(md)),
        None
    );
    assert_eq!(
        intent_services::feature_api::feature_ports::wake_id(Some(md)),
        None
    );
}

/// A match wakes with `output-match` and its trigger; a stop wakes with a
/// cancelled result, as a home-run monitor's cancel-run does.
#[tokio::test]
async fn match_and_stop_wakes_carry_their_card_reason() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let here = place(&agent);
    let (start, _) = watched(
        &runs,
        &rec,
        &here,
        ScriptMode::Service,
        serde_json::json!({ "ttlMs": 60000, "outputPattern": "ready" }),
    )
    .await;
    frame(&runs, output(&start, 0, "ready on 3000\n")).await;
    let wakes = card_wakes(&rec);
    assert_eq!(wakes.len(), 1, "{wakes:?}");
    let (text, md) = &wakes[0];
    assert!(
        text.contains("(machine run on Mac): output matched"),
        "{text}"
    );
    assert_eq!(md["reason"], "output-match", "{md}");
    assert_eq!(md["trigger"]["matchedLine"], "ready on 3000", "{md}");
    assert!(md.get("result").is_none(), "{md}");
    assert_eq!(md["remoteAgentId"], agent.as_str());

    runs.monitor(&here, &serde_json::json!({ "ttlMs": 60000 }))
        .await
        .unwrap();
    stop_acked(&runs, &rec, &here).await;
    let wakes = card_wakes(&rec);
    assert_eq!(wakes.len(), 2, "{wakes:?}");
    let (text, md) = &wakes[1];
    assert!(text.contains("was cancelled"), "{text}");
    assert_eq!(md["reason"], "finished", "{md}");
    assert_eq!(md["result"]["outcome"], "cancelled", "{md}");
    assert_eq!(md["nodeId"], "mac");
}

/// An expiry wake is a `ttl-expired` card: no result, the run goes on.
#[tokio::test(start_paused = true)]
async fn an_expiry_wake_carries_the_ttl_expired_card() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let (_, id) = watched(
        &runs,
        &rec,
        &place(&agent),
        ScriptMode::Service,
        serde_json::json!({ "ttlMs": 1000 }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let wakes = card_wakes(&rec);
    assert_eq!(wakes.len(), 1, "{wakes:?}");
    let (_, md) = &wakes[0];
    assert_eq!(md["type"], "script_monitor_wake");
    assert_eq!(md["monitorId"], id.as_str());
    assert_eq!(md["reason"], "ttl-expired", "{md}");
    assert!(md.get("result").is_none(), "{md}");
    assert!(md["runId"].is_string(), "{md}");
    assert_eq!(md["remoteAgentId"], agent.as_str());
    assert_eq!(md["nodeId"], "mac");
}

/// A monitor's end re-checks its owner's deferred completion once, after
/// any wake is queued; a replacement, or a run ending with no monitor,
/// re-checks nothing.
#[tokio::test]
async fn a_monitor_end_rechecks_its_owner_after_the_wake() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let order = |rec: &Recorded| rec.order.lock().unwrap().clone();
    let agent = AgentId::new();
    let here = place(&agent);
    let (start, _) = watched(
        &runs,
        &rec,
        &here,
        ScriptMode::Command,
        serde_json::json!({ "ttlMs": 60000 }),
    )
    .await;
    let watch = serde_json::json!({ "ttlMs": 60000 });
    let replacement = runs.monitor(&here, &watch).await.unwrap()["monitor"]["monitorId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        order(&rec).is_empty(),
        "a replacement keeps the agent waiting"
    );

    assert!(runs.unmonitor(&agent, &replacement).await);
    assert_eq!(order(&rec), ["ended"], "a silent cancel re-checks once");

    runs.monitor(&here, &watch).await.unwrap();
    frame(&runs, exited(&start, Some(0), None)).await;
    assert_eq!(
        order(&rec),
        ["ended", "wake", "ended"],
        "an exit re-checks after its wake"
    );

    let unwatched = AgentId::new();
    runs.start(
        &place(&unwatched),
        &script(ScriptMode::Command, "make"),
        None,
    )
    .await
    .unwrap();
    let other = last_start(&rec);
    frame(&runs, started(&other)).await;
    frame(&runs, exited(&other, Some(0), None)).await;
    assert_eq!(
        order(&rec).len(),
        3,
        "a run with no monitor re-checks nothing"
    );
}

/// intent-hq/intent#10942: `command_activity` counts live command-mode machine
/// runs (never services) and stamps `last_settled_at` when a live command run
/// exits, is stopped, loses its link, or is cancelled.
#[tokio::test]
async fn command_activity_counts_live_commands_and_stamps_settlement() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    assert_eq!(runs.command_activity().in_flight, 0);
    assert_eq!(runs.command_activity().last_settled_at, None);

    // A service run never counts as command activity.
    let svc_agent = AgentId::new();
    runs.start(
        &place(&svc_agent),
        &script(ScriptMode::Service, "dev"),
        None,
    )
    .await
    .unwrap();
    let svc_start = last_start(&rec);
    frame(&runs, started(&svc_start)).await;
    assert_eq!(runs.command_activity().in_flight, 0);

    // A live command run counts until it settles.
    let cmd_agent = AgentId::new();
    let cmd_place = place(&cmd_agent);
    runs.start(&cmd_place, &script(ScriptMode::Command, "test"), None)
        .await
        .unwrap();
    let cmd_start = last_start(&rec);
    assert_eq!(
        runs.command_activity().in_flight,
        1,
        "starting command counts"
    );
    frame(&runs, started(&cmd_start)).await;
    assert_eq!(
        runs.command_activity().in_flight,
        1,
        "running command counts"
    );

    let before_exit = std::time::Instant::now();
    frame(&runs, exited(&cmd_start, Some(0), None)).await;
    let after_exit = runs.command_activity();
    assert_eq!(after_exit.in_flight, 0);
    assert!(
        after_exit
            .last_settled_at
            .is_some_and(|at| at >= before_exit),
        "exit must stamp command_settled_at: {after_exit:?}"
    );

    // Link loss also settles command activity and advances the timestamp.
    runs.start(&cmd_place, &script(ScriptMode::Command, "test"), None)
        .await
        .unwrap();
    assert_eq!(runs.command_activity().in_flight, 1);
    runs.link_lost("mac", "remote-script-lost: disconnected")
        .await;
    let after_lost = runs.command_activity();
    assert_eq!(after_lost.in_flight, 0);
    assert!(after_lost.last_settled_at >= after_exit.last_settled_at);
}

/// intent-hq/intent#10943: once `shutdown_all` runs, `MachineRuns` refuses any
/// subsequent `start` or `monitor` admission so in-flight RPCs cannot insert
/// unstopped runs or unpersisted monitors before `rpc_limiter.drain()`.
#[tokio::test]
async fn shutdown_all_rejects_subsequent_start_and_monitor() {
    let rec = Arc::new(Recorded::default());
    let runs = MachineRuns::new(hooks(&rec));
    let agent = AgentId::new();
    let here = place(&agent);
    let (stopped, wakes) = runs.shutdown_all("daemon stopping").await;
    assert_eq!(stopped, 0);
    assert!(wakes.is_empty());

    let start_err = runs
        .start(&here, &script(ScriptMode::Command, "test"), None)
        .await
        .expect_err("start after shutdown_all must fail");
    assert!(
        start_err
            .to_string()
            .contains("remote-script-shutting-down"),
        "{start_err}"
    );

    let mon_err = runs
        .monitor(&here, &serde_json::json!({ "ttlMs": 60000 }))
        .await
        .expect_err("monitor after shutdown_all must fail");
    assert!(
        mon_err.to_string().contains("remote-script-shutting-down"),
        "{mon_err}"
    );
}
