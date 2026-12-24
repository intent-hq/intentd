//! A remote agent's script monitor (a machine-run monitor) is a waiting
//! reason, as a home-run monitor is: an idle remote agent holding one stays
//! watchable, its idle does not settle its parent's watch, and the monitor's
//! silent end (a cancel that wakes nobody) settles that watch.
//!
//! The machine link is a fake; everything else is the real runtime, driven
//! through public requests and `agent:idle` events through the completion
//! delivery loop.

use std::sync::Arc;
use std::time::Duration;

use intent_core::events::AGENT_IDLE;
use intent_core::node_link::SCRIPT_PROTOCOL;
use intent_core::placement::{AgentPlacement, PlatformAvailability};
use intent_core::remote_launch::{RemoteLaunchNeeds, RemoteLaunchRequest, RemotePlacementView};
use intent_core::{
    with_caller, AgentCreateExtra, AgentId, AgentStatus, BoxFuture, Caller, Result,
    ScriptCreateParams, ScriptMode, WorkspaceApi, WorkspaceId,
};
use intent_services::feature_api::feature_ports::{
    MachineScriptLink, RemoteLaunchPort, RemoteRuntime, UnavailableRemoteLaunch,
};
use intent_services::feature_api::test_support::fixtures::{
    test_registry_with_default_provider, workspace, TempDb,
};
use intent_services::feature_api::{EventBus, Services};
use intent_store::Store;
use serde_json::{json, Value};
use tokio::time::timeout;

use crate::runtime::RuntimeStateExt as _;
use crate::script_monitor::ScriptMonitorExt as _;
use crate::script_ops::machine_runs::RunPlace;

fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(5))
}

/// Every agent's machine is "mac", reachable, and swallows script frames.
struct FakeMachine(UnavailableRemoteLaunch);

impl RemoteLaunchPort for FakeMachine {
    fn placements<'a>(&'a self, svc: &'a Services) -> BoxFuture<'a, Result<PlatformAvailability>> {
        self.0.placements(svc)
    }
    fn placement_help<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a intent_core::WorkspaceId,
        render: intent_core::machine_selection::PlacementHelpRenderer,
    ) -> BoxFuture<'a, Option<String>> {
        self.0.placement_help(svc, workspace_id, render)
    }
    fn admit<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        placement: &'a AgentPlacement,
        needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, Result<RemotePlacementView>> {
        self.0.admit(svc, workspace_id, placement, needs)
    }
    fn launch<'a>(
        &'a self,
        svc: &'a Services,
        request: RemoteLaunchRequest,
    ) -> BoxFuture<'a, Result<()>> {
        self.0.launch(svc, request)
    }
    fn runtime<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Result<Arc<RemoteRuntime>>> {
        self.0.runtime(svc, agent_id)
    }
    fn machine_script_link<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Result<MachineScriptLink>> {
        Box::pin(async {
            Ok(MachineScriptLink {
                node_id: "mac".into(),
                protocol: SCRIPT_PROTOCOL,
                machine_name: "Mac".into(),
                machine_version: env!("CARGO_PKG_VERSION").into(),
                send: Arc::new(|_frame| Box::pin(async { Ok(()) })),
            })
        })
    }
}

struct Harness {
    tmp: TempDb,
    svc: Services,
    bus: EventBus,
    ws: WorkspaceId,
    parent: AgentId,
    remote: AgentId,
    monitor_id: String,
    _delivery: tokio::task::JoinHandle<()>,
}

async fn agent(svc: &Services, ws: &WorkspaceId, name: &str) -> AgentId {
    let created = svc
        .agent_create(
            ws.clone(),
            Some(name.into()),
            None,
            None,
            None,
            None,
            AgentCreateExtra::default(),
        )
        .await
        .expect("agent.create");
    AgentId::from(created["agent"]["id"].as_str().expect("agent id"))
}

fn as_agent<F: std::future::Future>(
    agent: &AgentId,
    f: F,
) -> impl std::future::Future<Output = F::Output> {
    with_caller(
        Caller::Agent {
            agent_id: agent.clone(),
        },
        f,
    )
}

async fn messages(svc: &Services, agent: &AgentId) -> usize {
    svc.store()
        .get_agent_session_with_transcript(agent)
        .await
        .expect("session")
        .messages
        .len()
}

impl Harness {
    /// A parent and its idle remote child, whose machine run of "Mac tests"
    /// is under an active monitor.
    async fn new() -> Self {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws = WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let bus = EventBus::new(store.clone());
        let svc = crate::test_runtime::with_runtime(Services::new_repository_fixture(
            store,
            intent_core::FileSecretStore::with_path(tmp.path.with_extension("secrets")),
            None,
        ))
        .with_settings_registry(test_registry_with_default_provider(&tmp))
        .with_event_bus(bus.clone())
        .with_remote_launch_port(Arc::new(FakeMachine(UnavailableRemoteLaunch)));
        let parent = agent(&svc, &ws, "Parent").await;
        let remote = agent(&svc, &ws, "Mac test runner").await;
        let delivery = svc.spawn_completion_job_runner_for_test().unwrap();

        let script = svc
            .script_create(
                ws.clone(),
                ScriptCreateParams {
                    name: "Mac tests".into(),
                    command: "make test".into(),
                    mode: ScriptMode::Command,
                    ..Default::default()
                },
            )
            .await
            .expect("script.create");
        let script_id = script["id"].as_str().expect("script id").to_owned();
        let def = svc
            .store()
            .get_script_in_workspace(&ws, &script_id)
            .await
            .expect("read script")
            .expect("script");
        let place = RunPlace {
            workspace_id: ws.clone(),
            script_id,
            agent_id: remote.clone(),
        };
        let mgr = svc.script_manager();
        let runs = mgr.machine_runs().expect("machine runs");
        runs.start(&place, &def, None)
            .await
            .expect("machine run starts");
        let reply = runs
            .monitor(&place, &json!({ "ttlMs": 600_000 }))
            .await
            .expect("machine monitor");
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["monitor"]["remoteAgentId"], remote.as_str());
        let monitor_id = reply["monitor"]["monitorId"]
            .as_str()
            .expect("monitor id")
            .to_owned();

        // The remote agent's turn ended: it is idle, holding only the monitor.
        let mut session = svc
            .store()
            .get_agent_session_with_transcript(&remote)
            .await
            .expect("remote session");
        session.parent_agent_id = Some(parent.clone());
        session.status = AgentStatus::RuntimeIdle;
        svc.store()
            .update_agent_session(&ws, &session)
            .await
            .expect("mark remote idle");

        Self {
            tmp,
            svc,
            bus,
            ws,
            parent,
            remote,
            monitor_id,
            _delivery: delivery,
        }
    }

    async fn watch(&self, caller: &AgentId, target: &AgentId) -> Result<Value> {
        as_agent(
            caller,
            self.svc
                .agent_watch(self.ws.clone(), caller.clone(), target.clone()),
        )
        .await
    }

    async fn idle(&self, agent: &AgentId, data: Value) {
        self.svc
            .publish_agent_event_for_test(&self.ws, agent, AGENT_IDLE, data)
            .await;
    }

    /// The remote agent's turn-end idle, annotated as the emit sites do.
    async fn remote_idles(&self) {
        let mut data = json!({ "agentId": self.remote });
        self.svc
            .annotate_waiting_on_script_monitors(&self.remote, &mut data)
            .await;
        assert_eq!(
            data["waitingOnScriptMonitors"][0]["monitorId"], self.monitor_id,
            "the idle names the machine-run monitor: {data}"
        );
        self.idle(&self.remote, data).await;
    }

    /// Fence the `completion.child` job for `self.remote`: returns once the
    /// remote child's completion job row has finished and cleared.
    async fn settle(&self) {
        timeout(wait(), async {
            while self
                .svc
                .store()
                .job_status(intent_store::COMPLETION_CHILD_JOB_KIND, &self.remote.0)
                .await
                .unwrap()
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("remote completion.child job finished");
    }

    /// The parent's live watches on the remote agent.
    async fn parent_watches(&self) -> usize {
        let response = as_agent(
            &self.parent,
            self.svc
                .agent_get_subscriptions(self.ws.clone(), self.parent.clone()),
        )
        .await
        .expect("agent.getSubscriptions");
        response["subscriptions"]
            .as_array()
            .expect("subscriptions array")
            .iter()
            .filter(|entry| entry["actorIds"] == json!([self.remote.as_str()]))
            .count()
    }
}

/// The "Full-pill taps" incident: an idle remote agent waiting on its Mac
/// test run was refused as "idle with nothing pending", and its idle settled
/// the parent's watch as completed.
#[intent_test_macros::daemon_test]
async fn an_idle_remote_agent_with_a_script_monitor_stays_watchable_and_unsettled() {
    let h = Harness::new().await;

    h.watch(&h.parent, &h.remote)
        .await
        .expect("an idle remote agent with a script monitor is watchable");
    h.remote_idles().await;
    h.settle().await;

    assert_eq!(h.parent_watches().await, 1, "the watch stays armed");
    assert_eq!(
        messages(&h.svc, &h.parent).await,
        0,
        "a script-monitor-only wait sends no advisory"
    );
    // Re-watching the still-waiting agent is accepted too.
    h.watch(&h.parent, &h.remote)
        .await
        .expect("still watchable while it waits");
}

/// A machine-run monitor cancelled without a wake (the app's cancel) is the
/// remote agent's last waiting reason: the deferred watch settles then, as a
/// home-run monitor's silent cancel settles it.
#[intent_test_macros::daemon_test]
async fn a_silently_cancelled_remote_script_monitor_settles_the_parents_watch() {
    let h = Harness::new().await;

    h.watch(&h.parent, &h.remote)
        .await
        .expect("watch the remote agent");
    h.remote_idles().await;
    h.settle().await;
    assert_eq!(h.parent_watches().await, 1);
    let advised = messages(&h.svc, &h.parent).await;

    let cancelled = h
        .svc
        .script_monitor_cancel(h.ws.clone(), h.monitor_id.clone(), None, false)
        .await
        .expect("scriptMonitor.cancel");
    assert_eq!(cancelled["ok"], true, "{cancelled}");
    assert!(
        h.svc
            .active_script_monitors_for_agent(&h.remote)
            .await
            .is_empty(),
        "the machine-run monitor ended"
    );

    timeout(wait(), async {
        while h.parent_watches().await != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the silent cancel settles the parent's watch");
    assert_eq!(
        messages(&h.svc, &h.parent).await,
        advised + 1,
        "one completion wake"
    );
}

/// A remote agent's forwarded start is attributed to that remote agent; the
/// app's restart of the same machine run (`remoteAgentId`) to the user.
#[intent_test_macros::daemon_test]
async fn machine_runs_record_the_remote_agent_and_a_user_restart() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws)).await.expect("ws");
    let svc = crate::test_runtime::with_runtime(Services::new_repository_fixture(
        store,
        intent_core::FileSecretStore::with_path(tmp.path.with_extension("secrets")),
        None,
    ))
    .with_settings_registry(test_registry_with_default_provider(&tmp))
    .with_remote_launch_port(Arc::new(FakeMachine(UnavailableRemoteLaunch)));
    let remote = agent(&svc, &ws, "Mac runner").await;
    let script = svc
        .script_create(
            ws.clone(),
            ScriptCreateParams {
                name: "Mac tests".into(),
                command: "make test".into(),
                mode: ScriptMode::Command,
                ..Default::default()
            },
        )
        .await
        .expect("script.create");
    let script_id = script["id"].as_str().expect("script id").to_owned();
    let caller = intent_services::feature_api::feature_ports::RemoteScriptCaller {
        workspace_id: ws.clone(),
        agent_id: remote.clone(),
        node_id: "mac".into(),
        secret_requests_effective: true,
    };
    let started = crate::remote_scripts::remote_call(
        &svc,
        caller,
        "script.start",
        json!({ "scriptId": script_id }),
        Duration::from_secs(30),
    )
    .await
    .expect("remote start");
    assert_eq!(
        started["startedBy"],
        json!({ "kind": "agent", "agentId": remote.as_str() }),
        "{started}"
    );

    // Lose the run so the restart does not wait on an unacknowledged stop.
    let runs_mgr = svc.script_manager();
    let runs = runs_mgr.machine_runs().expect("machine runs");
    runs.link_lost("mac", "test").await;
    let owner = Caller::Wire {
        principal_id: svc.store().get_primary_principal().await.unwrap().id,
        host_role: intent_core::HostRole::Owner,
    };
    let restarted = with_caller(
        owner,
        crate::remote_scripts::machine_run_call(
            &svc,
            ws.clone(),
            "restart",
            json!({ "remoteAgentId": remote.as_str(), "scriptId": script_id }),
        ),
    )
    .await
    .expect("app restart");
    assert_eq!(
        restarted["startedBy"],
        json!({ "kind": "user" }),
        "{restarted}"
    );
}

/// intent-hq/intent#10942: `Services::command_script_activity` includes live
/// command-mode machine runs (and stamps settlement when they end).
#[intent_test_macros::daemon_test]
async fn command_script_activity_includes_live_machine_runs() {
    let h = Harness::new().await;
    assert_eq!(
        h.svc.command_script_activity().in_flight,
        1,
        "live machine command run must count in command_script_activity"
    );
    let runs_mgr = h.svc.script_manager();
    let runs = runs_mgr.machine_runs().expect("machine runs");
    let before = std::time::Instant::now();
    runs.link_lost("mac", "remote-script-lost: test").await;
    let after = h.svc.command_script_activity();
    assert_eq!(after.in_flight, 0);
    assert!(
        after.last_settled_at.is_some_and(|at| at >= before),
        "settlement timestamp must be recorded: {after:?}"
    );
}

/// `Workspace.scriptsRunning` (§5.1) and `workspace:scriptsRunning-changed`
/// reflect live command-mode machine runs, while service-mode machine runs
/// never set it.
#[intent_test_macros::daemon_test]
async fn workspace_scripts_running_tracks_live_command_machine_runs() {
    let h = Harness::new().await;
    let ws = h
        .svc
        .get_workspace(h.ws.clone())
        .await
        .expect("get_workspace while command machine run is live");
    assert!(
        ws.scripts_running,
        "live command machine run must set Workspace.scriptsRunning"
    );

    let mut rx = h
        .bus
        .subscribe(intent_services::SubscriptionFilter::default());
    let runs_mgr = h.svc.script_manager();
    let runs = runs_mgr.machine_runs().expect("machine runs");
    runs.link_lost("mac", "remote-script-lost: test").await;

    let ws_after = h
        .svc
        .get_workspace(h.ws.clone())
        .await
        .expect("get_workspace after machine run ends");
    assert!(
        !ws_after.scripts_running,
        "Workspace.scriptsRunning must clear once command machine run settles"
    );

    let mut saw_false = false;
    while let Ok(Some(batch)) = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_millis(200)),
        rx.recv(),
    )
    .await
    {
        if batch.iter().any(|event| {
            event.event_type == intent_core::events::WORKSPACE_SCRIPTS_RUNNING_CHANGED
                && event.workspace_id == h.ws
                && event.data["scriptsRunning"] == json!(false)
        }) {
            saw_false = true;
            break;
        }
    }
    assert!(
        saw_false,
        "ending a live command machine run must emit workspace:scriptsRunning-changed(false)"
    );

    // A service-mode machine run never sets Workspace.scriptsRunning.
    let service = h
        .svc
        .script_create(
            h.ws.clone(),
            ScriptCreateParams {
                name: "Mac service".into(),
                command: "python keeper.py".into(),
                mode: ScriptMode::Service,
                ..Default::default()
            },
        )
        .await
        .expect("script.create service");
    let service_id = service["id"].as_str().expect("service id").to_owned();
    let def = h
        .svc
        .store()
        .get_script_in_workspace(&h.ws, &service_id)
        .await
        .expect("read service")
        .expect("service def");
    runs.start(
        &RunPlace {
            workspace_id: h.ws.clone(),
            script_id: service_id,
            agent_id: h.remote.clone(),
        },
        &def,
        None,
    )
    .await
    .expect("service machine run starts");

    let ws_service = h
        .svc
        .get_workspace(h.ws.clone())
        .await
        .expect("get_workspace with live service machine run");
    assert!(
        !ws_service.scripts_running,
        "service-mode machine run must not set Workspace.scriptsRunning"
    );

    // Starting a new command-mode machine run emits workspace:scriptsRunning-changed(true),
    // while the service run above emitted no scriptsRunning transition.
    let cmd2 = h
        .svc
        .script_create(
            h.ws.clone(),
            ScriptCreateParams {
                name: "Mac build".into(),
                command: "cargo build".into(),
                mode: ScriptMode::Command,
                ..Default::default()
            },
        )
        .await
        .expect("script.create second command");
    let cmd2_id = cmd2["id"].as_str().expect("cmd2 id").to_owned();
    let cmd2_def = h
        .svc
        .store()
        .get_script_in_workspace(&h.ws, &cmd2_id)
        .await
        .expect("read cmd2")
        .expect("cmd2 def");
    runs.start(
        &RunPlace {
            workspace_id: h.ws.clone(),
            script_id: cmd2_id,
            agent_id: h.remote.clone(),
        },
        &cmd2_def,
        None,
    )
    .await
    .expect("second command machine run starts");

    let mut saw_true = false;
    while let Ok(Some(batch)) = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_millis(200)),
        rx.recv(),
    )
    .await
    {
        if batch.iter().any(|event| {
            event.event_type == intent_core::events::WORKSPACE_SCRIPTS_RUNNING_CHANGED
                && event.workspace_id == h.ws
                && event.data["scriptsRunning"] == json!(true)
        }) {
            saw_true = true;
            break;
        }
    }
    assert!(
        saw_true,
        "starting a live command machine run must emit workspace:scriptsRunning-changed(true)"
    );
}

/// intent-hq/intent#10943: graceful shutdown (`shutdown_pty_sessions`) persists
/// active machine-run monitors into `script_notification_job`, and the
/// restarted daemon dispatches them to wake the remote agent with
/// `LOST_AT_DAEMON_STOP_ERROR` and structured `remoteAgentId`/`nodeId` metadata.
#[intent_test_macros::daemon_test]
async fn shutdown_persists_machine_run_monitor_wake_and_restart_dispatches_it() {
    let h = Harness::new().await;
    let (stopped, _) = h.svc.shutdown_pty_sessions().await;
    assert_eq!(stopped, 1, "live machine run stopped during shutdown");

    let jobs = h
        .svc
        .store()
        .script_notification_jobs()
        .await
        .expect("notification jobs");
    assert_eq!(jobs.len(), 1, "active machine monitor persisted as job");
    let job = &jobs[0];
    assert_eq!(job.wake_id, format!("script-monitor:{}", h.monitor_id));
    assert_eq!(job.agent_id, h.remote);
    assert_eq!(job.workspace_id, h.ws);
    assert_eq!(job.metadata["type"], "script_monitor_wake");
    assert_eq!(job.metadata["remoteAgentId"], h.remote.as_str());
    assert_eq!(job.metadata["nodeId"], "mac");
    assert_eq!(job.metadata["result"]["outcome"], "interrupted");
    assert_eq!(job.metadata["result"]["exitCode"], -1);
    assert_eq!(
        job.metadata["result"]["error"],
        crate::script_ops::LOST_AT_DAEMON_STOP_ERROR
    );
    assert!(
        job.body
            .contains(crate::script_ops::LOST_AT_DAEMON_STOP_ERROR),
        "{}",
        job.body
    );

    // Simulate restart: attach a fresh Services + AgentManager over the same DB
    // and dispatch the persisted job.
    let restarted_store = Store::open(&h.tmp.path).await.expect("reopen store");
    let restarted_bus = EventBus::new(restarted_store.clone());
    let restarted_svc = crate::test_runtime::with_runtime(Services::new_repository_fixture(
        restarted_store,
        intent_core::FileSecretStore::with_path(h.tmp.path.with_extension("secrets")),
        None,
    ))
    .with_settings_registry(test_registry_with_default_provider(&h.tmp))
    .with_event_bus(restarted_bus.clone())
    .with_remote_launch_port(Arc::new(FakeMachine(UnavailableRemoteLaunch)));
    let manager = Arc::new(
        intent_services::feature_api::agent_manager::AgentManager::new(
            restarted_svc.clone(),
            Arc::new(intent_services::feature_api::agent_manager::BusEventSink::new(restarted_bus)),
            4,
        ),
    );
    restarted_svc.attach_agent_manager(&manager);

    let before_messages = messages(&restarted_svc, &h.remote).await;
    restarted_svc
        .dispatch_script_notification(job)
        .await
        .expect("dispatch persisted machine-run wake");

    assert_eq!(
        messages(&restarted_svc, &h.remote).await,
        before_messages + 1,
        "remote agent must receive the lost-monitor wake after restart"
    );
    assert!(
        restarted_svc
            .store()
            .script_notification_jobs()
            .await
            .expect("jobs after dispatch")
            .is_empty(),
        "persisted machine-run job must be cleared after delivery"
    );
}
