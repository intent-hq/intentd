//! The actual manager queue/turn/interrupt/reap paths with no ACP connection,
//! child process, bridge or PID. Only the execution side is replaced.

use super::super::runtime::{Notifications, RuntimeHandle};
use super::*;
use intent_acp::session::{ActivityTracker, ContentBlock, PromptOutcome, StopReason};
use intent_core::agent_runtime::AgentRuntime;
use intent_core::BoxFuture;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::{Notify, Semaphore};

struct FakeRuntime {
    prompts: Mutex<Vec<(String, Vec<ContentBlock>)>>,
    entered: Notify,
    finish: Semaphore,
    notes: Notifications,
    updates: mpsc::UnboundedSender<IncomingNotification>,
    alive: AtomicBool,
    cancels: AtomicUsize,
    /// The session each cancel targeted.
    cancelled: Mutex<Vec<String>>,
    stops: AtomicUsize,
    responses: AtomicUsize,
    /// Prompts still to reject with a provider quota error, before output.
    quota_failures: AtomicUsize,
    /// Optional custom JSON-RPC error for quota rejections (defaults to a
    /// `rate_limit_error` payload when `None`).
    quota_error: Mutex<Option<intent_acp::JsonRpcError>>,
    /// What a quota-rejected prompt streams before its error: assistant
    /// text and, optionally, one completed tool call's command.
    before_quota: Mutex<Option<(String, Option<String>)>>,
    /// When set, the node reported the agent exited before it started:
    /// every prompt fails before output, as the production runtime does.
    exited: Mutex<Option<String>>,
    /// Prompts still to end as stopped before output, the runtime then not
    /// alive: a final stop's close, as on a machine removal.
    final_stops: AtomicUsize,
    /// The launch put the instructions in the provider session.
    session_prompt: AtomicBool,
    /// Prompts whose future is still alive (not returned, not dropped).
    in_flight: AtomicUsize,
    /// Content each steer carried.
    steers: Mutex<Vec<Vec<ContentBlock>>>,
}

/// Counts a live prompt future; an aborted worker drops it.
struct InFlightPrompt<'a>(&'a AtomicUsize);

impl Drop for InFlightPrompt<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl FakeRuntime {
    fn new() -> Arc<Self> {
        let (updates, notes) = mpsc::unbounded_channel();
        Arc::new(Self {
            prompts: Mutex::new(Vec::new()),
            entered: Notify::new(),
            finish: Semaphore::new(0),
            notes: Arc::new(TokioMutex::new(notes)),
            updates,
            alive: AtomicBool::new(true),
            cancels: AtomicUsize::new(0),
            cancelled: Mutex::new(Vec::new()),
            stops: AtomicUsize::new(0),
            responses: AtomicUsize::new(0),
            quota_failures: AtomicUsize::new(0),
            quota_error: Mutex::new(None),
            before_quota: Mutex::new(None),
            exited: Mutex::new(None),
            final_stops: AtomicUsize::new(0),
            session_prompt: AtomicBool::new(false),
            in_flight: AtomicUsize::new(0),
            steers: Mutex::new(Vec::new()),
        })
    }

    fn stream_before_quota(&self, session_id: &str, text: &str, command: Option<&str>) {
        let mut updates = Vec::new();
        if let Some(command) = command {
            updates.push(json!({
                "sessionUpdate": "tool_call", "toolCallId": "pre-quota-tool", "title": "Bash",
                "kind": "execute", "status": "in_progress", "rawInput": {"command": command},
            }));
            updates.push(json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "pre-quota-tool",
                "status": "completed", "rawOutput": format!("ran: {command}"),
            }));
        }
        updates.push(json!({
            "sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": text},
        }));
        for update in updates {
            self.updates
                .send(IncomingNotification {
                    method: "session/update".into(),
                    params: json!({"sessionId": session_id, "update": update}),
                })
                .unwrap();
        }
    }

    async fn wait_prompts(&self, count: usize) {
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                while self.prompts.lock().unwrap().len() < count {
                    self.entered.notified().await;
                }
            },
        )
        .await
        .expect("manager dispatches the expected prompt");
    }
}

impl AgentRuntime for FakeRuntime {
    type Prompt = Vec<ContentBlock>;
    type PromptOutcome = PromptOutcome;
    type Activity = ActivityTracker;
    type Error = AcpError;
    type Notifications = Notifications;

    fn session_has_system_prompt(&self) -> bool {
        self.session_prompt.load(Ordering::SeqCst)
    }

    fn prompt<'a>(
        &'a self,
        session_id: &'a str,
        prompt: Self::Prompt,
        _activity: &'a ActivityTracker,
    ) -> BoxFuture<'a, std::result::Result<PromptOutcome, AcpError>> {
        Box::pin(async move {
            self.in_flight.fetch_add(1, Ordering::SeqCst);
            let _in_flight = InFlightPrompt(&self.in_flight);
            self.prompts
                .lock()
                .unwrap()
                .push((session_id.to_owned(), prompt));
            let exited = self.exited.lock().unwrap().clone();
            if let Some(error) = exited {
                self.entered.notify_one();
                return Err(AcpError::Transport(format!(
                    "node-agent-not-running: {error}"
                )));
            }
            if self
                .quota_failures
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                let before = self.before_quota.lock().unwrap().clone();
                if let Some((text, command)) = before {
                    self.stream_before_quota(session_id, &text, command.as_deref());
                }
                self.entered.notify_one();
                let rpc = self.quota_error.lock().unwrap().clone().unwrap_or_else(|| {
                    intent_acp::JsonRpcError {
                        code: -32603,
                        message: "Internal error".into(),
                        data: Some(json!(
                            "{\"type\":\"rate_limit_error\",\"message\":\"usage limit reached\"}"
                        )),
                    }
                });
                return Err(AcpError::Rpc(rpc));
            }
            if self
                .final_stops
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                self.alive.store(false, Ordering::SeqCst);
                self.entered.notify_one();
                return Ok(PromptOutcome {
                    stop_reason: StopReason::Cancelled,
                    usage: None,
                    meta: None,
                });
            }
            self.updates
                .send(IncomingNotification {
                    method: "session/update".into(),
                    params: json!({"sessionId":session_id,"update":{
                        "sessionUpdate":"agent_message_chunk",
                        "content":{"type":"text","text":"fake runtime reply"}
                    }}),
                })
                .unwrap();
            self.entered.notify_one();
            self.finish.acquire().await.unwrap().forget();
            self.responses.fetch_add(1, Ordering::SeqCst);
            Ok(PromptOutcome {
                stop_reason: StopReason::EndTurn,
                usage: None,
                meta: None,
            })
        })
    }

    fn cancel<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, std::result::Result<(), AcpError>> {
        Box::pin(async move {
            self.cancels.fetch_add(1, Ordering::SeqCst);
            self.cancelled.lock().unwrap().push(session_id.to_owned());
            Ok(())
        })
    }
    fn steer<'a>(
        &'a self,
        _session_id: &'a str,
        prompt: Self::Prompt,
    ) -> BoxFuture<'a, std::result::Result<bool, AcpError>> {
        self.steers.lock().unwrap().push(prompt);
        Box::pin(async { Ok(true) })
    }
    fn notifications(&self) -> Notifications {
        self.notes.clone()
    }
    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }
    fn client_request_seq(&self) -> u64 {
        0
    }
    fn response_seq(&self) -> u64 {
        self.responses.load(Ordering::SeqCst) as u64
    }
    fn await_response_after(&self, since: u64, _timeout: Duration) -> BoxFuture<'_, bool> {
        Box::pin(async move { self.response_seq() > since })
    }
    fn spawned_pid(&self) -> Option<u32> {
        None
    }
    fn root_pid(&self) -> Option<u32> {
        None
    }
    fn stop(&self) -> BoxFuture<'static, ()> {
        if self.alive.swap(false, Ordering::SeqCst) {
            self.stops.fetch_add(1, Ordering::SeqCst);
        }
        Box::pin(async {})
    }
}

async fn install_fake(mgr: &Arc<AgentManager>, id: &AgentId, ws: &WorkspaceId) -> Arc<FakeRuntime> {
    seed_agent(mgr, ws, id).await;
    let mut session = mgr
        .services
        .store
        .get_agent_session_with_transcript(id)
        .await
        .unwrap();
    // Resolve the existing mock provider config but never launch its script.
    session.provider = Some("mock".into());
    mgr.services
        .store
        .update_agent_session(ws, &session)
        .await
        .unwrap();
    mgr.services
        .store
        .set_acp_session_id(ws, id, "fake-resumed-session")
        .await
        .unwrap();
    let runtime = FakeRuntime::new();
    mgr.handles.lock().unwrap().insert(
        id.clone(),
        AgentHandle {
            execution: RuntimeHandle::custom(runtime.clone()),
            repository_origin: crate::agent_manager::RepositoryOrigin::unavailable(),
            session_mcp_servers: Vec::new(),
            spawned_model: None,
            session_open_filled_model: None,
            spawned_provider: "node".into(),
            spawned_selection: crate::agent_manager::test_selection_for_command("node"),
            spawned_policy: mgr.policy(),
            _activation: None,
            thought_level: None,
            config_options: None,
            confirmed_effort: None,
            wake_gate: Arc::new(AtomicUsize::new(0)),
            wake_listener: None,
            steer_lease: None,
            session_state: crate::agent_manager::HandleSessionState::Ready,
        },
    );
    mgr.registry.register(id.clone(), mgr.make_kill(id.clone()));
    mgr.services.attach_agent_manager(mgr);
    runtime
}

async fn wait_idle(mgr: &AgentManager, id: &AgentId) {
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while mgr.is_busy(id) || mgr.slots.has_workers() {
                tokio::task::yield_now().await;
            }
        },
    )
    .await
    .expect("turn worker settles");
}

#[tokio::test]
async fn fake_runtime_drives_queued_delivery_streaming_and_idle_reap() {
    let script = mock_agent_script();
    let _env = EnvGuard::set_all(&[("MOCK_AGENT_SCRIPT_PATH", &script)]);
    let (_tmp, mgr) = manager().await;
    let mgr = Arc::new(mgr);
    let ws = WorkspaceId::from("ws-fake-queue");
    let id = AgentId::from("fake-queue");
    let fake = install_fake(&mgr, &id, &ws).await;
    assert!(mgr.handles.lock().unwrap()[&id]
        .execution
        .connection()
        .is_none());
    assert!(mgr.agent_root_pids().is_empty());
    assert_eq!(mgr.agent_spawn_details()[&id].root_pid, None);

    mgr.send_message(
        id.clone(),
        ws.clone(),
        "first request".into(),
        None,
        super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    let queued = mgr
        .send_message(
            id.clone(),
            ws.clone(),
            "queued follow-up".into(),
            None,
            super::super::TurnOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(queued["queued"], true);
    assert_eq!(
        fake.prompts.lock().unwrap().len(),
        1,
        "busy runtime is not prompted twice"
    );
    assert_eq!(
        mgr.reap_idle(None).await,
        0,
        "in-flight runtime cannot be evicted"
    );
    fake.finish.add_permits(1);
    fake.wait_prompts(2).await;
    {
        let prompts = fake.prompts.lock().unwrap();
        assert!(prompts.iter().all(|(sid, _)| sid == "fake-resumed-session"));
        assert!(serde_json::to_string(&prompts[0].1)
            .unwrap()
            .contains("first request"));
        assert!(serde_json::to_string(&prompts[1].1)
            .unwrap()
            .contains("queued follow-up"));
    }
    fake.finish.add_permits(1);
    wait_idle(&mgr, &id).await;
    assert!(mgr.services.queue_snapshot(&id).is_empty());
    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    assert_eq!(messages.iter().filter(|m| m.role == "user").count(), 2);
    let answers: Vec<_> = messages.iter().filter(|m| m.role == "assistant").collect();
    assert_eq!(
        answers.len(),
        2,
        "runtime notifications reach durable transcript"
    );
    assert!(answers
        .iter()
        .all(|m| m.content.to_string().contains("fake runtime reply")));

    mgr.registry.set_last_active(&id, 1);
    assert_eq!(mgr.reap_idle_older_than(Duration::from_secs(60)).await, 1);
    assert_eq!(fake.stops.load(Ordering::SeqCst), 1);
    assert!(!mgr.contains(&id));
    assert!(!mgr.registry.is_registered(&id));
    assert_eq!(
        mgr.services
            .store
            .get_agent_session_with_transcript(&id)
            .await
            .unwrap()
            .acp_session_id
            .as_deref(),
        Some("fake-resumed-session")
    );
}

#[tokio::test]
async fn fake_runtime_interrupt_permissions_and_stop_need_no_local_handle() {
    let script = mock_agent_script();
    let _env = EnvGuard::set_all(&[("MOCK_AGENT_SCRIPT_PATH", &script)]);
    let (_tmp, mgr) = manager().await;
    let mgr = Arc::new(mgr.with_policy(PermissionPolicy::Interactive));
    let ws = WorkspaceId::from("ws-fake-cancel");
    let id = AgentId::from("fake-cancel");
    let fake = install_fake(&mgr, &id, &ws).await;
    mgr.send_message(
        id.clone(),
        ws.clone(),
        "cancel this".into(),
        None,
        super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    let mut permission = mgr.permissions.register(prompt("fake-permission", &id.0));
    assert!(mgr.respond_permission("fake-permission", PermissionOutcome::Cancelled));
    assert_eq!(permission.try_recv().unwrap(), PermissionOutcome::Cancelled);
    assert!(mgr.pending_permissions().is_empty());

    assert!(mgr.interrupt(&id).await);
    assert_eq!(fake.cancels.load(Ordering::SeqCst), 1);
    assert!(
        mgr.contains(&id),
        "keep-alive interrupt retains custom runtime"
    );
    assert!(fake.is_alive());
    assert!(!mgr.is_busy(&id));
    assert!(mgr.agent_root_pids().is_empty());
    assert!(mgr.stop(&id).await);
    assert!(!mgr.stop(&id).await);
    assert_eq!(fake.stops.load(Ordering::SeqCst), 1);
    assert!(!fake.is_alive());
}

/// The cancel goes to the session bound on the live runtime handle, not to
/// the `acpSessionId` the store holds.
#[tokio::test]
async fn an_interrupt_cancels_the_live_turns_session_not_the_stored_one() {
    let script = mock_agent_script();
    let _env = EnvGuard::set_all(&[("MOCK_AGENT_SCRIPT_PATH", &script)]);
    let (_tmp, mgr) = manager().await;
    let mgr = Arc::new(mgr);
    let ws = WorkspaceId::from("ws-fake-bound");
    let id = AgentId::from("fake-bound");
    let fake = install_fake(&mgr, &id, &ws).await;
    mgr.send_message(
        id.clone(),
        ws.clone(),
        "cancel this".into(),
        None,
        super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    mgr.bind_live_session_for_test(&id, "live-session");

    assert!(mgr.interrupt(&id).await);
    assert_eq!(
        *fake.cancelled.lock().unwrap(),
        ["live-session"],
        "the cancel targets the handle's session, not the stored one"
    );
    assert!(
        mgr.contains(&id),
        "keep-alive interrupt retains the runtime"
    );
    assert!(fake.is_alive());
    mgr.stop(&id).await;
}

/// A live runtime whose agent stores no `acpSessionId` (a remote agent) is
/// still cancellable: an interrupt keeps it alive, and an interrupt-priority
/// send preempts its turn instead of queueing behind it.
#[tokio::test]
async fn a_live_runtime_with_no_stored_session_is_interrupted_and_preempted() {
    let ws = WorkspaceId::from("ws-remote-cancel");
    let id = AgentId::from("agent-remote-cancel");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
    // A provider without the kill-on-interrupt quirk, so the runtime is kept.
    let mut session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    session.provider = Some("claude-code".into());
    mgr.services
        .store
        .update_agent_session(&ws, &session)
        .await
        .unwrap();
    let send = |text: &str| {
        mgr.send_message(
            id.clone(),
            ws.clone(),
            text.into(),
            None,
            super::super::TurnOptions::default(),
        )
    };
    send("first").await.unwrap();
    fake.wait_prompts(1).await;
    let stored = mgr
        .services
        .store
        .get_agent_session_summary(&id)
        .await
        .unwrap();
    assert_eq!(stored.acp_session_id, None, "no session id is stored");

    assert!(mgr.interrupt(&id).await);
    let remote_session = format!("remote:{id}");
    assert_eq!(
        fake.cancelled.lock().unwrap().as_slice(),
        std::slice::from_ref(&remote_session)
    );
    assert!(
        mgr.contains(&id),
        "keep-alive interrupt retains the runtime"
    );
    assert!(fake.is_alive());
    wait_idle(&mgr, &id).await;

    send("second").await.unwrap();
    fake.wait_prompts(2).await;
    let preempting = mgr
        .interrupt_send_message(
            id.clone(),
            ws.clone(),
            "now".into(),
            None,
            super::super::TurnOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        preempting["queued"], false,
        "the interrupt send preempts the turn: {preempting}"
    );
    assert_eq!(
        *fake.cancelled.lock().unwrap(),
        [remote_session.clone(), remote_session]
    );
    fake.wait_prompts(3).await;
    fake.finish.add_permits(1);
    wait_idle(&mgr, &id).await;
    mgr.stop(&id).await;
}

#[tokio::test]
async fn fake_runtime_map_drop_stops_even_with_a_borrowed_runtime() {
    let (_tmp, mgr) = manager().await;
    let mgr = Arc::new(mgr);
    let id = AgentId::from("fake-drop");
    let fake = install_fake(&mgr, &id, &WorkspaceId::from("ws-fake-drop")).await;
    mgr.handles.lock().unwrap().clear();
    assert_eq!(fake.stops.load(Ordering::SeqCst), 1);
    assert!(!fake.is_alive());
}

/// A remote-launch port whose agents all run on `runtime`.
struct RemoteRuntimes {
    runtime: Option<Arc<FakeRuntime>>,
    asked: AtomicUsize,
}

impl crate::feature_ports::RemoteLaunchPort for RemoteRuntimes {
    fn placements<'a>(
        &'a self,
        _svc: &'a Services,
    ) -> BoxFuture<'a, intent_core::Result<intent_core::placement::PlatformAvailability>> {
        Box::pin(async { Ok(intent_core::placement::PlatformAvailability::none(now_iso())) })
    }
    fn placement_help<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a intent_core::WorkspaceId,
        _render: intent_core::machine_selection::PlacementHelpRenderer,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async { None })
    }
    fn admit<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _placement: &'a intent_core::placement::AgentPlacement,
        _needs: &'a intent_core::remote_launch::RemoteLaunchNeeds,
    ) -> BoxFuture<'a, intent_core::Result<intent_core::remote_launch::RemotePlacementView>> {
        Box::pin(async { Ok(remote_view()) })
    }
    fn launch<'a>(
        &'a self,
        _svc: &'a Services,
        _request: intent_core::remote_launch::RemoteLaunchRequest,
    ) -> BoxFuture<'a, intent_core::Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn runtime<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, intent_core::Result<Arc<crate::feature_ports::RemoteRuntime>>> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let runtime = self.runtime.clone();
        Box::pin(async move {
            runtime
                .map(|r| r as Arc<crate::feature_ports::RemoteRuntime>)
                .ok_or_else(|| Error::InvalidParams("node-unavailable: no node".into()))
        })
    }
}

/// A manager whose services use `port` for remote launch, with agent `id`
/// placed on a node.
async fn remote_manager(
    port: Arc<RemoteRuntimes>,
    id: &AgentId,
    ws: &WorkspaceId,
) -> (TempDb, Arc<AgentManager>) {
    remote_manager_in_mode(port, id, ws, false).await
}

async fn remote_manager_in_mode(
    port: Arc<RemoteRuntimes>,
    id: &AgentId,
    ws: &WorkspaceId,
    orchestrator: bool,
) -> (TempDb, Arc<AgentManager>) {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let services = Services::new_with_file_secrets(
        store,
        intent_core::FileSecretStore::with_path(tmp.path.with_extension("secrets.json")),
    )
    .with_event_bus(bus.clone())
    .with_orchestrator_mode(orchestrator)
    .with_remote_launch_port(port);
    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus));
    let mgr = Arc::new(AgentManager::new(services, sink, 8));
    seed_agent(&mgr, ws, id).await;
    let view = intent_core::remote_launch::RemotePlacementView {
        node_id: "node-1".into(),
        lease_id: "lease-1".into(),
        node_name: "Mac".into(),
        placement: intent_core::placement::AgentPlacement::default(),
        effective_isolation: intent_core::remote_launch::EffectiveIsolation::Pending,
        placement_error: None,
        base_commit: "base".into(),
        submodules: None,
        setup: None,
        setup_script: None,
        skills: None,
        shared_checkout_of: None,
        parent_work: None,
        launched_on: None,
        launched_machine_sign_in: None,
        cloud_start: None,
        home_checkout: None,
    };
    mgr.services
        .store
        .set_agent_session_metadata_key_json(
            ws,
            id,
            intent_core::remote_launch::REMOTE_PLACEMENT_METADATA_KEY,
            &serde_json::to_string(&view).unwrap(),
            &now_iso(),
        )
        .await
        .unwrap();
    mgr.services.attach_agent_manager(&mgr);
    (tmp, mgr)
}

fn remote_view() -> intent_core::remote_launch::RemotePlacementView {
    intent_core::remote_launch::RemotePlacementView {
        node_id: "node-1".into(),
        lease_id: "lease-1".into(),
        node_name: "Mac".into(),
        placement: intent_core::placement::AgentPlacement::default(),
        effective_isolation: intent_core::remote_launch::EffectiveIsolation::Pending,
        placement_error: None,
        base_commit: "base".into(),
        submodules: None,
        setup: None,
        setup_script: None,
        skills: None,
        shared_checkout_of: None,
        parent_work: None,
        launched_on: None,
        launched_machine_sign_in: None,
        cloud_start: None,
        home_checkout: None,
    }
}

/// A placed agent's turns run on the runtime the remote-launch port hands
/// out (asked once, then reused), never on a local process; transcripts
/// are written as for a local agent.
#[tokio::test]
async fn a_placed_agent_runs_its_turns_on_the_remote_runtime() {
    let ws = WorkspaceId::from("ws-remote-turns");
    let id = AgentId::from("agent-remote-turns");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port.clone(), &id, &ws).await;

    for (turn, text) in [(1, "first"), (2, "second")] {
        mgr.send_message(
            id.clone(),
            ws.clone(),
            text.into(),
            None,
            super::super::TurnOptions::default(),
        )
        .await
        .unwrap();
        fake.wait_prompts(turn).await;
        fake.finish.add_permits(1);
        wait_idle(&mgr, &id).await;
    }
    assert_eq!(
        port.asked.load(Ordering::SeqCst),
        1,
        "the live runtime is reused"
    );
    assert!(fake
        .prompts
        .lock()
        .unwrap()
        .iter()
        .all(|(session, _)| *session == format!("remote:{id}")));
    assert!(mgr.agent_root_pids().is_empty(), "no local process");
    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    assert_eq!(
        messages.iter().filter(|m| m.role == "assistant").count(),
        2,
        "the remote runtime's output reaches the transcript"
    );

    // Stopping the agent stops its remote runtime.
    assert!(mgr.stop(&id).await);
    assert_eq!(fake.stops.load(Ordering::SeqCst), 1);
}

/// A remote agent whose machine reports a steerable provider session
/// (nodeProtocol 27) is steerable, and a steer reaches its runtime without
/// starting a new turn. Once the machine reports it gone, a steer to the
/// busy agent is refused, as for a local session that cannot steer.
#[tokio::test]
async fn a_remote_agent_is_steered_through_its_runtime() {
    let ws = WorkspaceId::from("ws-remote-steer");
    let id = AgentId::from("agent-remote-steer");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
    mgr.send_message(
        id.clone(),
        ws.clone(),
        "start".into(),
        None,
        super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    assert!(!mgr.services.agent_steer().steerable(&id));

    mgr.services.remote_agent_steering(&id, true).await;
    assert!(mgr.services.agent_steer().steerable(&id));
    let steered = mgr
        .steer_send_message(
            id.clone(),
            ws.clone(),
            "also check the tests".into(),
            None,
            super::super::TurnOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(steered["queued"], json!(false), "{steered}");
    let steers = fake.steers.lock().unwrap().clone();
    assert_eq!(steers.len(), 1);
    assert!(serde_json::to_string(&steers[0])
        .unwrap()
        .contains("also check the tests"));
    assert_eq!(fake.prompts.lock().unwrap().len(), 1, "no new turn started");
    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    assert!(messages.iter().any(|m| m.role == "user"
        && m.metadata
            .as_ref()
            .is_some_and(|meta| meta["delivery"] == json!("steer"))));

    mgr.services.remote_agent_steering(&id, false).await;
    assert!(!mgr.services.agent_steer().steerable(&id));
    let refused = mgr
        .steer_send_message(
            id.clone(),
            ws.clone(),
            "too late".into(),
            None,
            super::super::TurnOptions::default(),
        )
        .await;
    assert!(
        matches!(refused, Err(Error::SteerUnsupported { .. })),
        "{refused:?}"
    );
    assert_eq!(fake.steers.lock().unwrap().len(), 1);

    fake.finish.add_permits(1);
    wait_idle(&mgr, &id).await;
}

/// A stop of a remote agent clears the steer route its machine reported.
#[tokio::test]
async fn stopping_a_remote_agent_clears_its_steer_route() {
    let ws = WorkspaceId::from("ws-remote-steer-stop");
    let id = AgentId::from("agent-remote-steer-stop");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
    mgr.send_message(
        id.clone(),
        ws.clone(),
        "start".into(),
        None,
        super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    mgr.services.remote_agent_steering(&id, true).await;
    assert!(mgr.services.agent_steer().steerable(&id));
    fake.finish.add_permits(1);
    wait_idle(&mgr, &id).await;
    assert!(mgr.stop(&id).await);
    assert!(!mgr.services.agent_steer().steerable(&id));
}

/// Review of intentd#4232: a lost agent's deferred steer clean-up clears
/// only the route it captured, never the route of a relaunch that reported
/// in before the clean-up ran.
#[tokio::test]
async fn a_late_steer_cleanup_keeps_a_relaunched_agents_route() {
    let ws = WorkspaceId::from("ws-remote-steer-late");
    let id = AgentId::from("agent-remote-steer-late");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
    mgr.ensure_started(&id, &ws).await.unwrap();
    mgr.services.remote_agent_steering(&id, true).await;
    assert!(mgr.services.agent_steer().steerable(&id));
    let old_cleanup = mgr.services.remote_agent_steering_lost(&id);
    // The relaunch reports its own route before the old clean-up runs.
    mgr.services.remote_agent_steering(&id, true).await;
    old_cleanup.await;
    assert!(
        mgr.services.agent_steer().steerable(&id),
        "the relaunch's route survives the old clean-up"
    );
    // A clean-up captured now clears that route.
    mgr.services.remote_agent_steering_lost(&id).await;
    assert!(!mgr.services.agent_steer().steerable(&id));
}

/// Review of intentd#4232: the old clean-up clears its route, the
/// relaunch reports a new one, then the old clean-up publishes. The last
/// `steerable` event still says `true`, as the route does.
#[tokio::test]
async fn a_stale_steer_publication_never_hides_a_relaunched_route() {
    let ws = WorkspaceId::from("ws-remote-steer-publish");
    let id = AgentId::from("agent-remote-steer-publish");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
    mgr.ensure_started(&id, &ws).await.unwrap();
    mgr.services.remote_agent_steering(&id, true).await;
    let old = mgr.services.agent_steer().generation(&id).unwrap();
    let mut sub = mgr
        .services
        .event_bus
        .as_ref()
        .unwrap()
        .subscribe(crate::events::SubscriptionFilter::default());
    // The old clean-up's clear, then the relaunch's report, then the old
    // clean-up's delayed publication.
    assert!(mgr.services.agent_steer().clear(&id, old));
    mgr.services.remote_agent_steering(&id, true).await;
    mgr.services.publish_steerable_changed(&ws, &id).await;

    let mut last = None;
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(200)),
        sub.recv(),
    )
    .await
    {
        for ev in batch {
            if ev.event_type == intent_core::events::AGENT_UPDATED
                && ev.data.get("steerable").is_some()
            {
                last = Some(ev.data["steerable"].clone());
            }
        }
    }
    assert_eq!(
        last,
        Some(serde_json::json!(true)),
        "the last steerable event matches the live route"
    );
    assert!(mgr.services.agent_steer().steerable(&id));
}

/// With no node to run it, a placed agent's turn fails; it never falls
/// back to a local process.
#[tokio::test]
async fn a_placed_agent_never_starts_locally() {
    let ws = WorkspaceId::from("ws-remote-none");
    let id = AgentId::from("agent-remote-none");
    let port = Arc::new(RemoteRuntimes {
        runtime: None,
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port.clone(), &id, &ws).await;
    let result = mgr.ensure_started(&id, &ws).await;
    assert!(
        matches!(&result, Err(Error::InvalidParams(m)) if m.starts_with("node-unavailable")),
        "{result:?}"
    );
    assert_eq!(port.asked.load(Ordering::SeqCst), 1);
    assert!(!mgr.contains(&id));
    assert!(mgr.agent_root_pids().is_empty());
}

/// Review of intentd#2779: a live remote run is not reused once the
/// session's identity changed; it is stopped and the turn is refused.
#[tokio::test]
async fn a_live_remote_run_is_not_reused_after_an_identity_change() {
    let ws = WorkspaceId::from("ws-remote-identity");
    let id = AgentId::from("agent-remote-identity");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port.clone(), &id, &ws).await;
    mgr.ensure_started(&id, &ws).await.unwrap();
    assert!(mgr.contains(&id));
    let mut session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    session.model = Some("another-model".into());
    mgr.services
        .store
        .update_agent_session(&ws, &session)
        .await
        .unwrap();
    let result = mgr.ensure_started(&id, &ws).await;
    assert!(
        matches!(&result, Err(Error::InvalidParams(m)) if m.starts_with("remote-model-change-unsupported")),
        "{result:?}"
    );
    assert!(!mgr.contains(&id), "the old run is not kept");
    assert_eq!(fake.stops.load(Ordering::SeqCst), 1);
    assert_eq!(port.asked.load(Ordering::SeqCst), 1);
}

/// Review of intentd#2779: a remote agent's instructions (an explicit
/// `behaviorPrompt`, or a specialist's frozen body and role) reach the node
/// with its first prompt, as a `<system>` prepend, and only once.
#[tokio::test]
async fn a_remote_agents_instructions_ride_its_first_prompt() {
    for specialist in [false, true] {
        let ws = WorkspaceId::from(format!("ws-remote-prompt-{specialist}").as_str());
        let id = AgentId::from(format!("agent-remote-prompt-{specialist}").as_str());
        let fake = FakeRuntime::new();
        let port = Arc::new(RemoteRuntimes {
            runtime: Some(fake.clone()),
            asked: AtomicUsize::new(0),
        });
        let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
        let marker = if specialist {
            "SPECIALIST-BODY-MARKER"
        } else {
            "BEHAVIOR-PROMPT-MARKER"
        };
        let store = &mgr.services.store;
        store
            .set_agent_session_metadata_key(&ws, &id, "behaviorPrompt", marker, None, None)
            .await
            .unwrap();
        if specialist {
            let mut session = store.get_agent_session_with_transcript(&id).await.unwrap();
            session.specialist = Some("implementor".into());
            store.update_agent_session(&ws, &session).await.unwrap();
            store
                .set_agent_session_metadata_key(
                    &ws,
                    &id,
                    "specialistName",
                    "Implementor",
                    None,
                    None,
                )
                .await
                .unwrap();
        }
        for (turn, text) in [(1, "first"), (2, "second")] {
            mgr.send_message(
                id.clone(),
                ws.clone(),
                text.into(),
                None,
                super::super::TurnOptions::default(),
            )
            .await
            .unwrap();
            fake.wait_prompts(turn).await;
            fake.finish.add_permits(1);
            wait_idle(&mgr, &id).await;
        }
        let prompts = fake.prompts.lock().unwrap().clone();
        let first = serde_json::to_string(&prompts[0].1).unwrap();
        let second = serde_json::to_string(&prompts[1].1).unwrap();
        assert!(first.contains("<system>"), "{first}");
        assert!(first.contains(marker), "{first}");
        if specialist {
            assert!(first.contains("Implementor"), "{first}");
        }
        assert!(
            !second.contains(marker),
            "the instructions are sent once: {second}"
        );
        let persisted = store
            .get_agent_session_with_transcript(&id)
            .await
            .unwrap()
            .system_prompt;
        assert!(persisted.is_some_and(|p| p.contains(marker)));
    }
}

/// Review of intentd#2779: an explicit `behaviorPrompt` on a remote
/// delegation reaches the child's first prompt through the real delegate
/// path.
#[tokio::test]
async fn a_remote_delegations_behavior_prompt_rides_its_first_prompt() {
    let script = mock_agent_script();
    let _env = EnvGuard::set_all(&[("MOCK_AGENT_SCRIPT_PATH", &script)]);
    let ws = WorkspaceId::from("ws-remote-delegate");
    let parent = AgentId::from("agent-remote-delegate-parent");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port.clone(), &parent, &ws).await;
    let delegated = mgr
        .services
        .agent_delegate_op(
            ws.clone(),
            intent_core::AgentDelegateInput {
                task_text: Some("Do the remote thing".into()),
                provider: Some("mock".into()),
                behavior_prompt: Some("CUSTOM-INSTRUCTION".into()),
                placement: Some(serde_json::from_value(json!({"target": "remote"})).unwrap()),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    let child = AgentId::from(delegated["agentId"].as_str().unwrap());
    fake.wait_prompts(1).await;
    fake.finish.add_permits(1);
    wait_idle(&mgr, &child).await;
    let first = serde_json::to_string(&fake.prompts.lock().unwrap()[0].1).unwrap();
    assert!(first.contains("<system>"), "{first}");
    assert!(first.contains("CUSTOM-INSTRUCTION"), "{first}");
}

/// Review of intentd#2779: when the instructions cannot be stored, the turn
/// fails before the node starts anything, and the next turn prepares again.
#[tokio::test]
async fn a_remote_run_never_starts_without_its_instructions() {
    let ws = WorkspaceId::from("ws-remote-prepare");
    let id = AgentId::from("agent-remote-prepare");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port.clone(), &id, &ws).await;
    let pool = mgr.services.store.write_pool();
    // The prompt is stored in `agent_session_prompt` (0205): fail both a
    // first write and a rewrite.
    sqlx::raw_sql("CREATE TRIGGER fail_system_prompt BEFORE INSERT ON agent_session_prompt BEGIN SELECT RAISE(FAIL, 'injected'); END; CREATE TRIGGER fail_system_prompt_rewrite BEFORE UPDATE ON agent_session_prompt BEGIN SELECT RAISE(FAIL, 'injected'); END;")
        .execute(pool)
        .await
        .unwrap();
    let failed = mgr.ensure_started(&id, &ws).await;
    assert!(
        matches!(&failed, Err(Error::Internal(m)) if m.contains("could not store its instructions")),
        "{failed:?}"
    );
    assert_eq!(
        port.asked.load(Ordering::SeqCst),
        0,
        "nothing started on the node"
    );
    assert!(!mgr.contains(&id));

    sqlx::raw_sql("DROP TRIGGER fail_system_prompt; DROP TRIGGER fail_system_prompt_rewrite;")
        .execute(pool)
        .await
        .unwrap();
    mgr.ensure_started(&id, &ws).await.unwrap();
    assert_eq!(port.asked.load(Ordering::SeqCst), 1);
    assert!(mgr.prepend_pending.lock().unwrap().contains(&id));
}

/// Remote parity S6: a message with an image and a file reaches the remote
/// agent's runtime: the image inline in the prompt, the file as the notice
/// that points at `ws.file.getAttachment` (which runs on the machine).
#[tokio::test]
async fn a_remote_agent_receives_a_message_with_attachments() {
    let script = mock_agent_script();
    let _env = EnvGuard::set_all(&[("MOCK_AGENT_SCRIPT_PATH", &script)]);
    let ws = WorkspaceId::from("ws-remote-attachments");
    let id = AgentId::from("agent-remote-attachments");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port.clone(), &id, &ws).await;
    fake.finish.add_permits(1);
    mgr.send_message(
        id.clone(),
        ws.clone(),
        "look".into(),
        None,
        super::super::TurnOptions {
            image_blocks: Some(serde_json::json!([
                { "data": "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==", "mimeType": "image/png" }
            ])),
            file_blocks: Some(serde_json::json!([
                { "attachmentId": "att-1", "fileName": "notes.txt" }
            ])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    let prompt = serde_json::to_value(&fake.prompts.lock().unwrap()[0].1).unwrap();
    let blocks = prompt.as_array().unwrap();
    assert!(
        blocks
            .iter()
            .any(|b| b["type"] == "image" && b["data"].as_str().is_some_and(|d| !d.is_empty())),
        "{prompt}"
    );
    assert!(
        blocks.iter().any(|b| b["type"] == "text"
            && b["text"]
                .as_str()
                .is_some_and(|t| t.contains("ws.file.getAttachment(\"att-1\")"))),
        "{prompt}"
    );
}

#[path = "remote_quota_failover_tests.rs"]
mod remote_quota_failover_tests;

/// Re-stamp a session's harness version (the full-row write never touches
/// the stamp, which is set once) on the codex provider.
async fn stamp_harness(store: &Store, id: &AgentId, version: &str) {
    sqlx::query("UPDATE agent_session SET harness_version=?, provider='codex' WHERE id=?")
        .bind(version)
        .bind(id.as_str())
        .execute(store.write_pool())
        .await
        .unwrap();
}

/// The `promptBreakdown` field `agent.getSession` serves for `id`.
async fn served_breakdown(mgr: &AgentManager, id: &AgentId) -> Value {
    mgr.services
        .agent_get_session_bounded_op(id.clone())
        .await
        .unwrap()["promptBreakdown"]
        .clone()
}

/// A remote agent's spawn records no prompt breakdown (its machine serves
/// the `workspace_api` description, which the backend cannot size), and
/// clears an earlier one: `agent.getSession` reports `not-recorded`. A
/// pre-3.10 session reports `harness-predates-breakdown` even with a
/// breakdown stored against its exact prompt.
#[tokio::test]
async fn a_remote_spawn_records_no_prompt_breakdown() {
    use intent_core::prompt_breakdown::PromptBreakdown;

    let ws = WorkspaceId::from("ws-breakdown");
    let id = AgentId::from("agent-breakdown");
    let port = Arc::new(RemoteRuntimes {
        runtime: None,
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
    let store = &mgr.services.store;
    let newest = "3.10";
    let seeded = PromptBreakdown::new(newest, now_iso(), Vec::new(), Vec::new());
    stamp_harness(store, &id, newest).await;
    store
        .set_agent_session_system_prompt_with_breakdown(&ws, &id, "", Some(&seeded))
        .await
        .unwrap();
    assert_eq!(
        served_breakdown(&mgr, &id).await["available"],
        json!(true),
        "seeded breakdown is served"
    );
    let session = store.get_agent_session_with_transcript(&id).await.unwrap();
    mgr.prepare_remote_system_prompt(&id, &ws, &session)
        .await
        .unwrap();
    assert!(store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap()
        .system_prompt
        .is_some_and(|p| !p.is_empty()));
    assert_eq!(
        served_breakdown(&mgr, &id).await,
        json!({"available": false, "reason": "not-recorded"})
    );

    stamp_harness(store, &id, "3.8").await;
    let prompt = store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap()
        .system_prompt
        .unwrap();
    store
        .set_agent_session_system_prompt_with_breakdown(&ws, &id, &prompt, Some(&seeded))
        .await
        .unwrap();
    assert_eq!(
        served_breakdown(&mgr, &id).await,
        json!({"available": false, "reason": "harness-predates-breakdown"})
    );
}

/// Remote parity S1: a remote agent's instructions match what its machine
/// can serve. A truncating provider gets the condensed `ws.*` reference
/// (its machine serves the compact tool description that points at it);
/// the backend's skills catalog stays out (its paths are on the backend);
/// and the prompt keeps the private `$TMPDIR` promise, which the machine
/// keeps (remote parity S6).
#[tokio::test]
async fn a_remote_agents_prompt_matches_what_its_machine_serves() {
    let ws = WorkspaceId::from("ws-remote-prompt");
    let id = AgentId::from("agent-remote-prompt");
    let port = Arc::new(RemoteRuntimes {
        runtime: None,
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
    let store = &mgr.services.store;
    let worktree = tempfile::TempDir::new().unwrap();
    let skill = worktree.path().join(".agents/skills/backend-only-skill");
    std::fs::create_dir_all(&skill).unwrap();
    std::fs::write(
        skill.join("SKILL.md"),
        "---\nname: backend-only-skill\ndescription: Lives on the backend\n---\n\nBody.\n",
    )
    .unwrap();
    let mut workspace = store.get_workspace(&ws).await.unwrap();
    workspace.worktree_path = Some(worktree.path().to_string_lossy().into_owned());
    store.update_workspace(&workspace).await.unwrap();

    let prompt_for = |provider: &'static str| {
        let mgr = mgr.clone();
        let (ws, id) = (ws.clone(), id.clone());
        async move {
            let mut session = mgr
                .services
                .store
                .get_agent_session_with_transcript(&id)
                .await
                .unwrap();
            session.provider = Some(provider.to_owned());
            mgr.prepare_remote_system_prompt(&id, &ws, &session)
                .await
                .unwrap();
            mgr.services
                .store
                .get_agent_session_with_transcript(&id)
                .await
                .unwrap()
                .system_prompt
                .unwrap_or_default()
        }
    };

    let truncating = prompt_for("claude-code").await;
    assert!(
        truncating.contains(intent_acp::WORKSPACE_API_SYSTEM_PROMPT_HEADING),
        "{truncating}"
    );
    assert!(truncating.contains("ws.note.read("), "{truncating}");
    assert!(!truncating.contains("<available_skills>"), "{truncating}");
    assert!(!truncating.contains("backend-only-skill"), "{truncating}");
    assert!(
        truncating.contains("is a private temp folder for this agent"),
        "{truncating}"
    );

    let full = prompt_for("codex").await;
    assert!(
        !full.contains(intent_acp::WORKSPACE_API_SYSTEM_PROMPT_HEADING),
        "a provider that reads the full tool description gets no copy: {full}"
    );
    assert!(!full.contains("<available_skills>"), "{full}");
}

/// The prompt a remote agent's spawn stores.
async fn stored_remote_prompt(mgr: &AgentManager, id: &AgentId, ws: &WorkspaceId) -> String {
    let store = &mgr.services.store;
    let session = store.get_agent_session_with_transcript(id).await.unwrap();
    mgr.prepare_remote_system_prompt(id, ws, &session)
        .await
        .unwrap();
    store
        .get_agent_session_with_transcript(id)
        .await
        .unwrap()
        .system_prompt
        .unwrap_or_default()
}

/// The app reads `intent://local/file/` links from the workspace's own
/// checkout, which a remote agent's checkout never writes into
/// (intent-hq/intent#10853): its instructions end with the notice, after
/// the link and embed guidance it replaces.
#[tokio::test]
async fn a_remote_agent_is_told_its_files_do_not_reach_the_app() {
    let ws = WorkspaceId::from("ws-remote-files");
    let id = AgentId::from("agent-remote-files");
    let port = Arc::new(RemoteRuntimes {
        runtime: None,
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
    let prompt = stored_remote_prompt(&mgr, &id, &ws).await;
    assert!(
        prompt.ends_with(crate::agent_manager::REMOTE_FILES_NOTICE),
        "{prompt}"
    );
}

/// An Assistant chat on a machine works in its own directory, not a
/// workspace checkout, so the notice does not describe it.
#[tokio::test]
async fn an_assistant_agent_on_a_machine_gets_no_remote_files_notice() {
    let ws = WorkspaceId::chief();
    let id = AgentId::from("agent-chief-files");
    let port = Arc::new(RemoteRuntimes {
        runtime: None,
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
    let prompt = stored_remote_prompt(&mgr, &id, &ws).await;
    assert!(!prompt.is_empty());
    assert!(
        !prompt.contains(crate::agent_manager::REMOTE_FILES_NOTICE),
        "{prompt}"
    );
}

/// Only an agent in the checkout of the workspace's home, on the home's
/// machine, skips the notice: the backend reads that checkout's files
/// through home calls. The test matches the launch's, which runs after the
/// prompt is stored.
#[tokio::test]
async fn only_an_agent_in_the_workspace_home_skips_the_remote_files_notice() {
    let ws = WorkspaceId::from("ws-home-files");
    let id = AgentId::from("agent-home-files");
    let port = Arc::new(RemoteRuntimes {
        runtime: None,
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager_in_mode(port, &id, &ws, true).await;
    let store = &mgr.services.store;
    let notice = crate::agent_manager::REMOTE_FILES_NOTICE;
    let home_id = intent_core::HomeId::new();
    let home = intent_core::WorkspaceHome {
        home_id: home_id.clone(),
        node_id: Some("node-1".into()),
        cloud_machine_id: None,
        name: "Mac".into(),
        state: intent_core::HomeState::Attached,
        since: now_iso(),
        last_backup_at: None,
        backup_warning: false,
        setup: None,
    };
    store.set_workspace_home(&ws, &home).await.unwrap();

    // Its own checkout on the home's machine.
    let prompt = stored_remote_prompt(&mgr, &id, &ws).await;
    assert!(prompt.ends_with(notice), "{prompt}");

    let mut view = remote_view();
    view.home_checkout = Some(home_id);
    store
        .set_agent_session_metadata_key_json(
            &ws,
            &id,
            intent_core::remote_launch::REMOTE_PLACEMENT_METADATA_KEY,
            &serde_json::to_string(&view).unwrap(),
            &now_iso(),
        )
        .await
        .unwrap();
    let prompt = stored_remote_prompt(&mgr, &id, &ws).await;
    assert!(!prompt.contains(notice), "{prompt}");

    // The same home on another machine (a cloud home keeps its id across
    // sandboxes): the launch leaves it for a checkout of its own.
    let elsewhere = intent_core::WorkspaceHome {
        node_id: Some("node-2".into()),
        ..home.clone()
    };
    store.set_workspace_home(&ws, &elsewhere).await.unwrap();
    let prompt = stored_remote_prompt(&mgr, &id, &ws).await;
    assert!(prompt.ends_with(notice), "{prompt}");

    // A cloud home not yet on any machine.
    let unlinked = intent_core::WorkspaceHome {
        node_id: None,
        cloud_machine_id: Some("machine-1".into()),
        ..home.clone()
    };
    store.set_workspace_home(&ws, &unlinked).await.unwrap();
    let prompt = stored_remote_prompt(&mgr, &id, &ws).await;
    assert!(prompt.ends_with(notice), "{prompt}");

    // A home that has since moved.
    let moved = intent_core::WorkspaceHome {
        home_id: intent_core::HomeId::new(),
        ..home
    };
    store.set_workspace_home(&ws, &moved).await.unwrap();
    let prompt = stored_remote_prompt(&mgr, &id, &ws).await;
    assert!(prompt.ends_with(notice), "{prompt}");
}

/// A machine that put the instructions in the provider session
/// (nodeProtocol 21) gets no first-prompt copy of them, as a local Claude
/// Code session gets none; the first turn still asks for names.
#[tokio::test]
async fn a_remote_session_holding_the_instructions_gets_no_first_prompt_copy() {
    let ws = WorkspaceId::from("ws-remote-session-prompt");
    let id = AgentId::from("agent-remote-session-prompt");
    let fake = FakeRuntime::new();
    fake.session_prompt.store(true, Ordering::SeqCst);
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
    let store = &mgr.services.store;
    store
        .set_agent_session_metadata_key(&ws, &id, "behaviorPrompt", "BEHAVIOR-MARKER", None, None)
        .await
        .unwrap();
    let mut workspace = store.get_workspace(&ws).await.unwrap();
    workspace.title = String::new();
    store.update_workspace(&workspace).await.unwrap();

    mgr.send_message(
        id.clone(),
        ws.clone(),
        "first".into(),
        None,
        super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    fake.finish.add_permits(1);
    wait_idle(&mgr, &id).await;
    let first = serde_json::to_string(&fake.prompts.lock().unwrap()[0].1).unwrap();
    assert!(!first.contains("BEHAVIOR-MARKER"), "{first}");
    assert!(first.contains("ws.workspace.setTitle"), "{first}");
    let stored = store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap()
        .system_prompt;
    assert!(
        stored.is_some_and(|prompt| prompt.contains("BEHAVIOR-MARKER")),
        "the machine's session gets the stored instructions"
    );
}

/// A runner agent whose first turn failed before any output (a remote
/// failover that could not start the backup) left an empty assistant row;
/// its retry is still its first answered turn, so it is still asked to name
/// itself and its untitled workspace. The transcript is the one recorded on
/// an affected backend.
#[tokio::test]
async fn a_remote_agents_retry_after_an_empty_failed_turn_still_asks_for_names() {
    let ws = WorkspaceId::from("ws-remote-naming");
    let id = AgentId::from("agent-remote-naming");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager(port, &id, &ws).await;
    let store = &mgr.services.store;
    let mut workspace = store.get_workspace(&ws).await.unwrap();
    workspace.title = String::new();
    store.update_workspace(&workspace).await.unwrap();
    let mut session = store.get_agent_session_with_transcript(&id).await.unwrap();
    session.name = "Agent".into();
    session.name_explicitly_set = false;
    store.update_agent_session(&ws, &session).await.unwrap();
    let text = |t: &str| json!([{ "type": "text", "text": t }]);
    for (role, content) in [
        ("user", text("first")),
        (
            "system",
            text("invalid params: remote-failover-unavailable: the backup couldn't start"),
        ),
        ("assistant", json!([])),
    ] {
        store
            .append_agent_message(&id, role, &content, &now_iso())
            .await
            .unwrap();
    }

    mgr.send_message(
        id.clone(),
        ws.clone(),
        "try again?".into(),
        None,
        super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    fake.finish.add_permits(1);
    wait_idle(&mgr, &id).await;
    let first = serde_json::to_string(&fake.prompts.lock().unwrap()[0].1).unwrap();
    assert!(first.contains("ws.workspace.setTitle"), "{first}");
    assert!(first.contains("ws.workspace.setAgentName"), "{first}");
}

/// A remote turn that fails with `node-shutting-down` before any output (such
/// as a script-monitor wake landing while the node daemon is updating) enrolls
/// as `node_restart`-interrupted instead of silently redriving into the
/// shutting-down node or surfacing a terminal error. When the node reconnects,
/// `resume_node_interrupted_agents` resumes it with the standard harness
/// shutdown/restart continuation and tail recap.
#[tokio::test]
async fn pre_output_node_shutting_down_enrolls_and_resumes_on_reconnect() {
    let ws = WorkspaceId::from("ws-node-restart-pre");
    let id = AgentId::from("agent-node-restart-pre");
    let fake = FakeRuntime::new();
    *fake.exited.lock().unwrap() = Some("node-shutting-down: the node is shutting down".to_owned());
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager_in_mode(port.clone(), &id, &ws, true).await;
    let mut sub = mgr
        .services
        .event_bus
        .as_ref()
        .unwrap()
        .subscribe(crate::events::SubscriptionFilter::default());

    mgr.send_message(
        id.clone(),
        ws.clone(),
        "run it again?".into(),
        None,
        super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    wait_idle(&mgr, &id).await;

    // Must NOT have burned a silent redrive slamming into the shutting-down node.
    assert_eq!(
        fake.prompts.lock().unwrap().len(),
        1,
        "node-shutting-down must not silently redrive before reconnect"
    );
    assert_eq!(port.asked.load(Ordering::SeqCst), 1);

    // No terminal error status or `agent:failed` event; stream:end is interrupted.
    let status = mgr
        .services
        .store
        .get_agent_session_status(&id)
        .await
        .unwrap();
    assert_ne!(status, AgentStatus::Error, "status must not be Error");

    let mut saw_failed = false;
    let mut saw_interrupted_end = false;
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(50)),
        sub.recv(),
    )
    .await
    {
        for ev in batch {
            if ev.event_type == intent_core::events::AGENT_FAILED {
                saw_failed = true;
            }
            if ev.event_type == intent_core::events::AGENT_STREAM_END
                && ev.data["stopReason"] == "interrupted"
                && ev.data["interruptReason"] == "daemon_shutdown"
            {
                saw_interrupted_end = true;
            }
        }
    }
    assert!(!saw_failed, "node shutdown must not emit agent:failed");
    assert!(
        saw_interrupted_end,
        "node shutdown must emit interrupted agent:stream:end"
    );

    let row = mgr
        .services
        .store
        .get_interrupted_agent(&id)
        .await
        .unwrap()
        .expect("interrupted_agent row enrolled");
    assert_eq!(
        row.reason.as_deref(),
        Some(crate::agent_session::NODE_RESTART_INTERRUPTED_REASON)
    );

    // Another machine's reconnect must not resume `node-1`'s agent.
    assert_eq!(
        mgr.services.resume_node_interrupted_agents("node-2").await,
        0
    );
    assert!(mgr
        .services
        .store
        .get_interrupted_agent(&id)
        .await
        .unwrap()
        .is_some());

    // Simulate `node-1` coming back online after its update.
    *fake.exited.lock().unwrap() = None;
    fake.alive.store(true, Ordering::SeqCst);
    assert_eq!(
        mgr.services.resume_node_interrupted_agents("node-1").await,
        1
    );
    fake.wait_prompts(2).await;
    fake.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert!(
        mgr.services
            .store
            .get_interrupted_agent(&id)
            .await
            .unwrap()
            .is_none(),
        "interrupted row resolved after reconnect resume"
    );
    let resumed_prompt = serde_json::to_string(&fake.prompts.lock().unwrap()[1].1).unwrap();
    assert!(
        resumed_prompt.contains("due to a harness shutdown and restart"),
        "expected harness-interruption continuation: {resumed_prompt}"
    );
    assert!(
        resumed_prompt.contains("run it again?"),
        "expected interrupted turn tail recap: {resumed_prompt}"
    );
}

/// A remote turn interrupted mid-stream by `node-shutting-down` preserves its
/// partial assistant output and resumes cleanly on reconnect with the partial
/// turn in the recap.
#[tokio::test]
async fn mid_turn_node_shutting_down_preserves_partial_and_resumes_on_reconnect() {
    let ws = WorkspaceId::from("ws-node-restart-mid");
    let id = AgentId::from("agent-node-restart-mid");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager_in_mode(port, &id, &ws, true).await;

    // Seed an unrelated pending row (system_suspend) on another agent to verify
    // `resume_node_interrupted_agents` never touches non-`node_restart` rows.
    let other_ws = WorkspaceId::from("ws-node-restart-other");
    let other = AgentId::from("agent-suspend-untouched");
    seed_agent(&mgr, &other_ws, &other).await;
    mgr.services
        .store
        .insert_interrupted_agent_with_reason(
            &other,
            &other_ws,
            "active",
            &now_iso(),
            Some(crate::agent_session::InterruptReason::SystemSuspend.as_str()),
        )
        .await
        .unwrap();

    // Stream partial output before the node shuts down.
    fake.stream_before_quota(
        &super::super::remote_session_id(&id),
        "partial progress before update",
        None,
    );
    *fake.exited.lock().unwrap() = Some("node-shutting-down: the node is shutting down".to_owned());

    mgr.send_message(
        id.clone(),
        ws.clone(),
        "finish the refactor".into(),
        None,
        super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    wait_idle(&mgr, &id).await;

    // Partial output is preserved tagged `daemon_shutdown`.
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    let partial = session
        .messages
        .iter()
        .find(|m| m.role == "assistant")
        .expect("partial assistant row persisted");
    assert!(
        partial
            .content
            .to_string()
            .contains("partial progress before update"),
        "{partial:?}"
    );
    assert_eq!(
        partial
            .metadata
            .as_ref()
            .and_then(|m| m.get("interruptReason"))
            .and_then(|v| v.as_str()),
        Some("daemon_shutdown")
    );

    // Reconnect resumes ONLY our `node_restart` row, leaving `system_suspend` pending.
    *fake.exited.lock().unwrap() = None;
    fake.alive.store(true, Ordering::SeqCst);
    assert_eq!(
        mgr.services.resume_node_interrupted_agents("node-1").await,
        1
    );
    fake.wait_prompts(2).await;
    fake.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    let resumed_prompt = serde_json::to_string(&fake.prompts.lock().unwrap()[1].1).unwrap();
    assert!(
        resumed_prompt.contains("due to a harness shutdown and restart"),
        "{resumed_prompt}"
    );
    assert!(
        resumed_prompt.contains("partial progress before update"),
        "expected partial output in tail recap: {resumed_prompt}"
    );
    assert!(
        mgr.services
            .store
            .get_interrupted_agent(&other)
            .await
            .unwrap()
            .is_some(),
        "system_suspend row must stay pending"
    );
}

#[tokio::test]
async fn node_shutting_down_keeps_queued_messages_parked_and_excluded_from_startup_resume() {
    let ws = WorkspaceId::from("ws-node-restart-queued");
    let id = AgentId::from("agent-node-restart-queued");
    let fake = FakeRuntime::new();
    let port = Arc::new(RemoteRuntimes {
        runtime: Some(fake.clone()),
        asked: AtomicUsize::new(0),
    });
    let (_tmp, mgr) = remote_manager_in_mode(port, &id, &ws, true).await;

    let local_ws = WorkspaceId::from("ws-local-restart");
    let local_id = AgentId::from("agent-local-restart");
    seed_agent(&mgr, &local_ws, &local_id).await;

    // Seed a normal local daemon_shutdown interrupted row alongside our remote agent.
    mgr.services
        .store
        .insert_interrupted_agent_with_reason(&local_id, &local_ws, "active", &now_iso(), None)
        .await
        .unwrap();

    // Fail the first turn mid-stream with `node-shutting-down`.
    fake.stream_before_quota(
        &super::super::remote_session_id(&id),
        "partial before node update",
        None,
    );
    *fake.exited.lock().unwrap() = Some("node-shutting-down: the node is shutting down".to_owned());

    // Park an unrelated follow-up message in the agent's queue BEFORE the turn ends.
    let (queued_entry, _) = mgr.services.enqueue_message(
        &id,
        "unrelated follow-up while node is down".to_owned(),
        None,
        None,
        None,
        None,
        false,
        intent_core::MessageOrigin::User,
    );

    mgr.send_message(
        id.clone(),
        ws.clone(),
        "work before update".into(),
        None,
        super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    wait_idle(&mgr, &id).await;

    // The parked follow-up must NOT have drained into the down node, and the
    // agent must not enter Error status.
    assert_eq!(
        fake.prompts.lock().unwrap().len(),
        1,
        "queued follow-up must stay parked while node_restart is pending"
    );
    assert_ne!(
        mgr.services
            .store
            .get_agent_session_status(&id)
            .await
            .unwrap(),
        AgentStatus::Error
    );
    assert!(
        mgr.services.is_message_queued(&id, &queued_entry.id),
        "follow-up must remain queued"
    );

    // `seed_startup_agent_resume_jobs` must exclude `node_restart` rows while
    // keeping ordinary local `daemon_shutdown` rows.
    let seeded = mgr.services.seed_startup_agent_resume_jobs().await.unwrap();
    assert_eq!(seeded, 1, "only the local interrupted row is seeded");
    let job_keys = mgr
        .services
        .store
        .job_rows_exist(
            crate::agent_resume_job::AGENT_RESUME_JOB,
            &[id.0.as_str(), local_id.0.as_str()],
        )
        .await
        .unwrap();
    assert!(
        !job_keys.contains(&id.0),
        "seed_startup_agent_resume_jobs must exclude node_restart rows: {job_keys:?}"
    );
    assert!(
        job_keys.contains(&local_id.0),
        "seed_startup_agent_resume_jobs must keep ordinary interrupted rows: {job_keys:?}"
    );

    // Once the node reconnects, auto-resume delivers the continuation first and
    // then drains the parked follow-up message.
    *fake.exited.lock().unwrap() = None;
    fake.alive.store(true, Ordering::SeqCst);
    assert_eq!(
        mgr.services.resume_node_interrupted_agents("node-1").await,
        1
    );
    fake.finish.add_permits(2);
    fake.wait_prompts(3).await;
    wait_idle(&mgr, &id).await;

    let prompts = fake.prompts.lock().unwrap();
    let second = serde_json::to_string(&prompts[1].1).unwrap();
    let third = serde_json::to_string(&prompts[2].1).unwrap();
    assert!(
        second.contains("due to a harness shutdown and restart"),
        "continuation must run before parked follow-up: {second}"
    );
    assert!(
        third.contains("unrelated follow-up while node is down"),
        "parked follow-up must drain after continuation: {third}"
    );
}

/// Regression for PR #4197 review 6225408870: when reconnect recovery claims
/// the `interrupted_agent` row in `SQLite` *during* worker teardown (before the
/// worker reaches `kill_child_only` / `end_turn`, and before the continuation
/// is admitted via `send_message`), queued follow-up work must stay parked
/// until the continuation (with its interrupted-turn recap) is admitted.
#[tokio::test]
async fn node_shutting_down_overlapping_reconnect_claim_keeps_followup_behind_continuation() {
    struct OverlapRemotePort {
        inner: RemoteRuntimes,
        runtime: Arc<FakeRuntime>,
        park: Arc<crate::CompletionClassifyPark>,
        resume_task: std::sync::Mutex<Option<tokio::task::JoinHandle<usize>>>,
    }

    impl crate::feature_ports::RemoteLaunchPort for OverlapRemotePort {
        fn placements<'a>(
            &'a self,
            svc: &'a Services,
        ) -> BoxFuture<'a, intent_core::Result<intent_core::placement::PlatformAvailability>>
        {
            self.inner.placements(svc)
        }
        fn placement_help<'a>(
            &'a self,
            svc: &'a Services,
            workspace_id: &'a intent_core::WorkspaceId,
            render: intent_core::machine_selection::PlacementHelpRenderer,
        ) -> BoxFuture<'a, Option<String>> {
            self.inner.placement_help(svc, workspace_id, render)
        }
        fn admit<'a>(
            &'a self,
            svc: &'a Services,
            workspace_id: &'a WorkspaceId,
            placement: &'a intent_core::placement::AgentPlacement,
            needs: &'a intent_core::remote_launch::RemoteLaunchNeeds,
        ) -> BoxFuture<'a, intent_core::Result<intent_core::remote_launch::RemotePlacementView>>
        {
            self.inner.admit(svc, workspace_id, placement, needs)
        }
        fn launch<'a>(
            &'a self,
            svc: &'a Services,
            request: intent_core::remote_launch::RemoteLaunchRequest,
        ) -> BoxFuture<'a, intent_core::Result<()>> {
            self.inner.launch(svc, request)
        }
        fn runtime<'a>(
            &'a self,
            svc: &'a Services,
            agent_id: &'a AgentId,
        ) -> BoxFuture<'a, intent_core::Result<Arc<crate::feature_ports::RemoteRuntime>>> {
            self.inner.runtime(svc, agent_id)
        }

        fn note_node_restart_interrupted<'a>(
            &'a self,
            svc: &'a Services,
            _agent_id: &'a AgentId,
        ) -> intent_core::BoxFuture<'a, Option<String>> {
            let mut resume_svc = svc.clone();
            let park = self.park.clone();
            resume_svc.interrupted_resume_park = Some(park.clone());
            let runtime = self.runtime.clone();
            let handle_slot = &self.resume_task;
            // Reconnect succeeds and starts resuming while this interrupted
            // worker is still inside `run_prompt_turn` (before `kill_child_only`
            // and `end_turn`).
            *runtime.exited.lock().unwrap() = None;
            runtime.alive.store(true, Ordering::SeqCst);
            let task =
                tokio::spawn(
                    async move { resume_svc.resume_node_interrupted_agents("node-1").await },
                );
            *handle_slot.lock().unwrap() = Some(task);
            Box::pin(async move {
                // Wait until reconnect has atomically claimed the DB row
                // (`get_interrupted_agent` is now `None`) and is paused right
                // before `manager.send_message(continuation)`.
                park.wait_reached().await;
                None
            })
        }
    }

    let ws = WorkspaceId::from("ws-node-restart-overlap");
    let id = AgentId::from("agent-node-restart-overlap");
    let fake = FakeRuntime::new();
    let park = crate::CompletionClassifyPark::new("node-restart overlap resume");
    let port = Arc::new(OverlapRemotePort {
        inner: RemoteRuntimes {
            runtime: Some(fake.clone()),
            asked: AtomicUsize::new(0),
        },
        runtime: fake.clone(),
        park: park.clone(),
        resume_task: std::sync::Mutex::new(None),
    });

    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let services = Services::new_with_file_secrets(
        store,
        intent_core::FileSecretStore::with_path(tmp.path.with_extension("secrets.json")),
    )
    .with_event_bus(bus.clone())
    .with_orchestrator_mode(true)
    .with_remote_launch_port(port.clone());
    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus));
    let mgr = Arc::new(AgentManager::new(services, sink, 8));
    seed_agent(&mgr, &ws, &id).await;
    let view = remote_view();
    mgr.services
        .store
        .set_agent_session_metadata_key_json(
            &ws,
            &id,
            intent_core::remote_launch::REMOTE_PLACEMENT_METADATA_KEY,
            &serde_json::to_string(&view).unwrap(),
            &now_iso(),
        )
        .await
        .unwrap();
    mgr.services.attach_agent_manager(&mgr);

    // Stream partial output before the node shuts down.
    fake.stream_before_quota(
        &super::super::remote_session_id(&id),
        "partial before overlap",
        None,
    );
    *fake.exited.lock().unwrap() = Some("node-shutting-down: the node is shutting down".to_owned());

    // Queue an unrelated follow-up message BEFORE the interrupted turn ends.
    let (queued_entry, _) = mgr.services.enqueue_message(
        &id,
        "unrelated follow-up during overlap".to_owned(),
        None,
        None,
        None,
        None,
        false,
        intent_core::MessageOrigin::User,
    );

    mgr.send_message(
        id.clone(),
        ws.clone(),
        "work before overlap".into(),
        None,
        super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
    fake.wait_prompts(1).await;
    // Worker finishes teardown (`kill_child_only`, `clear_worker`, `end_turn`)
    // AFTER reconnect already claimed the DB row and paused before `send_message`.
    wait_idle(&mgr, &id).await;

    assert!(
        mgr.services
            .store
            .get_interrupted_agent(&id)
            .await
            .unwrap()
            .is_none(),
        "interrupted row must already be claimed while resume is paused"
    );
    // Even an explicit queue drain kick while resume is paused post-claim must
    // keep the unrelated follow-up parked.
    mgr.clone().try_drain_queue(id.clone(), ws.clone()).await;
    assert_eq!(
        fake.prompts.lock().unwrap().len(),
        1,
        "queued follow-up must not run before continuation is admitted"
    );
    assert!(
        mgr.services.is_message_queued(&id, &queued_entry.id),
        "queued follow-up must remain parked until continuation is admitted"
    );

    // Release the paused resume task: continuation (with tail recap) runs
    // FIRST, and only afterwards does the queued follow-up drain.
    fake.finish.add_permits(2);
    park.release();
    let resume_task = port
        .resume_task
        .lock()
        .unwrap()
        .take()
        .expect("resume task spawned");
    assert_eq!(resume_task.await.unwrap(), 1);
    fake.wait_prompts(3).await;
    wait_idle(&mgr, &id).await;

    let prompts = fake.prompts.lock().unwrap();
    let second = serde_json::to_string(&prompts[1].1).unwrap();
    let third = serde_json::to_string(&prompts[2].1).unwrap();
    assert!(
        second.contains("due to a harness shutdown and restart")
            && second.contains("partial before overlap"),
        "continuation with interrupted-turn recap must run before follow-up: {second}"
    );
    assert!(
        third.contains("unrelated follow-up during overlap"),
        "parked follow-up must run after continuation: {third}"
    );
}
