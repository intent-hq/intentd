//! Quota failover for a remote agent (intent-hq/intent#8317): the switch to a
//! backup profile is announced only once the agent runs again on its node
//! under the backup; a backup the node cannot start leaves the agent on its
//! previous configuration, failed with an actionable message, and nothing
//! retries behind the user's back.

use super::*;
use std::collections::VecDeque;

/// What one `runtime()` call of [`ScriptedRemote`] hands out.
enum Launch {
    /// A fresh launch: records its sign-in on the placement, as the real
    /// port does.
    Runs(Arc<FakeRuntime>),
    /// A run the machine kept across a restart: records nothing.
    Reattaches(Arc<FakeRuntime>),
    Fails(&'static str),
}

/// A remote-launch port whose successive starts follow a script, recording
/// how many `provider_failover` rows the transcript held at each start.
struct ScriptedRemote {
    launches: Mutex<VecDeque<Launch>>,
    asked: AtomicUsize,
    failover_rows_at_start: Mutex<Vec<usize>>,
}

impl ScriptedRemote {
    fn new(launches: Vec<Launch>) -> Arc<Self> {
        Arc::new(Self {
            launches: Mutex::new(launches.into()),
            asked: AtomicUsize::new(0),
            failover_rows_at_start: Mutex::new(Vec::new()),
        })
    }
}

impl crate::feature_ports::RemoteLaunchPort for ScriptedRemote {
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
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, intent_core::Result<Arc<crate::feature_ports::RemoteRuntime>>> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let messages = svc.store.get_agent_messages(agent_id, None).await?;
            self.failover_rows_at_start
                .lock()
                .unwrap()
                .push(failover_rows(&messages).len());
            let next = self.launches.lock().unwrap().pop_front();
            match next {
                Some(Launch::Runs(runtime)) => {
                    record_launched_sign_in(svc, agent_id).await;
                    Ok(runtime as Arc<crate::feature_ports::RemoteRuntime>)
                }
                Some(Launch::Reattaches(runtime)) => {
                    Ok(runtime as Arc<crate::feature_ports::RemoteRuntime>)
                }
                Some(Launch::Fails(reason)) => Err(Error::Internal(reason.into())),
                None => Err(Error::InvalidParams(
                    "node-unavailable: no scripted launch left".into(),
                )),
            }
        })
    }
}

/// What the real port records at a fresh launch: whether it runs on the
/// machine's own sign-in.
async fn record_launched_sign_in(svc: &Services, agent_id: &AgentId) {
    let session = svc.store.get_agent_session_summary(agent_id).await.unwrap();
    let provider = session.provider.clone().unwrap_or_default();
    let machine_sign_in = svc.runs_on_machine_sign_in(&session, &provider).await;
    let mut view =
        intent_core::remote_launch::RemotePlacementView::from_metadata(session.metadata.as_ref())
            .unwrap();
    view.launched_machine_sign_in = Some(machine_sign_in);
    svc.store
        .set_agent_session_metadata_key_json(
            &session.workspace_id,
            agent_id,
            intent_core::remote_launch::REMOTE_PLACEMENT_METADATA_KEY,
            &serde_json::to_string(&view).unwrap(),
            &now_iso(),
        )
        .await
        .unwrap();
}

fn failover_rows(messages: &[intent_core::AgentMessage]) -> Vec<&intent_core::AgentMessage> {
    messages
        .iter()
        .filter(|m| {
            m.metadata.as_ref().and_then(|md| md["type"].as_str())
                == Some(crate::quota_failover::PROVIDER_FAILOVER_NOTICE_TYPE)
        })
        .collect()
}

/// A `claude-code` agent (model `opus`) placed on node "Mac", with one
/// backup profile; returns the backup's reference.
async fn remote_agent_with_backup(
    port: Arc<ScriptedRemote>,
    id: &AgentId,
    ws: &WorkspaceId,
) -> (TempDb, Arc<AgentManager>, String) {
    remote_agent_with_backup_env(
        port,
        id,
        ws,
        json!([{ "key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-backup" }]),
    )
    .await
}

/// [`remote_agent_with_backup`] with the backup's saved environment.
async fn remote_agent_with_backup_env(
    port: Arc<ScriptedRemote>,
    id: &AgentId,
    ws: &WorkspaceId,
    env: Value,
) -> (TempDb, Arc<AgentManager>, String) {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let services = Services::new_with_file_secrets(
        store,
        intent_core::FileSecretStore::with_path(tmp.path.with_extension("secrets.json")),
    )
    .with_event_bus(bus.clone())
    .with_remote_launch_port(port);
    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus));
    let mgr = Arc::new(AgentManager::new(services, sink, 8));
    seed_agent(&mgr, ws, id).await;
    let store = &mgr.services.store;
    store
        .set_agent_session_model(ws, id, "opus", Some("claude-code"), &now_iso())
        .await
        .unwrap();
    store
        .set_agent_session_metadata_key_json(
            ws,
            id,
            intent_core::remote_launch::REMOTE_PLACEMENT_METADATA_KEY,
            &serde_json::to_string(&remote_view()).unwrap(),
            &now_iso(),
        )
        .await
        .unwrap();
    let backup = mgr
        .services
        .provider_profiles_create_impl(json!({
            "baseProviderId": "claude-code",
            "name": "Backup",
            "backup": true,
            "env": env,
        }))
        .await
        .expect("create profile")["profile"]["providerRef"]
        .as_str()
        .unwrap()
        .to_owned();
    mgr.services.attach_agent_manager(&mgr);
    (tmp, mgr, backup)
}

async fn send(mgr: &Arc<AgentManager>, id: &AgentId, ws: &WorkspaceId, text: &str) {
    mgr.send_message(
        id.clone(),
        ws.clone(),
        text.into(),
        None,
        super::super::super::TurnOptions::default(),
    )
    .await
    .unwrap();
}

/// A remote agent out of quota whose backup starts on its node: the turn
/// continues there, and the failover row lands only after the node started
/// the backup run.
#[intent_test_macros::daemon_test]
async fn a_remote_agent_fails_over_once_the_backup_runs_on_its_node() {
    let ws = WorkspaceId::from("ws-remote-failover-ok");
    let id = AgentId::from("agent-remote-failover-ok");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let backup_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;

    send(&mgr, &id, &ws, "hello").await;
    backup_run.wait_prompts(1).await;
    backup_run.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(primary.prompts.lock().unwrap().len(), 1);
    assert_eq!(port.asked.load(Ordering::SeqCst), 2);
    assert_eq!(
        *port.failover_rows_at_start.lock().unwrap(),
        vec![0, 0],
        "no failover row before the node started the backup"
    );
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some(backup.as_str()));
    assert_eq!(session.model.as_deref(), Some("opus"));
    assert_ne!(session.status, AgentStatus::Error);
    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    let rows = failover_rows(&messages);
    assert_eq!(rows.len(), 1, "{messages:#?}");
    let md = rows[0].metadata.as_ref().unwrap();
    assert_eq!(md["fromProvider"], json!("claude-code"));
    assert_eq!(md["toProvider"], json!(backup));
    assert!(
        messages.iter().any(|m| m.role == "assistant"),
        "the backup run's reply reaches the transcript"
    );
}

/// A final stop (as on a machine removal) ends the backup's first turn
/// before it ran: the switch is not announced, and the agent's next turn
/// that completes on the backup announces it once.
#[intent_test_macros::daemon_test]
async fn a_stopped_turn_does_not_confirm_a_remote_failover() {
    let ws = WorkspaceId::from("ws-remote-failover-stopped");
    let id = AgentId::from("agent-remote-failover-stopped");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let stopped = FakeRuntime::new();
    stopped.final_stops.store(1, Ordering::SeqCst);
    let backup_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(stopped.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    let rows = || async {
        let messages = mgr
            .services
            .store
            .get_agent_messages(&id, None)
            .await
            .unwrap();
        failover_rows(&messages).len()
    };

    send(&mgr, &id, &ws, "hello").await;
    stopped.wait_prompts(1).await;
    wait_idle(&mgr, &id).await;
    assert_eq!(rows().await, 0, "a stopped turn announces no switch");

    send(&mgr, &id, &ws, "again").await;
    backup_run.wait_prompts(1).await;
    backup_run.finish.add_permits(1);
    wait_idle(&mgr, &id).await;
    assert_eq!(port.asked.load(Ordering::SeqCst), 3);
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some(backup.as_str()));
    assert_eq!(rows().await, 1, "the completed turn announces it once");
}

/// A remote agent out of quota whose backup cannot start on its node: no
/// "switched to the backup" row, the previous configuration restored, and
/// the agent failed with a message saying what went wrong and what to do.
/// The node is asked exactly twice: no further start behind the user's back.
#[intent_test_macros::daemon_test]
async fn a_remote_backup_the_node_cannot_start_fails_with_an_actionable_message() {
    let ws = WorkspaceId::from("ws-remote-failover-ko");
    let id = AgentId::from("agent-remote-failover-ko");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Fails("the account folder ~/.claude-backup does not exist on this machine"),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;

    send(&mgr, &id, &ws, "hello").await;
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 2, "no silent retry");
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(
        session.provider.as_deref(),
        Some("claude-code"),
        "the previous configuration is restored"
    );
    assert_eq!(session.model.as_deref(), Some("opus"));
    assert_eq!(session.status, AgentStatus::Error);
    assert!(
        crate::provider_return::read_state(&session).is_none(),
        "no return-home timer for a switch that never happened"
    );
    let reason = session.stop_reason.unwrap_or_default();
    for needle in [
        "ran out of quota on Mac",
        "Backup",
        "couldn't start there",
        "~/.claude-backup does not exist",
        "Sign in to",
        "create a new agent",
    ] {
        assert!(
            reason.contains(needle),
            "{needle:?} missing from {reason:?}"
        );
    }
    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    assert!(
        failover_rows(&messages).is_empty(),
        "no failover row for a switch that did not happen: {messages:#?}"
    );
}

/// Mark the Default for remote machines with an override, so a remote
/// launch of plain `claude-code` sends this backend's account.
async fn send_the_default_remotely(mgr: &AgentManager) {
    mgr.services
        .provider_profiles_update_default_impl(json!({
            "baseProviderId": "claude-code",
            "env": [{ "key": "CLAUDE_CODE_OAUTH_TOKEN", "kind": "set", "value": "tok-default" }],
            "remoteCompatible": true,
        }))
        .await
        .expect("mark the Default with overrides");
}

/// A remote agent whose configuration the shared quota cache marks out of
/// quota at the start of a turn moves to the backup the same way, even with
/// its previous run still live: failover is the one provider switch a
/// remote agent allows, so the run is replaced instead of the turn being
/// refused as `remote-model-change-unsupported`. The mark applies because a
/// marked Default with overrides sends this backend's account.
#[intent_test_macros::daemon_test]
async fn a_remote_agent_skips_a_marked_configuration_onto_a_backup_its_node_starts() {
    let ws = WorkspaceId::from("ws-remote-failover-skip");
    let id = AgentId::from("agent-remote-failover-skip");
    let primary = FakeRuntime::new();
    let backup_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    send_the_default_remotely(&mgr).await;

    send(&mgr, &id, &ws, "first").await;
    primary.wait_prompts(1).await;
    primary.finish.add_permits(1);
    wait_idle(&mgr, &id).await;
    assert!(mgr.contains(&id), "the first run stays live");

    let now = chrono::Utc::now();
    mgr.services.provider_quota_cache.mark_exhausted(
        &crate::profile_activation::SettingsRead::elsewhere("claude-code"),
        None,
        now,
    );
    send(&mgr, &id, &ws, "second").await;
    backup_run.wait_prompts(1).await;
    backup_run.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(primary.stops.load(Ordering::SeqCst), 1, "the old run stops");
    assert_eq!(port.asked.load(Ordering::SeqCst), 2);
    assert_eq!(*port.failover_rows_at_start.lock().unwrap(), vec![0, 0]);
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some(backup.as_str()));
    assert_ne!(session.status, AgentStatus::Error);
    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    assert_eq!(failover_rows(&messages).len(), 1, "{messages:#?}");
}

/// A remote launch of a Default that sends nothing runs on the machine's own
/// sign-in, another account than this backend's: the backend's out-of-quota
/// mark on `claude-code` never moves it (intent-hq/intent#9100). The turn
/// starts on the plain reference, on the same run, with no failover row.
#[intent_test_macros::daemon_test]
async fn a_machine_sign_in_launch_ignores_the_backends_quota_mark() {
    let ws = WorkspaceId::from("ws-remote-failover-machine-sign-in");
    let id = AgentId::from("agent-remote-failover-machine-sign-in");
    let primary = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![Launch::Runs(primary.clone())]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    let plan = mgr
        .services
        .remote_launch_plan("claude-code", crate::RemoteTarget::Machine)
        .await
        .unwrap();
    assert!(plan.machine_sign_in, "{plan:?}");

    mgr.services.provider_quota_cache.mark_exhausted(
        &crate::profile_activation::SettingsRead::elsewhere("claude-code"),
        None,
        chrono::Utc::now(),
    );
    send(&mgr, &id, &ws, "hello").await;
    primary.wait_prompts(1).await;
    primary.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 1);
    assert_eq!(primary.stops.load(Ordering::SeqCst), 0);
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some("claude-code"));
    assert_ne!(session.status, AgentStatus::Error);
    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    assert!(failover_rows(&messages).is_empty(), "{messages:#?}");
}

/// A remote agent's real quota failure (the backup starts on its node), then
/// a turn start of a local `claude-code` agent on this backend: whether the
/// local agent moved to the backup, the remote agent's provider, and the
/// backup's reference.
async fn remote_quota_failure_then_local_turn_start(
    ws: &WorkspaceId,
    id: &AgentId,
    send_default: bool,
) -> (bool, String, String) {
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let backup_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, backup) = remote_agent_with_backup(port.clone(), id, ws).await;
    if send_default {
        send_the_default_remotely(&mgr).await;
    }
    send(&mgr, id, ws, "hello").await;
    backup_run.wait_prompts(1).await;
    backup_run.finish.add_permits(1);
    wait_idle(&mgr, id).await;
    let remote = mgr
        .services
        .store
        .get_agent_session_without_messages(id)
        .await
        .unwrap();

    let local = AgentId::from(format!("{}-local", id.0));
    let mut local_session = crate::test_support::fixtures::session(&local, ws);
    local_session.provider = Some("claude-code".to_owned());
    local_session.model = Some("opus".to_owned());
    mgr.services
        .store
        .insert_agent_session(&local_session)
        .await
        .unwrap();
    mgr.services.avoid_exhausted_provider(ws, &local).await;
    let local_provider = mgr
        .services
        .store
        .get_agent_session_without_messages(&local)
        .await
        .unwrap()
        .provider
        .unwrap_or_default();
    (
        local_provider == backup,
        remote.provider.unwrap_or_default(),
        backup,
    )
}

/// A remote agent on the machine's own sign-in that really runs out of quota
/// still fails over, but marks nothing on this backend: that account is not
/// this backend's, so a local agent on `claude-code` is not moved
/// (intent-hq/intent#9100).
#[intent_test_macros::daemon_test]
async fn a_machine_sign_in_quota_failure_does_not_mark_the_backends_account() {
    let ws = WorkspaceId::from("ws-remote-quota-no-mark");
    let id = AgentId::from("agent-remote-quota-no-mark");
    let (local_moved, remote_provider, backup) =
        remote_quota_failure_then_local_turn_start(&ws, &id, false).await;

    assert_eq!(remote_provider, backup, "the remote agent still fails over");
    assert!(!local_moved, "the local agent stays on claude-code");
}

/// A marked Default with overrides sends this backend's account, so its
/// quota failure on a remote agent marks it as before, and a local agent on
/// `claude-code` is moved to the backup at its next turn start.
#[intent_test_macros::daemon_test]
async fn a_sent_default_quota_failure_marks_the_backends_account() {
    let ws = WorkspaceId::from("ws-remote-quota-mark");
    let id = AgentId::from("agent-remote-quota-mark");
    let (local_moved, remote_provider, backup) =
        remote_quota_failure_then_local_turn_start(&ws, &id, true).await;

    assert_eq!(remote_provider, backup);
    assert!(local_moved, "the local agent leaves the marked claude-code");
}

/// A remote agent's turn on the machine's own sign-in says nothing about
/// this backend's account, so it never clears that account's quota mark
/// (intent-hq/intent#9100).
#[intent_test_macros::daemon_test]
async fn a_machine_sign_in_turn_does_not_clear_the_backends_mark() {
    let ws = WorkspaceId::from("ws-remote-quota-keep");
    let id = AgentId::from("agent-remote-quota-keep");
    let primary = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![Launch::Runs(primary.clone())]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    mgr.services.provider_quota_cache.mark_exhausted(
        &crate::profile_activation::SettingsRead::elsewhere("claude-code"),
        None,
        chrono::Utc::now(),
    );
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    send(&mgr, &id, &ws, "hello").await;
    primary.wait_prompts(1).await;
    primary.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(
        mgr.services.exhausted_providers(),
        vec!["claude-code".to_owned()]
    );
}

/// The Default marked to be sent while a machine sign-in run is live does
/// not change that run's account: its next turn still runs on the machine's
/// own sign-in, so its quota failure does not mark this backend's account.
#[intent_test_macros::daemon_test]
async fn a_live_machine_sign_in_run_keeps_its_account_after_the_default_is_sent() {
    let ws = WorkspaceId::from("ws-remote-quota-live");
    let id = AgentId::from("agent-remote-quota-live");
    let primary = FakeRuntime::new();
    let backup_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    send(&mgr, &id, &ws, "first").await;
    primary.wait_prompts(1).await;
    primary.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    send_the_default_remotely(&mgr).await;
    primary.quota_failures.store(1, Ordering::SeqCst);
    send(&mgr, &id, &ws, "second").await;
    backup_run.wait_prompts(1).await;
    backup_run.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    let provider = mgr
        .services
        .store
        .get_agent_session_without_messages(&id)
        .await
        .unwrap()
        .provider
        .unwrap_or_default();
    assert_eq!(provider, backup, "the remote agent still fails over");
    assert!(
        mgr.services.exhausted_providers().is_empty(),
        "{:?}",
        mgr.services.exhausted_providers()
    );
}

/// A run this daemon reattaches to after a restart keeps the account its
/// placement says it launched with, even when the Default is sent now: its
/// quota failure does not mark this backend's account.
#[intent_test_macros::daemon_test]
async fn a_reattached_run_keeps_the_account_it_launched_with() {
    let ws = WorkspaceId::from("ws-remote-quota-reattach");
    let id = AgentId::from("agent-remote-quota-reattach");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let backup_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Reattaches(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    let view = intent_core::remote_launch::RemotePlacementView {
        launched_machine_sign_in: Some(true),
        ..remote_view()
    };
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
    send_the_default_remotely(&mgr).await;
    send(&mgr, &id, &ws, "hello").await;
    backup_run.wait_prompts(1).await;
    backup_run.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert!(
        mgr.services.exhausted_providers().is_empty(),
        "{:?}",
        mgr.services.exhausted_providers()
    );
}

/// A run reattached after a restart with no recorded sign-in (launched by
/// an older daemon) runs on an unknown account: it neither marks nor
/// clears this backend's account, whatever the settings say now.
#[intent_test_macros::daemon_test]
async fn a_reattached_run_of_unknown_sign_in_leaves_the_backends_marks_alone() {
    let ws = WorkspaceId::from("ws-remote-quota-unknown");
    let id = AgentId::from("agent-remote-quota-unknown");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let backup_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Reattaches(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    send_the_default_remotely(&mgr).await;
    send(&mgr, &id, &ws, "hello").await;
    backup_run.wait_prompts(1).await;
    backup_run.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    let provider = mgr
        .services
        .store
        .get_agent_session_without_messages(&id)
        .await
        .unwrap()
        .provider
        .unwrap_or_default();
    assert_eq!(provider, backup, "the remote agent still fails over");
    assert!(
        mgr.services.exhausted_providers().is_empty(),
        "{:?}",
        mgr.services.exhausted_providers()
    );
}

/// A remote agent out of quota whose only backup uses an account folder on
/// this backend never switches to it (strict: whether or not the machine
/// has the folder): it stays on its configuration and fails with what to do,
/// and the node is never asked to start the backup.
#[intent_test_macros::daemon_test]
async fn a_remote_agent_never_fails_over_to_an_account_folder_backup() {
    let ws = WorkspaceId::from("ws-remote-failover-folder");
    let id = AgentId::from("agent-remote-failover-folder");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let port = ScriptedRemote::new(vec![Launch::Runs(primary.clone())]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup_env(
        port.clone(),
        &id,
        &ws,
        json!([{ "key": "CLAUDE_CONFIG_DIR", "kind": "set", "value": "~/.claude-backup" }]),
    )
    .await;

    send(&mgr, &id, &ws, "hello").await;
    wait_idle(&mgr, &id).await;

    assert_eq!(
        port.asked.load(Ordering::SeqCst),
        1,
        "the backup is never started"
    );
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some("claude-code"));
    assert_eq!(session.status, AgentStatus::Error);
    let reason = session.stop_reason.unwrap_or_default();
    for needle in [
        "ran out of quota on Mac",
        "Backup",
        "can't run there",
        "uses an account folder (CLAUDE_CONFIG_DIR) that only exists on this backend",
        "marked for remote machines",
    ] {
        assert!(
            reason.contains(needle),
            "{needle:?} missing from {reason:?}"
        );
    }
    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    assert!(failover_rows(&messages).is_empty(), "{messages:#?}");
}

/// A backup the user has not marked for remote machines is passed over the
/// same way: the agent stays on its configuration and the message says how
/// to mark it.
#[intent_test_macros::daemon_test]
async fn a_remote_agent_never_fails_over_to_an_unmarked_backup() {
    let ws = WorkspaceId::from("ws-remote-failover-unmarked");
    let id = AgentId::from("agent-remote-failover-unmarked");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let port = ScriptedRemote::new(vec![Launch::Runs(primary.clone())]);
    let (_tmp, mgr, backup) = remote_agent_with_backup_env(
        port.clone(),
        &id,
        &ws,
        json!([{ "key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-backup" }]),
    )
    .await;
    let profile_id = backup.split_once('@').unwrap().1.to_owned();
    mgr.services
        .provider_profiles_update_impl(profile_id, json!({ "remoteCompatible": false }))
        .await
        .expect("unmark the backup");

    send(&mgr, &id, &ws, "hello").await;
    wait_idle(&mgr, &id).await;

    assert_eq!(
        port.asked.load(Ordering::SeqCst),
        1,
        "the backup is never started"
    );
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some("claude-code"));
    let reason = session.stop_reason.unwrap_or_default();
    for needle in [
        "ran out of quota on Mac",
        "Backup isn't marked for remote machines",
    ] {
        assert!(
            reason.contains(needle),
            "{needle:?} missing from {reason:?}"
        );
    }
    assert!(!reason.contains("sk-backup"), "{reason}");
}

/// Make the agent's recorded return home (after a failover) due now, with
/// home's quota reset (the failover marked it exhausted for everyone).
async fn make_return_due(mgr: &AgentManager, id: &AgentId, ws: &WorkspaceId) {
    let later = chrono::Utc::now() + chrono::Duration::seconds(1);
    mgr.services.provider_quota_cache.mark_working(
        &crate::profile_activation::SettingsRead::elsewhere("claude-code"),
        later,
        later,
    );
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(id)
        .await
        .unwrap();
    let mut state = crate::provider_return::read_state(&session).expect("away after failover");
    state.return_after = (chrono::Utc::now() - chrono::Duration::minutes(1))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    mgr.services
        .store
        .set_agent_session_metadata_key_json(
            ws,
            id,
            crate::provider_return::PROVIDER_RETURN_METADATA_KEY,
            &json!(state).to_string(),
            &now_iso(),
        )
        .await
        .unwrap();
}

async fn send_as_user(mgr: &Arc<AgentManager>, id: &AgentId, ws: &WorkspaceId, text: &str) {
    mgr.send_message(
        id.clone(),
        ws.clone(),
        text.into(),
        None,
        super::super::super::TurnOptions {
            origin: intent_core::MessageOrigin::User,
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

/// Fail over onto the backup (live afterwards), then make the return due.
async fn failed_over_with_return_due(
    port: Arc<ScriptedRemote>,
    primary: &Arc<FakeRuntime>,
    backup_run: &Arc<FakeRuntime>,
    id: &AgentId,
    ws: &WorkspaceId,
) -> (TempDb, Arc<AgentManager>, String) {
    primary.quota_failures.store(1, Ordering::SeqCst);
    let (tmp, mgr, backup) = remote_agent_with_backup(port, id, ws).await;
    send(&mgr, id, ws, "hello").await;
    backup_run.wait_prompts(1).await;
    backup_run.finish.add_permits(1);
    wait_idle(&mgr, id).await;
    assert!(mgr.contains(id), "the backup run stays live");
    make_return_due(&mgr, id, ws).await;
    (tmp, mgr, backup)
}

/// Review of intentd#2957: a remote agent's due return home replaces its
/// live backup run with one on home instead of refusing the turn as
/// `remote-model-change-unsupported`.
#[intent_test_macros::daemon_test]
async fn a_remote_agents_due_return_home_replaces_the_live_backup_run() {
    let ws = WorkspaceId::from("ws-remote-return-ok");
    let id = AgentId::from("agent-remote-return-ok");
    let primary = FakeRuntime::new();
    let backup_run = FakeRuntime::new();
    let home_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
        Launch::Runs(home_run.clone()),
    ]);
    let (_tmp, mgr, _backup) =
        failed_over_with_return_due(port.clone(), &primary, &backup_run, &id, &ws).await;

    send_as_user(&mgr, &id, &ws, "back home").await;
    home_run.wait_prompts(1).await;
    home_run.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 3);
    assert_eq!(
        backup_run.stops.load(Ordering::SeqCst),
        1,
        "the backup run stops"
    );
    let sent = prompt_text(&home_run, 0);
    assert!(
        sent.contains("hello") && sent.contains("fake runtime reply"),
        "home's fresh run gets the conversation from the backup: {sent}"
    );
    assert!(sent.trim_end().ends_with("back home"), "{sent}");
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some("claude-code"));
    assert_ne!(
        session.status,
        AgentStatus::Error,
        "{:?}",
        session.stop_reason
    );
}

/// A due return home the node cannot start leaves the agent on the backup,
/// with the return backed off, and fails the turn saying so.
#[intent_test_macros::daemon_test]
async fn a_remote_return_home_the_node_cannot_start_stays_on_the_backup() {
    let ws = WorkspaceId::from("ws-remote-return-ko");
    let id = AgentId::from("agent-remote-return-ko");
    let primary = FakeRuntime::new();
    let backup_run = FakeRuntime::new();
    let backup_again = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
        Launch::Fails("the provider is not signed in on this machine"),
        Launch::Runs(backup_again.clone()),
    ]);
    let (_tmp, mgr, backup) =
        failed_over_with_return_due(port.clone(), &primary, &backup_run, &id, &ws).await;

    send_as_user(&mgr, &id, &ws, "back home").await;
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 3, "no silent retry");
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some(backup.as_str()));
    assert_eq!(session.status, AgentStatus::Error);
    let state = crate::provider_return::read_state(&session).expect("still away");
    assert_eq!(state.backoff_step, 1, "the failed return backs off");
    assert!(state.returning.is_none());
    let reason = session.stop_reason.unwrap_or_default();
    for needle in [
        "couldn't start on Mac when going back",
        "not signed in on this machine",
        "The agent stays on",
    ] {
        assert!(
            reason.contains(needle),
            "{needle:?} missing from {reason:?}"
        );
    }

    // Review of intentd#2957: the next message continues on the backup
    // (home's earlier output no longer skips the backoff).
    send_as_user(&mgr, &id, &ws, "carry on").await;
    // The undelivered "back home" message rides the same turn, first.
    backup_again.finish.add_permits(1);
    backup_again.wait_prompts(1).await;
    wait_idle(&mgr, &id).await;
    assert_eq!(port.asked.load(Ordering::SeqCst), 4, "home is not retried");
    assert_eq!(backup_again.prompts.lock().unwrap().len(), 1, "one turn");
    let delivered = prompt_text(&backup_again, 0);
    let carry_on = delivered.find("carry on").expect("the new message is sent");
    assert!(
        delivered.find("back home").is_some_and(|at| at < carry_on),
        "{delivered}"
    );
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some(backup.as_str()));
    let state = crate::provider_return::read_state(&session).expect("still away");
    assert_eq!(
        state.backoff_step, 1,
        "home is not retried before its backoff"
    );
}

/// Review of intentd#2957: in production the node starts the agent
/// asynchronously (`runtime()` returns before the provider is up), so a
/// backup the node cannot start surfaces as the first prompt failing before
/// any output. That still undoes the switch and fails with what to do,
/// without a silent redrive or a failover row.
#[intent_test_macros::daemon_test]
async fn a_backup_that_exits_before_starting_on_the_node_undoes_the_switch() {
    let ws = WorkspaceId::from("ws-remote-failover-exit");
    let id = AgentId::from("agent-remote-failover-exit");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let backup_run = FakeRuntime::new();
    *backup_run.exited.lock().unwrap() =
        Some("provider-start-failed: Claude Code is not signed in".into());
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;

    send(&mgr, &id, &ws, "hello").await;
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 2, "no silent redrive");
    assert_eq!(backup_run.prompts.lock().unwrap().len(), 1);
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some("claude-code"));
    assert_eq!(session.status, AgentStatus::Error);
    assert!(crate::provider_return::read_state(&session).is_none());
    let reason = session.stop_reason.unwrap_or_default();
    for needle in [
        "ran out of quota on Mac",
        "couldn't start there",
        "Claude Code is not signed in",
        "Sign in to",
    ] {
        assert!(
            reason.contains(needle),
            "{needle:?} missing from {reason:?}"
        );
    }
    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    assert!(failover_rows(&messages).is_empty(), "{messages:#?}");
}

/// A usable backup whose provider did not finish `initialize` in time on
/// the machine (it had just woken) fails with that cause, not a sign-in
/// request.
#[intent_test_macros::daemon_test]
async fn a_backup_whose_provider_times_out_on_the_node_does_not_ask_for_a_sign_in() {
    let ws = WorkspaceId::from("ws-remote-failover-timeout");
    let id = AgentId::from("agent-remote-failover-timeout");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let backup_run = FakeRuntime::new();
    *backup_run.exited.lock().unwrap() = Some(
        "the provider did not start (node-agent-start-failed: request `initialize` timed out)"
            .into(),
    );
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;

    send(&mgr, &id, &ws, "hello").await;
    wait_idle(&mgr, &id).await;

    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some("claude-code"));
    assert_eq!(session.status, AgentStatus::Error);
    let reason = session.stop_reason.unwrap_or_default();
    for needle in [
        "ran out of quota on Mac",
        "request `initialize` timed out",
        "did not respond in time",
        "Retry the message",
    ] {
        assert!(
            reason.contains(needle),
            "{needle:?} missing from {reason:?}"
        );
    }
    assert!(!reason.contains("Sign in"), "{reason}");
}

/// Regression: when a remote machine stays connected but fails to acknowledge
/// the old process's stop within `stop_wait`, quota failover reports the stop
/// timeout instead of falsely blaming a lost connection or missing sign-in.
#[intent_test_macros::daemon_test]
async fn a_backup_blocked_on_stop_ack_timeout_does_not_blame_a_lost_connection() {
    let ws = WorkspaceId::from("ws-remote-failover-stop-timeout");
    let id = AgentId::from("agent-remote-failover-stop-timeout");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Fails(
            "node-stop-timeout: the machine has not acknowledged this agent's earlier stop",
        ),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;

    send(&mgr, &id, &ws, "hello").await;
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 2, "no silent retry");
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some("claude-code"));
    assert_eq!(session.status, AgentStatus::Error);
    let reason = session.stop_reason.unwrap_or_default();
    for needle in [
        "ran out of quota on Mac",
        "node-stop-timeout",
        "Mac took too long to stop the previous provider process",
        "not a sign-in problem",
        "Retry the message",
    ] {
        assert!(
            reason.contains(needle),
            "{needle:?} missing from {reason:?}"
        );
    }
    assert!(
        !reason.contains("the connection to Mac was lost"),
        "{reason}"
    );
    assert!(!reason.contains("Sign in"), "{reason}");
}

/// Node "node-1" exposed with `claude-code` signed in and `models` listed.
async fn expose_claude_node(mgr: &AgentManager, models: &[&str]) {
    use intent_core::node_link::{
        MachineCapabilities, MachineCapacity, ProviderCapability, ProviderStatus,
    };
    let platform = intent_core::placement::AgentPlatform {
        os: intent_core::nodes::NodeOs::Macos,
        arch: intent_core::nodes::NodeArch::Aarch64,
    };
    let observed_at = now_iso();
    mgr.services
        .store
        .save_exposed_machine(&intent_core::machines::ExposedMachine {
            id: "node-1".into(),
            name: "Mac".into(),
            hosts: vec!["10.0.0.1".into()],
            port: 7443,
            tc_address: None,
            fingerprint: "ab".repeat(32),
            credential_id: intent_core::ExecutorCredentialId::from("cred-1".to_string()),
            platform: Some(platform),
            capabilities: Some(MachineCapabilities {
                resources: None,
                platform,
                intentd_version: "0.11.87".into(),
                capacity: MachineCapacity {
                    running_agents: 1,
                    agent_cap: 4,
                    charged_memory_bytes: 0,
                    memory_budget_bytes: None,
                    reclaimable_agents: 0,
                    host_memory_short: None,
                },
                providers: vec![ProviderCapability {
                    id: "claude-code".into(),
                    visible: true,
                    status: ProviderStatus::SignedIn,
                    models: models.iter().map(|m| (*m).to_owned()).collect(),
                    model_labels: std::collections::BTreeMap::new(),
                    model_effort_levels: std::collections::BTreeMap::new(),
                    models_stale: false,
                }],
                disabled_providers: vec![],
                observed_at: observed_at.clone(),
                homes: None,
            }),
            observed_at: Some(observed_at),
            state: intent_core::machines::RemoteMachineState::Standby,
            added_at: now_iso(),
            last_connected_at: None,
            node_protocol: None,
            cloud: None,
        })
        .await
        .unwrap();
}

/// A model switch the user makes on a running remote agent (§5.54 "switching
/// a remote agent's model"): the next turn stops the run on the old model
/// and relaunches the agent on the same machine with the new one, and that
/// fresh provider session receives the Intent history first, as a local
/// cross-session switch does.
#[intent_test_macros::daemon_test]
async fn a_remote_agents_model_switch_relaunches_it_on_its_machine_with_history() {
    let ws = WorkspaceId::from("ws-remote-switch");
    let id = AgentId::from("agent-remote-switch");
    let first = FakeRuntime::new();
    let second = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(first.clone()),
        Launch::Runs(second.clone()),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    expose_claude_node(&mgr, &["opus", "sonnet"]).await;

    send(&mgr, &id, &ws, "remember the word kumquat").await;
    first.wait_prompts(1).await;
    first.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    mgr.services
        .agent_set_model_op(id.clone(), "sonnet".into(), None)
        .await
        .expect("the machine lists the model");

    send(&mgr, &id, &ws, "what was the word?").await;
    second.wait_prompts(1).await;
    second.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 2, "relaunched once");
    assert_eq!(
        first.stops.load(Ordering::SeqCst),
        1,
        "the old run is stopped"
    );
    assert_eq!(first.prompts.lock().unwrap().len(), 1);
    let replayed = serde_json::to_string(&second.prompts.lock().unwrap()[0].1).unwrap();
    assert!(replayed.contains("kumquat"), "history replayed: {replayed}");
    assert!(replayed.contains("what was the word?"), "{replayed}");
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.model.as_deref(), Some("sonnet"));
    assert_ne!(session.status, AgentStatus::Error);
}

/// The relaunch after a switch fails on the node and the turn's start is
/// retried: the switch stays pending through the failure, so the retried
/// run still opens with the Intent history (review of intentd#2961).
#[intent_test_macros::daemon_test]
async fn a_switch_whose_relaunch_fails_still_replays_history_on_the_retry() {
    let _env = crate::test_support::fixtures::EnvGuard::apply(&[(
        "INTENTD_SPAWN_RETRY_BACKOFF_MS",
        Some("0,0"),
    )]);
    let ws = WorkspaceId::from("ws-remote-switch-retry");
    let id = AgentId::from("agent-remote-switch-retry");
    let first = FakeRuntime::new();
    let second = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(first.clone()),
        Launch::Fails("the node launch timed out"),
        Launch::Runs(second.clone()),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    expose_claude_node(&mgr, &["opus", "sonnet"]).await;

    send(&mgr, &id, &ws, "remember the word kumquat").await;
    first.wait_prompts(1).await;
    first.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    mgr.services
        .agent_set_model_op(id.clone(), "sonnet".into(), None)
        .await
        .unwrap();
    send(&mgr, &id, &ws, "what was the word?").await;
    second.wait_prompts(1).await;
    second.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(
        port.asked.load(Ordering::SeqCst),
        3,
        "failed once, then started"
    );
    assert_eq!(
        first.stops.load(Ordering::SeqCst),
        1,
        "the old run is stopped"
    );
    let replayed = serde_json::to_string(&second.prompts.lock().unwrap()[0].1).unwrap();
    assert!(replayed.contains("kumquat"), "history replayed: {replayed}");
    assert!(replayed.contains("what was the word?"), "{replayed}");
}

/// A switch made while the agent has no run (stopped): its next start
/// launches on the new model and still opens with the Intent history.
#[intent_test_macros::daemon_test]
async fn a_switch_of_a_stopped_remote_agent_replays_history_at_its_next_start() {
    let ws = WorkspaceId::from("ws-remote-switch-stopped");
    let id = AgentId::from("agent-remote-switch-stopped");
    let first = FakeRuntime::new();
    let second = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(first.clone()),
        Launch::Runs(second.clone()),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    expose_claude_node(&mgr, &["opus", "sonnet"]).await;

    send(&mgr, &id, &ws, "remember the word kumquat").await;
    first.wait_prompts(1).await;
    first.finish.add_permits(1);
    wait_idle(&mgr, &id).await;
    mgr.stop(&id).await;

    mgr.services
        .agent_set_model_op(id.clone(), "sonnet".into(), None)
        .await
        .unwrap();
    send(&mgr, &id, &ws, "what was the word?").await;
    second.wait_prompts(1).await;
    second.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 2);
    let replayed = serde_json::to_string(&second.prompts.lock().unwrap()[0].1).unwrap();
    assert!(replayed.contains("kumquat"), "history replayed: {replayed}");
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.model.as_deref(), Some("sonnet"));
}

/// In production the node starts the agent asynchronously: `runtime()`
/// returns at once, and a run that exits before starting only surfaces as
/// its first prompt failing, after which the turn is driven again on a
/// fresh launch. The switch stays pending until the new run produces output,
/// so that launch still opens with the Intent history (review of
/// intentd#2961).
#[intent_test_macros::daemon_test]
async fn a_switched_run_that_exits_before_starting_still_replays_history_next_time() {
    let ws = WorkspaceId::from("ws-remote-switch-exit");
    let id = AgentId::from("agent-remote-switch-exit");
    let first = FakeRuntime::new();
    let dead = FakeRuntime::new();
    *dead.exited.lock().unwrap() = Some("provider-start-failed: the node is restarting".into());
    let second = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(first.clone()),
        Launch::Runs(dead.clone()),
        Launch::Runs(second.clone()),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    expose_claude_node(&mgr, &["opus", "sonnet"]).await;

    send(&mgr, &id, &ws, "remember the word kumquat").await;
    first.wait_prompts(1).await;
    first.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    mgr.services
        .agent_set_model_op(id.clone(), "sonnet".into(), None)
        .await
        .unwrap();
    send(&mgr, &id, &ws, "what was the word?").await;
    // The dead run fails the prompt before any output; the turn is driven
    // again on a fresh launch.
    second.wait_prompts(1).await;
    second.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(
        dead.prompts.lock().unwrap().len(),
        1,
        "the switched run failed first"
    );
    assert_eq!(port.asked.load(Ordering::SeqCst), 3);
    let replayed = serde_json::to_string(&second.prompts.lock().unwrap()[0].1).unwrap();
    assert!(replayed.contains("kumquat"), "history replayed: {replayed}");
    assert!(replayed.contains("what was the word?"), "{replayed}");
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.model.as_deref(), Some("sonnet"));
}

/// A switch made while the old run's turn is still in flight: that run's
/// later output and completed turn must not confirm the switch, so the next
/// turn still relaunches the agent on the new model with the history
/// (review of intentd#2961).
#[intent_test_macros::daemon_test]
async fn a_switch_during_a_running_turn_is_not_confirmed_by_the_old_run() {
    let ws = WorkspaceId::from("ws-remote-switch-midturn");
    let id = AgentId::from("agent-remote-switch-midturn");
    let first = FakeRuntime::new();
    let second = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(first.clone()),
        Launch::Runs(second.clone()),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;
    expose_claude_node(&mgr, &["opus", "sonnet"]).await;

    send(&mgr, &id, &ws, "remember the word kumquat").await;
    first.wait_prompts(1).await;
    mgr.services
        .agent_set_model_op(id.clone(), "sonnet".into(), None)
        .await
        .expect("accepted while the old turn runs");
    // The old run keeps producing output, then completes its turn.
    let session_id = first.prompts.lock().unwrap()[0].0.clone();
    first
        .updates
        .send(IncomingNotification {
            method: "session/update".into(),
            params: json!({"sessionId": session_id, "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "still on the old model"}
            }}),
        })
        .unwrap();
    first.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    send(&mgr, &id, &ws, "what was the word?").await;
    second.wait_prompts(1).await;
    second.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 2, "relaunched once");
    assert_eq!(
        first.stops.load(Ordering::SeqCst),
        1,
        "the old run is stopped"
    );
    let replayed = serde_json::to_string(&second.prompts.lock().unwrap()[0].1).unwrap();
    assert!(replayed.contains("kumquat"), "history replayed: {replayed}");
    assert!(replayed.contains("what was the word?"), "{replayed}");
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.model.as_deref(), Some("sonnet"));
    assert_ne!(session.status, AgentStatus::Error);
}

/// intent-hq/intent#8383: a remote start failure after a failover (here the
/// machine could not fetch the agent's code) leaves the failed message at
/// the front of the queue for `agent.retry` or the next send, and nothing
/// starts the agent again on its own: no redrive loop. The failure names
/// its cause instead of asking for a sign-in.
#[intent_test_macros::daemon_test]
async fn a_remote_start_failure_is_requeued_but_never_redriven_on_its_own() {
    let ws = WorkspaceId::from("ws-remote-failover-no-loop");
    let id = AgentId::from("agent-remote-failover-no-loop");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let backup_run = FakeRuntime::new();
    *backup_run.exited.lock().unwrap() = Some(
        "node-agent-not-running: node-checkout-failed: fetch the agent's base commit from \
         head: head refused the session (node-git-unavailable)"
            .into(),
    );
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;

    send(&mgr, &id, &ws, "hello").await;
    wait_idle(&mgr, &id).await;
    // timing-guard: a redrive would start the agent again well within this
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 2, "no automatic redrive");
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.status, AgentStatus::Error);
    let reason = session.stop_reason.unwrap_or_default();
    assert!(reason.contains("node-checkout-failed"), "{reason}");
    assert!(reason.contains("not a sign-in problem"), "{reason}");
    assert!(!reason.contains("Sign in"), "{reason}");
    let queue = mgr.services.queue_snapshot(&id);
    assert_eq!(queue.len(), 1, "{queue:?}");
    assert_eq!(queue[0]["requeuedAfterFailure"], json!(true), "{queue:?}");
}

/// The text of `run`'s `n`th prompt, its blocks joined.
fn prompt_text(run: &FakeRuntime, n: usize) -> String {
    let blocks = serde_json::to_value(&run.prompts.lock().unwrap()[n].1).unwrap();
    blocks
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Turn one of a remote agent fails over after `before_quota` streamed:
/// returns what the backup run was sent.
async fn first_turn_remote_failover(name: &str, before_quota: (&str, Option<&str>)) -> String {
    let ws = WorkspaceId::from(format!("ws-{name}"));
    let id = AgentId::from(format!("agent-{name}"));
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    *primary.before_quota.lock().unwrap() =
        Some((before_quota.0.to_owned(), before_quota.1.map(str::to_owned)));
    let backup_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;

    send(&mgr, &id, &ws, "default secret requests to on").await;
    backup_run.wait_prompts(1).await;
    backup_run.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some(backup.as_str()));
    prompt_text(&backup_run, 0)
}

/// The first turn's provider printed only its quota notice before failing:
/// nothing happened, so the backup receives the user's message itself, not
/// an instruction to continue a reply it cannot see.
#[intent_test_macros::daemon_test]
async fn a_remote_first_turn_cut_short_by_a_quota_notice_sends_the_message_to_the_backup() {
    let sent = first_turn_remote_failover(
        "remote-failover-notice",
        ("You've hit your weekly limit \u{b7} resets Nov 25", None),
    )
    .await;
    assert!(
        sent.trim_end().ends_with("default secret requests to on"),
        "{sent}"
    );
    assert!(
        !sent.contains(crate::quota_failover::QUOTA_FAILOVER_CONTINUATION),
        "{sent}"
    );
}

/// The first turn's provider did real work before running out: the backup
/// continues it and sees the user's message and the tool call it made.
#[intent_test_macros::daemon_test]
async fn a_remote_first_turn_cut_short_after_work_replays_the_message_to_the_backup() {
    let sent = first_turn_remote_failover(
        "remote-failover-partial",
        ("Turning it on now.", Some("touch partial-marker")),
    )
    .await;
    assert!(sent.contains("default secret requests to on"), "{sent}");
    assert!(sent.contains("touch partial-marker"), "{sent}");
    assert!(
        sent.ends_with(crate::quota_failover::QUOTA_FAILOVER_CONTINUATION),
        "{sent}"
    );
}

/// A later turn fails over before any output: the backup's fresh provider
/// session receives the conversation so far ahead of the message.
#[intent_test_macros::daemon_test]
async fn a_remote_failover_replays_the_earlier_conversation_to_the_backup() {
    let ws = WorkspaceId::from("ws-remote-failover-history");
    let id = AgentId::from("agent-remote-failover-history");
    let primary = FakeRuntime::new();
    let backup_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, _backup) = remote_agent_with_backup(port.clone(), &id, &ws).await;

    send(&mgr, &id, &ws, "remember the word kumquat").await;
    primary.wait_prompts(1).await;
    primary.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    primary.quota_failures.store(1, Ordering::SeqCst);
    send(&mgr, &id, &ws, "what was the word?").await;
    backup_run.wait_prompts(1).await;
    backup_run.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    let sent = prompt_text(&backup_run, 0);
    assert!(sent.contains("kumquat"), "history replayed: {sent}");
    assert!(sent.trim_end().ends_with("what was the word?"), "{sent}");
}

const FIRST_MESSAGE: &str = "default secret requests to on";

/// The first turn of a remote agent fails with no output: its Default runs
/// out of quota and the backup cannot start on the machine
/// (`remote-failover-unavailable`). `then` are the launches after that.
async fn remote_failed_first_turn(
    name: &str,
    then: Vec<Launch>,
) -> (TempDb, Arc<AgentManager>, WorkspaceId, AgentId) {
    let ws = WorkspaceId::from(format!("ws-{name}"));
    let id = AgentId::from(format!("agent-{name}"));
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let mut launches = vec![
        Launch::Runs(primary),
        Launch::Fails("the machine's limit on awake memory is reached"),
    ];
    launches.extend(then);
    let port = ScriptedRemote::new(launches);
    let (tmp, mgr, _backup) = remote_agent_with_backup(port, &id, &ws).await;
    send(&mgr, &id, &ws, FIRST_MESSAGE).await;
    wait_idle(&mgr, &id).await;
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.status, AgentStatus::Error);
    (tmp, mgr, ws, id)
}

/// Every prompt text `run` received, joined.
fn all_prompts(run: &FakeRuntime) -> String {
    let count = run.prompts.lock().unwrap().len();
    (0..count)
        .map(|n| prompt_text(run, n))
        .collect::<Vec<_>>()
        .join("\n---\n")
}

#[intent_test_macros::daemon_test]
async fn try_again_after_a_failed_remote_first_turn_resends_the_message() {
    let retry = FakeRuntime::new();
    let (_tmp, mgr, ws, id) =
        remote_failed_first_turn("remote-first-turn-retry", vec![Launch::Runs(retry.clone())])
            .await;

    mgr.agent_retry(id.clone(), ws.clone()).await.unwrap();
    retry.wait_prompts(1).await;
    retry.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    let sent = all_prompts(&retry);
    assert_eq!(sent.matches(FIRST_MESSAGE).count(), 1, "{sent}");
    assert!(sent.trim_end().ends_with(FIRST_MESSAGE), "{sent}");
}

#[intent_test_macros::daemon_test]
async fn a_new_message_after_a_failed_remote_first_turn_carries_the_failed_one() {
    let next = FakeRuntime::new();
    let (_tmp, mgr, ws, id) =
        remote_failed_first_turn("remote-first-turn-new", vec![Launch::Runs(next.clone())]).await;

    send(&mgr, &id, &ws, "try again?").await;
    next.wait_prompts(1).await;
    next.finish.add_permits(2);
    wait_idle(&mgr, &id).await;

    let sent = all_prompts(&next);
    assert_eq!(sent.matches(FIRST_MESSAGE).count(), 1, "{sent}");
    let new = sent.find("try again?").expect("the new message is sent");
    assert!(sent.find(FIRST_MESSAGE).unwrap() < new, "{sent}");
}

/// The observed sequence: the first turn fails, "Try again" runs with no
/// output until the user stops it, and the next message fails over to the
/// backup, which starts this time. The backup's fresh session still gets
/// the original message ahead of the new one.
#[intent_test_macros::daemon_test]
async fn a_backup_after_a_stopped_silent_retry_gets_the_failed_first_message() {
    let silent = FakeRuntime::new();
    let primary_again = FakeRuntime::new();
    primary_again.quota_failures.store(1, Ordering::SeqCst);
    let backup = FakeRuntime::new();
    let (_tmp, mgr, ws, id) = remote_failed_first_turn(
        "remote-first-turn-stopped",
        vec![
            Launch::Runs(silent.clone()),
            Launch::Runs(primary_again.clone()),
            Launch::Runs(backup.clone()),
        ],
    )
    .await;

    mgr.agent_retry(id.clone(), ws.clone()).await.unwrap();
    silent.wait_prompts(1).await;
    mgr.stop(&id).await;
    wait_idle(&mgr, &id).await;

    send(&mgr, &id, &ws, "try again?").await;
    backup.wait_prompts(1).await;
    backup.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    let sent = prompt_text(&backup, 0);
    assert_eq!(sent.matches(FIRST_MESSAGE).count(), 1, "{sent}");
    let new = sent.find("try again?").expect("the new message is sent");
    assert!(sent.find(FIRST_MESSAGE).unwrap() < new, "{sent}");
}

/// Review of intentd#3739: two messages sent at once to an agent whose
/// first turn failed. Neither recovery may cancel the turn the other
/// started: the failed message and both new ones each reach the provider
/// exactly once. Sweeps interleavings by delaying the second send.
#[intent_test_macros::daemon_test]
async fn two_sends_after_a_failed_remote_first_turn_deliver_every_message_once() {
    for yields in 0..6u32 {
        let next = FakeRuntime::new();
        next.finish.add_permits(8);
        let (_tmp, mgr, ws, id) = remote_failed_first_turn(
            &format!("remote-first-turn-race-{yields}"),
            vec![Launch::Runs(next.clone())],
        )
        .await;

        let second = async {
            for _ in 0..yields {
                tokio::task::yield_now().await;
            }
            send(&mgr, &id, &ws, "message beta").await;
        };
        tokio::join!(send(&mgr, &id, &ws, "message alpha"), second);
        next.wait_prompts(1).await;
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                while !all_prompts(&next).contains("message beta")
                    || !all_prompts(&next).contains("message alpha")
                {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .unwrap_or_else(|_| panic!("yields={yields}: {}", all_prompts(&next)));
        wait_idle(&mgr, &id).await;

        let sent = all_prompts(&next);
        for text in [FIRST_MESSAGE, "message alpha", "message beta"] {
            assert_eq!(
                sent.matches(text).count(),
                1,
                "yields={yields} {text}: {sent}"
            );
        }
        assert!(
            mgr.services.queue_snapshot(&id).is_empty(),
            "yields={yields}"
        );
    }
}

/// Wait until every `texts` reached `run`, then until the agent settles.
async fn wait_delivered(mgr: &Arc<AgentManager>, id: &AgentId, run: &FakeRuntime, texts: &[&str]) {
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while !texts.iter().all(|text| all_prompts(run).contains(text)) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .unwrap_or_else(|_| panic!("not every message was sent: {}", all_prompts(run)));
    wait_idle(mgr, id).await;
}

/// Each of `texts` reached `run` exactly once, in order, and nothing waits.
fn assert_delivered_once_in_order(
    mgr: &AgentManager,
    id: &AgentId,
    run: &FakeRuntime,
    texts: &[&str],
) {
    let sent = all_prompts(run);
    let mut last = 0;
    for text in texts {
        assert_eq!(sent.matches(text).count(), 1, "{text}: {sent}");
        let at = sent.find(text).unwrap();
        assert!(at >= last, "{text} out of order: {sent}");
        last = at;
    }
    assert!(mgr.services.queue_snapshot(id).is_empty(), "{sent}");
    assert_eq!(
        run.responses.load(Ordering::SeqCst),
        run.prompts.lock().unwrap().len(),
        "a turn was aborted mid-prompt: {sent}"
    );
}

/// Arm the `agent_retry` pause and start a retry that parks after its
/// unlocked Error check.
async fn paused_retry(
    mgr: &Arc<AgentManager>,
    id: &AgentId,
    ws: &WorkspaceId,
) -> (
    Arc<intentd_test_support::PausePoint>,
    tokio::task::JoinHandle<Value>,
) {
    let pause = intentd_test_support::PausePoint::new("turn step");
    mgr.turn_schedule.arm(
        crate::agent_manager::turn_schedule::TurnStep::RetryChecked,
        pause.clone(),
    );
    let retry = tokio::spawn({
        let (mgr, id, ws) = (mgr.clone(), id.clone(), ws.clone());
        async move { mgr.agent_retry(id, ws).await.unwrap() }
    });
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        pause.wait_reached(),
    )
    .await
    .expect("the retry reaches its pause");
    (pause, retry)
}

/// Review of intentd#3739: Try again checked the Error status, then a new
/// message's redrive started the turn. The retry must not abort that turn.
#[intent_test_macros::daemon_test]
async fn a_retry_racing_a_new_message_does_not_cancel_its_turn() {
    let next = FakeRuntime::new();
    let (_tmp, mgr, ws, id) =
        remote_failed_first_turn("retry-vs-send", vec![Launch::Runs(next.clone())]).await;

    let (pause, retry) = paused_retry(&mgr, &id, &ws).await;
    send(&mgr, &id, &ws, "message alpha").await;
    next.wait_prompts(1).await;
    pause.release();
    retry.await.unwrap();
    next.finish.add_permits(8);
    wait_delivered(&mgr, &id, &next, &[FIRST_MESSAGE, "message alpha"]).await;

    assert_delivered_once_in_order(&mgr, &id, &next, &[FIRST_MESSAGE, "message alpha"]);
    assert_eq!(
        next.cancels.load(Ordering::SeqCst),
        0,
        "{}",
        all_prompts(&next)
    );
}

/// Two Try again clicks: the second must not abort the turn the first started.
#[intent_test_macros::daemon_test]
async fn a_second_retry_does_not_cancel_the_first_ones_turn() {
    let next = FakeRuntime::new();
    let (_tmp, mgr, ws, id) =
        remote_failed_first_turn("retry-vs-retry", vec![Launch::Runs(next.clone())]).await;

    let (pause, second) = paused_retry(&mgr, &id, &ws).await;
    mgr.agent_retry(id.clone(), ws.clone()).await.unwrap();
    next.wait_prompts(1).await;
    pause.release();
    second.await.unwrap();
    next.finish.add_permits(8);
    wait_delivered(&mgr, &id, &next, &[FIRST_MESSAGE]).await;

    assert_delivered_once_in_order(&mgr, &id, &next, &[FIRST_MESSAGE]);
    assert_eq!(
        next.cancels.load(Ordering::SeqCst),
        0,
        "{}",
        all_prompts(&next)
    );
}

/// Try again and a new message at once, across interleavings: every message
/// reaches the provider once, in order.
/// The gap the sweep above can hit: `Try again` lifted the failed turn's
/// park and freed the slot, but its drain has not started. A message sent
/// then waits behind the failed one instead of running first on its own.
#[intent_test_macros::daemon_test]
async fn a_message_sent_after_try_again_lifts_the_park_follows_the_failed_one() {
    let next = FakeRuntime::new();
    next.finish.add_permits(8);
    let (_tmp, mgr, ws, id) =
        remote_failed_first_turn("lifted-then-send", vec![Launch::Runs(next.clone())]).await;

    let session = mgr
        .services
        .store
        .get_agent_session_summary(&id)
        .await
        .unwrap();
    let (redriven, stale) = mgr.lift_failed_park(&id, &session, None).await.unwrap();
    assert!(redriven);
    if let Some(child) = stale {
        child.kill_tree().await;
    }

    send(&mgr, &id, &ws, "message alpha").await;
    wait_delivered(&mgr, &id, &next, &[FIRST_MESSAGE, "message alpha"]).await;
    assert_delivered_once_in_order(&mgr, &id, &next, &[FIRST_MESSAGE, "message alpha"]);
}

#[intent_test_macros::daemon_test]
async fn a_retry_and_a_new_message_at_once_deliver_every_message_once() {
    for yields in 0..6u32 {
        let next = FakeRuntime::new();
        next.finish.add_permits(8);
        let (_tmp, mgr, ws, id) = remote_failed_first_turn(
            &format!("retry-and-send-{yields}"),
            vec![Launch::Runs(next.clone())],
        )
        .await;

        let delayed_send = async {
            for _ in 0..yields {
                tokio::task::yield_now().await;
            }
            send(&mgr, &id, &ws, "message alpha").await;
        };
        let (retried, ()) = tokio::join!(mgr.agent_retry(id.clone(), ws.clone()), delayed_send);
        retried.unwrap();
        wait_delivered(&mgr, &id, &next, &[FIRST_MESSAGE, "message alpha"]).await;

        assert_delivered_once_in_order(&mgr, &id, &next, &[FIRST_MESSAGE, "message alpha"]);
    }
}

/// Review of intentd#3739: the store fails while a new message lifts the
/// failed turn's park. The message is already queued, so the send reports
/// it queued (a failure would make the client send it again), and the next
/// Try again delivers both.
#[intent_test_macros::daemon_test]
async fn a_store_error_after_queueing_reports_the_message_queued() {
    let next = FakeRuntime::new();
    next.finish.add_permits(8);
    let (_tmp, mgr, ws, id) =
        remote_failed_first_turn("redrive-store-error", vec![Launch::Runs(next.clone())]).await;

    mgr.turn_schedule
        .inject(crate::agent_manager::turn_schedule::TurnFault::RedriveStore);
    let result = mgr
        .send_message(
            id.clone(),
            ws.clone(),
            "message alpha".into(),
            None,
            super::super::super::TurnOptions::default(),
        )
        .await
        .expect("the queued message is not reported as failed");
    assert_eq!(result["queued"], json!(true), "{result}");
    assert_eq!(mgr.services.queue_snapshot(&id).len(), 2);

    mgr.agent_retry(id.clone(), ws.clone()).await.unwrap();
    wait_delivered(&mgr, &id, &next, &[FIRST_MESSAGE, "message alpha"]).await;

    assert_delivered_once_in_order(&mgr, &id, &next, &[FIRST_MESSAGE, "message alpha"]);
}

/// A new message's turn starts but its `Active` write fails, so the store
/// still says `Error`. Try again must not take that turn for the failed one
/// and cancel it.
#[intent_test_macros::daemon_test]
async fn a_retry_does_not_cancel_a_turn_whose_active_write_failed() {
    let next = FakeRuntime::new();
    let (_tmp, mgr, ws, id) =
        remote_failed_first_turn("retry-vs-unrecorded", vec![Launch::Runs(next.clone())]).await;
    assert!(
        mgr.services.clear_queue(&id),
        "the failed message was queued"
    );

    mgr.turn_schedule
        .inject(crate::agent_manager::turn_schedule::TurnFault::ActiveWrite);
    send(&mgr, &id, &ws, "message alpha").await;
    next.wait_prompts(1).await;
    assert_eq!(
        mgr.services
            .store
            .get_agent_session_status(&id)
            .await
            .unwrap(),
        AgentStatus::Error,
        "the Active write failed"
    );

    let retried = mgr.agent_retry(id.clone(), ws.clone()).await.unwrap();
    assert_eq!(retried["ok"], json!(true), "{retried}");
    assert_eq!(retried["redriven"], json!(true), "{retried}");
    next.finish.add_permits(8);
    wait_delivered(&mgr, &id, &next, &["message alpha"]).await;

    assert_delivered_once_in_order(&mgr, &id, &next, &["message alpha"]);
    assert_eq!(
        next.cancels.load(Ordering::SeqCst),
        0,
        "{}",
        all_prompts(&next)
    );
}

/// The turn whose `Active` write failed then fails for real, requeues its
/// message and still holds the slot: Try again owns that failure, tears the
/// worker down and redrives the message on a fresh turn.
#[intent_test_macros::daemon_test]
async fn a_retry_still_recovers_a_real_failure_after_an_unrecorded_turn_start() {
    let next = FakeRuntime::new();
    let after = FakeRuntime::new();
    after.finish.add_permits(8);
    let (_tmp, mgr, ws, id) = remote_failed_first_turn(
        "retry-after-unrecorded",
        vec![Launch::Runs(next.clone()), Launch::Runs(after.clone())],
    )
    .await;
    assert!(
        mgr.services.clear_queue(&id),
        "the failed message was queued"
    );

    mgr.turn_schedule
        .inject(crate::agent_manager::turn_schedule::TurnFault::ActiveWrite);
    send(&mgr, &id, &ws, "message alpha").await;
    next.wait_prompts(1).await;
    crate::agent_manager::persist_terminal_error_status_via_services(
        &mgr.services,
        &id,
        &ws,
        "the provider failed",
    )
    .await;
    let options = super::super::super::TurnOptions::default();
    mgr.services
        .enqueue_submission(
            &id,
            None,
            "message alpha".into(),
            None,
            None,
            None,
            None,
            false,
            options.origin,
        )
        .unwrap();
    assert!(mgr.is_busy(&id), "the failed worker still holds the slot");

    let retried = mgr.agent_retry(id.clone(), ws.clone()).await.unwrap();
    assert_eq!(retried["ok"], json!(true), "{retried}");
    assert_eq!(retried["redriven"], json!(true), "{retried}");
    wait_delivered(&mgr, &id, &after, &["message alpha"]).await;

    assert_delivered_once_in_order(&mgr, &id, &after, &["message alpha"]);
    assert_ne!(
        mgr.services
            .store
            .get_agent_session_status(&id)
            .await
            .unwrap(),
        AgentStatus::Error,
        "the redriven turn ended the Error park"
    );
}

/// A remote backup that streams only Claude Code's text-only Fable limit
/// notice before failing with `-32603` must neither confirm the remote
/// failover (no premature "continuing on <backup>" banner) nor falsely mark
/// the backup as working in the shared quota cache; it stays exhausted and
/// surfaces a `quota-exceeded` failure on the backup.
#[intent_test_macros::daemon_test]
async fn a_remote_backup_streaming_only_a_quota_notice_is_not_confirmed_or_marked_working() {
    let ws = WorkspaceId::from("ws-remote-backup-limit-notice");
    let id = AgentId::from("agent-remote-backup-limit-notice");
    let fable_notice = "You've reached your Fable limit. Switch to another model, or manage \
        usage credits at https://claude.ai/settings/usage?from=cc_cli_limit_message, to continue.";
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let backup_run = FakeRuntime::new();
    backup_run.quota_failures.store(1, Ordering::SeqCst);
    *backup_run.before_quota.lock().unwrap() = Some((fable_notice.into(), None));
    *backup_run.quota_error.lock().unwrap() = Some(intent_acp::JsonRpcError {
        code: -32603,
        message: format!("node-turn-failed: JSON-RPC error -32603: Internal error: {fable_notice}"),
        data: None,
    });
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup_run.clone()),
    ]);
    let (_tmp, mgr, backup) = remote_agent_with_backup_env(
        port.clone(),
        &id,
        &ws,
        json!([{ "key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-backup-1" }]),
    )
    .await;
    let mut sub = mgr
        .services
        .event_bus
        .as_ref()
        .unwrap()
        .subscribe(crate::events::SubscriptionFilter::default());

    send(&mgr, &id, &ws, "hello").await;
    backup_run.wait_prompts(1).await;
    wait_idle(&mgr, &id).await;

    let mut failed_events = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(100)),
        sub.recv(),
    )
    .await
    {
        for event in batch {
            if event.event_type == intent_core::events::AGENT_FAILED {
                failed_events.push(event);
            }
        }
    }
    assert_eq!(failed_events.len(), 1, "{failed_events:#?}");
    assert_eq!(failed_events[0].data["errorCode"], json!("quota-exceeded"));
    assert_eq!(failed_events[0].data["providerId"], json!(backup));

    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.status, AgentStatus::Error);
    assert_eq!(session.provider.as_deref(), Some(backup.as_str()));
    assert!(
        mgr.services.exhausted_providers().contains(&backup),
        "backup must be marked exhausted in the shared quota cache"
    );
    assert!(
        !mgr.services.provider_quota_cache.is_known_working(&backup),
        "limit-notice text must not mark the backup as working"
    );
    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    assert!(
        failover_rows(&messages).is_empty(),
        "a backup that only printed a limit notice before failing must not persist a premature failover banner: {messages:#?}"
    );
}

/// When remote backup 1 streams only a Fable limit notice and fails with
/// quota, failover chains to backup 2 and writes a single `provider_failover`
/// notice bridging the original provider to backup 2 (no premature backup-1
/// banner and no stray `model_changed` row).
#[intent_test_macros::daemon_test]
async fn a_remote_backup_hitting_fable_limit_chains_cleanly_to_the_next_backup() {
    let ws = WorkspaceId::from("ws-remote-backup-chain-fable");
    let id = AgentId::from("agent-remote-backup-chain-fable");
    let fable_notice = "You've reached your Fable limit. Switch to another model, or manage \
        usage credits at https://claude.ai/settings/usage?from=cc_cli_limit_message, to continue.";
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let backup1_run = FakeRuntime::new();
    backup1_run.quota_failures.store(1, Ordering::SeqCst);
    *backup1_run.before_quota.lock().unwrap() = Some((fable_notice.into(), None));
    *backup1_run.quota_error.lock().unwrap() = Some(intent_acp::JsonRpcError {
        code: -32603,
        message: format!("node-turn-failed: JSON-RPC error -32603: Internal error: {fable_notice}"),
        data: None,
    });
    let backup2_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup1_run.clone()),
        Launch::Runs(backup2_run.clone()),
    ]);
    let (_tmp, mgr, backup1) = remote_agent_with_backup_env(
        port.clone(),
        &id,
        &ws,
        json!([{ "key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-backup-1" }]),
    )
    .await;
    let backup2 = mgr
        .services
        .provider_profiles_create_impl(json!({
            "baseProviderId": "claude-code",
            "name": "Backup 2",
            "backup": true,
            "env": [{ "key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-backup-2" }],
        }))
        .await
        .expect("create second backup")["profile"]["providerRef"]
        .as_str()
        .unwrap()
        .to_owned();

    send(&mgr, &id, &ws, "hello").await;
    backup2_run.wait_prompts(1).await;
    backup2_run.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 3);
    assert_eq!(backup1_run.prompts.lock().unwrap().len(), 1);
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some(backup2.as_str()));
    assert_ne!(session.status, AgentStatus::Error);
    assert!(mgr.services.exhausted_providers().contains(&backup1));
    assert!(!mgr.services.provider_quota_cache.is_known_working(&backup1));

    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    let rows = failover_rows(&messages);
    assert_eq!(rows.len(), 1, "{messages:#?}");
    let md = rows[0].metadata.as_ref().unwrap();
    assert_eq!(md["fromProvider"], json!("claude-code"));
    assert_eq!(md["toProvider"], json!(backup2));
    assert!(
        !messages.iter().any(|m| {
            m.metadata.as_ref().and_then(|md| md["type"].as_str()) == Some("model_changed")
        }),
        "chained remote failover must not emit a stray model_changed row: {messages:#?}"
    );
}

/// A remote backup that rejects with a quota error before any output must
/// chain to the next backup rather than being misread as a node start failure
/// (`remote-failover-unavailable: ... couldn't start there`).
#[intent_test_macros::daemon_test]
async fn a_remote_backup_with_pre_output_quota_failure_chains_to_the_next_backup() {
    let ws = WorkspaceId::from("ws-remote-backup-pre-output-quota");
    let id = AgentId::from("agent-remote-backup-pre-output-quota");
    let primary = FakeRuntime::new();
    primary.quota_failures.store(1, Ordering::SeqCst);
    let backup1_run = FakeRuntime::new();
    backup1_run.quota_failures.store(1, Ordering::SeqCst);
    let backup2_run = FakeRuntime::new();
    let port = ScriptedRemote::new(vec![
        Launch::Runs(primary.clone()),
        Launch::Runs(backup1_run.clone()),
        Launch::Runs(backup2_run.clone()),
    ]);
    let (_tmp, mgr, _backup1) = remote_agent_with_backup_env(
        port.clone(),
        &id,
        &ws,
        json!([{ "key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-backup-1" }]),
    )
    .await;
    let backup2 = mgr
        .services
        .provider_profiles_create_impl(json!({
            "baseProviderId": "claude-code",
            "name": "Backup 2",
            "backup": true,
            "env": [{ "key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-backup-2" }],
        }))
        .await
        .expect("create second backup")["profile"]["providerRef"]
        .as_str()
        .unwrap()
        .to_owned();

    send(&mgr, &id, &ws, "hello").await;
    backup2_run.wait_prompts(1).await;
    backup2_run.finish.add_permits(1);
    wait_idle(&mgr, &id).await;

    assert_eq!(port.asked.load(Ordering::SeqCst), 3);
    let session = mgr
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(session.provider.as_deref(), Some(backup2.as_str()));
    assert_ne!(session.status, AgentStatus::Error);
    let messages = mgr
        .services
        .store
        .get_agent_messages(&id, None)
        .await
        .unwrap();
    let rows = failover_rows(&messages);
    assert_eq!(rows.len(), 1, "{messages:#?}");
    let md = rows[0].metadata.as_ref().unwrap();
    assert_eq!(md["fromProvider"], json!("claude-code"));
    assert_eq!(md["toProvider"], json!(backup2));
}

#[path = "turn_interleaving_tests.rs"]
mod turn_interleaving_tests;
