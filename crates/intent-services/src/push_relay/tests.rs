use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use intent_core::{
    with_caller, AgentId, AgentLite, AgentStatus, Caller, Error, HostRole, PrincipalId, Workspace,
    WorkspaceAttention, WorkspaceDisplayStatus, WorkspaceId,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::Instant;

use super::state::{
    attention_trigger_allowed, build_state, choose_notice, idle_alert_allowed,
    is_top_level_notifiable, AttentionTrigger, DesktopActivity, IdleAgent, NoticeKind, Pending,
    PendingEvents, RecentAttention, Settled, WorkspaceRun, ATTENTION_IDLE_SUPPRESS, DEBOUNCE,
    DESKTOP_GRACE,
};
use super::{proof::DaemonKey, subject_for, Publisher};
use crate::presence::Desk;
use crate::test_support::capability_fixtures::host_role::fixture;
use crate::test_support::fixtures::{session, TempDb};
use crate::Services;

#[test]
fn proof_matches_the_shared_golden_vector() {
    let v: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/push-relay-daemon-proof.json"
    ))
    .unwrap();
    let s = |k: &str| v[k].as_str().unwrap();
    let seed = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(s("seed"))
        .unwrap();
    let key = DaemonKey::from_seed(&seed).unwrap();
    assert_eq!(key.public_key(), s("publicKey"));
    assert_eq!(key.daemon_id(), s("daemonId"));
    let jws = key.proof(
        s("method"),
        s("path"),
        s("body").as_bytes(),
        v["iat"].as_i64().unwrap(),
        s("jti"),
    );
    assert_eq!(jws, s("jws"));
}

#[test]
fn pending_coalesces_changes_into_one_flush_per_window() {
    let mut pending = Pending::default();
    let ws = WorkspaceId::new();
    let t0 = Instant::now();
    let idle = |id: &str| IdleAgent {
        id: AgentId::from(id),
        name: None,
    };
    pending.note(ws.clone(), t0, Some(idle("a")), None);
    pending.note(ws.clone(), t0 + DEBOUNCE / 2, None, None);
    pending.note(ws.clone(), t0 + DEBOUNCE / 2, Some(idle("b")), None);
    pending.note(ws.clone(), t0 + DEBOUNCE / 2, Some(idle("a")), None);
    assert_eq!(
        pending.next_due(),
        Some(t0 + DEBOUNCE),
        "later changes do not push the window"
    );
    assert!(pending.take_due(t0 + DEBOUNCE / 2).is_empty());
    let due = pending.take_due(t0 + DEBOUNCE);
    assert_eq!(due.len(), 1);
    let ids: Vec<_> = due[0].1.idle.iter().map(|a| a.id.0.as_str()).collect();
    assert_eq!(ids, ["b", "a"], "one entry per agent, latest last");
    assert_eq!(pending.next_due(), None);

    pending.note(ws, t0, None, None);
    pending.clear();
    assert!(
        pending.take_due(t0 + DEBOUNCE).is_empty(),
        "offline drops queued work"
    );
}

#[test]
fn a_done_notice_ends_running_during_the_idle_grace_window() {
    let mut settled = Settled::default();
    let ws = WorkspaceId::new();
    assert!(
        settled.running(&ws, WorkspaceRun::InFlight),
        "a turn in flight runs"
    );
    assert!(
        settled.running(
            &ws,
            WorkspaceRun::Grace {
                was_running: true,
                noticed: false,
            },
        ),
        "the grace window alone keeps running when already running, so turns back to back do not end the activity"
    );
    assert!(
        !settled.running(
            &ws,
            WorkspaceRun::Grace {
                was_running: true,
                noticed: true,
            },
        ),
        "done ends it at once"
    );
    assert!(
        !settled.running(
            &ws,
            WorkspaceRun::Grace {
                was_running: false,
                noticed: false,
            },
        ),
        "later publishes in the same grace window stay ended"
    );
    assert!(
        settled.running(&ws, WorkspaceRun::InFlight),
        "a new turn runs again"
    );
    assert!(
        settled.running(
            &ws,
            WorkspaceRun::Grace {
                was_running: true,
                noticed: false,
            },
        ),
        "and clears the mark"
    );
    assert!(!settled.running(
        &ws,
        WorkspaceRun::Grace {
            was_running: true,
            noticed: true,
        },
    ));
    assert!(!settled.running(&ws, WorkspaceRun::Idle));
    assert!(
        settled.running(
            &ws,
            WorkspaceRun::Grace {
                was_running: true,
                noticed: false,
            },
        ),
        "the window closing clears the mark too"
    );
}

#[test]
fn muted_completion_does_not_flip_running_true_during_idle_grace_window() {
    let mut settled = Settled::default();
    let ws = WorkspaceId::new();
    assert!(
        !settled.running(&ws, WorkspaceRun::Idle),
        "while only a muted agent runs, build_state reports activity_running = false"
    );
    assert!(
        !settled.running(
            &ws,
            WorkspaceRun::Grace {
                was_running: false,
                noticed: false,
            },
        ),
        "when the muted agent finishes during the 3s AgentRunning grace window, running stays false"
    );
    assert!(
        !settled.running(
            &ws,
            WorkspaceRun::Grace {
                was_running: false,
                noticed: false,
            },
        ),
        "subsequent publishes during the same grace window also stay false"
    );
    assert!(
        settled.running(&ws, WorkspaceRun::InFlight),
        "a subsequent unmuted turn in flight still flips running true"
    );
}

fn agents<'a>(svc: &'a Services, ws: &WorkspaceId) -> impl Fn(&str) -> AgentLite + 'a {
    let ws = ws.clone();
    move |id| svc.project_lite_with_flags(session(&AgentId::from(id), &ws))
}

#[tokio::test]
async fn idle_alerts_require_top_level_unmuted_agent_without_external_waits() {
    let tmp = TempDb::new();
    let (svc, _, _) = fixture(&tmp).await;
    let ws = WorkspaceId::new();
    let agent = agents(&svc, &ws);
    let done = AgentId::from("done");
    let running = |id: &str, muted: bool| {
        let mut a = agent(id);
        a.status = AgentStatus::Active;
        a.notifications_muted = muted;
        a
    };

    assert!(idle_alert_allowed(&done, &[agent("done"), agent("other")]));
    assert!(
        !idle_alert_allowed(&done, &[]),
        "a missing row fails closed so unverified sub-agents or muted agents cannot notify"
    );

    let mut background = agent("done");
    background.metadata.is_background = true;
    let mut muted = agent("done");
    muted.notifications_muted = true;
    let mut delegated = agent("done");
    delegated.parent_agent_id = Some(AgentId::from("parent"));
    let mut created_by_agent = agent("done");
    created_by_agent.metadata.created_by_agent_id = Some(AgentId::from("parent"));
    let mut retired = agent("done");
    retired.retired_at = Some("2026-12-26T00:00:00Z".into());
    let mut deleted = agent("done");
    deleted.status = AgentStatus::Deleted;
    let mut waiting_agents = agent("done");
    waiting_agents.waiting_for_agent_ids = vec![AgentId::from("child")];
    let mut waiting_hooks = agent("done");
    waiting_hooks.waiting_on_hooks = vec![json!({"hookId": "h1"})];
    let mut waiting_prs = agent("done");
    waiting_prs.waiting_on_pr_monitors = vec![json!({"monitorId": "m1"})];
    let mut waiting_scripts = agent("done");
    waiting_scripts.waiting_on_script_monitors = vec![json!({"monitorId": "s1"})];
    for row in vec![
        background,
        muted,
        delegated,
        created_by_agent,
        retired,
        deleted,
        waiting_agents,
        waiting_hooks,
        waiting_prs,
        waiting_scripts,
    ] {
        assert!(!idle_alert_allowed(&done, &[row]));
    }

    assert!(!idle_alert_allowed(
        &done,
        &[agent("done"), running("other", false)]
    ));
    assert!(idle_alert_allowed(
        &done,
        &[agent("done"), running("other", true)]
    ));
    let mut active_child = running("child", false);
    active_child.parent_agent_id = Some(AgentId::from("other-parent"));
    assert!(
        idle_alert_allowed(&done, &[agent("done"), active_child]),
        "a running sub-agent does not suppress an unrelated top-level completion"
    );
    let mut active_bg = running("bg", false);
    active_bg.metadata.is_background = true;
    assert!(
        idle_alert_allowed(&done, &[agent("done"), active_bg]),
        "a running background agent does not suppress a top-level completion"
    );
    let mut responding = agent("other");
    responding.is_responding = true;
    assert!(!idle_alert_allowed(&done, &[agent("done"), responding]));

    let idle_events = PendingEvents {
        idle: vec![IdleAgent {
            id: done.clone(),
            name: None,
        }],
        attention: Vec::new(),
    };
    let suppressed = std::collections::HashSet::new();
    let (kind, who) = choose_notice(&idle_events, &[agent("done")], &suppressed).unwrap();
    assert_eq!(kind, NoticeKind::Done);
    assert_eq!(who.name.as_deref(), Some("test-done"));
    assert_eq!(
        choose_notice(
            &idle_events,
            &[agent("done"), running("other", false)],
            &suppressed
        ),
        None
    );
}

#[tokio::test]
async fn attention_notices_only_fire_for_top_level_unmuted_questions_blockers_and_discussions() {
    let tmp = TempDb::new();
    let (svc, _, _) = fixture(&tmp).await;
    let ws = WorkspaceId::new();
    let agent = agents(&svc, &ws);
    let empty_suppressed = std::collections::HashSet::new();

    // Top-level unmuted blocker and discussion notify with the raising agent's identity.
    for kind in ["blocker", "discussion"] {
        let mut row = agent("top");
        row.metadata.attention_request_kind = Some(kind.into());
        let trigger = AttentionTrigger::Request {
            id: AgentId::from("top"),
            name: Some("Lead".into()),
        };
        let who = attention_trigger_allowed(&trigger, &[row.clone()]).expect(kind);
        assert_eq!(who.id, AgentId::from("top"));
        assert_eq!(who.name.as_deref(), Some("Lead"));

        // Muted or sub-agent blocker/discussion never notifies.
        let mut muted = row.clone();
        muted.notifications_muted = true;
        assert!(attention_trigger_allowed(&trigger, &[muted]).is_none());

        let mut child = row.clone();
        child.parent_agent_id = Some(AgentId::from("parent"));
        assert!(attention_trigger_allowed(&trigger, &[child]).is_none());

        let mut bg = row.clone();
        bg.metadata.is_background = true;
        assert!(attention_trigger_allowed(&trigger, &[bg]).is_none());

        // Cleared before debounce flush never notifies.
        let mut cleared = row.clone();
        cleared.metadata.attention_request_kind = None;
        assert!(attention_trigger_allowed(&trigger, &[cleared]).is_none());
    }

    // Top-level unmuted question notifies; dismissed/muted/sub-agent question does not.
    let mut question_agent = agent("asker");
    question_agent.metadata.pending_questions_message_id = Some("msg-1".into());
    let question_trigger = AttentionTrigger::Question {
        id: AgentId::from("asker"),
        message_id: "msg-1".into(),
    };
    let who = attention_trigger_allowed(&question_trigger, &[question_agent.clone()]).unwrap();
    assert_eq!(who.id, AgentId::from("asker"));
    assert_eq!(who.name.as_deref(), Some("test-asker"));

    let mut dismissed = question_agent.clone();
    dismissed.metadata.dismissed_questions_message_id = Some("msg-1".into());
    assert!(attention_trigger_allowed(&question_trigger, &[dismissed]).is_none());

    let mut muted_asker = question_agent.clone();
    muted_asker.notifications_muted = true;
    assert!(attention_trigger_allowed(&question_trigger, &[muted_asker]).is_none());

    let mut child_asker = question_agent.clone();
    child_asker.parent_agent_id = Some(AgentId::from("parent"));
    assert!(attention_trigger_allowed(&question_trigger, &[child_asker]).is_none());

    // Attention wins over paired idle in the same window, even if another agent is active.
    let mut running_sibling = agent("sibling");
    running_sibling.status = AgentStatus::Active;
    let combined = PendingEvents {
        idle: vec![IdleAgent {
            id: AgentId::from("asker"),
            name: None,
        }],
        attention: vec![question_trigger],
    };
    let (notice_kind, notice_who) = choose_notice(
        &combined,
        &[question_agent.clone(), running_sibling],
        &empty_suppressed,
    )
    .unwrap();
    assert_eq!(notice_kind, NoticeKind::NeedsAttention);
    assert_eq!(notice_who.id, AgentId::from("asker"));

    // A trailing idle right after an attention notice is suppressed within the dedup window.
    let t0 = Instant::now();
    let mut recent = RecentAttention::default();
    recent.record(AgentId::from("asker"), t0);
    let trailing_idle = PendingEvents {
        idle: vec![IdleAgent {
            id: AgentId::from("asker"),
            name: None,
        }],
        attention: Vec::new(),
    };
    assert_eq!(
        choose_notice(
            &trailing_idle,
            &[question_agent.clone()],
            &recent.active_ids(t0 + Duration::from_secs(1)),
        ),
        None
    );
    assert_eq!(
        choose_notice(
            &trailing_idle,
            &[question_agent],
            &recent.active_ids(t0 + ATTENTION_IDLE_SUPPRESS),
        )
        .map(|(k, _)| k),
        Some(NoticeKind::Done)
    );
}

fn make_event(workspace_id: &WorkspaceId, event_type: &str, data: Value) -> intent_core::Event {
    intent_core::Event {
        id: "ev-1".into(),
        workspace_id: workspace_id.clone(),
        timestamp: "2026-12-26T00:00:00Z".into(),
        event_type: event_type.into(),
        actor: intent_core::EventActor {
            actor_type: intent_core::ActorType::System,
            id: None,
            name: None,
            email: None,
            model: None,
            metadata: None,
        },
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    }
}

#[tokio::test]
async fn publisher_note_filters_non_notification_events_and_ignores_review_required() {
    let ws = WorkspaceId::new();
    let t0 = Instant::now();
    let mut publisher = Publisher::default();

    // Noisy agent:updated (no pendingQuestionsMessageId, no notificationsMuted) is ignored.
    publisher.note(
        &make_event(
            &ws,
            intent_core::events::AGENT_UPDATED,
            json!({ "agentId": "a1", "lastSeenMessageId": "m1" }),
        ),
        t0,
    );
    assert!(publisher.pending.next_due().is_none());

    // Dismissal agent:updated carries both dismissedQuestionsMessageId and pendingQuestionsMessageId: ignored.
    publisher.note(
        &make_event(
            &ws,
            intent_core::events::AGENT_UPDATED,
            json!({
                "agentId": "a1",
                "pendingQuestionsMessageId": "m1",
                "dismissedQuestionsMessageId": "m1"
            }),
        ),
        t0,
    );
    assert!(publisher.pending.next_due().is_none());

    // Muted or parented agent:attention-requested is ignored at fast path.
    publisher.note(
        &make_event(
            &ws,
            intent_core::events::AGENT_ATTENTION_REQUESTED,
            json!({
                "agentId": "child",
                "agentName": "Child",
                "kind": "blocker",
                "parentAgentId": "parent"
            }),
        ),
        t0,
    );
    publisher.note(
        &make_event(
            &ws,
            intent_core::events::AGENT_ATTENTION_REQUESTED,
            json!({
                "agentId": "muted",
                "agentName": "Muted",
                "kind": "discussion",
                "notificationsMuted": true
            }),
        ),
        t0,
    );
    assert!(publisher.pending.next_due().is_none());

    // Top-level question and blocker are queued.
    publisher.note(
        &make_event(
            &ws,
            intent_core::events::AGENT_UPDATED,
            json!({ "agentId": "top", "pendingQuestionsMessageId": "q-1" }),
        ),
        t0,
    );
    publisher.note(
        &make_event(
            &ws,
            intent_core::events::AGENT_ATTENTION_REQUESTED,
            json!({ "agentId": "top2", "agentName": "Top 2", "kind": "blocker" }),
        ),
        t0,
    );
    let due = publisher.pending.take_due(t0 + DEBOUNCE);
    assert_eq!(due.len(), 1);
    assert_eq!(
        due[0].1.attention,
        vec![
            AttentionTrigger::Question {
                id: AgentId::from("top"),
                message_id: "q-1".into(),
            },
            AttentionTrigger::Request {
                id: AgentId::from("top2"),
                name: Some("Top 2".into()),
            },
        ]
    );
}

#[tokio::test]
async fn state_skips_muted_agents_for_running_and_active_identity() {
    let tmp = TempDb::new();
    let (svc, _, _) = fixture(&tmp).await;
    let ws = Workspace {
        title: "Muted WS".into(),
        activity: intent_core::WorkspaceActivity::AgentRunning,
        ..Default::default()
    };
    let agent = agents(&svc, &ws.id);
    let mut muted_running = agent("muted");
    muted_running.status = AgentStatus::Active;
    muted_running.notifications_muted = true;
    assert!(!is_top_level_notifiable(&muted_running));

    let muted_only = build_state(&ws, &[muted_running.clone()], "now");
    assert!(!muted_only.running);
    assert_eq!(muted_only.agent_id, None);
    assert_eq!(muted_only.agent_name, None);

    let mut loud = agent("loud");
    loud.status = AgentStatus::Active;
    let mixed = build_state(&ws, &[muted_running, loud], "now");
    assert!(mixed.running);
    assert_eq!(mixed.agent_id.as_deref(), Some("loud"));
}

#[tokio::test]
async fn state_names_the_active_foreground_agent_and_hides_empty_values() {
    let tmp = TempDb::new();
    let (svc, _, _) = fixture(&tmp).await;
    let ws = Workspace {
        title: "  ".into(),
        branch: "feat/x".into(),
        status_message: Some(" ".into()),
        attention: WorkspaceAttention::None,
        display_status: Some(WorkspaceDisplayStatus::InProgress),
        last_activity: None,
        updated_at: "2026-11-12T17:00:00Z".into(),
        ..Default::default()
    };
    let agent = agents(&svc, &ws.id);
    let mut background = agent("bg");
    background.status = AgentStatus::Active;
    background.metadata.is_background = true;
    background.last_activity = Some("2026-11-12T18:00:00Z".into());
    let mut fg = agent("fg");
    fg.status = AgentStatus::Processing;
    let state = build_state(&ws, &[background, fg, agent("idle")], "now");
    assert_eq!(state.title, "feat/x");
    assert_eq!(state.status_message, None);
    assert_eq!(state.attention, None);
    assert_eq!(state.display_status.as_deref(), Some("in_progress"));
    assert_eq!(state.agent_id.as_deref(), Some("fg"));
    assert_eq!(state.last_activity, "2026-11-12T17:00:00Z");
}

type DeleteGate = (
    String,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<u16>,
);

/// A local stand-in for the relay: records each request after checking its
/// proof binds the method and path, and answers from a script.
#[derive(Clone, Default)]
struct FakeRelay {
    seen: Arc<Mutex<Vec<(String, String, Value)>>>,
    delete_status: Arc<Mutex<u16>>,
    delete_gate: Arc<Mutex<Option<DeleteGate>>>,
    forget_daemon: Arc<Mutex<bool>>,
    /// The publish reply, as the relay counts linked phones and unused tokens.
    link_counts: Arc<Mutex<Value>>,
}

impl FakeRelay {
    async fn start() -> (Self, String) {
        let relay = Self::default();
        *relay.delete_status.lock().unwrap() = 204;
        *relay.link_counts.lock().unwrap() = json!({"linkedDevices": 1, "pendingLinks": 0});
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let handle = relay.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(handle.clone().serve(stream));
            }
        });
        (relay, url)
    }

    async fn serve(self, mut stream: tokio::net::TcpStream) {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let head_end = loop {
            let n = stream.read(&mut chunk).await.unwrap_or(0);
            if n == 0 {
                return;
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
        let header = |name: &str| {
            head.lines()
                .find_map(|l| {
                    l.split_once(':')
                        .filter(|(k, _)| k.eq_ignore_ascii_case(name))
                })
                .map(|(_, v)| v.trim().to_string())
        };
        let length: usize = header("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        while buf.len() < head_end + length {
            let n = stream.read(&mut chunk).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        let mut line = head.lines().next().unwrap_or("").split(' ');
        let method = line.next().unwrap_or("").to_string();
        let path = line.next().unwrap_or("").to_string();
        let body: Value = serde_json::from_slice(&buf[head_end..]).unwrap_or(Value::Null);
        let jws = header("authorization").unwrap_or_default();
        let payload = jws
            .strip_prefix("IntentProof ")
            .and_then(|j| j.split('.').nth(1))
            .and_then(|p| {
                base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(p)
                    .ok()
            })
            .and_then(|p| serde_json::from_slice::<Value>(&p).ok())
            .unwrap_or_default();
        assert_eq!(payload["htm"], method.as_str());
        assert_eq!(payload["htu"], path.as_str());
        self.seen
            .lock()
            .unwrap()
            .push((method.clone(), path.clone(), body));
        let gate = (method == "DELETE").then(|| {
            let mut slot = self.delete_gate.lock().unwrap();
            if slot
                .as_ref()
                .is_some_and(|(suffix, ..)| path.ends_with(suffix))
            {
                slot.take()
            } else {
                None
            }
        });
        let gated_status = if let Some(Some((_, entered, release))) = gate {
            let _ = entered.send(());
            release.await.ok()
        } else {
            None
        };
        let forget =
            path != "/v1/daemons" && std::mem::take(&mut *self.forget_daemon.lock().unwrap());
        let (status, reply) = match method.as_str() {
            _ if forget => (
                401,
                json!({"error": "unknown daemon", "code": "unknown_signer"}).to_string(),
            ),
            "POST" if path == "/v1/daemons" => {
                (200, json!({"daemonId": payload["sub"]}).to_string())
            }
            "POST" => (
                200,
                json!({"linkToken": "token-1", "expiresAt": 1_800_000_600}).to_string(),
            ),
            "DELETE" => (
                gated_status.unwrap_or_else(|| *self.delete_status.lock().unwrap()),
                String::new(),
            ),
            "PUT" => (200, self.link_counts.lock().unwrap().to_string()),
            _ => (204, String::new()),
        };
        let response = format!(
            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
            reply.len()
        );
        let _ = stream.write_all(response.as_bytes()).await;
    }

    fn take(&self) -> Vec<(String, String, Value)> {
        std::mem::take(&mut *self.seen.lock().unwrap())
    }
}

async fn linked_services(
    tmp: &TempDb,
    enabled: bool,
) -> (Services, PrincipalId, PrincipalId, FakeRelay) {
    let (svc, owner, member) = fixture(tmp).await;
    let config = tmp.path.with_extension("toml");
    std::fs::write(&config, format!("[push]\nrelayEnabled = {enabled}\n")).unwrap();
    let svc = svc
        .with_settings_registry(Arc::new(crate::SettingsRegistry::load(config).unwrap()))
        .with_secret_store(Arc::new(crate::settings::InMemorySecretStore::default()));
    let (relay, url) = FakeRelay::start().await;
    *svc.push_relay.url.lock().unwrap() = Some(url);
    (svc, owner, member, relay)
}

fn wire(principal_id: &PrincipalId, host_role: HostRole) -> Caller {
    Caller::Wire {
        principal_id: principal_id.clone(),
        host_role,
    }
}

#[tokio::test]
async fn links_are_created_and_revoked_at_the_relay() {
    let tmp = TempDb::new();
    let (svc, owner, member, relay) = linked_services(&tmp, true).await;
    let link = with_caller(wire(&owner, HostRole::Owner), svc.push_create_link_op())
        .await
        .unwrap();
    let key = svc.push_key().await.unwrap();
    let daemon = key.daemon_id();
    assert_eq!(link["linkToken"], "token-1");
    assert_eq!(link["expiresAt"], "2027-01-15T08:10:00Z");
    assert_eq!(link["daemonId"], daemon.as_str());
    let owner_subject = subject_for(&owner);
    assert_eq!(
        relay.take(),
        [
            (
                "POST".into(),
                "/v1/daemons".into(),
                json!({"publicKey": key.public_key()})
            ),
            (
                "POST".into(),
                format!("/v1/daemons/{daemon}/links"),
                json!({"subject": owner_subject})
            ),
        ]
    );

    with_caller(wire(&member, HostRole::Member), svc.push_create_link_op())
        .await
        .unwrap();
    let calls = relay.take();
    assert_eq!(calls.len(), 1, "the daemon registers once: {calls:?}");
    assert_ne!(subject_for(&member), owner_subject);

    let status = with_caller(wire(&owner, HostRole::Owner), svc.push_status_op())
        .await
        .unwrap();
    assert_eq!(status["linked"], true);
    let revoked = with_caller(wire(&owner, HostRole::Owner), svc.push_revoke_link_op())
        .await
        .unwrap();
    assert_eq!(revoked, json!({"revoked": true}));
    assert_eq!(
        relay.take(),
        [(
            "DELETE".into(),
            format!("/v1/daemons/{daemon}/links/{owner_subject}"),
            Value::Null
        )]
    );
    let status = with_caller(wire(&owner, HostRole::Owner), svc.push_status_op())
        .await
        .unwrap();
    assert_eq!(status["linked"], false);
}

#[tokio::test]
async fn a_revoked_principal_is_unlinked_once_the_relay_answers() {
    let tmp = TempDb::new();
    let (svc, _, member, relay) = linked_services(&tmp, true).await;
    with_caller(wire(&member, HostRole::Member), svc.push_create_link_op())
        .await
        .unwrap();
    relay.take();
    *relay.delete_status.lock().unwrap() = 503;
    assert!(!svc
        .push_queue_revocation(subject_for(&member))
        .await
        .unwrap());
    assert!(
        !svc.push_flush_revocations().await,
        "still pending after a 503"
    );
    *relay.delete_status.lock().unwrap() = 204;
    assert!(svc.push_flush_revocations().await);
    let deletes = relay.take();
    assert_eq!(deletes.len(), 3);
    assert!(deletes.iter().all(|(m, ..)| m == "DELETE"));
    assert!(svc.push_flush_revocations().await);
    assert!(relay.take().is_empty(), "nothing left to retry");
}

#[tokio::test]
async fn a_failed_unlink_is_retried_by_the_publisher() {
    let tmp = TempDb::new();
    let (svc, _, member, relay) = linked_services(&tmp, true).await;
    with_caller(wire(&member, HostRole::Member), svc.push_create_link_op())
        .await
        .unwrap();
    let bus = crate::EventBus::new(svc.store.clone());
    let publisher = svc.clone();
    let task = intent_core::spawn_daemon(async move { publisher.push_publisher_loop(&bus).await });

    *relay.delete_status.lock().unwrap() = 503;
    let first = with_caller(wire(&member, HostRole::Member), svc.push_revoke_link_op())
        .await
        .unwrap();
    assert_eq!(first, json!({ "revoked": false }));
    *relay.delete_status.lock().unwrap() = 204;
    let cleared = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while !svc
                .push_persisted(|p| p.pending_revocations.is_empty())
                .await
                .unwrap()
            {
                // timing-guard: poll the persisted queue until the publisher's 1 s retry lands (bounded above).
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        },
    )
    .await;
    task.abort();
    assert!(
        cleared.is_ok(),
        "the publisher never retried the revocation"
    );
}

#[tokio::test]
async fn links_of_people_who_lost_host_access_are_revoked_on_reconcile() {
    let tmp = TempDb::new();
    let (svc, owner, member, relay) = linked_services(&tmp, true).await;
    for (who, role) in [(&owner, HostRole::Owner), (&member, HostRole::Member)] {
        with_caller(wire(who, role), svc.push_create_link_op())
            .await
            .unwrap();
    }
    relay.take();
    svc.store.remove_host_member(&member).await.unwrap();

    svc.push_reconcile_links().await;
    let deletes: Vec<String> = relay
        .take()
        .into_iter()
        .filter(|(m, ..)| m == "DELETE")
        .map(|(_, path, _)| path)
        .collect();
    assert_eq!(deletes.len(), 1);
    assert!(deletes[0].ends_with(&subject_for(&member)));
    let links = svc.push_persisted(|p| p.links.clone()).await.unwrap();
    assert!(links.contains(&subject_for(&owner)));
    assert!(!links.contains(&subject_for(&member)));
}

#[tokio::test]
async fn only_people_with_host_access_can_link_and_only_when_enabled() {
    let tmp = TempDb::new();
    let (svc, owner, member, relay) = linked_services(&tmp, false).await;
    let mut guest = svc.store.get_principal(&member).await.unwrap();
    guest.id = PrincipalId::new();
    svc.store.upsert_principal(&guest).await.unwrap();
    for caller in [
        wire(&guest.id, HostRole::Guest),
        Caller::Agent {
            agent_id: AgentId::from("agent"),
        },
    ] {
        let refused = with_caller(caller, svc.push_create_link_op()).await;
        assert!(matches!(refused, Err(Error::Forbidden(_))), "{refused:?}");
    }
    let off = with_caller(wire(&owner, HostRole::Owner), svc.push_create_link_op()).await;
    assert!(matches!(off, Err(Error::InvalidParams(_))), "{off:?}");
    assert!(relay.take().is_empty());
}

#[tokio::test]
async fn an_unknown_signer_registers_again_and_retries_once() {
    let tmp = TempDb::new();
    let (svc, owner, _, relay) = linked_services(&tmp, true).await;
    with_caller(wire(&owner, HostRole::Owner), svc.push_create_link_op())
        .await
        .unwrap();
    relay.take();
    *relay.forget_daemon.lock().unwrap() = true;
    let link = with_caller(wire(&owner, HostRole::Owner), svc.push_create_link_op())
        .await
        .unwrap();
    assert_eq!(link["linkToken"], "token-1");
    let paths: Vec<_> = relay
        .take()
        .into_iter()
        .map(|(m, p, _)| format!("{m} {p}"))
        .collect();
    let daemon = svc.push_key().await.unwrap().daemon_id();
    let link_path = format!("POST /v1/daemons/{daemon}/links");
    assert_eq!(
        paths,
        [link_path.clone(), "POST /v1/daemons".into(), link_path]
    );
}

/// The full publish as the publisher loop runs it: under the daemon caller.
async fn sync_all(svc: &Services) {
    let svc = svc.clone();
    intent_core::spawn_daemon(async move { svc.push_sync_all(&mut Publisher::default()).await })
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn publishing_pauses_while_no_phone_can_receive_it() {
    let tmp = TempDb::new();
    let (svc, owner, _, relay) = linked_services(&tmp, true).await;
    with_caller(wire(&owner, HostRole::Owner), svc.push_create_link_op())
        .await
        .unwrap();

    sync_all(&svc).await;
    assert!(!svc.push_relay.dormant.load(Ordering::Relaxed));
    let status = with_caller(wire(&owner, HostRole::Owner), svc.push_status_op())
        .await
        .unwrap();
    assert_eq!(status["linkedDevices"], 1);

    *relay.link_counts.lock().unwrap() = json!({"linkedDevices": 0, "pendingLinks": 0});
    sync_all(&svc).await;
    assert!(svc.push_relay.dormant.load(Ordering::Relaxed));
    let status = with_caller(wire(&owner, HostRole::Owner), svc.push_status_op())
        .await
        .unwrap();
    assert_eq!(status["linkedDevices"], 0);

    with_caller(wire(&owner, HostRole::Owner), svc.push_create_link_op())
        .await
        .unwrap();
    assert!(!svc.push_relay.dormant.load(Ordering::Relaxed));
}

#[tokio::test]
async fn one_push_publisher_per_tenant() {
    let tmp = TempDb::new();
    let (svc_a, owner, _, relay_a) = linked_services(&tmp, true).await;
    let config = tmp.path.with_extension("toml");
    let secrets: Arc<dyn crate::settings::SecretStore> =
        Arc::new(crate::settings::InMemorySecretStore::default());
    let bus_a = crate::EventBus::new(svc_a.store.clone());
    let svc_a = svc_a
        .with_secret_store(Arc::clone(&secrets))
        .with_event_bus(bus_a);
    with_caller(wire(&owner, HostRole::Owner), svc_a.push_create_link_op())
        .await
        .unwrap();
    relay_a.take();

    let (relay_b, url_b) = FakeRelay::start().await;
    let bus_b = crate::EventBus::new(svc_a.store.clone());
    let svc_b = Services::new_isolated(svc_a.store.clone())
        .with_settings_registry(Arc::new(crate::SettingsRegistry::load(config).unwrap()))
        .with_secret_store(secrets)
        .with_event_bus(bus_b);
    svc_b.set_push_relay_url_for_test(url_b);
    svc_a.set_push_publisher_lease_timing_for_test(
        super::PUSH_PUBLISHER_LEASE_TTL,
        Duration::from_millis(50),
    );
    svc_b.set_push_publisher_lease_timing_for_test(
        super::PUSH_PUBLISHER_LEASE_TTL,
        Duration::from_millis(50),
    );

    // Publisher A starts first and claims the lease.
    let task_a = svc_a.spawn_push_publisher();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !svc_a.is_push_publishing_for_test() {
                // timing-guard: poll until publisher A completes its initial sync
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("publisher A goes online");
    assert!(
        relay_a
            .take()
            .iter()
            .any(|(m, p, _)| m == "PUT" && p.ends_with("/workspaces")),
        "publisher A published"
    );

    // Publisher B starts against the same store while A holds the lease:
    // B must stay offline and send nothing.
    let task_b = svc_b.spawn_push_publisher();
    // timing-guard: negative path: give B several retry intervals while A holds the lease
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !svc_b.is_push_publishing_for_test(),
        "publisher B must not publish while A holds the lease"
    );
    assert!(
        relay_b.take().is_empty(),
        "publisher B must send nothing while A holds the lease"
    );

    // Graceful shutdown of A releases the lease at once; B takes over on its next retry.
    svc_a.begin_settings_shutdown();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        task_a,
    )
    .await
    .expect("publisher A exits cleanly")
    .unwrap();

    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !svc_b.is_push_publishing_for_test() {
                // timing-guard: poll until publisher B acquires the released lease and syncs
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("publisher B takes over once A releases the lease");
    assert!(
        relay_b
            .take()
            .iter()
            .any(|(m, p, _)| m == "PUT" && p.ends_with("/workspaces")),
        "publisher B published after takeover"
    );

    svc_b.begin_settings_shutdown();
    let _ = task_b.await;
}

#[tokio::test]
async fn a_push_publisher_that_loses_its_lease_stops_publishing() {
    let tmp = TempDb::new();
    let (svc, owner, _, relay) = linked_services(&tmp, true).await;
    let bus = crate::EventBus::new(svc.store.clone());
    let svc = svc.with_event_bus(bus.clone());
    with_caller(wire(&owner, HostRole::Owner), svc.push_create_link_op())
        .await
        .unwrap();
    relay.take();
    svc.set_push_publisher_lease_timing_for_test(
        super::PUSH_PUBLISHER_LEASE_TTL,
        Duration::from_millis(50),
    );

    let task = svc.spawn_push_publisher();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !svc.is_push_publishing_for_test() {
                // timing-guard: poll until publisher acquires the lease and goes online
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("publisher goes online");
    relay.take();

    // Force lease loss through the LeaseLoss test seam (takes the lease as
    // another holder and fires this publisher's fence).
    let loss = svc
        .push_publisher_lease_loss_for_test()
        .expect("active publisher exposes its LeaseLoss seam");
    let other_holder = loss.lose().await.expect("lose lease");

    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while svc.is_push_publishing_for_test() {
                // timing-guard: poll until publisher steps down after lease loss
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("publisher steps down on lease loss");

    // Waking the stepped-down publisher while another holder owns the lease
    // must produce zero relay requests.
    svc.push_relay.wake.notify_one();
    // timing-guard: negative path: give stepped-down publisher time to retry while lease is held
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(!svc.is_push_publishing_for_test());
    assert!(
        relay.take().is_empty(),
        "stepped-down publisher sends nothing while another holder owns the lease"
    );

    // Once the other holder releases the lease, the publisher reacquires it
    // on its retry and resumes publishing.
    svc.store.release_lease(other_holder).await.unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !svc.is_push_publishing_for_test() {
                // timing-guard: poll until publisher reacquires the released lease
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("publisher resumes after the other holder releases the lease");
    assert!(
        relay
            .take()
            .iter()
            .any(|(m, p, _)| m == "PUT" && p.ends_with("/workspaces")),
        "publisher synced after reacquiring the lease"
    );

    svc.begin_settings_shutdown();
    let _ = task.await;
}

#[tokio::test]
async fn a_replica_starts_no_push_publisher() {
    let tmp = TempDb::new();
    let (svc, owner, _, relay) = linked_services(&tmp, true).await;
    let bus = crate::EventBus::new(svc.store.clone());
    let svc = svc.with_event_bus(bus);
    with_caller(wire(&owner, HostRole::Owner), svc.push_create_link_op())
        .await
        .unwrap();
    relay.take();

    let (_tx, rx) = tokio::sync::watch::channel(Some("owner-a".to_owned()));
    let replica_state = crate::replica::ReplicaState::new(rx);
    let replica = svc.with_replica(replica_state.clone());

    let task = replica.spawn_push_publisher();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        task,
    )
    .await
    .expect("replica spawn_push_publisher returns immediately")
    .unwrap();
    assert_eq!(
        replica_state.refused_starts(),
        1,
        "replica refuses to start the push publisher"
    );
    assert!(
        relay.take().is_empty(),
        "replica must send nothing to the relay"
    );
}

#[tokio::test]
async fn reacquiring_the_lease_reloads_links_and_clears_dormant_state() {
    let tmp = TempDb::new();
    let (svc_a, owner, _, relay_a) = linked_services(&tmp, true).await;
    let config = tmp.path.with_extension("toml");
    let secrets: Arc<dyn crate::settings::SecretStore> =
        Arc::new(crate::settings::InMemorySecretStore::default());
    let bus_a = crate::EventBus::new(svc_a.store.clone());
    let svc_a = svc_a
        .with_secret_store(Arc::clone(&secrets))
        .with_event_bus(bus_a);
    svc_a.set_push_publisher_lease_timing_for_test(
        super::PUSH_PUBLISHER_LEASE_TTL,
        Duration::from_millis(50),
    );

    // Start A while no link exists and mark A dormant so both process-local
    // caches (`persisted` = empty, `dormant` = true) are populated.
    svc_a.push_relay.dormant.store(true, Ordering::Relaxed);
    let task_a = svc_a.spawn_push_publisher();
    let loss = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if let Some(loss) = svc_a.push_publisher_lease_loss_for_test() {
                    break loss;
                }
                // timing-guard: poll until publisher A acquires the lease
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("publisher A acquires the lease");
    // Give A a pass to load and cache the empty `persisted` state.
    // timing-guard: let A finish its initial idle check and cache empty links
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!svc_a.is_push_publishing_for_test());
    assert!(relay_a.take().is_empty());

    // A loses its lease and steps down.
    let other_holder = loss.lose().await.expect("lose A's lease");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while svc_a.push_publisher_lease_loss_for_test().is_some() {
                // timing-guard: poll until publisher A releases its local LeaseLoss slot
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("publisher A stepped down");

    // While A is standing by, B creates a phone link in the shared secret store.
    let (relay_b, url_b) = FakeRelay::start().await;
    let svc_b = Services::new_isolated(svc_a.store.clone())
        .with_settings_registry(Arc::new(crate::SettingsRegistry::load(config).unwrap()))
        .with_secret_store(secrets);
    svc_b.set_push_relay_url_for_test(url_b);
    with_caller(wire(&owner, HostRole::Owner), svc_b.push_create_link_op())
        .await
        .unwrap();
    let _ = relay_b.take();

    // Hand ownership back to A: A must reload links from the secret store,
    // clear its stale dormant flag, and publish.
    svc_a.store.release_lease(other_holder).await.unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !svc_a.is_push_publishing_for_test() {
                // timing-guard: poll until publisher A reacquires, reloads links, and syncs
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("publisher A reloads links and publishes after reacquiring the lease");
    assert!(
        relay_a
            .take()
            .iter()
            .any(|(m, p, _)| m == "PUT" && p.ends_with("/workspaces")),
        "publisher A published the newly linked phone's workspaces"
    );

    svc_a.begin_settings_shutdown();
    let _ = task_a.await;
}

#[test]
fn desktop_use_outlasts_a_quick_switch_away_but_not_stepping_away() {
    let mut desktop = DesktopActivity::default();
    let t0 = Instant::now();
    assert!(!desktop.observe(Desk::Away, t0), "nothing seen yet");
    assert!(desktop.observe(Desk::InUse, t0));
    assert!(desktop.active());
    assert!(!desktop.observe(Desk::Away, t0 + DESKTOP_GRACE / 2));
    assert_eq!(desktop.expires_at(), Some(t0 + DESKTOP_GRACE));
    assert!(desktop.observe(Desk::Away, t0 + DESKTOP_GRACE));
    assert!(!desktop.active());
    assert_eq!(desktop.expires_at(), None);

    assert!(desktop.observe(Desk::InUse, t0 + DESKTOP_GRACE));
    assert!(
        desktop.observe(Desk::Idle, t0 + DESKTOP_GRACE),
        "idle ends it at once"
    );
    assert!(!desktop.observe(Desk::Away, t0 + DESKTOP_GRACE));
}

#[tokio::test]
async fn rows_say_when_a_linked_person_is_at_a_computer_with_intent_open() {
    let tmp = TempDb::new();
    let (svc, owner, member, relay) = linked_services(&tmp, true).await;
    with_caller(wire(&owner, HostRole::Owner), svc.push_create_link_op())
        .await
        .unwrap();
    let ws = WorkspaceId::new();
    svc.store
        .insert_workspace(&crate::test_support::fixtures::workspace(&ws))
        .await
        .unwrap();
    let report = |who: PrincipalId, role: HostRole, params: Value| {
        let svc = svc.clone();
        with_caller(wire(&who, role), async move {
            let conn = who.as_str().to_string();
            svc.presence_connect_op(conn.clone()).await.unwrap();
            svc.presence_update_op(conn, params).await.unwrap();
        })
    };
    let open = json!({ "focus": [{ "workspaceId": ws }] });

    assert_eq!(svc.push_desk().await, Desk::Away);
    report(member, HostRole::Member, open.clone()).await;
    assert_eq!(
        svc.push_desk().await,
        Desk::Away,
        "only people who linked a phone count"
    );
    report(owner.clone(), HostRole::Owner, json!({ "focus": [] })).await;
    assert_eq!(
        svc.push_desk().await,
        Desk::Away,
        "a hidden window reports no focus"
    );
    report(
        owner.clone(),
        HostRole::Owner,
        json!({ "focus": [{ "workspaceId": ws }], "idle": true }),
    )
    .await;
    assert_eq!(svc.push_desk().await, Desk::Idle);
    report(owner, HostRole::Owner, open).await;
    assert_eq!(svc.push_desk().await, Desk::InUse);

    relay.take();
    let services = svc.clone();
    intent_core::spawn_daemon(async move {
        let mut publisher = Publisher::default();
        publisher.desktop.observe(Desk::InUse, Instant::now());
        services.push_sync_all(&mut publisher).await
    })
    .await
    .unwrap()
    .unwrap();
    let (_, _, body) = relay.take().pop().unwrap();
    assert_eq!(body["workspaces"][ws.as_str()]["desktopActive"], true);
}

#[tokio::test]
async fn push_publisher_does_not_hold_lease_when_disabled_and_tracks_settings_changes() {
    let tmp = TempDb::new();
    let (svc, owner, _, relay) = linked_services(&tmp, false).await;
    let bus = crate::EventBus::new(svc.store.clone());
    let svc = svc.with_event_bus(bus);
    svc.set_push_publisher_lease_timing_for_test(
        super::PUSH_PUBLISHER_LEASE_TTL,
        Duration::from_millis(50),
    );
    let registry = svc.settings_registry().expect("settings registry");

    // Start the publisher while push.relayEnabled = false: it must neither
    // acquire nor renew the push-publisher lease.
    let task = svc.spawn_push_publisher();
    // timing-guard: negative path: give the publisher time to mistakenly claim the lease
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        svc.push_publisher_lease_loss_for_test().is_none(),
        "disabled push publisher must not hold the lease"
    );
    assert!(!svc.is_push_publishing_for_test());
    let probe = svc
        .store
        .acquire_lease(
            super::PUSH_PUBLISHER_LEASE_SCOPE,
            super::PUSH_PUBLISHER_LEASE_KEY,
            Duration::from_secs(5),
        )
        .await
        .expect("probe acquire");
    assert!(
        probe.is_some(),
        "push-publisher lease must remain unheld while push relay is disabled"
    );
    svc.store.release_lease(probe.unwrap()).await.unwrap();

    // Enabling push.relayEnabled wakes the loop and claims the lease.
    registry
        .apply(&[("push.relayEnabled".into(), json!(true))])
        .expect("enable push relay");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while svc.push_publisher_lease_loss_for_test().is_none() {
                // timing-guard: poll until publisher claims the lease after enable
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("push publisher acquires lease once push.relayEnabled is true");

    let contested = svc
        .store
        .acquire_lease(
            super::PUSH_PUBLISHER_LEASE_SCOPE,
            super::PUSH_PUBLISHER_LEASE_KEY,
            Duration::from_secs(5),
        )
        .await
        .expect("contested acquire");
    assert!(
        contested.is_none(),
        "push-publisher lease must be held once push relay is enabled"
    );

    // Create a phone link and confirm publishing comes online.
    with_caller(wire(&owner, HostRole::Owner), svc.push_create_link_op())
        .await
        .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !svc.is_push_publishing_for_test() {
                // timing-guard: poll until publisher finishes initial sync
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("publisher goes online after link creation");
    relay.take();

    // Disabling push.relayEnabled clears the relay rows, goes offline, and
    // releases the lease immediately.
    registry
        .apply(&[("push.relayEnabled".into(), json!(false))])
        .expect("disable push relay");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while svc.push_publisher_lease_loss_for_test().is_some()
                || svc.is_push_publishing_for_test()
            {
                // timing-guard: poll until publisher clears relay and releases lease on disable
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("push publisher releases lease once push.relayEnabled is false");

    let cleared = relay.take();
    assert!(
        cleared.iter().any(|(m, p, b)| m == "PUT"
            && p.ends_with("/workspaces")
            && b["workspaces"] == json!({})),
        "disabling an online publisher clears relay rows: {cleared:?}"
    );
    let after_disable = svc
        .store
        .acquire_lease(
            super::PUSH_PUBLISHER_LEASE_SCOPE,
            super::PUSH_PUBLISHER_LEASE_KEY,
            Duration::from_secs(5),
        )
        .await
        .expect("acquire after disable");
    assert!(
        after_disable.is_some(),
        "push-publisher lease must be released when push relay is disabled"
    );
    svc.store
        .release_lease(after_disable.unwrap())
        .await
        .unwrap();

    // Re-enabling push.relayEnabled re-acquires the lease and resumes publishing.
    registry
        .apply(&[("push.relayEnabled".into(), json!(true))])
        .expect("re-enable push relay");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !svc.is_push_publishing_for_test() {
                // timing-guard: poll until publisher reacquires lease and resumes publishing
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("push publisher resumes after re-enable");

    svc.begin_settings_shutdown();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        task,
    )
    .await
    .expect("publisher exits cleanly on shutdown")
    .unwrap();
}

#[tokio::test]
async fn failed_revoke_is_retried_while_disabled_without_taking_lease() {
    let tmp = TempDb::new();
    let (svc, _, member, relay) = linked_services(&tmp, true).await;
    let bus = crate::EventBus::new(svc.store.clone());
    let svc = svc.with_event_bus(bus);
    let registry = svc.settings_registry().expect("settings registry");

    with_caller(wire(&member, HostRole::Member), svc.push_create_link_op())
        .await
        .unwrap();
    relay.take();

    // Disable push relay before spawning the publisher so no lease is held.
    registry
        .apply(&[("push.relayEnabled".into(), json!(false))])
        .expect("disable push relay");
    let task = svc.spawn_push_publisher();

    *relay.delete_status.lock().unwrap() = 503;
    let first = with_caller(wire(&member, HostRole::Member), svc.push_revoke_link_op())
        .await
        .unwrap();
    assert_eq!(first, json!({ "revoked": false }));
    assert!(
        svc.push_publisher_lease_loss_for_test().is_none(),
        "retrying revocations while disabled must not acquire the lease"
    );

    *relay.delete_status.lock().unwrap() = 204;
    let cleared = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while !svc
                .push_persisted(|p| p.pending_revocations.is_empty())
                .await
                .unwrap()
            {
                // timing-guard: poll persisted queue until the 1 s disabled retry lands
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        },
    )
    .await;
    assert!(
        cleared.is_ok(),
        "disabled publisher must still retry pending revocations"
    );
    assert!(
        svc.push_publisher_lease_loss_for_test().is_none(),
        "lease must remain unheld after disabled revocation retry succeeds"
    );
    let probe = svc
        .store
        .acquire_lease(
            super::PUSH_PUBLISHER_LEASE_SCOPE,
            super::PUSH_PUBLISHER_LEASE_KEY,
            Duration::from_secs(5),
        )
        .await
        .expect("probe acquire");
    assert!(probe.is_some(), "no push-publisher lease held in store");
    svc.store.release_lease(probe.unwrap()).await.unwrap();

    svc.begin_settings_shutdown();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        task,
    )
    .await
    .expect("publisher exits cleanly")
    .unwrap();
}

#[tokio::test]
async fn disabling_while_standing_by_on_contested_lease_stops_retrying() {
    let tmp = TempDb::new();
    let (svc, _, _, _) = linked_services(&tmp, true).await;
    let bus = crate::EventBus::new(svc.store.clone());
    let svc = svc.with_event_bus(bus);
    svc.set_push_publisher_lease_timing_for_test(
        Duration::from_secs(30),
        Duration::from_millis(50),
    );
    let registry = svc.settings_registry().expect("settings registry");

    // Hold the lease externally so the publisher enters standby retry wait.
    let external = svc
        .store
        .acquire_lease(
            super::PUSH_PUBLISHER_LEASE_SCOPE,
            super::PUSH_PUBLISHER_LEASE_KEY,
            Duration::from_secs(30),
        )
        .await
        .expect("external acquire")
        .expect("external lease");

    let task = svc.spawn_push_publisher();
    // timing-guard: let the publisher observe the contested lease and enter standby retry
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(svc.push_publisher_lease_loss_for_test().is_none());

    // Disable push relay while in standby, then release the external lease.
    registry
        .apply(&[("push.relayEnabled".into(), json!(false))])
        .expect("disable push relay");
    // timing-guard: let the standby loop observe the disable before releasing the lease
    tokio::time::sleep(Duration::from_millis(100)).await;
    svc.store.release_lease(external).await.unwrap();

    // Wait past several retry intervals: the disabled publisher must stay parked.
    // timing-guard: negative path: give disabled publisher multiple retry intervals
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        svc.push_publisher_lease_loss_for_test().is_none(),
        "disabled standby publisher must not claim a newly released lease"
    );
    let probe = svc
        .store
        .acquire_lease(
            super::PUSH_PUBLISHER_LEASE_SCOPE,
            super::PUSH_PUBLISHER_LEASE_KEY,
            Duration::from_secs(5),
        )
        .await
        .expect("probe acquire");
    assert!(probe.is_some(), "lease remains unheld after disable");
    svc.store.release_lease(probe.unwrap()).await.unwrap();

    svc.begin_settings_shutdown();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        task,
    )
    .await
    .expect("publisher exits cleanly")
    .unwrap();
}

struct CountingSecretStore {
    inner: Arc<crate::settings::InMemorySecretStore>,
    fail_loads: std::sync::atomic::AtomicUsize,
    load_calls: std::sync::atomic::AtomicUsize,
}

impl CountingSecretStore {
    fn new(inner: Arc<crate::settings::InMemorySecretStore>, fail_loads: usize) -> Self {
        Self {
            inner,
            fail_loads: std::sync::atomic::AtomicUsize::new(fail_loads),
            load_calls: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn load_calls(&self) -> usize {
        self.load_calls.load(Ordering::Relaxed)
    }
}

impl intent_core::SecretStore for CountingSecretStore {
    fn load(&self, account: &str) -> intent_core::Result<Option<String>> {
        self.load_calls.fetch_add(1, Ordering::Relaxed);
        if self
            .fail_loads
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(Error::Internal("transient secret store read error".into()));
        }
        self.inner.load(account)
    }

    fn store(&self, account: &str, value: &str) -> intent_core::Result<()> {
        self.inner.store(account, value)
    }

    fn delete(&self, account: &str) -> intent_core::Result<()> {
        self.inner.delete(account)
    }
}

#[tokio::test]
async fn persisted_pending_revocation_is_flushed_after_restart_while_disabled_without_taking_lease()
{
    let tmp = TempDb::new();
    let (svc_old, _, member, relay) = linked_services(&tmp, true).await;
    let shared_secrets = Arc::new(crate::settings::InMemorySecretStore::default());
    let svc_old =
        svc_old.with_secret_store(Arc::clone(&shared_secrets) as Arc<dyn intent_core::SecretStore>);

    with_caller(
        wire(&member, HostRole::Member),
        svc_old.push_create_link_op(),
    )
    .await
    .unwrap();
    relay.take();

    // Persist a failed revocation while the relay is unreachable.
    *relay.delete_status.lock().unwrap() = 503;
    let revoked = with_caller(
        wire(&member, HostRole::Member),
        svc_old.push_revoke_link_op(),
    )
    .await
    .unwrap();
    assert_eq!(revoked, json!({ "revoked": false }));
    relay.take();

    // Simulate a daemon restart with fresh `Services` (in-memory hint starts
    // false) while `push.relayEnabled` is false and the relay has recovered.
    *relay.delete_status.lock().unwrap() = 204;
    let disabled_config = tmp.path.with_extension("disabled.toml");
    std::fs::write(&disabled_config, "[push]\nrelayEnabled = false\n").unwrap();
    let bus_new = crate::EventBus::new(svc_old.store.clone());
    let svc_new = Services::new_isolated(svc_old.store.clone())
        .with_settings_registry(Arc::new(
            crate::SettingsRegistry::load(disabled_config).unwrap(),
        ))
        .with_secret_store(Arc::clone(&shared_secrets) as Arc<dyn intent_core::SecretStore>)
        .with_event_bus(bus_new);
    svc_new.set_push_relay_url_for_test(svc_old.push_relay_url());

    let task = svc_new.spawn_push_publisher();
    let cleared = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !svc_new
                .push_persisted(|p| p.pending_revocations.is_empty())
                .await
                .unwrap()
            {
                // timing-guard: poll persisted state until startup disabled flush lands
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        },
    )
    .await;
    assert!(
        cleared.is_ok(),
        "restarted disabled publisher must restore and flush persisted pending_revocations"
    );
    let deletes: Vec<_> = relay
        .take()
        .into_iter()
        .filter(|(m, ..)| m == "DELETE")
        .collect();
    assert_eq!(
        deletes.len(),
        1,
        "relay must receive DELETE for the persisted revocation: {deletes:?}"
    );
    assert!(
        svc_new.push_publisher_lease_loss_for_test().is_none(),
        "flushing persisted revocations while disabled must not acquire the lease"
    );
    let probe = svc_new
        .store
        .acquire_lease(
            super::PUSH_PUBLISHER_LEASE_SCOPE,
            super::PUSH_PUBLISHER_LEASE_KEY,
            Duration::from_secs(5),
        )
        .await
        .expect("probe acquire");
    assert!(probe.is_some(), "push-publisher lease must remain unheld");
    svc_new.store.release_lease(probe.unwrap()).await.unwrap();

    svc_new.begin_settings_shutdown();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        task,
    )
    .await
    .expect("restarted publisher exits cleanly")
    .unwrap();
}

#[tokio::test]
async fn startup_secret_read_retry_and_zero_steady_reads_when_disabled() {
    use intent_core::SecretStore as _;

    let tmp = TempDb::new();
    let (svc_old, _, member, relay) = linked_services(&tmp, true).await;
    let backing = Arc::new(crate::settings::InMemorySecretStore::default());
    let svc_old =
        svc_old.with_secret_store(Arc::clone(&backing) as Arc<dyn intent_core::SecretStore>);

    with_caller(
        wire(&member, HostRole::Member),
        svc_old.push_create_link_op(),
    )
    .await
    .unwrap();
    *relay.delete_status.lock().unwrap() = 503;
    let revoked = with_caller(
        wire(&member, HostRole::Member),
        svc_old.push_revoke_link_op(),
    )
    .await
    .unwrap();
    assert_eq!(revoked, json!({ "revoked": false }));
    *relay.delete_status.lock().unwrap() = 204;

    // 1) Startup secret read fails once: disabled publisher retries and flushes
    // without acquiring the lease.
    let flaky = Arc::new(CountingSecretStore::new(Arc::clone(&backing), 1));
    let disabled_config = tmp.path.with_extension("retry.toml");
    std::fs::write(&disabled_config, "[push]\nrelayEnabled = false\n").unwrap();
    let bus_retry = crate::EventBus::new(svc_old.store.clone());
    let svc_retry = Services::new_isolated(svc_old.store.clone())
        .with_settings_registry(Arc::new(
            crate::SettingsRegistry::load(&disabled_config).unwrap(),
        ))
        .with_secret_store(Arc::clone(&flaky) as Arc<dyn intent_core::SecretStore>)
        .with_event_bus(bus_retry);
    svc_retry.set_push_relay_url_for_test(svc_old.push_relay_url());

    let task = svc_retry.spawn_push_publisher();
    let cleared = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                if let Ok(Some(raw)) = backing.load(super::STATE_ACCOUNT) {
                    if let Ok(state) = serde_json::from_str::<super::Persisted>(&raw) {
                        if state.pending_revocations.is_empty() {
                            break;
                        }
                    }
                }
                // timing-guard: poll backing secret store until startup retry flushes revocation
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        },
    )
    .await;
    assert!(
        cleared.is_ok(),
        "disabled publisher must retry startup secret read after transient failure"
    );
    assert!(svc_retry.push_publisher_lease_loss_for_test().is_none());
    svc_retry.begin_settings_shutdown();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        task,
    )
    .await
    .expect("retry publisher exits cleanly")
    .unwrap();

    // 2) Fresh idle disabled publisher with nothing pending performs exactly
    // one startup secret read and zero steady-state reads thereafter.
    let idle_backing = Arc::new(crate::settings::InMemorySecretStore::default());
    let idle_counter = Arc::new(CountingSecretStore::new(idle_backing, 0));
    let bus_idle = crate::EventBus::new(svc_old.store.clone());
    let svc_idle = Services::new_isolated(svc_old.store.clone())
        .with_settings_registry(Arc::new(
            crate::SettingsRegistry::load(&disabled_config).unwrap(),
        ))
        .with_secret_store(Arc::clone(&idle_counter) as Arc<dyn intent_core::SecretStore>)
        .with_event_bus(bus_idle);
    let idle_task = svc_idle.spawn_push_publisher();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while idle_counter.load_calls() == 0 {
                // timing-guard: wait for the single startup persisted-state check
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("idle disabled publisher checks persisted state once at startup");
    // timing-guard: negative path: confirm zero additional secret reads while parked idle
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        idle_counter.load_calls(),
        1,
        "idle disabled publisher must perform exactly 1 startup read and 0 reads thereafter"
    );
    assert!(svc_idle.push_publisher_lease_loss_for_test().is_none());
    svc_idle.begin_settings_shutdown();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        idle_task,
    )
    .await
    .expect("idle publisher exits cleanly")
    .unwrap();
}

#[tokio::test]
async fn concurrent_failed_revoke_during_disabled_flush_is_not_stranded() {
    let tmp = TempDb::new();
    let (svc, owner, member, relay) = linked_services(&tmp, true).await;
    let bus = crate::EventBus::new(svc.store.clone());
    let svc = svc.with_event_bus(bus);
    let registry = svc.settings_registry().expect("settings registry");

    for (who, role) in [(&owner, HostRole::Owner), (&member, HostRole::Member)] {
        with_caller(wire(who, role), svc.push_create_link_op())
            .await
            .unwrap();
    }
    relay.take();

    registry
        .apply(&[("push.relayEnabled".into(), json!(false))])
        .expect("disable push relay");
    let task = svc.spawn_push_publisher();

    // Queue owner's revocation with 503 so the disabled loop schedules a retry.
    *relay.delete_status.lock().unwrap() = 503;
    let first = with_caller(wire(&owner, HostRole::Owner), svc.push_revoke_link_op())
        .await
        .unwrap();
    assert_eq!(first, json!({ "revoked": false }));

    // Pause the disabled loop's retry DELETE for owner inside FakeRelay.
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    *relay.delete_gate.lock().unwrap() = Some((subject_for(&owner), entered_tx, release_rx));
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        entered_rx,
    )
    .await
    .expect("disabled retry starts DELETE for owner")
    .unwrap();

    // While DELETE(owner) is in flight, member revokes and fails with 503.
    let second = with_caller(wire(&member, HostRole::Member), svc.push_revoke_link_op())
        .await
        .unwrap();
    assert_eq!(second, json!({ "revoked": false }));

    // Let DELETE(owner) succeed (204). It must NOT clear pending_revocations
    // while member is still queued.
    let _ = release_tx.send(204);
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            let owner_subject = subject_for(&owner);
            while svc
                .push_persisted(|p| p.pending_revocations.contains(&owner_subject))
                .await
                .unwrap()
            {
                // timing-guard: wait for owner's DELETE to be removed from persisted state
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("owner revocation cleared");

    // Now the relay recovers; member's concurrent revocation must still be retried.
    *relay.delete_status.lock().unwrap() = 204;
    let member_cleared = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while !svc
                .push_persisted(|p| p.pending_revocations.is_empty())
                .await
                .unwrap()
            {
                // timing-guard: poll until member's concurrent revocation is flushed
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        },
    )
    .await;
    assert!(
        member_cleared.is_ok(),
        "concurrent failed revocation during an in-flight flush must not be stranded"
    );
    assert!(svc.push_publisher_lease_loss_for_test().is_none());

    svc.begin_settings_shutdown();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        task,
    )
    .await
    .expect("publisher exits cleanly")
    .unwrap();
}
