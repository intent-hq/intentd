//! Automatic quota failover to backup profiles (PROTOCOL §5.54 Backup
//! failover), driven through the real turn worker against the mock ACP agent
//! standing in for `claude-code` (`MOCK_AGENT_STANDS_IN_FOR`). The mock's
//! attempt counter (`MOCK_AGENT_ATTEMPT_FILE`) persists across spawns, so
//! "the first N attempts hit their quota" models the Default configuration
//! and then each backup in turn running out.

use super::dead_child_respawn_tests::mock_agent_script;
use super::role_reminder_tests::{session, workspace};
use super::*;
use crate::agent_manager::tests::EnvGuard;
use crate::events::{EventBus, SubscriptionFilter};
use intent_store::Store;

const WS: &str = "ws-quota-failover";

/// The bridge-wrapped 429 shape `intent_acp::is_quota_exceeded` classifies.
fn quota_error() -> Value {
    json!({
        "code": -32603,
        "message": "Internal error",
        "data": "{\"type\":\"rate_limit_error\",\"message\":\"usage limit reached\"}",
    })
}

struct Fixture {
    mgr: Arc<AgentManager>,
    bus: EventBus,
    agent: AgentId,
    ws: WorkspaceId,
    db: tempfile::TempDir,
    scratch: tempfile::TempDir,
    _env: EnvGuard,
}

impl Fixture {
    /// A `claude-code` Default agent (model `opus`) with the given mock
    /// behavior and a fresh attempt counter.
    async fn new(behavior: Value) -> Self {
        Self::build(behavior, Some("opus"), None, None).await
    }

    /// A Default agent with the given stored model (`None` = provider
    /// default) and an optional session-open result (`MOCK_AGENT_SESSION_RESULT`).
    async fn build(
        behavior: Value,
        model: Option<&str>,
        session_result: Option<Value>,
        idle_timeout_ms: Option<&str>,
    ) -> Self {
        let script = mock_agent_script();
        let session_result = session_result.map(|v| v.to_string());
        let scratch = crate::test_support::test_tempdir("quota-failover-");
        let attempts = scratch.path().join("attempts");
        let prompts = scratch.path().join("prompts.jsonl");
        let behavior = behavior.to_string();
        let env = EnvGuard::apply(&[
            ("MOCK_AGENT_SCRIPT_PATH", Some(script.as_str())),
            ("MOCK_AGENT_PROMPT_LOG", prompts.to_str()),
            ("MOCK_AGENT_BEHAVIOR", Some(behavior.as_str())),
            ("MOCK_AGENT_ATTEMPT_FILE", attempts.to_str()),
            ("MOCK_AGENT_STANDS_IN_FOR", Some("claude-code")),
            ("MOCK_AGENT_SESSION_RESULT", session_result.as_deref()),
            ("INTENTD_PROMPT_IDLE_TIMEOUT_MS", idle_timeout_ms),
            ("INTENTD_SPAWN_RETRY_BACKOFF_MS", Some("10,20")),
        ]);
        let db = crate::test_support::test_tempdir("quota-failover-db-");
        let store = Store::open(&db.path().join("store.db"))
            .await
            .expect("open store");
        let bus = EventBus::new(store.clone());
        let services = Services::new_with_file_secrets(
            store.clone(),
            intent_core::FileSecretStore::with_path(db.path().join("secrets.json")),
        )
        .with_event_bus(bus.clone());
        let ws = WorkspaceId::from(WS);
        store.insert_workspace(&workspace(&ws)).await.unwrap();
        let agent = AgentId::from("agent-quota-failover");
        let mut s = session(&agent, &ws, None);
        s.provider = Some("claude-code".to_string());
        s.model = model.map(str::to_string);
        store.insert_agent_session(&s).await.unwrap();
        let sink = Arc::new(BusEventSink::new(bus.clone()));
        Self {
            mgr: Arc::new(AgentManager::new(services, sink, 4)),
            bus,
            agent,
            ws,
            db,
            scratch,
            _env: env,
        }
    }

    async fn profile(&self, name: &str, backup: bool) -> String {
        self.mgr
            .services
            .provider_profiles_create_impl(json!({
                "baseProviderId": "claude-code",
                "name": name,
                "backup": backup,
            }))
            .await
            .expect("create profile")["profile"]["providerRef"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    /// Send one user message and wait for the worker to settle; returns
    /// every event published meanwhile.
    async fn send(&self, text: &str) -> Vec<intent_core::Event> {
        self.send_with(text, super::TurnOptions::default()).await
    }

    async fn send_with(&self, text: &str, options: super::TurnOptions) -> Vec<intent_core::Event> {
        let mut sub = self.bus.subscribe(SubscriptionFilter::default());
        self.mgr
            .send_message(
                self.agent.clone(),
                self.ws.clone(),
                text.to_string(),
                None,
                options,
            )
            .await
            .expect("send_message spawns the worker inline");
        timeout_settled(&self.mgr, &self.agent).await;
        let mut events = Vec::new();
        while let Ok(Some(batch)) =
            // fixed-deadline: allow — quiet-window drain after the worker settled
            tokio::time::timeout(Duration::from_millis(300), sub.recv()).await
        {
            events.extend(batch);
        }
        events
    }

    /// [`Fixture::send`] for a user-origin message (the only kind that
    /// starts a timed return home).
    async fn send_as_user(&self, text: &str) -> Vec<intent_core::Event> {
        self.send_with(
            text,
            super::TurnOptions {
                origin: intent_core::MessageOrigin::User,
                ..super::TurnOptions::default()
            },
        )
        .await
    }

    /// Put the agent on `provider` (keeping the model) with `state` as its
    /// return state, committed as the last turn's identity.
    async fn away(&self, provider: &str, state: Value) {
        let store = &self.mgr.services.store;
        store
            .set_agent_session_model(&self.ws, &self.agent, "opus", Some(provider), &now_iso())
            .await
            .unwrap();
        store
            // The mock spawns on the provider default (no model), so that
            // is the identity its last turn committed.
            .set_agent_session_last_turn_model(&self.ws, &self.agent, None, provider)
            .await
            .unwrap();
        store
            .set_agent_session_metadata_key_json(
                &self.ws,
                &self.agent,
                crate::provider_return::PROVIDER_RETURN_METADATA_KEY,
                &state.to_string(),
                &now_iso(),
            )
            .await
            .unwrap();
    }

    async fn return_state(&self) -> Option<crate::provider_return::ProviderReturnState> {
        crate::provider_return::read_state(&self.row().await)
    }

    /// How many attempt-gated mock calls ran (the mock's counter file holds
    /// the NEXT attempt number); here, the `session/new` calls.
    fn gated_calls(&self) -> u32 {
        std::fs::read_to_string(self.scratch.path().join("attempts"))
            .ok()
            .and_then(|n| n.trim().parse::<u32>().ok())
            .map_or(0, |next| next - 1)
    }

    /// The text of every prompt the mock children received, in order.
    fn prompts(&self) -> Vec<String> {
        std::fs::read_to_string(self.scratch.path().join("prompts.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| {
                serde_json::from_str::<Value>(line).expect("prompt log line")["text"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
            })
            .collect()
    }

    async fn row(&self) -> AgentSession {
        self.mgr
            .services
            .store
            .get_agent_session_with_transcript(&self.agent)
            .await
            .unwrap()
    }

    async fn messages(&self) -> Vec<intent_core::AgentMessage> {
        self.mgr
            .services
            .store
            .get_agent_messages(&self.agent, None)
            .await
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let mgr = self.mgr.clone();
        let agent = self.agent.clone();
        // Best-effort child teardown; the runtime may already be shutting down.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move { mgr.stop(&agent).await });
        }
    }
}

async fn timeout_settled(mgr: &AgentManager, agent: &AgentId) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(30)),
        async {
            loop {
                let status = mgr
                    .services
                    .store
                    .get_agent_session_with_transcript(agent)
                    .await
                    .unwrap()
                    .status;
                if matches!(status, AgentStatus::RuntimeIdle | AgentStatus::Error)
                    && !mgr.is_busy(agent)
                    && !mgr.slots.has_workers()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("the worker settles");
}

fn of_type<'a>(events: &'a [intent_core::Event], ty: &str) -> Vec<&'a intent_core::Event> {
    events.iter().filter(|e| e.event_type == ty).collect()
}

fn notices<'a>(
    messages: &'a [intent_core::AgentMessage],
    ty: &str,
) -> Vec<&'a intent_core::AgentMessage> {
    messages
        .iter()
        .filter(|m| m.metadata.as_ref().and_then(|md| md["type"].as_str()) == Some(ty))
        .collect()
}

fn user_rows<'a>(
    messages: &'a [intent_core::AgentMessage],
    text: &str,
) -> Vec<&'a intent_core::AgentMessage> {
    messages
        .iter()
        .filter(|m| m.role == "user" && m.content[0]["text"] == json!(text))
        .collect()
}

/// The profile-change events a failover must not produce (activation
/// changes from processes starting and stopping are not profile edits).
fn profile_edits(events: &[intent_core::Event]) -> Vec<&intent_core::Event> {
    events
        .iter()
        .filter(|e| {
            e.event_type == "providers:profiles-changed" && e.data["change"] != json!("activation")
        })
        .collect()
}

/// A quota failure on the Default configuration moves the agent onto the
/// first backup in saved order (skipping the non-backup profile), with the
/// same model, and the same user turn completes there: one
/// `provider_failover` row, `agent:updated`, no `agent:failed`, no
/// `model_changed` row, no Error, the user row persisted once. The switch
/// is sticky for the next turn.
async fn assert_fails_over_to_first_backup(stream_before_error: Option<&str>) {
    let mut behavior = json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "response": "answered on the backup",
    });
    if let Some(text) = stream_before_error {
        behavior["streamBeforeErrorText"] = json!(text);
        behavior["toolCallBeforeError"] = json!("touch partial-marker");
    }
    let fx = Fixture::new(behavior).await;
    let _work = fx.profile("Work", false).await;
    let first = fx.profile("First", true).await;
    let _second = fx.profile("Second", true).await;

    let events = fx.send("please answer").await;

    let row = fx.row().await;
    assert_eq!(
        row.provider.as_deref(),
        Some(first.as_str()),
        "sticky switch"
    );
    assert_eq!(row.model.as_deref(), Some("opus"), "same model id");
    assert_eq!(row.status, AgentStatus::RuntimeIdle);
    assert!(row.stop_reason.is_none(), "no error persisted: {row:?}");

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    let updated: Vec<_> = of_type(&events, intent_core::events::AGENT_UPDATED)
        .into_iter()
        .filter(|e| e.data["providerId"] == json!(first))
        .collect();
    assert_eq!(updated.len(), 1, "{events:#?}");
    assert_eq!(updated[0].data["modelId"], json!("opus"));
    assert!(profile_edits(&events).is_empty(), "{events:#?}");
    assert_eq!(of_type(&events, "agent:idle").len(), 1, "{events:#?}");

    let messages = fx.messages().await;
    let failover = notices(&messages, "provider_failover");
    assert_eq!(failover.len(), 1, "{messages:#?}");
    assert_eq!(failover[0].role, "system");
    assert_eq!(
        failover[0].metadata,
        Some(json!({
            "type": "provider_failover",
            "fromProvider": "claude-code",
            "toProvider": first,
            "model": "opus",
            "reason": "quota-exceeded",
        }))
    );
    assert_eq!(
        failover[0].content[0]["text"],
        json!("claude-code ran out of quota. Switched to the backup claude-code (First).")
    );
    assert!(
        of_type(&events, "agent:message")
            .iter()
            .any(|e| e.data["messageId"] == json!(failover[0].id)),
        "the notice is published live"
    );
    assert!(
        notices(&messages, "model_changed").is_empty(),
        "a failover never adds a model_changed row: {messages:#?}"
    );
    assert_eq!(user_rows(&messages, "please answer").len(), 1);
    let assistant: Vec<String> = messages
        .iter()
        .filter(|m| m.role == "assistant")
        .map(|m| m.content.to_string())
        .collect();
    assert!(
        assistant
            .iter()
            .any(|c| c.contains("answered on the backup")),
        "the backup completed the turn: {assistant:?}"
    );
    // What the backup was sent: the failed attempt's prompt, then the
    // backup's, on a fresh native session with Intent history replayed.
    let prompts = fx.prompts();
    assert_eq!(prompts.len(), 2, "{prompts:#?}");
    assert!(prompts[0].ends_with("please answer"), "{:?}", prompts[0]);
    let backup = &prompts[1];
    if let Some(text) = stream_before_error {
        assert!(
            assistant.iter().any(|c| c.contains(text)),
            "partial output of the failed attempt stays: {assistant:?}"
        );
        // Mid-turn: the backup continues the turn — it sees the user message,
        // the partial text AND the finished tool call, and gets the
        // continuation instruction instead of the message again.
        assert!(backup.contains("please answer"), "{backup}");
        assert!(backup.contains(text), "{backup}");
        assert!(
            backup.contains("touch partial-marker"),
            "the partial turn's tool call reaches the backup: {backup}"
        );
        assert!(
            backup.ends_with(crate::quota_failover::QUOTA_FAILOVER_CONTINUATION),
            "{backup}"
        );
    } else {
        // Before any output: nothing to continue, the same message is sent.
        assert!(backup.ends_with("please answer"), "{backup}");
        assert!(
            !backup.contains(crate::quota_failover::QUOTA_FAILOVER_CONTINUATION),
            "{backup}"
        );
    }

    // Sticky: the next turn runs on the backup with no further notice.
    let events = fx.send("and again").await;
    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
    let messages = fx.messages().await;
    assert_eq!(notices(&messages, "provider_failover").len(), 1);
    assert!(
        notices(&messages, "model_changed").is_empty(),
        "{messages:#?}"
    );
}

#[intent_test_macros::daemon_test]
async fn quota_failure_before_output_fails_over_to_the_first_backup() {
    assert_fails_over_to_first_backup(None).await;
}

#[intent_test_macros::daemon_test]
async fn quota_failure_after_partial_output_still_fails_over() {
    assert_fails_over_to_first_backup(Some("partial answer from the default")).await;
}

/// The first turn's provider (and, with `hops` > 1, each backup after it)
/// printed only its own quota notice before the failure: no work happened,
/// so the last backup receives the user's message itself rather than an
/// instruction to continue a reply.
async fn assert_notice_only_hops_send_the_message(hops: u32) {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": hops,
        "streamBeforeErrorText": "You've hit your weekly limit \u{b7} resets Nov 25",
        "response": "answered on the backup",
    }))
    .await;
    let mut backups = Vec::new();
    for n in 0..hops {
        backups.push(fx.profile(&format!("Backup {n}"), true).await);
    }

    let events = fx.send("default secret requests to on").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_ref(), backups.last());
    let prompts = fx.prompts();
    assert_eq!(prompts.len(), hops as usize + 1, "{prompts:#?}");
    let backup = prompts.last().unwrap();
    assert!(
        backup.ends_with("default secret requests to on"),
        "{backup}"
    );
    assert!(
        !backup.contains(crate::quota_failover::QUOTA_FAILOVER_CONTINUATION),
        "{backup}"
    );
}

#[intent_test_macros::daemon_test]
async fn a_first_turn_with_only_a_quota_notice_sends_the_message_to_the_backup() {
    assert_notice_only_hops_send_the_message(1).await;
}

#[intent_test_macros::daemon_test]
async fn notice_only_hops_through_two_backups_still_send_the_message() {
    assert_notice_only_hops_send_the_message(2).await;
}

/// Every backup out of quota: each switch is recorded once, then the turn
/// fails exactly as today — one `agent:failed` with `quota-exceeded` naming
/// the last reference tried, the agent parked in Error on it.
#[intent_test_macros::daemon_test]
async fn exhausted_chain_fails_the_turn_as_today() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 3,
        "response": "unreached",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let second = fx.profile("Second", true).await;

    let events = fx.send("please answer").await;

    let failed = of_type(&events, "agent:failed");
    assert_eq!(failed.len(), 1, "{events:#?}");
    assert_eq!(failed[0].data["errorCode"], json!("quota-exceeded"));
    assert_eq!(failed[0].data["providerId"], json!(second));
    let row = fx.row().await;
    assert_eq!(row.status, AgentStatus::Error);
    assert_eq!(row.provider.as_deref(), Some(second.as_str()));
    let messages = fx.messages().await;
    let hops: Vec<(Value, Value)> = notices(&messages, "provider_failover")
        .iter()
        .map(|m| {
            let md = m.metadata.as_ref().unwrap();
            (md["fromProvider"].clone(), md["toProvider"].clone())
        })
        .collect();
    assert_eq!(
        hops,
        vec![
            (json!("claude-code"), json!(first)),
            (json!(first), json!(second)),
        ]
    );
    assert_eq!(user_rows(&messages, "please answer").len(), 1);
    assert!(
        notices(&messages, "model_changed").is_empty(),
        "{messages:#?}"
    );
}

/// No backup profile (only a non-backup one): today's behavior, untouched.
#[intent_test_macros::daemon_test]
async fn quota_failure_without_backups_is_unchanged() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "response": "unreached",
    }))
    .await;
    let _work = fx.profile("Work", false).await;

    let events = fx.send("please answer").await;

    let failed = of_type(&events, "agent:failed");
    assert_eq!(failed.len(), 1, "{events:#?}");
    assert_eq!(failed[0].data["errorCode"], json!("quota-exceeded"));
    assert_eq!(failed[0].data["providerId"], json!("claude-code"));
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert!(notices(&fx.messages().await, "provider_failover").is_empty());
}

/// A failure that is not a quota rejection never fails over, even with
/// backups saved.
#[intent_test_macros::daemon_test]
async fn non_quota_failures_never_fail_over() {
    let fx = Fixture::new(json!({
        "promptRpcError": { "code": -32603, "message": "Internal error", "data": "boom" },
        "response": "unreached",
    }))
    .await;
    let _first = fx.profile("First", true).await;

    let events = fx.send("please answer").await;

    let failed = of_type(&events, "agent:failed");
    assert_eq!(failed.len(), 1, "{events:#?}");
    assert!(
        failed[0].data.get("errorCode").is_none(),
        "{:?}",
        failed[0].data
    );
    let row = fx.row().await;
    assert_eq!(row.provider.as_deref(), Some("claude-code"));
    assert_eq!(row.status, AgentStatus::Error);
    assert!(notices(&fx.messages().await, "provider_failover").is_empty());
}

/// Claude Code's own limit errors fail over (intent-hq/intent#7615): the
/// exact payloads claude-agent-acp returned, with the wording in `message`
/// and only `{"errorKind":"rate_limit"}` in `data` — no 429, no
/// `rate_limit_error`. A Default agent switches to its backup profile.
async fn assert_claude_limit_fails_over(message: &str) {
    let fx = Fixture::new(json!({
        "promptRpcError": {
            "code": -32603,
            "message": message,
            "data": { "errorKind": "rate_limit" },
        },
        "promptRpcErrorAttempts": 1,
        "response": "answered on the backup",
    }))
    .await;
    let first = fx.profile("First", true).await;

    let events = fx.send("please answer").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    let row = fx.row().await;
    assert_eq!(row.provider.as_deref(), Some(first.as_str()), "{message}");
    assert_eq!(row.status, AgentStatus::RuntimeIdle);
    assert_eq!(
        notices(&fx.messages().await, "provider_failover").len(),
        1,
        "{message}"
    );
}

#[intent_test_macros::daemon_test]
async fn claude_code_weekly_limit_error_fails_over_to_the_backup() {
    assert_claude_limit_fails_over(
        "Internal error: You've hit your weekly limit · resets Oct 27, 11am (UTC)",
    )
    .await;
}

#[intent_test_macros::daemon_test]
async fn claude_code_monthly_spend_limit_error_fails_over_to_the_backup() {
    assert_claude_limit_fails_over(
        "Internal error: You've hit your monthly spend limit · raise it at \
         https://claude.ai/settings/usage?from=cc_cli_limit_message · your weekly limit \
         resets Oct 27, 11am (UTC)",
    )
    .await;
}

/// A limit that is not the account's allowance (here the context window,
/// phrased like Claude Code's limit messages) never switches the account,
/// even with a backup saved.
#[intent_test_macros::daemon_test]
async fn a_context_length_limit_never_fails_over() {
    let fx = Fixture::new(json!({
        "promptRpcError": {
            "code": -32603,
            "message": "Internal error: You've reached your maximum context length",
            "data": { "errorKind": "invalid_request" },
        },
        "response": "unreached",
    }))
    .await;
    let _first = fx.profile("First", true).await;

    let events = fx.send("please answer").await;

    let failed = of_type(&events, "agent:failed");
    assert_eq!(failed.len(), 1, "{events:#?}");
    assert!(
        failed[0].data.get("errorCode").is_none(),
        "{:?}",
        failed[0].data
    );
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert!(notices(&fx.messages().await, "provider_failover").is_empty());
}

/// A quota rejection at session setup (`session/new`, the spawn-attempt
/// path) fails over IMMEDIATELY when a backup exists: no further
/// same-provider spawn retries (they cannot help a spent quota), the
/// backup's session opens and the turn completes.
#[intent_test_macros::daemon_test]
async fn session_setup_quota_failure_fails_over() {
    let fx = Fixture::new(json!({
        "sessionNewRpcError": quota_error(),
        "sessionNewRpcErrorAttempts": 1,
        "response": "answered on the backup",
    }))
    .await;
    let first = fx.profile("First", true).await;

    let events = fx.send("please answer").await;

    assert_eq!(
        fx.gated_calls(),
        2,
        "one rejected session/new on Default, then the backup's — no same-provider retry"
    );

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    let row = fx.row().await;
    assert_eq!(row.provider.as_deref(), Some(first.as_str()));
    assert_eq!(row.status, AgentStatus::RuntimeIdle);
    let messages = fx.messages().await;
    assert_eq!(notices(&messages, "provider_failover").len(), 1);
    assert_eq!(user_rows(&messages, "please answer").len(), 1);
    assert!(
        !fx.mgr
            .spawn_attempt_provider
            .lock()
            .unwrap()
            .contains_key(&fx.agent),
        "the swallowed attempt's provider record is consumed"
    );
}

/// Every session setup out of quota: the spawn path's chain is bounded the
/// same way and ends in today's spawn failure.
#[intent_test_macros::daemon_test]
async fn session_setup_quota_exhaustion_fails_as_today() {
    let fx = Fixture::new(json!({
        "sessionNewRpcError": quota_error(),
        "response": "unreached",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let second = fx.profile("Second", true).await;

    let events = fx.send("please answer").await;

    let failed = of_type(&events, "agent:failed");
    assert_eq!(failed.len(), 1, "{events:#?}");
    assert_eq!(failed[0].data["errorCode"], json!("quota-exceeded"));
    assert_eq!(
        failed[0].data["providerId"],
        json!(second),
        "last reference tried"
    );
    let row = fx.row().await;
    assert_eq!(row.status, AgentStatus::Error);
    assert_eq!(row.provider.as_deref(), Some(second.as_str()));
    let messages = fx.messages().await;
    let targets: Vec<Value> = notices(&messages, "provider_failover")
        .iter()
        .map(|m| m.metadata.as_ref().unwrap()["toProvider"].clone())
        .collect();
    assert_eq!(targets, vec![json!(first), json!(second)]);
}

/// With no backup, a quota rejection at session setup keeps today's
/// behavior exactly: every same-provider spawn retry runs, then the turn
/// fails with the quota signal.
#[intent_test_macros::daemon_test]
async fn session_setup_quota_failure_without_backups_keeps_todays_retries() {
    let fx = Fixture::new(json!({
        "sessionNewRpcError": quota_error(),
        "sessionNewRpcErrorAttempts": 100,
        "response": "unreached",
    }))
    .await;
    let _work = fx.profile("Work", false).await;

    let events = fx.send("please answer").await;

    assert_eq!(fx.gated_calls(), super::MAX_SPAWN_ATTEMPTS);
    let failed = of_type(&events, "agent:failed");
    assert_eq!(failed.len(), 1, "{events:#?}");
    assert_eq!(failed[0].data["errorCode"], json!("quota-exceeded"));
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert!(notices(&fx.messages().await, "provider_failover").is_empty());
}

/// A user switch that lands while the failing attempt is in flight wins: the
/// quota failure belongs to the configuration that ran, so when the session
/// already names another one, nothing fails over and the user's choice is
/// never overwritten.
#[intent_test_macros::daemon_test]
async fn a_user_switch_during_the_failing_attempt_is_never_overridden() {
    let fx = Fixture::new(json!({ "response": "unused" })).await;
    let _first = fx.profile("First", true).await;
    let chosen = fx.profile("Chosen", false).await;
    fx.mgr
        .services
        .store
        .set_agent_session_model(&fx.ws, &fx.agent, "opus", Some(&chosen), &now_iso())
        .await
        .unwrap();
    fx.mgr.services.arm_quota_failover(&fx.agent, false);
    fx.mgr
        .services
        .note_quota_failover_attempt(&fx.agent, "claude-code", Some("opus"), false);

    assert!(
        !fx.mgr
            .services
            .try_quota_failover(&fx.ws, &fx.agent, Some("claude-code"), "429")
            .await
            .switched(),
        "the failed attempt ran on Default, not on the user's new choice"
    );
    assert_eq!(fx.row().await.provider.as_deref(), Some(chosen.as_str()));
    assert!(notices(&fx.messages().await, "provider_failover").is_empty());
    assert!(
        !fx.mgr
            .services
            .has_quota_failover_candidate(&fx.agent, Some("claude-code"))
            .await
    );
}

/// Full worker path of the user-switch race: `change` runs while the failing
/// prompt is in flight (held by the mock's receipt gate) and stands in for
/// what `agent.setModel` persists. The late quota failure belongs to the
/// identity the attempt started with, so nothing fails over — the turn
/// fails as today and the user's choice stays.
async fn assert_mid_flight_change_wins(
    change: impl FnOnce(&Fixture, &str) -> (Option<String>, String),
) {
    let scratch = crate::test_support::test_tempdir("quota-failover-gate-");
    let entered = scratch.path().join("entered");
    let release = scratch.path().join("release");
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "promptReceiptGate": {
            "suffix": "please answer",
            "enteredFile": entered.to_str().unwrap(),
            "releaseFile": release.to_str().unwrap(),
        },
        "response": "unreached",
    }))
    .await;
    let _first = fx.profile("First", true).await;
    let chosen = fx.profile("Chosen", false).await;

    let mut sub = fx.bus.subscribe(SubscriptionFilter::default());
    fx.mgr
        .send_message(
            fx.agent.clone(),
            fx.ws.clone(),
            "please answer".to_string(),
            None,
            super::TurnOptions::default(),
        )
        .await
        .expect("send_message spawns the worker inline");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(20)),
        async {
            while !entered.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the prompt reaches the provider");
    let (provider, model) = change(&fx, &chosen);
    fx.mgr
        .services
        .store
        .set_agent_session_model(&fx.ws, &fx.agent, &model, provider.as_deref(), &now_iso())
        .await
        .unwrap();
    std::fs::write(&release, "go").unwrap();
    timeout_settled(&fx.mgr, &fx.agent).await;
    let mut events = Vec::new();
    while let Ok(Some(batch)) =
        // fixed-deadline: allow — quiet-window drain after the worker settled
        tokio::time::timeout(Duration::from_millis(300), sub.recv()).await
    {
        events.extend(batch);
    }

    let row = fx.row().await;
    assert_eq!(row.provider, provider, "the user's provider stays");
    assert_eq!(
        row.model.as_deref(),
        Some(model.as_str()),
        "the user's model stays"
    );
    let failed = of_type(&events, "agent:failed");
    assert_eq!(failed.len(), 1, "{events:#?}");
    assert_eq!(failed[0].data["errorCode"], json!("quota-exceeded"));
    assert_eq!(failed[0].data["providerId"], json!("claude-code"));
    assert!(notices(&fx.messages().await, "provider_failover").is_empty());
}

#[intent_test_macros::daemon_test]
async fn a_user_provider_switch_while_the_prompt_is_in_flight_wins_over_failover() {
    assert_mid_flight_change_wins(|_, chosen| (Some(chosen.to_owned()), "opus".to_owned())).await;
}

#[intent_test_macros::daemon_test]
async fn a_user_model_change_while_the_prompt_is_in_flight_wins_over_failover() {
    assert_mid_flight_change_wins(|_, _| (Some("claude-code".to_owned()), "sonnet".to_owned()))
        .await;
}

/// The failover replay keeps the partial turn for a queued-batch (live
/// flush) send too, where the ordinary boundary is the batch's first row;
/// without the failover mark the ordinary boundary is unchanged.
#[intent_test_macros::daemon_test]
async fn failover_replay_keeps_the_partial_turn_for_a_flushed_batch() {
    let fx = Fixture::new(json!({ "response": "unused" })).await;
    let append = |role: &'static str, text: &'static str, metadata: Option<Value>| {
        let store = fx.mgr.services.store.clone();
        let agent = fx.agent.clone();
        async move {
            store
                .append_agent_message_with_metadata(
                    &agent,
                    role,
                    &json!([{ "type": "text", "text": text }]),
                    metadata.as_ref(),
                    &now_iso(),
                )
                .await
                .unwrap();
        }
    };
    append("user", "earlier question", None).await;
    append("assistant", "earlier answer", None).await;
    append(
        "user",
        "batched request",
        Some(json!({ "queueInfo": { "queuedMessageId": "q-1" } })),
    )
    .await;
    append("assistant", "partial work before the quota", None).await;
    let flushed = vec!["q-1".to_string()];

    fx.mgr.recreated.lock().unwrap().insert(fx.agent.clone());
    let ordinary = fx
        .mgr
        .build_turn_body(&fx.agent, "batched request", Some(&flushed))
        .await;
    assert!(ordinary.contains("earlier answer"), "{ordinary}");
    assert!(!ordinary.contains("partial work"), "{ordinary}");
    assert!(ordinary.ends_with("batched request"), "{ordinary}");

    fx.mgr.recreated.lock().unwrap().insert(fx.agent.clone());
    fx.mgr
        .services
        .quota_failover_replays
        .lock()
        .unwrap()
        .insert(fx.agent.clone());
    let continued = fx
        .mgr
        .build_turn_body(&fx.agent, "batched request", Some(&flushed))
        .await;
    assert!(continued.contains("earlier answer"), "{continued}");
    assert!(continued.contains("batched request"), "{continued}");
    assert!(
        continued.contains("partial work before the quota"),
        "{continued}"
    );
    assert!(
        continued.ends_with(crate::quota_failover::QUOTA_FAILOVER_CONTINUATION),
        "{continued}"
    );
    assert!(
        fx.mgr.services.quota_failover_replay_pending(&fx.agent),
        "the mark lasts for the message"
    );
    fx.mgr.services.arm_quota_failover(&fx.agent, true);
    assert!(fx.mgr.services.quota_failover_replay_pending(&fx.agent));
    fx.mgr.services.arm_quota_failover(&fx.agent, false);
    assert!(
        !fx.mgr.services.quota_failover_replay_pending(&fx.agent),
        "a new message clears it"
    );
}

fn resolved_on(selection: &str) -> ResolvedSpawn {
    ResolvedSpawn {
        provider: *intent_providers::provider_config(selection),
        selection: crate::provider_profiles::canonical_selection(selection),
        model: Some("opus".into()),
        reasoning_effort: None,
        cwd: std::env::temp_dir(),
        provider_binary: None,
        extra_env: std::collections::BTreeMap::default(),
        npx_fallback_binary: None,
        npx_fallback_package: None,
        unsloth_endpoint: None,
    }
}

/// A turn that failed over twice (Default's prompt ran out, the first
/// backup's session setup ran out too, the second backup succeeded) commits
/// Default → second backup at the successful start. Its two
/// `provider_failover` rows announce that hop, so no `model_changed` row is
/// added; a later manual switch still gets its own.
#[intent_test_macros::daemon_test]
async fn a_multi_hop_failover_adds_no_model_changed_row() {
    let fx = Fixture::new(json!({ "response": "unused" })).await;
    let first = fx.profile("First", true).await;
    let second = fx.profile("Second", true).await;
    let work = fx.profile("Work", false).await;
    fx.mgr
        .maybe_persist_model_change_notice(&fx.agent, &fx.ws, &resolved_on("claude-code"))
        .await;
    for (from, to) in [
        ("claude-code", first.as_str()),
        (first.as_str(), second.as_str()),
    ] {
        fx.mgr
            .services
            .store
            .append_agent_message_with_metadata(
                &fx.agent,
                "system",
                &json!([{ "type": "text", "text": "switched" }]),
                Some(&json!({
                    "type": "provider_failover", "fromProvider": from, "toProvider": to,
                    "model": "opus", "reason": "quota-exceeded",
                })),
                &now_iso(),
            )
            .await
            .unwrap();
    }

    fx.mgr
        .maybe_persist_model_change_notice(&fx.agent, &fx.ws, &resolved_on(&second))
        .await;
    assert!(
        notices(&fx.messages().await, "model_changed").is_empty(),
        "the failover chain already announces Default → Second"
    );
    let (_, committed) = fx
        .mgr
        .services
        .store
        .get_agent_session_last_turn_model(&fx.ws, &fx.agent)
        .await
        .unwrap();
    assert_eq!(committed.as_deref(), Some(second.as_str()));

    fx.mgr
        .maybe_persist_model_change_notice(&fx.agent, &fx.ws, &resolved_on(&work))
        .await;
    assert_eq!(
        notices(&fx.messages().await, "model_changed").len(),
        1,
        "a manual switch after the failover is still announced"
    );
}

/// A pre-output transport failure on the backup (silently redriven on a
/// fresh child) keeps continuing the cut-short turn: the redriven prompt
/// still carries the partial work and the continuation instruction.
#[intent_test_macros::daemon_test]
async fn a_silent_redrive_on_the_backup_still_continues_the_partial_turn() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "streamBeforeErrorText": "partial answer from the default",
        "toolCallBeforeError": "touch partial-marker",
        "exitDuringPromptOnAttempt": 2,
        "response": "answered on the backup",
    }))
    .await;
    let first = fx.profile("First", true).await;

    let events = fx.send("please answer").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
    let prompts = fx.prompts();
    assert_eq!(
        prompts.len(),
        3,
        "default, backup (died), backup redriven: {prompts:#?}"
    );
    assert!(
        prompts[1].contains("touch partial-marker"),
        "{}",
        prompts[1]
    );
    // The redriven prompt continues the turn either way: through a replay
    // that carries the partial work again, or on the resumed native session
    // that already holds it.
    let redriven = &prompts[2];
    assert!(
        redriven.ends_with(crate::quota_failover::QUOTA_FAILOVER_CONTINUATION),
        "{redriven}"
    );
    assert!(
        redriven.contains("touch partial-marker")
            || redriven.trim() == crate::quota_failover::QUOTA_FAILOVER_CONTINUATION,
        "{redriven}"
    );
    assert!(
        !redriven.trim_end().ends_with("please answer"),
        "{redriven}"
    );
}

/// An agent on the provider default (no stored model) has its model filled
/// at session open; that fill is the attempt's identity, not a user change,
/// so a quota failure still fails over — with the filled model id kept.
#[intent_test_macros::daemon_test]
async fn a_provider_default_agent_with_a_session_open_fill_still_fails_over() {
    let fx = Fixture::build(
        json!({
            "promptRpcError": quota_error(),
            "promptRpcErrorAttempts": 1,
            "response": "answered on the backup",
        }),
        None,
        Some(json!({"configOptions": [
            {"id": "model", "name": "Model", "category": "model", "type": "select",
             "currentValue": "mock-current",
             "options": [{"value": "mock-current", "name": "Mock Current"}]}
        ]})),
        None,
    )
    .await;
    let first = fx.profile("First", true).await;

    let events = fx.send("please answer").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    let row = fx.row().await;
    assert_eq!(row.provider.as_deref(), Some(first.as_str()));
    assert_eq!(
        row.model.as_deref(),
        Some("mock-current"),
        "the filled model is kept"
    );
    let messages = fx.messages().await;
    let failover = notices(&messages, "provider_failover");
    assert_eq!(failover.len(), 1, "{messages:#?}");
    assert_eq!(
        failover[0].metadata.as_ref().unwrap()["model"],
        json!("mock-current")
    );
}

/// A tool call the failed attempt completed WITHOUT any output (it printed
/// nothing) still reaches the backup, so the instruction not to repeat the
/// tool calls is accurate (review intentd#2581).
#[intent_test_macros::daemon_test]
async fn a_completed_tool_call_without_output_reaches_the_backup() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "streamBeforeErrorText": "starting the migration",
        "toolCallBeforeError": "rm -rf build-cache",
        "toolCallBeforeErrorNoOutput": true,
        "response": "answered on the backup",
    }))
    .await;
    let _first = fx.profile("First", true).await;

    let events = fx.send("please answer").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    let prompts = fx.prompts();
    assert_eq!(prompts.len(), 2, "{prompts:#?}");
    let backup = &prompts[1];
    assert!(backup.contains("<current_turn_cut_short>"), "{backup}");
    assert!(backup.contains("please answer"), "{backup}");
    assert!(
        backup.contains("rm -rf build-cache"),
        "the silent call is listed: {backup}"
    );
    assert!(backup.contains("status=\"completed\""), "{backup}");
    assert!(backup.contains("(no output)"), "{backup}");
    assert!(
        backup.ends_with(crate::quota_failover::QUOTA_FAILOVER_CONTINUATION),
        "{backup}"
    );
}

/// A cut-short turn that delivered saved groups (with an attachment):
/// the backup's prompt carries each request's text exactly once — in the
/// replayed turn section — and the attachment, but does not re-append the
/// group texts after the continuation (review intentd#2581).
#[intent_test_macros::daemon_test]
async fn a_cut_short_group_delivery_is_not_appended_again_after_the_continuation() {
    let fx = Fixture::new(json!({ "response": "unused" })).await;
    let store = fx.mgr.services.store.clone();
    let mut source_ids = Vec::new();
    for text in ["first grouped request", "second grouped request"] {
        let row = store
            .append_agent_message_with_metadata(
                &fx.agent,
                "user",
                &json!([{ "type": "text", "text": text }]),
                None,
                &now_iso(),
            )
            .await
            .unwrap();
        source_ids.push(row.id);
    }
    store
        .append_agent_message_with_metadata(
            &fx.agent,
            "assistant",
            &json!([
                { "type": "text", "text": "working on both" },
                {
                    "type": "tool_use", "id": "m-0", "name": "Bash",
                    "input": { "command": "make migrate" }, "toolCallId": "call-1",
                    "metadata": { "toolKind": "execute", "status": "completed" },
                },
            ]),
            None,
            &now_iso(),
        )
        .await
        .unwrap();
    let group =
        |source: &str, text: &str, image: Option<Value>| crate::agent_ops::QueuedDeliveryGroup {
            source_id: Some(source.to_owned()),
            is_prepend: false,
            content: text.to_owned(),
            image_blocks: image,
            file_blocks: None,
        };
    let options = super::TurnOptions {
        delivery_groups: Some(vec![
            group(
                &source_ids[0],
                "first grouped request",
                Some(json!([{ "data": "GROUP_IMG", "mimeType": "image/png" }])),
            ),
            group(&source_ids[1], "second grouped request", None),
        ]),
        ..super::TurnOptions::default()
    };
    fx.mgr.recreated.lock().unwrap().insert(fx.agent.clone());
    fx.mgr
        .services
        .quota_failover_replays
        .lock()
        .unwrap()
        .insert(fx.agent.clone());

    let prompt = fx
        .mgr
        .build_turn_prompt(&fx.agent, &fx.ws, "first grouped request", &options)
        .await
        .unwrap();
    let wire = serde_json::to_value(&prompt).unwrap();
    let blocks = wire.as_array().unwrap();
    let text: String = blocks
        .iter()
        .filter(|b| b["type"] == json!("text"))
        .map(|b| b["text"].as_str().unwrap_or_default())
        .collect::<Vec<_>>()
        .join("\n");
    for request in ["first grouped request", "second grouped request"] {
        assert_eq!(text.matches(request).count(), 1, "{request} once: {text}");
    }
    assert!(text.contains("make migrate"), "{text}");
    let continuation = text
        .find(crate::quota_failover::QUOTA_FAILOVER_CONTINUATION)
        .expect("continuation");
    assert!(
        !text[continuation..].contains("Message #"),
        "no group text re-appended after the continuation: {text}"
    );
    assert!(
        blocks
            .iter()
            .any(|b| b["type"] == json!("image") && b["data"] == json!("GROUP_IMG")),
        "the group attachment is still delivered: {wire}"
    );
}

fn quota_error_with(message: &str) -> Value {
    json!({
        "code": -32603,
        "message": "Internal error",
        "data": format!("{{\"type\":\"rate_limit_error\",\"message\":\"{message}\"}}"),
    })
}

fn state_json(
    home: &str,
    away_on: &str,
    return_after: chrono::DateTime<chrono::Utc>,
    step: u32,
) -> Value {
    json!({
        "home": home,
        "returnAfter": return_after.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        "backoffStep": step,
        "awayOn": away_on,
    })
}

fn near(actual: &str, expected: chrono::DateTime<chrono::Utc>) -> bool {
    chrono::DateTime::parse_from_rfc3339(actual).is_ok_and(|t| {
        (t.with_timezone(&chrono::Utc) - expected)
            .num_seconds()
            .abs()
            <= 120
    })
}

/// Leaving home for quota records the home, the reported reset time and the
/// configuration now in use — in the session row, so it survives a daemon
/// restart (read back through a freshly opened store) — and stays internal
/// (never on the agent projection).
#[intent_test_macros::daemon_test]
async fn leaving_home_records_the_return_state_durably() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error_with("usage limit reached, try again in 3 hours"),
        "promptRpcErrorAttempts": 1,
        "response": "answered on the backup",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let before = chrono::Utc::now();

    let events = fx.send("please answer").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    let state = fx.return_state().await.expect("away from home");
    assert_eq!(state.home, "claude-code");
    assert_eq!(state.away_on, first);
    assert_eq!(state.backoff_step, 0);
    assert_eq!(state.returning, None);
    assert!(
        near(&state.return_after, before + chrono::Duration::hours(3)),
        "reported reset: {}",
        state.return_after
    );
    let reopened = Store::open(&fx.db.path().join("store.db")).await.unwrap();
    let persisted = reopened
        .get_agent_session_with_transcript(&fx.agent)
        .await
        .unwrap();
    assert_eq!(crate::provider_return::read_state(&persisted), Some(state));
    let full = fx
        .mgr
        .services
        .agent_get_session_op(fx.agent.clone())
        .await
        .unwrap();
    let full_wire = serde_json::to_value(&full).unwrap().to_string();
    assert!(
        !full_wire.contains("providerReturn"),
        "agent.getSession never exposes the internal state: {full_wire}"
    );
    let lite = fx
        .mgr
        .services
        .agent_get_op(fx.agent.clone(), None)
        .await
        .unwrap();
    let wire = serde_json::to_value(&lite).unwrap().to_string();
    assert!(
        !wire.contains("providerReturn"),
        "internal state stays off the wire: {wire}"
    );
}

/// Without a reported reset time the return waits the fallback five hours.
#[intent_test_macros::daemon_test]
async fn leaving_home_without_a_reported_reset_waits_the_fallback() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "response": "answered on the backup",
    }))
    .await;
    let _first = fx.profile("First", true).await;
    let before = chrono::Utc::now();
    fx.send("please answer").await;
    let state = fx.return_state().await.expect("away from home");
    assert!(
        near(&state.return_after, before + chrono::Duration::hours(5)),
        "{}",
        state.return_after
    );
}

/// The first user message after the return-after time starts on home; home
/// accepts it, so the conversation is back home with one `provider_returned`
/// notice, the state cleared and no `model_changed` row.
#[intent_test_macros::daemon_test]
async fn a_due_user_message_returns_home_with_one_notice() {
    let fx = Fixture::new(json!({ "response": "answered on home" })).await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 0))
        .await;

    let events = fx.send_as_user("hello again").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    let row = fx.row().await;
    assert_eq!(row.provider.as_deref(), Some("claude-code"), "back on home");
    assert_eq!(row.model.as_deref(), Some("opus"), "same model");
    assert_eq!(fx.return_state().await, None, "home again: state cleared");
    assert!(
        of_type(&events, intent_core::events::AGENT_UPDATED)
            .iter()
            .any(|e| e.data["providerId"] == json!("claude-code")),
        "{events:#?}"
    );
    let messages = fx.messages().await;
    let returned = notices(&messages, "provider_returned");
    assert_eq!(returned.len(), 1, "{messages:#?}");
    assert_eq!(returned[0].role, "system");
    assert_eq!(
        returned[0].metadata,
        Some(json!({
            "type": "provider_returned",
            "fromProvider": first,
            "toProvider": "claude-code",
            "model": "opus",
            "reason": "quota-reset",
        }))
    );
    assert!(
        notices(&messages, "model_changed").is_empty(),
        "{messages:#?}"
    );
    assert!(
        notices(&messages, "provider_failover").is_empty(),
        "{messages:#?}"
    );

    assert_eq!(
        returned[0].content[0]["text"],
        json!("Quota on claude-code has reset. Switched back from claude-code (First).")
    );
    let position = |pred: &dyn Fn(&intent_core::AgentMessage) -> bool| {
        messages.iter().position(pred).expect("row present")
    };
    let notice_at = position(&|m| m.id == returned[0].id);
    let reply_at =
        position(&|m| m.role == "assistant" && m.content.to_string().contains("answered on home"));
    assert!(
        notice_at < reply_at,
        "the notice precedes home's output: {messages:#?}"
    );

    // The next message stays home, with no further notice.
    fx.send_as_user("and again").await;
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert_eq!(notices(&fx.messages().await, "provider_returned").len(), 1);
}

/// Home still out of quota on the timed return: the turn fails over through
/// the rotation (no failure surfaced, no `provider_returned` row) and the
/// next return backs off one hour.
#[intent_test_macros::daemon_test]
async fn a_rejected_return_fails_over_and_backs_off() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "response": "answered on the backup",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 0))
        .await;
    let before = chrono::Utc::now();

    let events = fx.send_as_user("hello again").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
    let state = fx.return_state().await.expect("still away");
    assert_eq!(state.home, "claude-code");
    assert_eq!(state.backoff_step, 1);
    assert_eq!(state.returning, None);
    assert!(
        near(&state.return_after, before + chrono::Duration::hours(1)),
        "{}",
        state.return_after
    );
    let messages = fx.messages().await;
    assert!(
        notices(&messages, "provider_returned").is_empty(),
        "{messages:#?}"
    );
    let failover = notices(&messages, "provider_failover");
    assert_eq!(failover.len(), 1, "{messages:#?}");
    assert_eq!(
        failover[0].metadata.as_ref().unwrap()["fromProvider"],
        json!("claude-code")
    );
    assert_eq!(
        failover[0].metadata.as_ref().unwrap()["toProvider"],
        json!(first)
    );
    assert!(
        notices(&messages, "model_changed").is_empty(),
        "{messages:#?}"
    );
}

/// Home streaming only a Claude Code Fable limit notice before rejecting the
/// timed return must not announce `provider_returned` or mark home working:
/// it counts as a failed return, bumps backoff, and fails over to the backup.
#[intent_test_macros::daemon_test]
async fn a_rejected_return_streaming_only_a_quota_notice_backs_off_without_announcing_return() {
    let fable_notice = "You've reached your Fable limit. Switch to another model, or manage \
        usage credits at https://claude.ai/settings/usage?from=cc_cli_limit_message, to continue.";
    let fx = Fixture::new(json!({
        "promptRpcError": { "code": -32603, "message": format!("Internal error: {fable_notice}") },
        "promptRpcErrorAttempts": 1,
        "streamBeforeErrorText": fable_notice,
        "response": "answered on the backup",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 0))
        .await;

    let events = fx.send_as_user("hello again").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
    let state = fx.return_state().await.expect("still away");
    assert_eq!(state.home, "claude-code");
    assert_eq!(state.backoff_step, 1, "failed return must back off");
    assert_eq!(state.returning, None);
    assert!(
        !fx.mgr
            .services
            .provider_quota_cache
            .is_known_working("claude-code"),
        "limit-notice text must not mark home as working"
    );
    let messages = fx.messages().await;
    assert!(
        notices(&messages, "provider_returned").is_empty(),
        "a rejected return that only printed a limit notice must not write provider_returned: {messages:#?}"
    );
    assert_eq!(
        notices(&messages, "provider_failover").len(),
        1,
        "{messages:#?}"
    );
}

/// Before the return-after time the conversation stays on the backup.
#[intent_test_macros::daemon_test]
async fn no_return_before_the_time() {
    let fx = Fixture::new(json!({ "response": "answered" })).await;
    let first = fx.profile("First", true).await;
    let future = chrono::Utc::now() + chrono::Duration::hours(2);
    fx.away(&first, state_json("claude-code", &first, future, 0))
        .await;
    fx.send_as_user("not yet").await;
    assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
    assert_eq!(fx.return_state().await.map(|s| s.backoff_step), Some(0));
    assert!(notices(&fx.messages().await, "provider_returned").is_empty());
}

/// The timed return applies to every new turn whatever its origin: an
/// agent-to-agent / wake (automatic-origin) message after the return-after
/// time starts on home too — quota is account-level and much work runs in
/// delegated agents.
#[intent_test_macros::daemon_test]
async fn an_agent_origin_message_after_the_time_returns_home() {
    let fx = Fixture::new(json!({ "response": "answered on home" })).await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 0))
        .await;

    let events = fx.send("message from the parent agent").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert_eq!(fx.return_state().await, None);
    assert_eq!(notices(&fx.messages().await, "provider_returned").len(), 1);
}

/// An internal redrive of the same turn never starts a timed return, even
/// once the return-after time has passed: here the backup's prompt is held
/// (receipt gate) while the timer becomes due, then hits its quota; the
/// failover hop redrives the same message on the next backup in the
/// rotation, not on home, and no `provider_returned` row is written.
#[intent_test_macros::daemon_test]
async fn an_internal_redrive_after_the_time_does_not_return_home() {
    let scratch = crate::test_support::test_tempdir("quota-failover-redrive-");
    let entered = scratch.path().join("entered");
    let release = scratch.path().join("release");
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "promptReceiptGate": {
            "suffix": "please answer",
            "enteredFile": entered.to_str().unwrap(),
            "releaseFile": release.to_str().unwrap(),
        },
        "response": "answered on the second backup",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let second = fx.profile("Second", true).await;
    let future = chrono::Utc::now() + chrono::Duration::hours(2);
    fx.away(&first, state_json("claude-code", &first, future, 0))
        .await;

    let mut sub = fx.bus.subscribe(SubscriptionFilter::default());
    fx.mgr
        .send_message(
            fx.agent.clone(),
            fx.ws.clone(),
            "please answer".to_string(),
            None,
            super::TurnOptions {
                origin: intent_core::MessageOrigin::User,
                ..super::TurnOptions::default()
            },
        )
        .await
        .expect("send_message spawns the worker inline");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(20)),
        async {
            while !entered.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the prompt reaches the backup");
    // The return-after time passes while the turn is in flight.
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.mgr
        .services
        .store
        .set_agent_session_metadata_key_json(
            &fx.ws,
            &fx.agent,
            crate::provider_return::PROVIDER_RETURN_METADATA_KEY,
            &state_json("claude-code", &first, past, 0).to_string(),
            &now_iso(),
        )
        .await
        .unwrap();
    std::fs::write(&release, "go").unwrap();
    timeout_settled(&fx.mgr, &fx.agent).await;
    let mut events = Vec::new();
    while let Ok(Some(batch)) =
        // fixed-deadline: allow — quiet-window drain after the worker settled
        tokio::time::timeout(Duration::from_millis(300), sub.recv()).await
    {
        events.extend(batch);
    }

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(
        fx.row().await.provider.as_deref(),
        Some(second.as_str()),
        "the redrive follows the rotation, not the timer"
    );
    let messages = fx.messages().await;
    assert!(
        notices(&messages, "provider_returned").is_empty(),
        "{messages:#?}"
    );
    let failover = notices(&messages, "provider_failover");
    assert_eq!(failover.len(), 1, "{messages:#?}");
    assert_eq!(
        failover[0].metadata.as_ref().unwrap()["toProvider"],
        json!(second)
    );
}

/// The rotation itself can reach home (after the backups): that switch is a
/// `provider_failover` row, and once home completes the turn the
/// conversation is home with no extra notice.
#[intent_test_macros::daemon_test]
async fn the_rotation_reaching_home_brings_the_conversation_back() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "response": "answered on home",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let future = chrono::Utc::now() + chrono::Duration::hours(2);
    fx.away(&first, state_json("claude-code", &first, future, 0))
        .await;

    let events = fx.send("please answer").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert_eq!(fx.return_state().await, None);
    let messages = fx.messages().await;
    let failover = notices(&messages, "provider_failover");
    assert_eq!(failover.len(), 1, "{messages:#?}");
    assert_eq!(
        failover[0].metadata.as_ref().unwrap()["toProvider"],
        json!("claude-code")
    );
    assert!(
        notices(&messages, "provider_returned").is_empty(),
        "{messages:#?}"
    );
    assert!(
        notices(&messages, "model_changed").is_empty(),
        "{messages:#?}"
    );
}

/// A manual model/provider choice is the new home: the return state goes.
#[intent_test_macros::daemon_test]
async fn a_manual_selection_clears_the_return_state() {
    let fx = Fixture::new(json!({ "response": "unused" })).await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 0))
        .await;
    assert!(fx.return_state().await.is_some());

    fx.mgr
        .services
        .agent_set_model_op(fx.agent.clone(), "opus".to_owned(), None)
        .await
        .expect("setModel");

    assert_eq!(fx.return_state().await, None);
    fx.send_as_user("stay here").await;
    assert_eq!(
        fx.row().await.provider.as_deref(),
        Some(first.as_str()),
        "the chosen configuration is home now"
    );
}

/// Home accepts the timed return as soon as it produces output: the
/// `provider_returned` row is written then and the timer and backoff are
/// cleared. Running out later in that turn is a fresh departure — a
/// `provider_failover` row after the notice, the 5-hour fallback (no
/// reported reset) and backoff step 0.
#[intent_test_macros::daemon_test]
async fn home_running_out_after_its_first_output_is_a_fresh_departure() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "streamBeforeErrorText": "home started answering",
        "response": "answered on the backup",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 3))
        .await;
    let before = chrono::Utc::now();

    let events = fx.send_as_user("hello again").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
    let state = fx.return_state().await.expect("away again");
    assert_eq!(state.home, "claude-code");
    assert_eq!(
        state.backoff_step, 0,
        "a fresh departure, not a failed return"
    );
    assert_eq!(state.returning, None);
    assert!(
        near(&state.return_after, before + chrono::Duration::hours(5)),
        "{}",
        state.return_after
    );
    let messages = fx.messages().await;
    let types: Vec<&str> = messages
        .iter()
        .filter_map(|m| m.metadata.as_ref().and_then(|md| md["type"].as_str()))
        .filter(|t| t.starts_with("provider_"))
        .collect();
    assert_eq!(
        types,
        vec!["provider_returned", "provider_failover"],
        "{messages:#?}"
    );
}

/// Accepted at first output, so a later non-quota failure in that turn
/// leaves the conversation home (state cleared, notice kept) and surfaces
/// today's failure.
#[intent_test_macros::daemon_test]
async fn home_failing_for_another_reason_after_output_stays_home() {
    let fx = Fixture::new(json!({
        "promptRpcError": { "code": -32603, "message": "Internal error", "data": "boom" },
        "streamBeforeErrorText": "home started answering",
        "response": "unreached",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 2))
        .await;

    let events = fx.send_as_user("hello again").await;

    assert_eq!(of_type(&events, "agent:failed").len(), 1, "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert_eq!(fx.return_state().await, None, "home accepted the return");
    assert_eq!(notices(&fx.messages().await, "provider_returned").len(), 1);
}

/// Home rejecting a return with nothing else left to try (no backup flags
/// any more) still counts as a failed return: the turn fails as today and
/// the timer moves to the next backoff step instead of staying due.
#[intent_test_macros::daemon_test]
async fn an_exhausted_failed_return_still_backs_off() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 2,
        "response": "unreached",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let future = chrono::Utc::now() + chrono::Duration::hours(2);
    fx.away(&first, state_json("claude-code", &first, future, 0))
        .await;
    let profile_id = first.split('@').nth(1).unwrap().to_owned();
    fx.mgr
        .services
        .provider_profiles_update_impl(profile_id, json!({ "backup": false }))
        .await
        .expect("clear the backup flag");
    let before = chrono::Utc::now();

    // First runs out → the rotation reaches home → home runs out before any
    // output → nothing left.
    let events = fx.send("please answer").await;

    let failed = of_type(&events, "agent:failed");
    assert_eq!(failed.len(), 1, "{events:#?}");
    assert_eq!(failed[0].data["errorCode"], json!("quota-exceeded"));
    let state = fx.return_state().await.expect("still away from home");
    assert_eq!(state.backoff_step, 1);
    assert_eq!(
        state.returning,
        Some(crate::provider_return::ReturnMode::Rotation),
        "the move home was a rotation: no notice owed"
    );
    assert!(
        near(&state.return_after, before + chrono::Duration::hours(1)),
        "{}",
        state.return_after
    );
    assert!(notices(&fx.messages().await, "provider_returned").is_empty());

    // The agent is on home now. The next new turn, before the backoff
    // deadline, is accepted by home (its quota is back): the stale state is
    // cleared, so a later departure starts fresh (step 0, see `on_switch`).
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    let events = fx.send("a later message").await;
    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert_eq!(
        fx.return_state().await,
        None,
        "home accepted: state cleared"
    );
    assert!(
        notices(&fx.messages().await, "provider_returned").is_empty(),
        "already home: no return notice"
    );
}

/// An idle-timeout warning turn continues the same turn: even once the
/// return time has passed it never starts a timed return, while the next
/// genuinely new turn (any origin) does.
#[intent_test_macros::daemon_test]
async fn an_idle_timeout_warning_turn_never_returns_home() {
    let scratch = crate::test_support::test_tempdir("quota-failover-idle-");
    let entered = scratch.path().join("entered");
    let release = scratch.path().join("release");
    let fx = Fixture::build(
        json!({
            "promptReceiptGate": {
                "suffix": "park-me and go silent",
                "enteredFile": entered.to_str().unwrap(),
                "releaseFile": release.to_str().unwrap(),
            },
            // Only the original prompt parks; a later turn's replayed
            // history mentions it but ends with its own message.
            "parkIfPromptEndsWith": "park-me and go silent",
            "rules": [
                { "ifPromptContains": "[SYSTEM WARNING]", "response": "continued after warning" },
            ],
            "response": "answered",
        }),
        Some("opus"),
        None,
        Some("100"),
    )
    .await;
    let first = fx.profile("First", true).await;
    let future = chrono::Utc::now() + chrono::Duration::hours(2);
    fx.away(&first, state_json("claude-code", &first, future, 0))
        .await;

    fx.mgr
        .send_message(
            fx.agent.clone(),
            fx.ws.clone(),
            "park-me and go silent".to_string(),
            None,
            super::TurnOptions {
                origin: intent_core::MessageOrigin::User,
                ..super::TurnOptions::default()
            },
        )
        .await
        .expect("send_message spawns the worker inline");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(20)),
        async {
            while !entered.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the prompt reaches the backup");
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.mgr
        .services
        .store
        .set_agent_session_metadata_key_json(
            &fx.ws,
            &fx.agent,
            crate::provider_return::PROVIDER_RETURN_METADATA_KEY,
            &state_json("claude-code", &first, past, 0).to_string(),
            &now_iso(),
        )
        .await
        .unwrap();
    std::fs::write(&release, "go").unwrap();
    timeout_settled(&fx.mgr, &fx.agent).await;

    let messages = fx.messages().await;
    assert!(
        messages
            .iter()
            .any(|m| m.role == "user" && m.content.to_string().contains("[SYSTEM WARNING]")),
        "the idle-timeout warning turn ran: {messages:#?}"
    );
    assert_eq!(
        fx.row().await.provider.as_deref(),
        Some(first.as_str()),
        "the warning turn continues on the backup"
    );
    assert!(
        notices(&messages, "provider_returned").is_empty(),
        "{messages:#?}"
    );

    // The next new turn starts on home.
    fx.send("a new message").await;
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert_eq!(notices(&fx.messages().await, "provider_returned").len(), 1);
}

/// Home stays a candidate while the conversation is away, even once no
/// profile is flagged as a backup any more: a quota failure on the backup
/// moves the turn home (a `provider_failover` row, not `provider_returned`)
/// and it completes there without `agent:failed`.
#[intent_test_macros::daemon_test]
async fn home_is_a_candidate_while_away_even_without_backup_flags() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "response": "answered on home",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let future = chrono::Utc::now() + chrono::Duration::hours(2);
    fx.away(&first, state_json("claude-code", &first, future, 0))
        .await;
    let profile_id = first.split('@').nth(1).unwrap().to_owned();
    fx.mgr
        .services
        .provider_profiles_update_impl(profile_id, json!({ "backup": false }))
        .await
        .expect("clear the backup flag");

    let events = fx.send("please answer").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert_eq!(fx.return_state().await, None, "home again");
    let messages = fx.messages().await;
    let failover = notices(&messages, "provider_failover");
    assert_eq!(failover.len(), 1, "{messages:#?}");
    assert_eq!(
        failover[0].metadata.as_ref().unwrap()["fromProvider"],
        json!(first)
    );
    assert_eq!(
        failover[0].metadata.as_ref().unwrap()["toProvider"],
        json!("claude-code")
    );
    assert!(
        notices(&messages, "provider_returned").is_empty(),
        "{messages:#?}"
    );
}

/// A timed return that switches home but fails for another reason before
/// any output (here a non-quota error) still owes its notice: the next turn
/// that home answers writes exactly one `provider_returned` row.
#[intent_test_macros::daemon_test]
async fn a_timed_return_cut_short_before_output_still_announces_once() {
    let fx = Fixture::new(json!({
        "promptRpcError": { "code": -32603, "message": "Internal error", "data": "boom" },
        "promptRpcErrorAttempts": 1,
        "response": "answered on home",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 0))
        .await;

    let events = fx.send_as_user("hello again").await;
    assert_eq!(of_type(&events, "agent:failed").len(), 1, "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    let state = fx.return_state().await.expect("not accepted yet");
    assert_eq!(
        state.returning,
        Some(crate::provider_return::ReturnMode::Timer)
    );
    assert_eq!(state.away_on, first, "the original away provider is kept");
    assert!(notices(&fx.messages().await, "provider_returned").is_empty());

    fx.send_as_user("try again").await;
    assert_eq!(fx.return_state().await, None, "accepted now");
    let messages = fx.messages().await;
    let returned = notices(&messages, "provider_returned");
    assert_eq!(returned.len(), 1, "{messages:#?}");
    assert_eq!(
        returned[0].metadata.as_ref().unwrap()["fromProvider"],
        json!(first)
    );
}

/// A replayed turn (a requeued entry whose user row is already in the
/// transcript, drained into a fresh worker) never starts a timed return,
/// even after the return-after time.
#[intent_test_macros::daemon_test]
async fn a_replayed_queue_entry_drained_into_a_fresh_worker_does_not_return_home() {
    let fx = Fixture::new(json!({ "response": "answered" })).await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 0))
        .await;
    fx.mgr.services.enqueue_message(
        &fx.agent,
        "retry of an earlier turn".to_string(),
        None,
        None,
        None,
        None,
        false,
        intent_core::MessageOrigin::Automatic,
    );
    // Make it a terminal-failure requeue whose user row already landed.
    let mut entry = fx.mgr.services.dequeue_message(&fx.agent).expect("queued");
    fx.mgr
        .services
        .store
        .append_agent_message_with_metadata(
            &fx.agent,
            "user",
            &json!([{ "type": "text", "text": entry.content }]),
            None,
            &now_iso(),
        )
        .await
        .unwrap();
    entry.persisted = true;
    let _ = fx.mgr.services.requeue_front(&fx.agent, entry);

    fx.mgr
        .clone()
        .try_drain_queue(fx.agent.clone(), fx.ws.clone())
        .await;
    timeout_settled(&fx.mgr, &fx.agent).await;

    assert_eq!(
        fx.row().await.provider.as_deref(),
        Some(first.as_str()),
        "a replay never starts a timed return"
    );
    assert!(notices(&fx.messages().await, "provider_returned").is_empty());
}

/// Queue `texts` as ready entries; those flagged `true` become replays (a
/// requeued entry whose user row is already in the transcript).
async fn queue_entries(fx: &Fixture, entries: &[(&str, bool)]) -> Vec<String> {
    for (text, _) in entries {
        fx.mgr.services.enqueue_message(
            &fx.agent,
            (*text).to_string(),
            None,
            None,
            None,
            None,
            false,
            intent_core::MessageOrigin::Automatic,
        );
    }
    let mut popped = Vec::new();
    while let Some(entry) = fx.mgr.services.dequeue_message(&fx.agent) {
        popped.push(entry);
    }
    for (entry, (_, replay)) in popped.iter_mut().zip(entries) {
        if *replay {
            fx.mgr
                .services
                .store
                .append_agent_message_with_metadata(
                    &fx.agent,
                    "user",
                    &json!([{ "type": "text", "text": entry.content }]),
                    None,
                    &now_iso(),
                )
                .await
                .unwrap();
            entry.persisted = true;
        }
    }
    let ids = popped.iter().map(|e| e.id.clone()).collect();
    fx.mgr.services.requeue_front_batch(&fx.agent, popped);
    ids
}

/// A batch flush (two or more ready entries drained into one turn of a
/// fresh worker) replays an earlier turn only when every entry is a replay:
/// then no timed return; with one fresh entry it is a new turn and returns
/// home.
#[intent_test_macros::daemon_test]
async fn a_flushed_batch_returns_home_only_when_it_carries_a_fresh_entry() {
    for (entries, returns) in [
        (vec![("retry one", true), ("retry two", true)], false),
        (vec![("retry one", true), ("fresh message", false)], true),
    ] {
        let fx = Fixture::new(json!({ "response": "answered" })).await;
        let first = fx.profile("First", true).await;
        let past = chrono::Utc::now() - chrono::Duration::minutes(1);
        fx.away(&first, state_json("claude-code", &first, past, 0))
            .await;
        queue_entries(&fx, &entries).await;

        fx.mgr
            .clone()
            .try_drain_queue(fx.agent.clone(), fx.ws.clone())
            .await;
        timeout_settled(&fx.mgr, &fx.agent).await;

        let expected = if returns {
            "claude-code"
        } else {
            first.as_str()
        };
        assert_eq!(
            fx.row().await.provider.as_deref(),
            Some(expected),
            "{entries:?}"
        );
        assert_eq!(
            notices(&fx.messages().await, "provider_returned").len(),
            usize::from(returns),
            "{entries:?}"
        );
    }
}

/// `agent.sendQueuedMessageNow` on a stale entry (queued before the
/// agent's latest completion report) replays an earlier turn, even though
/// its row is only persisted now: no timed return.
#[intent_test_macros::daemon_test]
async fn sending_a_stale_queued_entry_now_does_not_return_home() {
    let fx = Fixture::new(json!({ "response": "answered" })).await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 0))
        .await;
    let (entry, _) = fx.mgr.services.enqueue_message(
        &fx.agent,
        "an old wake".to_string(),
        None,
        None,
        None,
        None,
        false,
        intent_core::MessageOrigin::Automatic,
    );
    // The agent reported completion after that entry was queued: stale.
    let mut session = fx.row().await;
    session.parent_agent_id = Some(AgentId::from("agent-parent"));
    session.completion_report = Some("done".to_owned());
    session.completion_report_timestamp = Some(now_iso());
    fx.mgr
        .services
        .store
        .update_agent_session(&fx.ws, &session)
        .await
        .unwrap();

    fx.mgr
        .send_queued_message_now(fx.agent.clone(), fx.ws.clone(), entry.id.clone())
        .await
        .expect("send now");
    timeout_settled(&fx.mgr, &fx.agent).await;

    assert_eq!(
        fx.row().await.provider.as_deref(),
        Some(first.as_str()),
        "a stale replay never starts a timed return"
    );
    assert!(notices(&fx.messages().await, "provider_returned").is_empty());
}

/// A timed return rejected by home before output (non-quota) is retried as
/// a replay after a daemon restart (the in-memory announcement is gone, the
/// persisted state is not): the replay never starts a new switch, but home
/// answering it writes exactly one `provider_returned` row and clears the
/// timer and backoff.
#[intent_test_macros::daemon_test]
async fn a_replayed_retry_after_a_restart_still_announces_the_return() {
    let fx = Fixture::new(json!({
        "promptRpcError": { "code": -32603, "message": "Internal error", "data": "boom" },
        "promptRpcErrorAttempts": 1,
        "response": "answered on home",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 2))
        .await;

    let events = fx.send_as_user("hello again").await;
    assert_eq!(of_type(&events, "agent:failed").len(), 1, "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert_eq!(
        fx.return_state().await.and_then(|s| s.returning),
        Some(crate::provider_return::ReturnMode::Timer)
    );

    // Daemon restart: in-memory marks are gone; the persisted state stays.
    fx.mgr
        .services
        .cancel_provider_return_announcement(&fx.agent);
    fx.mgr
        .agent_retry(fx.agent.clone(), fx.ws.clone())
        .await
        .expect("retry");
    timeout_settled(&fx.mgr, &fx.agent).await;

    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert_eq!(
        fx.return_state().await,
        None,
        "accepted: timer and backoff cleared"
    );
    let messages = fx.messages().await;
    assert_eq!(
        notices(&messages, "provider_returned").len(),
        1,
        "{messages:#?}"
    );
}

// ── Shared quota state (PROTOCOL §5.54 Backup failover) ──────────────────
//
// The daemon-wide cache (`crate::provider_quota_cache`) carries what one
// conversation learned about a configuration's quota to every other one.
// "Another conversation" is simulated by recording into the cache directly.

/// Another conversation's quota failure on `selection`, now; returns when
/// the mark lapses.
fn mark_exhausted_elsewhere(fx: &Fixture, selection: &str) -> chrono::DateTime<chrono::Utc> {
    let cache = &fx.mgr.services.provider_quota_cache;
    let now = chrono::Utc::now();
    cache.mark_exhausted(
        &crate::profile_activation::SettingsRead::elsewhere(selection),
        None,
        now,
    );
    cache.exhausted_until(selection, now).expect("just marked")
}

/// Another conversation's turn, started after any earlier mark, producing
/// output on `selection`.
fn mark_working_elsewhere(fx: &Fixture, selection: &str) {
    let later = chrono::Utc::now() + chrono::Duration::seconds(1);
    fx.mgr.services.provider_quota_cache.mark_working(
        &crate::profile_activation::SettingsRead::elsewhere(selection),
        later,
        later,
    );
}

/// A configuration another conversation found out of quota is skipped at the
/// start of the turn: the agent moves to the backup before any attempt (one
/// prompt, the original message, no failed attempt), announced by the usual
/// `provider_failover` row, and its return timer follows the mark.
#[intent_test_macros::daemon_test]
async fn a_configuration_marked_out_of_quota_is_skipped_before_any_attempt() {
    let fx = Fixture::new(json!({ "response": "answered on the backup" })).await;
    let first = fx.profile("First", true).await;
    let until = mark_exhausted_elsewhere(&fx, "claude-code");

    let events = fx.send("please answer").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    let row = fx.row().await;
    assert_eq!(row.provider.as_deref(), Some(first.as_str()));
    assert_eq!(row.model.as_deref(), Some("opus"), "same model id");
    let prompts = fx.prompts();
    assert_eq!(
        prompts.len(),
        1,
        "no attempt on the marked one: {prompts:#?}"
    );
    assert!(prompts[0].ends_with("please answer"), "{:?}", prompts[0]);
    assert!(
        !prompts[0].contains(crate::quota_failover::QUOTA_FAILOVER_CONTINUATION),
        "nothing to continue: {:?}",
        prompts[0]
    );
    let messages = fx.messages().await;
    let failover = notices(&messages, "provider_failover");
    assert_eq!(failover.len(), 1, "{messages:#?}");
    assert_eq!(
        failover[0].metadata,
        Some(json!({
            "type": "provider_failover",
            "fromProvider": "claude-code",
            "toProvider": first,
            "model": "opus",
            "reason": "quota-exceeded",
        }))
    );
    assert!(
        notices(&messages, "model_changed").is_empty(),
        "{messages:#?}"
    );
    assert_eq!(user_rows(&messages, "please answer").len(), 1);
    let state = fx.return_state().await.expect("away from home");
    assert_eq!(state.home, "claude-code");
    assert_eq!(state.away_on, first);
    assert!(near(&state.return_after, until), "{}", state.return_after);
    assert!(
        fx.mgr
            .services
            .provider_quota_cache
            .is_known_working(&first),
        "the backup's output marks it working"
    );
}

/// A quota failure is recorded for every conversation even when this one
/// has nowhere to go; the failover that follows one lands on the backup and
/// marks it working.
#[intent_test_macros::daemon_test]
async fn a_quota_failure_is_shared_and_output_marks_the_backup_working() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "response": "answered on the backup",
    }))
    .await;
    let first = fx.profile("First", true).await;
    fx.send("please answer").await;
    let cache = &fx.mgr.services.provider_quota_cache;
    let now = chrono::Utc::now();
    assert!(cache.is_exhausted("claude-code", now));
    assert!(cache.is_known_working(&first));
    assert!(!cache.is_exhausted(&first, now));
}

#[intent_test_macros::daemon_test]
async fn a_quota_failure_without_backups_is_still_shared() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "response": "unreached",
    }))
    .await;
    let events = fx.send("please answer").await;
    assert_eq!(of_type(&events, "agent:failed").len(), 1, "{events:#?}");
    assert!(fx
        .mgr
        .services
        .provider_quota_cache
        .is_exhausted("claude-code", chrono::Utc::now()));
}

/// In the failover rotation, a backup another conversation found out of
/// quota is passed over for one that is not.
#[intent_test_macros::daemon_test]
async fn the_failover_rotation_passes_over_a_marked_backup() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "response": "answered on the second backup",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let second = fx.profile("Second", true).await;
    mark_exhausted_elsewhere(&fx, &first);

    let events = fx.send("please answer").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some(second.as_str()));
    let messages = fx.messages().await;
    let hops: Vec<(Value, Value)> = notices(&messages, "provider_failover")
        .iter()
        .map(|m| {
            let md = m.metadata.as_ref().unwrap();
            (md["fromProvider"].clone(), md["toProvider"].clone())
        })
        .collect();
    assert_eq!(hops, vec![(json!("claude-code"), json!(second))]);
}

/// Every candidate marked: no switch ahead of the turn — it still tries its
/// current configuration, then fails over to the next one in order.
#[intent_test_macros::daemon_test]
async fn every_candidate_marked_still_attempts_and_fails_over() {
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "response": "answered on the backup",
    }))
    .await;
    let first = fx.profile("First", true).await;
    mark_exhausted_elsewhere(&fx, "claude-code");
    mark_exhausted_elsewhere(&fx, &first);

    let events = fx.send("please answer").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
    let prompts = fx.prompts();
    assert_eq!(
        prompts.len(),
        2,
        "tried on Default, then the backup: {prompts:#?}"
    );
    let messages = fx.messages().await;
    let hops: Vec<(Value, Value)> = notices(&messages, "provider_failover")
        .iter()
        .map(|m| {
            let md = m.metadata.as_ref().unwrap();
            (md["fromProvider"].clone(), md["toProvider"].clone())
        })
        .collect();
    assert_eq!(hops, vec![(json!("claude-code"), json!(first))]);
    assert!(
        fx.mgr
            .services
            .provider_quota_cache
            .is_known_working(&first),
        "the backup answered, so its mark is cleared for everyone"
    );
}

/// A conversation away from home goes back as soon as another conversation
/// has seen home working, without waiting for its own timer.
#[intent_test_macros::daemon_test]
async fn home_seen_working_elsewhere_brings_the_conversation_back_early() {
    let fx = Fixture::new(json!({ "response": "answered on home" })).await;
    let first = fx.profile("First", true).await;
    let future = chrono::Utc::now() + chrono::Duration::hours(4);
    fx.away(&first, state_json("claude-code", &first, future, 0))
        .await;
    mark_exhausted_elsewhere(&fx, "claude-code");
    mark_working_elsewhere(&fx, "claude-code");

    let events = fx.send("hello again").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    assert_eq!(fx.return_state().await, None, "home again: state cleared");
    let messages = fx.messages().await;
    let returned = notices(&messages, "provider_returned");
    assert_eq!(returned.len(), 1, "{messages:#?}");
    assert_eq!(
        returned[0].metadata.as_ref().unwrap()["fromProvider"],
        json!(first)
    );
    assert!(
        notices(&messages, "provider_failover").is_empty(),
        "{messages:#?}"
    );
}

/// A due return waits while home is still marked out of quota: the turn
/// stays on the backup, with no attempt on home and no notice.
#[intent_test_macros::daemon_test]
async fn a_due_return_waits_while_home_is_marked_out_of_quota() {
    let fx = Fixture::new(json!({ "response": "answered on the backup" })).await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 0))
        .await;
    mark_exhausted_elsewhere(&fx, "claude-code");

    let events = fx.send("hello again").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
    assert_eq!(fx.prompts().len(), 1);
    let state = fx.return_state().await.expect("still away");
    assert_eq!(state.backoff_step, 0, "not a failed return");
    let messages = fx.messages().await;
    assert!(notices(&messages, "provider_returned").is_empty());
    assert!(notices(&messages, "provider_failover").is_empty());
}

/// Away on a backup another conversation found out of quota, with home
/// unmarked but not due: the turn starts on the next unmarked candidate
/// in the rotation (here home, after the marked second backup), announced
/// as a failover.
#[intent_test_macros::daemon_test]
async fn a_marked_backup_is_left_for_the_next_unmarked_candidate() {
    let fx = Fixture::new(json!({ "response": "answered" })).await;
    let first = fx.profile("First", true).await;
    let second = fx.profile("Second", true).await;
    let future = chrono::Utc::now() + chrono::Duration::hours(4);
    fx.away(&first, state_json("claude-code", &first, future, 0))
        .await;
    mark_exhausted_elsewhere(&fx, &first);
    mark_exhausted_elsewhere(&fx, &second);

    fx.send("hello again").await;

    assert_eq!(fx.row().await.provider.as_deref(), Some("claude-code"));
    let messages = fx.messages().await;
    let failover = notices(&messages, "provider_failover");
    assert_eq!(failover.len(), 1, "{messages:#?}");
    assert_eq!(
        failover[0].metadata.as_ref().unwrap()["toProvider"],
        json!("claude-code")
    );
    assert_eq!(fx.return_state().await, None, "home accepted the turn");
}

/// A redrive of the same turn never consults the cache to switch: home is
/// seen working while the backup's attempt is in flight, yet the failover
/// redrive follows the rotation to the next backup, not home.
#[intent_test_macros::daemon_test]
async fn a_redrive_never_returns_home_on_the_cache() {
    let scratch = crate::test_support::test_tempdir("quota-cache-redrive-");
    let entered = scratch.path().join("entered");
    let release = scratch.path().join("release");
    let fx = Fixture::new(json!({
        "promptRpcError": quota_error(),
        "promptRpcErrorAttempts": 1,
        "promptReceiptGate": {
            "suffix": "please answer",
            "enteredFile": entered.to_str().unwrap(),
            "releaseFile": release.to_str().unwrap(),
        },
        "response": "answered on the second backup",
    }))
    .await;
    let first = fx.profile("First", true).await;
    let second = fx.profile("Second", true).await;
    let future = chrono::Utc::now() + chrono::Duration::hours(2);
    fx.away(&first, state_json("claude-code", &first, future, 0))
        .await;

    fx.mgr
        .send_message(
            fx.agent.clone(),
            fx.ws.clone(),
            "please answer".to_string(),
            None,
            super::TurnOptions::default(),
        )
        .await
        .expect("send_message spawns the worker inline");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(20)),
        async {
            while !entered.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the prompt reaches the backup");
    mark_working_elsewhere(&fx, "claude-code");
    std::fs::write(&release, "go").unwrap();
    timeout_settled(&fx.mgr, &fx.agent).await;

    assert_eq!(
        fx.row().await.provider.as_deref(),
        Some(second.as_str()),
        "the redrive follows the rotation, not the cache"
    );
    assert!(notices(&fx.messages().await, "provider_returned").is_empty());
}

/// The first turn after the user picks a configuration by hand tries it,
/// even when another conversation marked it out of quota.
#[intent_test_macros::daemon_test]
async fn a_manual_choice_is_tried_even_when_marked() {
    let fx = Fixture::new(json!({ "response": "answered on the chosen one" })).await;
    let first = fx.profile("First", true).await;
    let _second = fx.profile("Second", true).await;
    // On the profile already, so the explicit choice below needs no
    // cross-provider availability gate (CI runners lack the provider CLIs).
    fx.away(&first, Value::Null).await;
    fx.mgr
        .services
        .agent_set_model_op(fx.agent.clone(), "opus".to_owned(), None)
        .await
        .expect("setModel");
    mark_exhausted_elsewhere(&fx, &first);

    let events = fx.send("please answer").await;

    assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
    assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
    assert!(notices(&fx.messages().await, "provider_failover").is_empty());
    assert!(
        fx.mgr
            .services
            .provider_quota_cache
            .is_known_working(&first),
        "the chosen configuration answered, clearing its mark"
    );
}

/// Leaving a marked home ahead of a turn is not a failed return: the
/// backoff step and return-after time stay as they were.
#[intent_test_macros::daemon_test]
async fn skipping_a_marked_home_does_not_back_off() {
    let fx = Fixture::new(json!({ "response": "answered on the backup" })).await;
    let first = fx.profile("First", true).await;
    let future = chrono::Utc::now() + chrono::Duration::hours(2);
    let state = state_json("claude-code", &first, future, 2);
    fx.away("claude-code", state.clone()).await;
    mark_exhausted_elsewhere(&fx, "claude-code");

    fx.send("hello again").await;

    assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
    let after = fx.return_state().await.expect("away from home");
    assert_eq!(after.backoff_step, 2, "not a failed return");
    assert_eq!(after.return_after, state["returnAfter"].as_str().unwrap());
    assert_eq!(after.away_on, first);
}

/// The explicit choice lands while a turn is starting — after the start's
/// timed-return step, before its marked-configuration step: the turn still
/// tries the chosen configuration (no `provider_failover`), and the
/// exemption is used up by it.
#[intent_test_macros::daemon_test]
async fn a_manual_choice_landing_during_turn_start_is_still_tried() {
    let fx = Fixture::new(json!({ "response": "answered" })).await;
    let first = fx.profile("First", true).await;
    let second = fx.profile("Second", true).await;
    fx.away(&first, Value::Null).await;
    mark_exhausted_elsewhere(&fx, &first);
    let services = &fx.mgr.services;

    services.return_home_if_due(&fx.ws, &fx.agent).await;
    services
        .agent_set_model_op(fx.agent.clone(), "opus".to_owned(), None)
        .await
        .expect("setModel");
    services.avoid_exhausted_provider(&fx.ws, &fx.agent).await;

    assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
    assert!(notices(&fx.messages().await, "provider_failover").is_empty());
    // Used up: the next turn start moves off the still-marked choice.
    services.avoid_exhausted_provider(&fx.ws, &fx.agent).await;
    assert_eq!(fx.row().await.provider.as_deref(), Some(second.as_str()));
}

/// `agent.setModel` on the agent's current configuration with `model`.
async fn set_model(fx: &Fixture, model: &str) {
    fx.mgr
        .services
        .agent_set_model_op(fx.agent.clone(), model.to_owned(), None)
        .await
        .expect("setModel");
}

fn token_of(session: &AgentSession) -> Option<String> {
    crate::provider_return::manual_choice_token(session)
}

/// The token is written with the selection and never leaves the daemon.
#[intent_test_macros::daemon_test]
async fn a_manual_choice_token_is_stored_with_the_selection_and_stripped() {
    let fx = Fixture::new(json!({ "response": "answered" })).await;
    let first = fx.profile("First", true).await;
    fx.away(&first, Value::Null).await;
    assert!(token_of(&fx.row().await).is_none());
    set_model(&fx, "sonnet").await;
    let row = fx.row().await;
    assert_eq!(row.model.as_deref(), Some("sonnet"));
    assert!(token_of(&row).is_some());
    let mut projected = row.clone();
    crate::provider_return::strip_internal_metadata(&mut projected);
    assert!(token_of(&projected).is_none());
    // An automatic write of the selection drops it.
    fx.away(&first, Value::Null).await;
    assert!(token_of(&fx.row().await).is_none());
}

/// Review of intentd#2624: a turn start's snapshot taken before a later
/// model change on the same configuration does not use up that change:
/// once it is saved and the configuration is marked, the first turn on the
/// new model tries it.
#[intent_test_macros::daemon_test]
async fn a_stale_old_model_read_keeps_a_later_model_change() {
    let fx = Fixture::new(json!({ "response": "answered" })).await;
    let first = fx.profile("First", true).await;
    let _second = fx.profile("Second", true).await;
    fx.away(&first, Value::Null).await;
    set_model(&fx, "opus").await;
    let stale = fx.row().await;
    set_model(&fx, "sonnet").await;
    let services = &fx.mgr.services;

    // The turn start resumes with its old opus snapshot.
    services
        .avoid_exhausted_provider_from(&fx.ws, &fx.agent, &stale)
        .await;
    assert!(
        token_of(&fx.row().await).is_some(),
        "the sonnet choice is kept"
    );
    mark_exhausted_elsewhere(&fx, &first);
    services.avoid_exhausted_provider(&fx.ws, &fx.agent).await;

    let row = fx.row().await;
    assert_eq!(row.provider.as_deref(), Some(first.as_str()));
    assert_eq!(row.model.as_deref(), Some("sonnet"));
    assert!(notices(&fx.messages().await, "provider_failover").is_empty());
}

/// Review of intentd#2624: M1 → M2 → M1 on the same configuration while a
/// turn start holds a snapshot of the first M1. The value-equal stale
/// snapshot carries the first choice's token, so it never uses up the
/// final M1 choice, whether that write lands before or after the stale
/// start resumes; the next turn on the final M1 tries it though marked.
#[intent_test_macros::daemon_test]
async fn returning_to_an_earlier_pair_keeps_the_latest_choice() {
    for final_write_after_stale_start in [false, true] {
        let fx = Fixture::new(json!({ "response": "answered" })).await;
        let first = fx.profile("First", true).await;
        let _second = fx.profile("Second", true).await;
        fx.away(&first, Value::Null).await;
        set_model(&fx, "opus").await;
        let stale = fx.row().await;
        set_model(&fx, "sonnet").await;
        let services = &fx.mgr.services;
        if final_write_after_stale_start {
            services
                .avoid_exhausted_provider_from(&fx.ws, &fx.agent, &stale)
                .await;
            set_model(&fx, "opus").await;
        } else {
            set_model(&fx, "opus").await;
            services
                .avoid_exhausted_provider_from(&fx.ws, &fx.agent, &stale)
                .await;
        }
        let row = fx.row().await;
        assert_eq!(row.model.as_deref(), Some("opus"));
        assert!(token_of(&row).is_some(), "the final opus choice is kept");
        assert_ne!(token_of(&row), token_of(&stale));
        mark_exhausted_elsewhere(&fx, &first);

        services.avoid_exhausted_provider(&fx.ws, &fx.agent).await;

        assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
        assert!(notices(&fx.messages().await, "provider_failover").is_empty());
        assert!(token_of(&fx.row().await).is_none(), "used up by that turn");
    }
}

/// A turn start whose snapshot had no pending choice does not move a choice
/// saved after its read, even one of the same configuration and model: the
/// switch ahead of the turn yields to the stored token.
#[intent_test_macros::daemon_test]
async fn a_switch_ahead_of_the_turn_yields_to_a_choice_saved_after_the_read() {
    let fx = Fixture::new(json!({ "response": "answered" })).await;
    let first = fx.profile("First", true).await;
    let _second = fx.profile("Second", true).await;
    fx.away(&first, Value::Null).await;
    let stale = fx.row().await;
    assert!(token_of(&stale).is_none());
    set_model(&fx, "opus").await;
    mark_exhausted_elsewhere(&fx, &first);

    fx.mgr
        .services
        .avoid_exhausted_provider_from(&fx.ws, &fx.agent, &stale)
        .await;

    let row = fx.row().await;
    assert_eq!(row.provider.as_deref(), Some(first.as_str()));
    assert!(token_of(&row).is_some(), "left for the turn that reads it");
    assert!(notices(&fx.messages().await, "provider_failover").is_empty());
}

/// Review of intentd#2624: a timed (or early, home seen working) return home
/// whose session read predates manual choices ending on the same pair
/// (M2, then M1 again) does not move the session: the latest choice is
/// tried first, and its stale return state is not brought back.
#[intent_test_macros::daemon_test]
async fn a_stale_return_home_yields_to_a_later_choice_of_the_same_pair() {
    for early in [false, true] {
        let fx = Fixture::new(json!({ "response": "answered" })).await;
        let first = fx.profile("First", true).await;
        let _second = fx.profile("Second", true).await;
        let now = chrono::Utc::now();
        let return_after = if early {
            now + chrono::Duration::hours(3)
        } else {
            now - chrono::Duration::hours(1)
        };
        fx.away(&first, state_json("claude-code", &first, return_after, 0))
            .await;
        if early {
            mark_working_elsewhere(&fx, "claude-code");
        }
        let stale = fx.row().await;
        assert!(token_of(&stale).is_none());
        assert!(crate::provider_return::read_state(&stale).is_some());
        set_model(&fx, "sonnet").await;
        set_model(&fx, "opus").await;
        let latest = token_of(&fx.row().await).expect("latest choice pending");
        let services = &fx.mgr.services;

        services
            .return_home_if_due_from(&fx.ws, &fx.agent, stale)
            .await;

        let row = fx.row().await;
        assert_eq!(
            row.provider.as_deref(),
            Some(first.as_str()),
            "early={early}"
        );
        assert_eq!(row.model.as_deref(), Some("opus"));
        assert_eq!(token_of(&row).as_deref(), Some(latest.as_str()));
        assert!(
            fx.return_state().await.is_none(),
            "stale state not restored"
        );
        mark_exhausted_elsewhere(&fx, &first);
        services.avoid_exhausted_provider(&fx.ws, &fx.agent).await;
        assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
        assert!(notices(&fx.messages().await, "provider_failover").is_empty());
    }
}

/// The on-home bookkeeping of a stale return read (home took the turn) does
/// not bring back a return state a later manual choice cleared.
#[intent_test_macros::daemon_test]
async fn a_stale_on_home_read_does_not_restore_a_cleared_return_state() {
    let fx = Fixture::new(json!({ "response": "answered" })).await;
    let first = fx.profile("First", true).await;
    let later = chrono::Utc::now() + chrono::Duration::hours(3);
    fx.away("claude-code", state_json("claude-code", &first, later, 0))
        .await;
    let stale = fx.row().await;
    set_model(&fx, "sonnet").await;
    set_model(&fx, "opus").await;
    assert!(fx.return_state().await.is_none());

    fx.mgr
        .services
        .return_home_if_due_from(&fx.ws, &fx.agent, stale)
        .await;

    assert!(fx.return_state().await.is_none());
    assert!(token_of(&fx.row().await).is_some());
}

/// Review of intentd#2624: a stale whole-session write (what `agent.rename`
/// does with the session it read) neither erases the latest manual choice
/// nor, once that choice is used, brings an older token back.
#[intent_test_macros::daemon_test]
async fn a_stale_full_session_write_keeps_the_latest_choice() {
    for stale_has_older_token in [false, true] {
        let fx = Fixture::new(json!({ "response": "answered" })).await;
        let first = fx.profile("First", true).await;
        let second = fx.profile("Second", true).await;
        fx.away(&first, Value::Null).await;
        if stale_has_older_token {
            set_model(&fx, "opus").await;
        }
        let stale = fx.row().await;
        assert_eq!(token_of(&stale).is_some(), stale_has_older_token);
        set_model(&fx, "sonnet").await;
        set_model(&fx, "opus").await;
        let latest = token_of(&fx.row().await).expect("latest choice pending");
        let store = &fx.mgr.services.store;
        let mut renamed = stale.clone();
        renamed.name = "renamed".to_owned();
        store.update_agent_session(&fx.ws, &renamed).await.unwrap();
        let row = fx.row().await;
        assert_eq!(row.name, "renamed");
        assert_eq!(token_of(&row).as_deref(), Some(latest.as_str()));

        mark_exhausted_elsewhere(&fx, &first);
        let services = &fx.mgr.services;
        services.avoid_exhausted_provider(&fx.ws, &fx.agent).await;
        assert_eq!(fx.row().await.provider.as_deref(), Some(first.as_str()));
        assert!(notices(&fx.messages().await, "provider_failover").is_empty());

        // Used up; a stale document does not restore a token.
        store.update_agent_session(&fx.ws, &renamed).await.unwrap();
        assert!(token_of(&fx.row().await).is_none());
        services.avoid_exhausted_provider(&fx.ws, &fx.agent).await;
        assert_eq!(fx.row().await.provider.as_deref(), Some(second.as_str()));
    }
}

/// Review of intentd#2624: a stale whole-session write (what
/// `agent.rename` does with the session it read) taken while away with a
/// due return timer does not bring back the return state that later manual
/// choices cleared. The first turn tries the latest choice, and the next
/// turn stays on it instead of returning to the old home.
#[intent_test_macros::daemon_test]
async fn a_stale_rename_does_not_restore_a_cleared_return_state() {
    let fx = Fixture::new(json!({ "response": "answered" })).await;
    let first = fx.profile("First", true).await;
    let past = chrono::Utc::now() - chrono::Duration::minutes(1);
    fx.away(&first, state_json("claude-code", &first, past, 0))
        .await;
    let stale = fx.row().await;
    assert!(crate::provider_return::read_state(&stale).is_some());
    set_model(&fx, "sonnet").await;
    set_model(&fx, "opus").await;
    assert_eq!(fx.return_state().await, None, "the choice is the new home");
    let mut renamed = stale.clone();
    renamed.name = "renamed".to_owned();
    fx.mgr
        .services
        .store
        .update_agent_session(&fx.ws, &renamed)
        .await
        .unwrap();
    let row = fx.row().await;
    assert_eq!(row.name, "renamed");
    assert_eq!(fx.return_state().await, None, "stale state not restored");
    assert!(token_of(&row).is_some());

    for turn in ["first turn", "second turn"] {
        let events = fx.send_as_user(turn).await;
        assert!(of_type(&events, "agent:failed").is_empty(), "{events:#?}");
        let row = fx.row().await;
        assert_eq!(row.provider.as_deref(), Some(first.as_str()), "{turn}");
        assert_eq!(fx.return_state().await, None, "{turn}");
    }
    assert!(notices(&fx.messages().await, "provider_returned").is_empty());
    assert!(notices(&fx.messages().await, "provider_failover").is_empty());
}

// A first turn that fails with no output for a reason other than quota (a
// runner that does not start, a transport error): whatever the retry, the
// provider must still receive the user's message, exactly once.

const FIRST_MESSAGE: &str = "default secret requests to on";

/// How the first turn fails before any output.
#[derive(Clone, Copy)]
enum FirstTurnFailure {
    /// The provider rejects the prompt.
    Prompt,
    /// The provider session never opens.
    SessionStart,
}

async fn failed_first_turn(failure: FirstTurnFailure, extra: Value) -> Fixture {
    let error = json!({"code": -32603, "message": "Internal error: the runner went away"});
    let mut behavior = match failure {
        FirstTurnFailure::Prompt => json!({
            "promptRpcError": error,
            "promptRpcErrorAttempts": 1,
        }),
        FirstTurnFailure::SessionStart => json!({
            "sessionNewRpcError": error,
            "sessionNewRpcErrorAttempts": 3,
        }),
    };
    behavior["response"] = json!("answered");
    for (key, value) in extra.as_object().into_iter().flatten() {
        behavior[key] = value.clone();
    }
    let fx = Fixture::new(behavior).await;
    fx.send(FIRST_MESSAGE).await;
    assert_eq!(fx.row().await.status, AgentStatus::Error);
    assert!(
        !fx.prompts().iter().any(|p| p.contains("answered")),
        "the first turn produced nothing"
    );
    fx
}

/// The prompt texts after the first turn's failed attempts.
fn retry_prompts(fx: &Fixture, failure: FirstTurnFailure) -> Vec<String> {
    let prompts = fx.prompts();
    let skip = match failure {
        FirstTurnFailure::Prompt => 1,
        FirstTurnFailure::SessionStart => 0,
    };
    assert!(prompts.len() > skip, "{prompts:#?}");
    prompts[skip..].to_vec()
}

async fn assert_try_again_resends_the_message(failure: FirstTurnFailure) {
    let fx = failed_first_turn(failure, json!({})).await;

    let result = fx
        .mgr
        .agent_retry(fx.agent.clone(), fx.ws.clone())
        .await
        .unwrap();
    assert_eq!(result["redriven"], json!(true), "{result}");
    timeout_settled(&fx.mgr, &fx.agent).await;

    let prompts = retry_prompts(&fx, failure);
    assert_eq!(prompts.len(), 1, "{prompts:#?}");
    assert_eq!(
        prompts[0].matches(FIRST_MESSAGE).count(),
        1,
        "{}",
        prompts[0]
    );
    assert!(
        prompts[0].trim_end().ends_with(FIRST_MESSAGE),
        "{}",
        prompts[0]
    );
    assert_eq!(user_rows(&fx.messages().await, FIRST_MESSAGE).len(), 1);
    assert_eq!(fx.row().await.status, AgentStatus::RuntimeIdle);
}

async fn assert_a_new_message_carries_the_failed_one(failure: FirstTurnFailure) {
    let fx = failed_first_turn(failure, json!({})).await;

    fx.send("try again?").await;
    timeout_settled(&fx.mgr, &fx.agent).await;

    let sent = retry_prompts(&fx, failure).join("\n---\n");
    assert_eq!(sent.matches(FIRST_MESSAGE).count(), 1, "{sent}");
    let original = sent.find(FIRST_MESSAGE).unwrap();
    let new = sent.find("try again?").expect("the new message is sent");
    assert!(original < new, "{sent}");
    assert_eq!(user_rows(&fx.messages().await, FIRST_MESSAGE).len(), 1);
}

#[intent_test_macros::daemon_test]
async fn try_again_after_a_failed_first_prompt_resends_the_message() {
    assert_try_again_resends_the_message(FirstTurnFailure::Prompt).await;
}

#[intent_test_macros::daemon_test]
async fn try_again_after_a_first_turn_whose_session_never_opened_resends_the_message() {
    assert_try_again_resends_the_message(FirstTurnFailure::SessionStart).await;
}

#[intent_test_macros::daemon_test]
async fn a_new_message_after_a_failed_first_prompt_carries_the_failed_one() {
    assert_a_new_message_carries_the_failed_one(FirstTurnFailure::Prompt).await;
}

#[intent_test_macros::daemon_test]
async fn a_new_message_after_a_first_turn_whose_session_never_opened_carries_the_failed_one() {
    assert_a_new_message_carries_the_failed_one(FirstTurnFailure::SessionStart).await;
}

/// The observed sequence: the first turn fails, "Try again" hangs with no
/// output and the user stops it, then sends a new message. The provider
/// still sees the original message ahead of the new one.
#[intent_test_macros::daemon_test]
async fn a_new_message_after_a_stopped_silent_retry_carries_the_failed_one() {
    let fx = failed_first_turn(
        FirstTurnFailure::Prompt,
        json!({"parkIfPromptEndsWith": FIRST_MESSAGE}),
    )
    .await;
    fx.mgr
        .agent_retry(fx.agent.clone(), fx.ws.clone())
        .await
        .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(20)),
        async {
            while fx.prompts().len() < 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("the retry reaches the provider");
    fx.mgr.stop(&fx.agent).await;
    timeout_settled(&fx.mgr, &fx.agent).await;

    fx.send("try again?").await;

    let prompts = fx.prompts();
    let last = prompts.last().unwrap();
    assert!(last.contains("try again?"), "{prompts:#?}");
    assert_eq!(last.matches(FIRST_MESSAGE).count(), 1, "{last}");
    assert!(
        last.find(FIRST_MESSAGE).unwrap() < last.find("try again?").unwrap(),
        "{last}"
    );
}

/// Review of intentd#3739: a failed entry flushed later than its own row (a
/// recovery send ran alone first, then a batch carried the failed entry and
/// a newer message) drops only its row from the replay, not the exchanges
/// after it.
#[intent_test_macros::daemon_test]
async fn a_flushed_failed_entry_drops_only_its_own_row_from_the_replay() {
    let fx = Fixture::new(json!({ "response": "unused" })).await;
    let append = |role: &'static str, text: &'static str, metadata: Option<Value>| {
        let store = fx.mgr.services.store.clone();
        let agent = fx.agent.clone();
        async move {
            store
                .append_agent_message_with_metadata(
                    &agent,
                    role,
                    &json!([{ "type": "text", "text": text }]),
                    metadata.as_ref(),
                    &now_iso(),
                )
                .await
                .unwrap()
                .id
        }
    };
    let failed = append("user", "the failed request", None).await;
    append("user", "the recovery send", None).await;
    append("assistant", "the recovery reply", None).await;
    append(
        "user",
        "a later message",
        Some(json!({ "queueInfo": { "queuedMessageId": "q-later" } })),
    )
    .await;
    let flushed = vec![failed, "q-later".to_string()];

    fx.mgr.recreated.lock().unwrap().insert(fx.agent.clone());
    let body = fx
        .mgr
        .build_turn_body(&fx.agent, "batched request", Some(&flushed))
        .await;

    assert!(body.contains("the recovery send"), "{body}");
    assert!(body.contains("the recovery reply"), "{body}");
    assert!(!body.contains("the failed request"), "{body}");
    assert!(!body.contains("a later message"), "{body}");
    assert!(body.ends_with("batched request"), "{body}");
}
