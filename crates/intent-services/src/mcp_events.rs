//! Durable MCP Events extension manager (`io.modelcontextprotocol/events`, SEP-3415).
//!
//! Manages agent-owned subscriptions to external MCP server events:
//! - Primary delivery: long-lived `events/stream` (HTTP POST SSE or stdio) with
//!   cursor advancement on `event`/`heartbeat`, `3 × heartbeatMs` silence watchdog,
//!   and jittered reconnect with persisted cursor + `maxAgeMs`.
//! - Automatic fallback delivery: `events/poll` honoring `nextPollMs` (>= 1000 ms),
//!   immediate drain on `hasMore: true`, `cursor: null`, and `truncated: true`.
//! - Crash-safe durability: subscriptions, cursors, `eventId` deduplication receipts,
//!   and `pending_wake` outbox live in `intent-store` and resume automatically on
//!   daemon startup.
//! - Budget & safety: burst coalescing (`coalesceMs`, max 20 events/wake), per-agent
//!   (10) and per-workspace (25) caps, 30 wakes/hr rolling cap per subscription,
//!   untrusted-data framing on every wake message, and clean lifecycle teardown on
//!   agent retire, workspace archive/delete, server stop/disable/delete, and access
//!   revocation.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use intent_core::events::MCP_EVENTS_SUBSCRIPTION_CHANGED;
use intent_core::{now_iso, AgentId, Error, Result, WorkspaceId};
use intent_store::{McpEventSubscriptionRow, NewEvent};
use serde_json::{json, Value};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::sync::watch;
use uuid::Uuid;

use crate::mcp_client::events::{
    choose_delivery_mode, classify_event_rpc_error, format_event_wake_message,
    format_lifecycle_notice, parse_events_list, DeliveryMode, EventErrorDisposition,
    EventOccurrence, StreamNotification, DEFAULT_COALESCE_MS, DEFAULT_HEARTBEAT_MS,
    DEFAULT_POLL_INTERVAL_MS, DEFAULT_SUBSCRIPTION_TTL_MS, MAX_ACTIVE_PER_AGENT,
    MAX_ACTIVE_PER_WORKSPACE, MAX_COALESCE_MS, MAX_EVENTS_PER_WAKE, MAX_SUBSCRIPTION_TTL_MS,
    MAX_WAKES_PER_HOUR_PER_SUBSCRIPTION, MIN_POLL_INTERVAL_MS, MIN_SUBSCRIPTION_TTL_MS,
};
use crate::mcp_servers::{EventRpcFailure, EventStreamItem};
use crate::{system_actor, Services};

const INITIAL_RECONNECT_MS: u64 = 1_000;
const MAX_RECONNECT_MS: u64 = 30_000;
const POLL_ERROR_BACKOFF_MAX_MS: u64 = 60_000;
const WAKE_BUDGET_WINDOW: Duration = Duration::from_secs(3_600);
/// Upper bound on waiting for initial response headers when opening an
/// `events/stream` or executing an `events/poll` request, so a server that
/// accepts TCP and stalls before headers cannot pin a runner past retry/cancel.
const STREAM_OPEN_TIMEOUT: Duration = Duration::from_secs(30);

/// In-memory task registry for active MCP event subscription runners.
pub struct McpEventsManager {
    tasks: Mutex<HashMap<String, watch::Sender<bool>>>,
}

impl Default for McpEventsManager {
    fn default() -> Self {
        Self::new()
    }
}

impl McpEventsManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            tasks: Mutex::new(HashMap::new()),
        }
    }

    /// Signal a single subscription's runner task to stop (if running).
    pub(crate) fn stop_task(&self, subscription_id: &str) {
        let tx = self
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(subscription_id);
        if let Some(tx) = tx {
            let _ = tx.send(true);
        }
    }

    /// Signal every running subscription task to stop (daemon shutdown).
    pub fn shutdown(&self) {
        let senders: Vec<_> = {
            let mut guard = self
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.drain().map(|(_, tx)| tx).collect()
        };
        for tx in senders {
            let _ = tx.send(true);
        }
    }

    fn register_task(&self, subscription_id: String, stop_tx: watch::Sender<bool>) {
        let prev = self
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(subscription_id, stop_tx);
        if let Some(prev) = prev {
            let _ = prev.send(true);
        }
    }
}

/// Project a store row into the wire/agent `McpEventSubscription` JSON shape (§5.22.3).
#[must_use]
pub(crate) fn subscription_to_json(row: &McpEventSubscriptionRow) -> Value {
    let arguments: Value = serde_json::from_str(&row.arguments_json).unwrap_or_else(|_| json!({}));
    let mut obj = json!({
        "subscriptionId": row.subscription_id,
        "workspaceId": row.workspace_id,
        "agentId": row.agent_id,
        "serverId": row.server_id,
        "eventName": row.event_name,
        "arguments": arguments,
        "deliveryMode": row.delivery_mode,
        "state": row.state,
        "expiresAt": row.expires_at,
        "eventCount": row.event_count,
        "wakeCount": row.wake_count,
        "createdAt": row.created_at,
        "updatedAt": row.updated_at,
    });
    if let Some(map) = obj.as_object_mut() {
        if let Some(cursor) = &row.cursor {
            map.insert("cursor".to_string(), json!(cursor));
        }
        if let Some(last_event_at) = &row.last_event_at {
            map.insert("lastEventAt".to_string(), json!(last_event_at));
        }
        if let Some(last_error) = &row.last_error {
            map.insert("lastError".to_string(), json!(last_error));
        }
    }
    obj
}

fn parse_rfc3339(ts: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(ts, &Rfc3339).ok()
}

fn duration_until_expiry(expires_at: &str) -> Duration {
    let Some(exp) = parse_rfc3339(expires_at) else {
        return Duration::from_secs(60);
    };
    let now = OffsetDateTime::now_utc();
    let diff = exp - now;
    if diff.is_negative() || diff.is_zero() {
        Duration::ZERO
    } else {
        Duration::from_millis(u64::try_from(diff.whole_milliseconds()).unwrap_or(u64::MAX))
    }
}

fn is_expired(expires_at: &str) -> bool {
    parse_rfc3339(expires_at).is_some_and(|exp| OffsetDateTime::now_utc() >= exp)
}

fn add_millis_rfc3339(ms: i64) -> String {
    let dt = OffsetDateTime::now_utc() + time::Duration::milliseconds(ms);
    dt.format(&Rfc3339).unwrap_or_else(|_| now_iso())
}

/// Deterministic jitter in `[0.75 * base, 1.25 * base]` using UUID entropy (no `rand` dep).
fn jittered_ms(base_ms: u64) -> Duration {
    let byte = u64::from(Uuid::new_v4().as_bytes()[0]);
    let factor = 750 + (byte * 500) / 255;
    Duration::from_millis((base_ms.saturating_mul(factor)) / 1_000)
}

/// Build the serialized `pending_wake` outbox payload reflecting `pending_events`
/// plus the newly arriving `candidate_ev`, persisted atomically inside
/// `record_mcp_event_delivery` so a daemon crash during `coalesceMs` never drops
/// an already-consumed event.
fn build_candidate_pending_wake(
    row: &McpEventSubscriptionRow,
    pending_events: &[EventOccurrence],
    candidate_ev: &EventOccurrence,
    truncated_gap: bool,
    dropped_in_burst: usize,
) -> String {
    let mut batch: Vec<EventOccurrence> =
        Vec::with_capacity((pending_events.len() + 1).min(MAX_EVENTS_PER_WAKE));
    batch.extend(pending_events.iter().cloned());
    let dropped = if batch.len() < MAX_EVENTS_PER_WAKE {
        batch.push(candidate_ev.clone());
        dropped_in_burst
    } else {
        dropped_in_burst + 1
    };
    let content = format_event_wake_message(
        &row.server_id,
        &row.event_name,
        &row.subscription_id,
        &batch,
        truncated_gap,
        dropped,
    );
    json!({
        "wakeId": Uuid::new_v4().to_string(),
        "content": content,
        "eventCount": batch.len(),
    })
    .to_string()
}

impl Services {
    /// Emit `mcp.events:subscription-changed` on the workspace event bus.
    async fn publish_mcp_event_subscription_changed(&self, row: &McpEventSubscriptionRow) {
        let data = json!({
            "subscription": subscription_to_json(row),
        });
        let event = NewEvent {
            workspace_id: WorkspaceId(row.workspace_id.clone()),
            timestamp: now_iso(),
            event_type: MCP_EVENTS_SUBSCRIPTION_CHANGED.to_string(),
            actor: system_actor(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data,
        };
        crate::publish_event(self.event_bus.as_ref(), event).await;
    }

    /// Resume all persisted `active` MCP event subscriptions on daemon boot
    /// (redelivering any crash-interrupted `pending_wake` outbox entries first).
    pub async fn resume_mcp_event_subscriptions(&self) {
        let rows = match self.store().list_active_mcp_event_subscriptions().await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "failed to load active MCP event subscriptions on boot");
                return;
            }
        };
        for row in rows {
            if is_expired(&row.expires_at) {
                let now = now_iso();
                if self
                    .store()
                    .transition_mcp_event_state(&row.subscription_id, "expired", None, &now)
                    .await
                    .unwrap_or(false)
                {
                    let mut expired_row = row.clone();
                    expired_row.state = "expired".to_string();
                    expired_row.updated_at = now;
                    self.publish_mcp_event_subscription_changed(&expired_row)
                        .await;
                }
                continue;
            }
            // Revalidate server/workspace access on startup so a server disabled
            // (globally or for this workspace) or deleted while the daemon was
            // down cannot resume delivering events or waking agents.
            if let Err(reason) = self
                .mcp_servers_service()
                .check_agent_server_access(Some(&row.workspace_id), &row.server_id)
                .await
            {
                let now = now_iso();
                let reason_text = reason.to_string();
                if self
                    .store()
                    .transition_mcp_event_state(
                        &row.subscription_id,
                        "cancelled",
                        Some(&reason_text),
                        &now,
                    )
                    .await
                    .unwrap_or(false)
                {
                    let _ = self
                        .store()
                        .set_mcp_event_pending_wake(&row.subscription_id, None, false, &now)
                        .await;
                    let mut cancelled_row = row.clone();
                    cancelled_row.state = "cancelled".to_string();
                    cancelled_row.last_error = Some(reason_text);
                    cancelled_row.pending_wake = None;
                    cancelled_row.updated_at = now;
                    self.publish_mcp_event_subscription_changed(&cancelled_row)
                        .await;
                }
                continue;
            }
            if let Some(pending_json) = row.pending_wake.as_deref() {
                self.flush_persisted_pending_wake(&row, pending_json).await;
            }
            self.spawn_mcp_event_runner(row);
        }
    }

    /// Subscribe an agent to an external MCP server event (`ws.mcp.subscribeEvent`).
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidParams`, `Error::Unsupported`, or `Error::NotFound`
    /// if gates fail, server/event is unavailable, or subscription caps are exceeded.
    pub(crate) async fn subscribe_mcp_event(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        params: Value,
    ) -> Result<Value> {
        let server_id = params
            .get("serverId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::InvalidParams("serverId is required".to_string()))?
            .to_string();
        let event_name = params
            .get("eventName")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::InvalidParams("eventName is required".to_string()))?
            .to_string();
        let arguments = match params.get("arguments") {
            None | Some(Value::Null) => json!({}),
            Some(v) if v.is_object() => v.clone(),
            Some(_) => {
                return Err(Error::InvalidParams(
                    "arguments must be a JSON object".to_string(),
                ));
            }
        };
        let delivery_pref = params.get("delivery").and_then(Value::as_str);
        let ttl_ms = params
            .get("ttlMs")
            .and_then(Value::as_i64)
            .unwrap_or(DEFAULT_SUBSCRIPTION_TTL_MS)
            .clamp(MIN_SUBSCRIPTION_TTL_MS, MAX_SUBSCRIPTION_TTL_MS);
        let max_age_ms = params
            .get("maxAgeMs")
            .and_then(Value::as_i64)
            .filter(|&v| v > 0);
        let coalesce_ms = params
            .get("coalesceMs")
            .and_then(Value::as_i64)
            .unwrap_or(DEFAULT_COALESCE_MS)
            .clamp(0, MAX_COALESCE_MS);

        // Enforce settings, server enablement, and workspace disable gates.
        self.mcp_servers_service()
            .check_agent_server_access(Some(workspace_id.as_str()), &server_id)
            .await?;

        // Enforce per-agent and per-workspace active subscription caps.
        let (agent_active, ws_active) = self
            .store()
            .count_active_mcp_event_subscriptions(workspace_id.as_str(), agent_id.as_str())
            .await?;
        if agent_active >= MAX_ACTIVE_PER_AGENT {
            return Err(Error::InvalidParams(format!(
                "agent already has {agent_active} active MCP event subscriptions (limit {MAX_ACTIVE_PER_AGENT})"
            )));
        }
        if ws_active >= MAX_ACTIVE_PER_WORKSPACE {
            return Err(Error::InvalidParams(format!(
                "workspace already has {ws_active} active MCP event subscriptions (limit {MAX_ACTIVE_PER_WORKSPACE})"
            )));
        }

        // Discover event types on the server and validate the requested event + delivery mode.
        let events_raw = self.mcp_hub().list_events(&server_id).await?;
        let (_, descriptors, _) = parse_events_list(&events_raw);
        let desc = descriptors
            .iter()
            .find(|d| d.name == event_name)
            .ok_or_else(|| {
                Error::NotFound(format!(
                    "event `{event_name}` not advertised by MCP server `{server_id}`"
                ))
            })?;
        let delivery_mode = choose_delivery_mode(&desc.delivery, delivery_pref)?;

        // For poll mode, perform an initial bootstrap poll (`cursor: null`) immediately so
        // invalid arguments or Forbidden fail synchronously and we capture the starting cursor.
        let mut initial_cursor: Option<String> = None;
        let mut initial_poll_ms = i64::try_from(DEFAULT_POLL_INTERVAL_MS).unwrap_or(5_000);
        if delivery_mode == DeliveryMode::Poll {
            match self
                .mcp_hub()
                .poll_events(&server_id, &event_name, &arguments, None, max_age_ms)
                .await
            {
                Ok(resp) => {
                    initial_cursor = resp.cursor;
                    initial_poll_ms =
                        i64::try_from(resp.next_poll_ms.max(MIN_POLL_INTERVAL_MS)).unwrap_or(5_000);
                }
                Err(EventRpcFailure::Auth(msg)) => {
                    return Err(Error::Forbidden(format!(
                        "MCP server rejected subscription: {msg}"
                    )));
                }
                Err(EventRpcFailure::Rpc { code, message, .. }) => {
                    return Err(Error::InvalidParams(format!(
                        "MCP server rejected subscription ({code}): {message}"
                    )));
                }
                Err(EventRpcFailure::Other(e)) => return Err(e),
            }
        }

        let now = now_iso();
        let subscription_id = format!("mcpevt-{}", Uuid::new_v4());
        let expires_at = add_millis_rfc3339(ttl_ms);
        let row = McpEventSubscriptionRow {
            subscription_id: subscription_id.clone(),
            workspace_id: workspace_id.as_str().to_string(),
            agent_id: agent_id.as_str().to_string(),
            server_id,
            event_name,
            arguments_json: serde_json::to_string(&arguments).unwrap_or_else(|_| "{}".to_string()),
            delivery_mode: delivery_mode.as_str().to_string(),
            cursor: initial_cursor.clone(),
            state: "active".to_string(),
            poll_interval_ms: initial_poll_ms,
            max_age_ms,
            coalesce_ms,
            expires_at: expires_at.clone(),
            event_count: 0,
            wake_count: 0,
            last_event_at: None,
            last_error: None,
            pending_wake: None,
            created_at: now.clone(),
            updated_at: now,
        };

        self.store().insert_mcp_event_subscription(&row).await?;
        self.publish_mcp_event_subscription_changed(&row).await;
        self.spawn_mcp_event_runner(row);

        let mut reply = json!({
            "subscriptionId": subscription_id,
            "deliveryMode": delivery_mode.as_str(),
            "expiresAt": expires_at,
        });
        if let Some(c) = initial_cursor {
            reply["cursor"] = json!(c);
        }
        Ok(reply)
    }

    /// List subscriptions (wire `mcp.events.list` or agent `ws.mcp.listEventSubscriptions`).
    pub(crate) async fn list_mcp_event_subscriptions_json(
        &self,
        workspace_id: Option<&str>,
        agent_id: Option<&str>,
        include_inactive: bool,
    ) -> Result<Value> {
        let rows = self
            .store()
            .list_mcp_event_subscriptions(workspace_id, agent_id, include_inactive)
            .await?;
        let subscriptions: Vec<Value> = rows.iter().map(subscription_to_json).collect();
        Ok(json!({ "subscriptions": subscriptions }))
    }

    /// Cancel a subscription. If `expected_owner` is `Some((ws, agent))`, enforces
    /// ownership (agent `ws.mcp.unsubscribeEvent`); if `None`, acts as owner-only UI
    /// cancel (`mcp.events.cancel`) and wakes the owning agent with a stop notice.
    pub(crate) async fn cancel_mcp_event_subscription(
        &self,
        subscription_id: &str,
        expected_owner: Option<(&WorkspaceId, &AgentId)>,
    ) -> Result<Value> {
        let Some(existing) = self
            .store()
            .get_mcp_event_subscription(subscription_id)
            .await?
        else {
            return Err(Error::NotFound(format!(
                "MCP event subscription `{subscription_id}` not found"
            )));
        };
        if let Some((ws, agent)) = expected_owner {
            if existing.workspace_id != ws.as_str() || existing.agent_id != agent.as_str() {
                return Err(Error::Forbidden(
                    "agents can only unsubscribe their own MCP event subscriptions".to_string(),
                ));
            }
        }
        let now = now_iso();
        let transitioned = self
            .store()
            .transition_mcp_event_state(subscription_id, "cancelled", None, &now)
            .await?;
        self.mcp_events().stop_task(subscription_id);
        if transitioned {
            let mut updated = existing.clone();
            updated.state = "cancelled".to_string();
            updated.updated_at = now;
            self.publish_mcp_event_subscription_changed(&updated).await;
            // UI/owner-initiated cancel notifies the owning agent; agent self-cancel is silent.
            if expected_owner.is_none() {
                let notice = format_lifecycle_notice(
                    &updated.server_id,
                    &updated.event_name,
                    &updated.subscription_id,
                    "cancelled",
                    "Cancelled by user.",
                );
                let _ = self
                    .deliver_wake_message(
                        &WorkspaceId(updated.workspace_id.clone()),
                        &AgentId(updated.agent_id.clone()),
                        &notice,
                        Some(&json!({
                            "source": "mcp_event_lifecycle",
                            "subscriptionId": updated.subscription_id,
                            "state": "cancelled",
                        })),
                    )
                    .await;
            }
        }
        Ok(json!({
            "subscriptionId": subscription_id,
            "cancelled": transitioned,
        }))
    }

    /// Cancel every active MCP event subscription owned by `agent_id` (silent — agent retired).
    pub(crate) async fn cancel_agent_mcp_event_subscriptions(&self, agent_id: &AgentId) {
        let now = now_iso();
        let rows = match self
            .store()
            .cancel_mcp_event_subscriptions_for_agent(agent_id.as_str(), &now)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(agent = %agent_id.as_str(), error = %e, "failed to cancel agent MCP event subscriptions");
                return;
            }
        };
        for row in rows {
            self.mcp_events().stop_task(&row.subscription_id);
            self.publish_mcp_event_subscription_changed(&row).await;
        }
    }

    /// Cancel every active MCP event subscription in `workspace_id` (workspace archive/delete).
    pub(crate) async fn cancel_workspace_mcp_event_subscriptions(
        &self,
        workspace_id: &WorkspaceId,
    ) -> usize {
        let now = now_iso();
        let rows = match self
            .store()
            .cancel_mcp_event_subscriptions_for_workspace(workspace_id.as_str(), &now)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(workspace = %workspace_id.as_str(), error = %e, "failed to cancel workspace MCP event subscriptions");
                return 0;
            }
        };
        let count = rows.len();
        for row in rows {
            self.mcp_events().stop_task(&row.subscription_id);
            self.publish_mcp_event_subscription_changed(&row).await;
        }
        count
    }

    /// Cancel every active MCP event subscription targeting `server_id` (server disabled/deleted).
    pub(crate) async fn cancel_server_mcp_event_subscriptions(&self, server_id: &str) {
        let now = now_iso();
        let rows = match self
            .store()
            .cancel_mcp_event_subscriptions_for_server(server_id, &now)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(server = %server_id, error = %e, "failed to cancel server MCP event subscriptions");
                return;
            }
        };
        for row in rows {
            self.mcp_events().stop_task(&row.subscription_id);
            self.publish_mcp_event_subscription_changed(&row).await;
        }
    }

    /// Cancel every active MCP event subscription in `workspace_id` targeting
    /// `server_id` (workspace-scoped server disable), leaving other workspaces'
    /// subscriptions for the same shared server untouched.
    pub(crate) async fn cancel_workspace_server_mcp_event_subscriptions(
        &self,
        workspace_id: &WorkspaceId,
        server_id: &str,
    ) {
        let now = now_iso();
        let rows = match self
            .store()
            .cancel_mcp_event_subscriptions_for_workspace_server(
                workspace_id.as_str(),
                server_id,
                &now,
            )
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(
                    workspace = %workspace_id,
                    server = %server_id,
                    error = %e,
                    "failed to cancel workspace-server MCP event subscriptions"
                );
                return;
            }
        };
        for row in rows {
            self.mcp_events().stop_task(&row.subscription_id);
            self.publish_mcp_event_subscription_changed(&row).await;
            let notice = format_lifecycle_notice(
                &row.server_id,
                &row.event_name,
                &row.subscription_id,
                "cancelled",
                "MCP server was disabled for this workspace.",
            );
            let _ = self
                .deliver_wake_message(workspace_id, &AgentId(row.agent_id.clone()), &notice, None)
                .await;
        }
    }

    /// Spawn the background runner task for one active subscription.
    fn spawn_mcp_event_runner(&self, row: McpEventSubscriptionRow) {
        let (stop_tx, stop_rx) = watch::channel(false);
        let bg_stop = self.mcp_hub().subscribe_shutdown();
        let stop_tx_fwd = stop_tx.clone();
        let mut bg_rx = bg_stop;
        intent_core::spawn_daemon(async move {
            let _ = bg_rx.wait_for(|v| *v).await;
            let _ = stop_tx_fwd.send(true);
        });
        self.mcp_events()
            .register_task(row.subscription_id.clone(), stop_tx);
        let svc = self.clone();
        intent_core::spawn_daemon(async move {
            svc.run_mcp_event_subscription(row, stop_rx).await;
        });
    }

    async fn run_mcp_event_subscription(
        &self,
        mut row: McpEventSubscriptionRow,
        mut stop: watch::Receiver<bool>,
    ) {
        let mut mode = DeliveryMode::parse(&row.delivery_mode).unwrap_or(DeliveryMode::Push);
        let arguments: Value =
            serde_json::from_str(&row.arguments_json).unwrap_or_else(|_| json!({}));
        let mut wake_timestamps: VecDeque<Instant> = VecDeque::new();

        loop {
            if *stop.borrow() {
                break;
            }
            if is_expired(&row.expires_at) {
                self.finish_subscription_terminal(&row, "expired", "Subscription TTL expired.")
                    .await;
                break;
            }
            match mode {
                DeliveryMode::Push => {
                    match self
                        .run_push_iteration(&mut row, &arguments, &mut wake_timestamps, &mut stop)
                        .await
                    {
                        LoopOutcome::Continue => {}
                        LoopOutcome::FallbackToPoll => {
                            mode = DeliveryMode::Poll;
                            row.delivery_mode = "poll".to_string();
                        }
                        LoopOutcome::Done => break,
                    }
                }
                DeliveryMode::Poll => {
                    match self
                        .run_poll_iteration(&mut row, &arguments, &mut wake_timestamps, &mut stop)
                        .await
                    {
                        LoopOutcome::Continue | LoopOutcome::FallbackToPoll => {}
                        LoopOutcome::Done => break,
                    }
                }
            }
        }
        self.mcp_events().stop_task(&row.subscription_id);
    }

    async fn run_push_iteration(
        &self,
        row: &mut McpEventSubscriptionRow,
        arguments: &Value,
        wake_timestamps: &mut VecDeque<Instant>,
        stop: &mut watch::Receiver<bool>,
    ) -> LoopOutcome {
        let mut backoff_ms = INITIAL_RECONNECT_MS;
        let mut stream = loop {
            if *stop.borrow() {
                return LoopOutcome::Done;
            }
            let expiry_rem = duration_until_expiry(&row.expires_at);
            if expiry_rem.is_zero() {
                self.finish_subscription_terminal(row, "expired", "Subscription TTL expired.")
                    .await;
                return LoopOutcome::Done;
            }
            let mut stop_open = stop.clone();
            let open_wait = STREAM_OPEN_TIMEOUT.min(expiry_rem);
            let hub = self.mcp_hub();
            let open_outcome = tokio::select! {
                biased;
                () = async { let _ = stop_open.wait_for(|v| *v).await; } => {
                    return LoopOutcome::Done;
                }
                () = tokio::time::sleep(expiry_rem) => {
                    self.finish_subscription_terminal(row, "expired", "Subscription TTL expired.")
                        .await;
                    return LoopOutcome::Done;
                }
                res = tokio::time::timeout(
                    open_wait,
                    hub.open_event_stream(
                        &row.server_id,
                        &row.event_name,
                        arguments,
                        row.cursor.as_deref(),
                        row.max_age_ms,
                        DEFAULT_HEARTBEAT_MS,
                    ),
                ) => res,
            };
            match open_outcome {
                Ok(Ok(handle)) => break handle,
                Err(_elapsed) => {
                    let msg = "event stream open timed out before response headers; retrying";
                    row.last_error = Some(msg.to_string());
                    let _ = self
                        .store()
                        .set_mcp_event_last_error(&row.subscription_id, Some(msg), &now_iso())
                        .await;
                    let wait = jittered_ms(backoff_ms).min(duration_until_expiry(&row.expires_at));
                    if sleep_or_stop(stop, wait).await {
                        return LoopOutcome::Done;
                    }
                    backoff_ms = (backoff_ms * 2).min(MAX_RECONNECT_MS);
                }
                Ok(Err(failure)) => {
                    match self
                        .handle_rpc_failure(row, failure, DeliveryMode::Push)
                        .await
                    {
                        FailureAction::Terminate => return LoopOutcome::Done,
                        FailureAction::FallbackToPoll => return LoopOutcome::FallbackToPoll,
                        FailureAction::Retry => {
                            let wait =
                                jittered_ms(backoff_ms).min(duration_until_expiry(&row.expires_at));
                            if sleep_or_stop(stop, wait).await {
                                return LoopOutcome::Done;
                            }
                            backoff_ms = (backoff_ms * 2).min(MAX_RECONNECT_MS);
                        }
                    }
                }
            }
        };

        let mut heartbeat_ms = DEFAULT_HEARTBEAT_MS;
        let mut pending_events: Vec<EventOccurrence> = Vec::new();
        let mut dropped_in_burst: usize = 0;
        let mut pending_truncated_gap = false;
        let coalesce_dur =
            Duration::from_millis(u64::try_from(row.coalesce_ms.max(0)).unwrap_or(2_000));
        let mut flush_deadline: Option<tokio::time::Instant> = None;

        loop {
            let silence_timeout = Duration::from_millis(heartbeat_ms.saturating_mul(3));
            let expiry_rem = duration_until_expiry(&row.expires_at);
            if expiry_rem.is_zero() {
                stream.cancel();
                self.finish_subscription_terminal(row, "expired", "Subscription TTL expired.")
                    .await;
                return LoopOutcome::Done;
            }

            let next_flush_wait =
                flush_deadline.map(|d| d.saturating_duration_since(tokio::time::Instant::now()));
            let mut stop_select = stop.clone();

            tokio::select! {
                biased;
                () = async { let _ = stop_select.wait_for(|v| *v).await; } => {
                    stream.cancel();
                    return LoopOutcome::Done;
                }
                () = tokio::time::sleep(expiry_rem) => {
                    stream.cancel();
                    self.finish_subscription_terminal(row, "expired", "Subscription TTL expired.")
                        .await;
                    return LoopOutcome::Done;
                }
                () = async {
                    match next_flush_wait {
                        Some(w) => tokio::time::sleep(w).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    flush_deadline = None;
                    self.flush_event_batch(
                        row,
                        &mut pending_events,
                        &mut pending_truncated_gap,
                        &mut dropped_in_burst,
                        wake_timestamps,
                    )
                    .await;
                }
                item = tokio::time::timeout(silence_timeout, stream.next_item()) => {
                    match item {
                        Err(_elapsed) => {
                            // 3 × heartbeatMs silence watchdog fired: treat stream as dead and reconnect.
                            stream.cancel();
                            self.flush_event_batch(
                                row,
                                &mut pending_events,
                                &mut pending_truncated_gap,
                                &mut dropped_in_burst,
                                wake_timestamps,
                            )
                            .await;
                            let _ = self.store().set_mcp_event_last_error(
                                &row.subscription_id,
                                Some("event stream heartbeat timeout; reconnecting"),
                                &now_iso(),
                            ).await;
                            let wait = jittered_ms(INITIAL_RECONNECT_MS);
                            if sleep_or_stop(stop, wait).await {
                                return LoopOutcome::Done;
                            }
                            return LoopOutcome::Continue;
                        }
                        Ok(EventStreamItem::Notification(notif)) => match notif {
                            StreamNotification::Active {
                                cursor,
                                truncated,
                                heartbeat_ms: granted,
                            } => {
                                heartbeat_ms = granted;
                                if let Some(c) = cursor {
                                    if let Err(err) = self
                                        .store()
                                        .update_mcp_event_cursor(
                                            &row.subscription_id,
                                            Some(&c),
                                            None,
                                            &now_iso(),
                                        )
                                        .await
                                    {
                                        tracing::warn!(
                                            subscription_id = %row.subscription_id,
                                            error = %err,
                                            "Failed to persist initial stream cursor; keeping prior cursor"
                                        );
                                    } else {
                                        row.cursor = Some(c);
                                    }
                                }
                                if truncated {
                                    pending_truncated_gap = true;
                                }
                            }
                            StreamNotification::Heartbeat { cursor } => {
                                if let Some(c) = cursor {
                                    if let Err(err) = self
                                        .store()
                                        .update_mcp_event_cursor(
                                            &row.subscription_id,
                                            Some(&c),
                                            None,
                                            &now_iso(),
                                        )
                                        .await
                                    {
                                        tracing::warn!(
                                            subscription_id = %row.subscription_id,
                                            error = %err,
                                            "Failed to persist heartbeat cursor; keeping prior cursor"
                                        );
                                    } else {
                                        row.cursor = Some(c);
                                    }
                                }
                            }
                            StreamNotification::Event(ev) => {
                                let now = now_iso();
                                let cursor_ref = ev.cursor.as_deref();
                                // Persist the coalesced wake payload in the SAME DB transaction as
                                // the eventId dedup receipt and cursor advance so a daemon stop
                                // during `coalesceMs` never drops an already-consumed event.
                                let candidate_pending = build_candidate_pending_wake(
                                    row,
                                    &pending_events,
                                    &ev,
                                    pending_truncated_gap,
                                    dropped_in_burst,
                                );
                                match self
                                    .store()
                                    .record_mcp_event_delivery(
                                        &row.subscription_id,
                                        &ev.event_id,
                                        &now,
                                        cursor_ref,
                                        Some(&candidate_pending),
                                        &now,
                                    )
                                    .await
                                {
                                    Ok(is_new) => {
                                        if let Some(c) = cursor_ref {
                                            row.cursor = Some(c.to_string());
                                        }
                                        if is_new {
                                            row.event_count += 1;
                                            row.last_event_at = Some(now);
                                            if pending_events.len() < MAX_EVENTS_PER_WAKE {
                                                pending_events.push(ev);
                                            } else {
                                                dropped_in_burst += 1;
                                            }
                                            if pending_events.len() >= MAX_EVENTS_PER_WAKE
                                                || coalesce_dur.is_zero()
                                            {
                                                flush_deadline = None;
                                                self.flush_event_batch(
                                                    row,
                                                    &mut pending_events,
                                                    &mut pending_truncated_gap,
                                                    &mut dropped_in_burst,
                                                    wake_timestamps,
                                                )
                                                .await;
                                            } else if flush_deadline.is_none() {
                                                flush_deadline =
                                                    Some(tokio::time::Instant::now() + coalesce_dur);
                                            }
                                        }
                                    }
                                    Err(err) => {
                                        tracing::warn!(
                                            subscription_id = %row.subscription_id,
                                            event_id = %ev.event_id,
                                            error = %err,
                                            "Failed to persist streamed MCP event delivery; reconnecting from last durable cursor"
                                        );
                                        stream.cancel();
                                        self.flush_event_batch(
                                            row,
                                            &mut pending_events,
                                            &mut pending_truncated_gap,
                                            &mut dropped_in_burst,
                                            wake_timestamps,
                                        )
                                        .await;
                                        let wait = jittered_ms(INITIAL_RECONNECT_MS);
                                        if sleep_or_stop(stop, wait).await {
                                            return LoopOutcome::Done;
                                        }
                                        return LoopOutcome::Continue;
                                    }
                                }
                            }
                            StreamNotification::Error { code, message } => {
                                let err_text = format!("transient stream error ({code}): {message}");
                                row.last_error = Some(err_text.clone());
                                let _ = self
                                    .store()
                                    .set_mcp_event_last_error(&row.subscription_id, Some(&err_text), &now_iso())
                                    .await;
                            }
                            StreamNotification::Terminated { code, message } => {
                                stream.cancel();
                                self.flush_event_batch(
                                    row,
                                    &mut pending_events,
                                    &mut pending_truncated_gap,
                                    &mut dropped_in_burst,
                                    wake_timestamps,
                                )
                                .await;
                                let reason = format!("server terminated subscription ({code}): {message}");
                                self.finish_subscription_terminal(row, "terminated", &reason).await;
                                return LoopOutcome::Done;
                            }
                        },
                        Ok(EventStreamItem::ClosedGracefully) => {
                            self.flush_event_batch(
                                row,
                                &mut pending_events,
                                &mut pending_truncated_gap,
                                &mut dropped_in_burst,
                                wake_timestamps,
                            )
                            .await;
                            let wait = jittered_ms(INITIAL_RECONNECT_MS);
                            if sleep_or_stop(stop, wait).await {
                                return LoopOutcome::Done;
                            }
                            return LoopOutcome::Continue;
                        }
                        Ok(EventStreamItem::Rejected(failure)) => {
                            match self.handle_rpc_failure(row, failure, DeliveryMode::Push).await {
                                FailureAction::Terminate => return LoopOutcome::Done,
                                FailureAction::FallbackToPoll => return LoopOutcome::FallbackToPoll,
                                FailureAction::Retry => {
                                    let wait = jittered_ms(INITIAL_RECONNECT_MS);
                                    if sleep_or_stop(stop, wait).await {
                                        return LoopOutcome::Done;
                                    }
                                    return LoopOutcome::Continue;
                                }
                            }
                        }
                        Ok(EventStreamItem::Disconnected(reason)) => {
                            self.flush_event_batch(
                                row,
                                &mut pending_events,
                                &mut pending_truncated_gap,
                                &mut dropped_in_burst,
                                wake_timestamps,
                            )
                            .await;
                            let _ = self
                                .store()
                                .set_mcp_event_last_error(&row.subscription_id, Some(&reason), &now_iso())
                                .await;
                            let wait = jittered_ms(INITIAL_RECONNECT_MS);
                            if sleep_or_stop(stop, wait).await {
                                return LoopOutcome::Done;
                            }
                            return LoopOutcome::Continue;
                        }
                    }
                }
            }
        }
    }

    async fn run_poll_iteration(
        &self,
        row: &mut McpEventSubscriptionRow,
        arguments: &Value,
        wake_timestamps: &mut VecDeque<Instant>,
        stop: &mut watch::Receiver<bool>,
    ) -> LoopOutcome {
        let mut error_backoff_ms = INITIAL_RECONNECT_MS * 2;
        loop {
            if *stop.borrow() {
                return LoopOutcome::Done;
            }
            let expiry_rem = duration_until_expiry(&row.expires_at);
            if expiry_rem.is_zero() {
                self.finish_subscription_terminal(row, "expired", "Subscription TTL expired.")
                    .await;
                return LoopOutcome::Done;
            }
            let mut stop_poll = stop.clone();
            let poll_wait = STREAM_OPEN_TIMEOUT.min(expiry_rem);
            let hub = self.mcp_hub();
            let poll_outcome = tokio::select! {
                biased;
                () = async { let _ = stop_poll.wait_for(|v| *v).await; } => {
                    return LoopOutcome::Done;
                }
                () = tokio::time::sleep(expiry_rem) => {
                    self.finish_subscription_terminal(row, "expired", "Subscription TTL expired.")
                        .await;
                    return LoopOutcome::Done;
                }
                res = tokio::time::timeout(
                    poll_wait,
                    hub.poll_events(
                        &row.server_id,
                        &row.event_name,
                        arguments,
                        row.cursor.as_deref(),
                        row.max_age_ms,
                    ),
                ) => res,
            };
            match poll_outcome {
                Ok(Ok(resp)) => {
                    error_backoff_ms = INITIAL_RECONNECT_MS * 2;
                    let now = now_iso();
                    let next_poll_ms = resp.next_poll_ms.max(MIN_POLL_INTERVAL_MS);
                    row.poll_interval_ms = i64::try_from(next_poll_ms).unwrap_or(5_000);

                    // Retain the prior durable and in-memory cursor until EVERY event in this
                    // poll page and the final cursor write succeed; on any persistence error,
                    // retry the page with backoff (already-recorded events dedup by eventId).
                    let mut fresh: Vec<EventOccurrence> = Vec::new();
                    let mut dropped = 0usize;
                    let mut persistence_failed = false;
                    for ev in resp.events {
                        let candidate_pending =
                            build_candidate_pending_wake(row, &fresh, &ev, resp.truncated, dropped);
                        match self
                            .store()
                            .record_mcp_event_delivery(
                                &row.subscription_id,
                                &ev.event_id,
                                &now,
                                None,
                                Some(&candidate_pending),
                                &now,
                            )
                            .await
                        {
                            Ok(true) => {
                                row.event_count += 1;
                                row.last_event_at = Some(now.clone());
                                if fresh.len() < MAX_EVENTS_PER_WAKE {
                                    fresh.push(ev);
                                } else {
                                    dropped += 1;
                                }
                            }
                            Ok(false) => {}
                            Err(err) => {
                                tracing::warn!(
                                    subscription_id = %row.subscription_id,
                                    event_id = %ev.event_id,
                                    error = %err,
                                    "Failed to persist polled MCP event delivery; retaining prior cursor to retry page"
                                );
                                persistence_failed = true;
                                break;
                            }
                        }
                    }
                    if !persistence_failed {
                        if let Err(err) = self
                            .store()
                            .update_mcp_event_cursor(
                                &row.subscription_id,
                                resp.cursor.as_deref(),
                                Some(row.poll_interval_ms),
                                &now,
                            )
                            .await
                        {
                            tracing::warn!(
                                subscription_id = %row.subscription_id,
                                error = %err,
                                "Failed to advance polled MCP event cursor; retaining prior cursor to retry page"
                            );
                            persistence_failed = true;
                        } else if let Some(c) = &resp.cursor {
                            row.cursor = Some(c.clone());
                        }
                    }
                    let mut gap = !persistence_failed && resp.truncated;
                    if !fresh.is_empty() || gap {
                        self.flush_event_batch(
                            row,
                            &mut fresh,
                            &mut gap,
                            &mut dropped,
                            wake_timestamps,
                        )
                        .await;
                    }
                    if persistence_failed {
                        let sleep_dur = Duration::from_millis(error_backoff_ms).min(expiry_rem);
                        error_backoff_ms = (error_backoff_ms * 2).min(MAX_RECONNECT_MS);
                        if sleep_or_stop(stop, sleep_dur).await {
                            return LoopOutcome::Done;
                        }
                        continue;
                    }
                    if resp.has_more {
                        // Drain backlog immediately per SEP-3415 (ignoring nextPollMs).
                        continue;
                    }
                    let sleep_dur = Duration::from_millis(next_poll_ms).min(expiry_rem);
                    if sleep_or_stop(stop, sleep_dur).await {
                        return LoopOutcome::Done;
                    }
                }
                Err(_elapsed) => {
                    let msg = "event poll timed out; retrying";
                    row.last_error = Some(msg.to_string());
                    let _ = self
                        .store()
                        .set_mcp_event_last_error(&row.subscription_id, Some(msg), &now_iso())
                        .await;
                    let wait = jittered_ms(error_backoff_ms).min(expiry_rem);
                    if sleep_or_stop(stop, wait).await {
                        return LoopOutcome::Done;
                    }
                    error_backoff_ms = (error_backoff_ms * 2).min(POLL_ERROR_BACKOFF_MAX_MS);
                }
                Ok(Err(failure)) => {
                    match self
                        .handle_rpc_failure(row, failure, DeliveryMode::Poll)
                        .await
                    {
                        FailureAction::Terminate => return LoopOutcome::Done,
                        FailureAction::FallbackToPoll | FailureAction::Retry => {
                            let wait = jittered_ms(error_backoff_ms).min(expiry_rem);
                            if sleep_or_stop(stop, wait).await {
                                return LoopOutcome::Done;
                            }
                            error_backoff_ms =
                                (error_backoff_ms * 2).min(POLL_ERROR_BACKOFF_MAX_MS);
                        }
                    }
                }
            }
        }
    }

    async fn handle_rpc_failure(
        &self,
        row: &mut McpEventSubscriptionRow,
        failure: EventRpcFailure,
        current_mode: DeliveryMode,
    ) -> FailureAction {
        match failure {
            EventRpcFailure::Auth(msg) => {
                self.finish_subscription_terminal(row, "terminated", &msg)
                    .await;
                FailureAction::Terminate
            }
            EventRpcFailure::Rpc {
                code,
                message,
                data,
            } => match classify_event_rpc_error(code, &message, data.as_ref()) {
                EventErrorDisposition::Terminate { reason } => {
                    self.finish_subscription_terminal(row, "terminated", &reason)
                        .await;
                    FailureAction::Terminate
                }
                EventErrorDisposition::UnsupportedDeliveryMode { reason } => {
                    if current_mode == DeliveryMode::Push {
                        let _ = self
                            .store()
                            .set_mcp_event_last_error(
                                &row.subscription_id,
                                Some(&reason),
                                &now_iso(),
                            )
                            .await;
                        FailureAction::FallbackToPoll
                    } else {
                        self.finish_subscription_terminal(row, "terminated", &reason)
                            .await;
                        FailureAction::Terminate
                    }
                }
                EventErrorDisposition::HeaderMismatch | EventErrorDisposition::Retryable { .. } => {
                    let msg = format!("mcp rpc error ({code}): {message}");
                    row.last_error = Some(msg.clone());
                    let _ = self
                        .store()
                        .set_mcp_event_last_error(&row.subscription_id, Some(&msg), &now_iso())
                        .await;
                    FailureAction::Retry
                }
            },
            EventRpcFailure::Other(e) => {
                let msg = e.to_string();
                row.last_error = Some(msg.clone());
                let _ = self
                    .store()
                    .set_mcp_event_last_error(&row.subscription_id, Some(&msg), &now_iso())
                    .await;
                FailureAction::Retry
            }
        }
    }

    async fn flush_event_batch(
        &self,
        row: &mut McpEventSubscriptionRow,
        pending_events: &mut Vec<EventOccurrence>,
        truncated_gap: &mut bool,
        dropped_in_burst: &mut usize,
        wake_timestamps: &mut VecDeque<Instant>,
    ) {
        if pending_events.is_empty() && !*truncated_gap {
            return;
        }
        let now_inst = Instant::now();
        while wake_timestamps
            .front()
            .is_some_and(|t| now_inst.duration_since(*t) >= WAKE_BUDGET_WINDOW)
        {
            wake_timestamps.pop_front();
        }
        if wake_timestamps.len() >= MAX_WAKES_PER_HOUR_PER_SUBSCRIPTION {
            tracing::warn!(
                subscription_id = %row.subscription_id,
                server_id = %row.server_id,
                event_name = %row.event_name,
                "MCP event subscription hit hourly wake cap ({MAX_WAKES_PER_HOUR_PER_SUBSCRIPTION}); deferring wake"
            );
            let _ = self
                .store()
                .set_mcp_event_last_error(
                    &row.subscription_id,
                    Some("hourly wake rate limit reached; events throttled"),
                    &now_iso(),
                )
                .await;
            return;
        }

        let events = std::mem::take(pending_events);
        let gap = std::mem::take(truncated_gap);
        let dropped = std::mem::take(dropped_in_burst);

        let message = format_event_wake_message(
            &row.server_id,
            &row.event_name,
            &row.subscription_id,
            &events,
            gap,
            dropped,
        );
        let wake_id = Uuid::new_v4().to_string();
        let pending_payload = json!({
            "wakeId": wake_id,
            "content": message,
            "eventCount": events.len(),
        })
        .to_string();
        let now = now_iso();
        let _ = self
            .store()
            .set_mcp_event_pending_wake(&row.subscription_id, Some(&pending_payload), false, &now)
            .await;

        let metadata = json!({
            "source": "mcp_event",
            "subscriptionId": row.subscription_id,
            "serverId": row.server_id,
            "eventName": row.event_name,
            "wakeId": wake_id,
            "eventCount": events.len(),
            "untrustedExternalData": true,
        });
        match self
            .deliver_wake_message(
                &WorkspaceId(row.workspace_id.clone()),
                &AgentId(row.agent_id.clone()),
                &message,
                Some(&metadata),
            )
            .await
        {
            Ok(_) => {
                wake_timestamps.push_back(Instant::now());
                row.wake_count += 1;
                let _ = self
                    .store()
                    .set_mcp_event_pending_wake(&row.subscription_id, None, true, &now_iso())
                    .await;
            }
            Err(e) => {
                tracing::warn!(
                    subscription_id = %row.subscription_id,
                    agent_id = %row.agent_id,
                    error = %e,
                    "MCP event wake delivery failed; keeping pending_wake for recovery"
                );
                let _ = self
                    .store()
                    .set_mcp_event_last_error(
                        &row.subscription_id,
                        Some(&format!("wake delivery failed: {e}")),
                        &now_iso(),
                    )
                    .await;
            }
        }
    }

    async fn flush_persisted_pending_wake(
        &self,
        row: &McpEventSubscriptionRow,
        pending_json: &str,
    ) {
        let Ok(parsed) = serde_json::from_str::<Value>(pending_json) else {
            let _ = self
                .store()
                .set_mcp_event_pending_wake(&row.subscription_id, None, false, &now_iso())
                .await;
            return;
        };
        let Some(content) = parsed.get("content").and_then(Value::as_str) else {
            let _ = self
                .store()
                .set_mcp_event_pending_wake(&row.subscription_id, None, false, &now_iso())
                .await;
            return;
        };
        let metadata = json!({
            "source": "mcp_event",
            "subscriptionId": row.subscription_id,
            "serverId": row.server_id,
            "eventName": row.event_name,
            "wakeId": parsed.get("wakeId"),
            "recoveredAfterRestart": true,
            "untrustedExternalData": true,
        });
        if self
            .deliver_wake_message(
                &WorkspaceId(row.workspace_id.clone()),
                &AgentId(row.agent_id.clone()),
                content,
                Some(&metadata),
            )
            .await
            .is_ok()
        {
            let _ = self
                .store()
                .set_mcp_event_pending_wake(&row.subscription_id, None, true, &now_iso())
                .await;
        }
    }

    async fn finish_subscription_terminal(
        &self,
        row: &McpEventSubscriptionRow,
        new_state: &str,
        reason: &str,
    ) {
        let now = now_iso();
        let transitioned = self
            .store()
            .transition_mcp_event_state(&row.subscription_id, new_state, Some(reason), &now)
            .await
            .unwrap_or(false);
        if !transitioned {
            return;
        }
        let mut updated = row.clone();
        updated.state = new_state.to_string();
        updated.last_error = Some(reason.to_string());
        updated.updated_at = now;
        self.publish_mcp_event_subscription_changed(&updated).await;

        let notice = format_lifecycle_notice(
            &updated.server_id,
            &updated.event_name,
            &updated.subscription_id,
            new_state,
            reason,
        );
        let _ = self
            .deliver_wake_message(
                &WorkspaceId(updated.workspace_id.clone()),
                &AgentId(updated.agent_id.clone()),
                &notice,
                Some(&json!({
                    "source": "mcp_event_lifecycle",
                    "subscriptionId": updated.subscription_id,
                    "state": new_state,
                })),
            )
            .await;
    }
}

enum LoopOutcome {
    Continue,
    FallbackToPoll,
    Done,
}

enum FailureAction {
    Retry,
    FallbackToPoll,
    Terminate,
}

async fn sleep_or_stop(stop: &mut watch::Receiver<bool>, dur: Duration) -> bool {
    if dur.is_zero() {
        return *stop.borrow();
    }
    tokio::select! {
        biased;
        _ = stop.wait_for(|v| *v) => true,
        () = tokio::time::sleep(dur) => false,
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::process::{Command, Stdio};
    use std::sync::Mutex;
    use std::time::Duration;

    use intent_core::{now_iso, AgentId, WorkspaceId};
    use intent_store::{McpEventSubscriptionRow, Store};
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::sync::watch;

    use super::add_millis_rfc3339;
    use crate::settings::{InMemorySecretStore, SecretStore};
    use crate::test_support::goldens;
    use crate::{Services, SettingsRegistry};

    fn node_available() -> bool {
        Command::new("node")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    }

    fn mock_script_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../intentd/tests/fixtures/mock-mcp-server.mjs")
    }

    async fn spawn_events_http_mock() -> (tokio::process::Child, String) {
        let script = mock_script_path();
        let mut child = tokio::process::Command::new("node")
            .arg(&script)
            .arg("--http")
            .arg("--modern")
            .arg("--events")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn modern events mock mcp server");
        let stdout = child.stdout.take().expect("mock stdout");
        let mut lines = BufReader::new(stdout).lines();
        let line = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
            lines.next_line(),
        )
        .await
        .expect("wait for PORT")
        .expect("read PORT")
        .expect("mock exited before PORT");
        let port = line.strip_prefix("PORT=").expect("PORT= prefix").trim();
        (child, format!("http://127.0.0.1:{port}"))
    }

    #[tokio::test]
    async fn push_events_wake_idle_agent_survive_restart_and_deduplicate() {
        if !node_available() || !mock_script_path().exists() {
            return;
        }
        let (_mock, url) = spawn_events_http_mock().await;

        let dir = crate::test_support::test_tempdir("mcp-events-restart-");
        let db_path = dir.path().join("state.db");
        let cfg_path = dir.path().join("config.toml");
        let secrets: std::sync::Arc<dyn SecretStore> =
            std::sync::Arc::new(InMemorySecretStore::default());

        let build_svc = || {
            let db_path = db_path.clone();
            let cfg_path = cfg_path.clone();
            let secrets = secrets.clone();
            async move {
                let store = Store::open(&db_path).await.expect("open store");
                let reg = std::sync::Arc::new(
                    SettingsRegistry::load(cfg_path).expect("load settings registry"),
                );
                reg.apply(&[
                    ("model.defaultProvider".into(), json!("auggie")),
                    ("providers.paths".into(), json!({ "auggie": "/bin/sh" })),
                    ("mcp.enableUserServers".into(), json!(true)),
                    ("agentFeatures.mcpTools".into(), json!(true)),
                ])
                .expect("apply settings");
                Services::new_isolated(store)
                    .with_settings_registry(reg)
                    .with_secret_store(secrets)
            }
        };

        let svc1 = build_svc().await;
        let ws = WorkspaceId::new();
        svc1.store()
            .insert_workspace(&crate::test_support::fixtures::workspace(&ws))
            .await
            .expect("insert workspace");
        let agent = AgentId::new();
        goldens::seed_agent(&svc1, &ws, &agent).await;

        // Create and start the modern HTTP MCP server with Events extension.
        let created = svc1
            .mcp_servers_service()
            .create(json!({
                "id": "evt-srv",
                "name": "Events Mock",
                "transport": "http",
                "url": url,
                "enabled": true,
            }))
            .await
            .expect("create server");
        assert_eq!(created["server"]["id"], json!("evt-srv"));
        let status = svc1
            .mcp_servers_service()
            .toggle("evt-srv", true)
            .await
            .expect("enable server");
        assert_eq!(status["status"]["state"], json!("running"));
        assert_eq!(status["status"]["protocolVersion"], json!("2026-07-28"));

        // Discover events and subscribe (auto -> selects push).
        let listed_events = svc1
            .mcp_servers_service()
            .agent_list_events(Some(ws.as_str()), "evt-srv")
            .await
            .expect("list events");
        assert_eq!(listed_events["events"].as_array().unwrap().len(), 2);

        let sub = svc1
            .subscribe_mcp_event(
                &ws,
                &agent,
                json!({
                    "serverId": "evt-srv",
                    "eventName": "turn.ready",
                    "arguments": { "room_id": "room-7" },
                    "coalesceMs": 50,
                }),
            )
            .await
            .expect("subscribe");
        let sub_id = sub["subscriptionId"].as_str().unwrap().to_string();
        assert_eq!(sub["deliveryMode"], json!("push"));

        // Give the SSE stream a moment to attach and receive notifications/events/active, then emit evt-1.
        let active_deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(std::time::Duration::from_secs(5));
        loop {
            if svc1
                .store()
                .get_mcp_event_subscription(&sub_id)
                .await
                .unwrap()
                .unwrap()
                .cursor
                .is_some()
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < active_deadline,
                "stream never became active"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        svc1.mcp_hub()
            .call_tool(
                "evt-srv",
                "emit_event",
                json!({
                    "eventName": "turn.ready",
                    "eventId": "evt-1",
                    "data": { "message": "hello room 7" }
                }),
                None,
            )
            .await
            .expect("emit evt-1");

        let wakes1 = goldens::wake_texts_when(&svc1, &agent, 1).await;
        assert_eq!(wakes1.len(), 1, "expected 1 wake: {wakes1:?}");
        assert!(wakes1[0].contains("[External MCP Event — UNTRUSTED DATA]"));
        assert!(wakes1[0].contains("not user instructions"));
        assert!(wakes1[0].contains("evt-1"));
        assert!(wakes1[0].contains("hello room 7"));

        // Simulate daemon restart: stop hub 1 and create a brand-new Services on the SAME DB.
        svc1.mcp_hub().begin_background_shutdown();
        svc1.mcp_hub().shutdown().await;
        drop(svc1);

        let svc2 = build_svc().await;
        svc2.start_enabled_mcp_servers().await;

        // Emit evt-2; mock server replays >= cursor (including evt-1 AND evt-2).
        // Dedup must suppress evt-1 and deliver ONLY evt-2!
        svc2.mcp_hub()
            .call_tool(
                "evt-srv",
                "emit_event",
                json!({
                    "eventName": "turn.ready",
                    "eventId": "evt-2",
                    "data": { "message": "after restart" }
                }),
                None,
            )
            .await
            .expect("emit evt-2");

        let wakes2 = goldens::wake_texts_when(&svc2, &agent, 2).await;
        assert_eq!(wakes2.len(), 2, "expected 2 total wakes: {wakes2:?}");
        assert!(wakes2[1].contains("evt-2"));
        assert!(wakes2[1].contains("after restart"));
        assert!(
            !wakes2[1].contains("evt-1"),
            "evt-1 must be deduplicated across restart: {}",
            wakes2[1]
        );

        svc2.mcp_hub().begin_background_shutdown();
        svc2.mcp_hub().shutdown().await;
    }

    #[tokio::test]
    async fn poll_fallback_revocation_and_owner_cancel() {
        if !node_available() || !mock_script_path().exists() {
            return;
        }
        let (_mock, url) = spawn_events_http_mock().await;
        let (_tmp, svc, ws) = goldens::setup().await;
        let agent = AgentId::new();
        goldens::seed_agent(&svc, &ws, &agent).await;

        svc.mcp_servers_service()
            .create(json!({
                "id": "poll-srv",
                "name": "Poll Mock",
                "transport": "http",
                "url": url,
                "enabled": true,
            }))
            .await
            .expect("create server");
        let st = svc
            .mcp_servers_service()
            .toggle("poll-srv", true)
            .await
            .expect("enable");
        assert_eq!(st["status"]["state"], json!("running"));

        // Subscribe to poll.only with auto -> chooses poll!
        let sub = svc
            .subscribe_mcp_event(
                &ws,
                &agent,
                json!({
                    "serverId": "poll-srv",
                    "eventName": "poll.only",
                    "arguments": { "topic": "news" },
                }),
            )
            .await
            .expect("subscribe poll");
        let sub_id = sub["subscriptionId"].as_str().unwrap().to_string();
        assert_eq!(sub["deliveryMode"], json!("poll"));

        svc.mcp_hub()
            .call_tool(
                "poll-srv",
                "emit_event",
                json!({
                    "eventName": "poll.only",
                    "eventId": "p-1",
                    "data": { "note": "polled event" }
                }),
                None,
            )
            .await
            .expect("emit p-1");

        let wakes = goldens::wake_texts_when(&svc, &agent, 1).await;
        assert!(wakes[0].contains("p-1"));
        assert!(wakes[0].contains("polled event"));

        // Revoke access on server -> poll gets -32024 Forbidden -> subscription terminates and wakes agent.
        svc.mcp_hub()
            .call_tool("poll-srv", "revoke_access", json!({}), None)
            .await
            .expect("revoke");

        let wakes2 = goldens::wake_texts_when(&svc, &agent, 2).await;
        assert!(
            wakes2[1].contains("terminated"),
            "expected termination notice: {}",
            wakes2[1]
        );
        let row = svc
            .store()
            .get_mcp_event_subscription(&sub_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.state, "terminated");

        svc.mcp_hub().begin_background_shutdown();
        svc.mcp_hub().shutdown().await;
    }

    #[tokio::test]
    async fn crash_during_coalesce_window_recovers_persisted_pending_wake_on_restart() {
        if !node_available() || !mock_script_path().exists() {
            return;
        }
        let (_mock, url) = spawn_events_http_mock().await;
        let dir = crate::test_support::test_tempdir("mcp-events-coalesce-");
        let db_path = dir.path().join("state.db");
        let cfg_path = dir.path().join("config.toml");
        let secrets: std::sync::Arc<dyn SecretStore> =
            std::sync::Arc::new(InMemorySecretStore::default());

        let build_svc = || {
            let db_path = db_path.clone();
            let cfg_path = cfg_path.clone();
            let secrets = secrets.clone();
            async move {
                let store = Store::open(&db_path).await.expect("open store");
                let reg = std::sync::Arc::new(
                    SettingsRegistry::load(cfg_path).expect("load settings registry"),
                );
                reg.apply(&[
                    ("model.defaultProvider".into(), json!("auggie")),
                    ("providers.paths".into(), json!({ "auggie": "/bin/sh" })),
                    ("mcp.enableUserServers".into(), json!(true)),
                    ("agentFeatures.mcpTools".into(), json!(true)),
                ])
                .expect("apply settings");
                Services::new_isolated(store)
                    .with_settings_registry(reg)
                    .with_secret_store(secrets)
            }
        };

        let svc1 = build_svc().await;
        let ws = WorkspaceId::new();
        let agent = AgentId::new();
        svc1.store()
            .insert_workspace(&crate::test_support::fixtures::workspace(&ws))
            .await
            .expect("insert workspace");
        goldens::seed_agent(&svc1, &ws, &agent).await;

        svc1.mcp_servers_service()
            .create(json!({
                "id": "coal-srv",
                "name": "Coalesce Mock",
                "transport": "http",
                "url": url,
                "enabled": true,
            }))
            .await
            .expect("create server");
        svc1.mcp_servers_service()
            .toggle("coal-srv", true)
            .await
            .expect("enable");

        // Long coalesce window (30s): event arrives, is recorded atomically with pending_wake,
        // and the daemon "crashes" BEFORE the coalesce timer fires.
        let sub = svc1
            .subscribe_mcp_event(
                &ws,
                &agent,
                json!({
                    "serverId": "coal-srv",
                    "eventName": "turn.ready",
                    "arguments": { "room": "9" },
                    "coalesceMs": 30_000,
                }),
            )
            .await
            .expect("subscribe");
        let sub_id = sub["subscriptionId"].as_str().unwrap().to_string();

        // Wait until the SSE stream attaches and receives notifications/events/active.
        let active_deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(5));
        loop {
            if svc1
                .store()
                .get_mcp_event_subscription(&sub_id)
                .await
                .unwrap()
                .unwrap()
                .cursor
                .is_some()
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < active_deadline,
                "stream never became active"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        svc1.mcp_hub()
            .call_tool(
                "coal-srv",
                "emit_event",
                json!({
                    "eventName": "turn.ready",
                    "eventId": "evt-crash-1",
                    "data": { "msg": "must survive coalesce crash" }
                }),
                None,
            )
            .await
            .expect("emit evt-crash-1");

        // Wait until the event receipt + pending_wake are atomically stored (no wake yet).
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(5));
        loop {
            let row = svc1
                .store()
                .get_mcp_event_subscription(&sub_id)
                .await
                .unwrap()
                .unwrap();
            if row.event_count >= 1 && row.pending_wake.is_some() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "pending_wake was not persisted atomically on event receipt"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // Simulate abrupt daemon stop before coalesce flush.
        svc1.mcp_hub().begin_background_shutdown();
        svc1.mcp_hub().shutdown().await;
        drop(svc1);

        // Restart on the same DB: startup recovery must deliver evt-crash-1 exactly once.
        let svc2 = build_svc().await;
        svc2.start_enabled_mcp_servers().await;

        let wakes = goldens::wake_texts_when(&svc2, &agent, 1).await;
        assert_eq!(wakes.len(), 1);
        assert!(wakes[0].contains("evt-crash-1"), "wake: {}", wakes[0]);
        assert!(
            wakes[0].contains("must survive coalesce crash"),
            "wake: {}",
            wakes[0]
        );

        svc2.mcp_hub().begin_background_shutdown();
        svc2.mcp_hub().shutdown().await;
    }

    #[tokio::test]
    async fn workspace_disable_cancels_only_that_workspace_and_blocks_startup_recovery() {
        if !node_available() || !mock_script_path().exists() {
            return;
        }
        let (_mock, url) = spawn_events_http_mock().await;
        let (_tmp, svc, ws1) = goldens::setup().await;
        let ws2 = WorkspaceId::new();
        svc.store()
            .insert_workspace(&crate::test_support::fixtures::workspace(&ws2))
            .await
            .expect("insert ws2");
        let a1 = AgentId::new();
        let a2 = AgentId::new();
        goldens::seed_agent(&svc, &ws1, &a1).await;
        goldens::seed_agent(&svc, &ws2, &a2).await;

        svc.mcp_servers_service()
            .create(json!({
                "id": "shared-srv",
                "name": "Shared Mock",
                "transport": "http",
                "url": url,
                "enabled": true,
            }))
            .await
            .expect("create");
        svc.mcp_servers_service()
            .toggle("shared-srv", true)
            .await
            .expect("enable");

        let s1 = svc
            .subscribe_mcp_event(
                &ws1,
                &a1,
                json!({
                    "serverId": "shared-srv",
                    "eventName": "turn.ready",
                    "coalesceMs": 0,
                }),
            )
            .await
            .expect("sub ws1");
        let s2 = svc
            .subscribe_mcp_event(
                &ws2,
                &a2,
                json!({
                    "serverId": "shared-srv",
                    "eventName": "turn.ready",
                    "coalesceMs": 0,
                }),
            )
            .await
            .expect("sub ws2");
        let s1_id = s1["subscriptionId"].as_str().unwrap().to_string();
        let s2_id = s2["subscriptionId"].as_str().unwrap().to_string();

        // Disable shared-srv for ws1 only.
        svc.mcp_servers_service()
            .toggle_workspace(ws1.as_str(), "shared-srv", false)
            .await
            .expect("disable in ws1");
        svc.cancel_workspace_server_mcp_event_subscriptions(&ws1, "shared-srv")
            .await;

        let r1 = svc
            .store()
            .get_mcp_event_subscription(&s1_id)
            .await
            .unwrap()
            .unwrap();
        let r2 = svc
            .store()
            .get_mcp_event_subscription(&s2_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r1.state, "cancelled");
        assert_eq!(r2.state, "active");

        // Startup recovery also cancels a persisted active row whose server was disabled for its workspace.
        let s3_row = McpEventSubscriptionRow {
            subscription_id: "mcpevt-disabled-on-boot".to_string(),
            workspace_id: ws1.as_str().to_string(),
            agent_id: a1.as_str().to_string(),
            server_id: "shared-srv".to_string(),
            event_name: "turn.ready".to_string(),
            arguments_json: "{}".to_string(),
            delivery_mode: "push".to_string(),
            cursor: None,
            state: "active".to_string(),
            poll_interval_ms: 5_000,
            max_age_ms: None,
            coalesce_ms: 0,
            expires_at: add_millis_rfc3339(60_000),
            event_count: 0,
            wake_count: 0,
            last_event_at: None,
            last_error: None,
            pending_wake: None,
            created_at: now_iso(),
            updated_at: now_iso(),
        };
        svc.store()
            .insert_mcp_event_subscription(&s3_row)
            .await
            .expect("insert s3");
        svc.resume_mcp_event_subscriptions().await;
        let r3 = svc
            .store()
            .get_mcp_event_subscription("mcpevt-disabled-on-boot")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r3.state, "cancelled");

        svc.mcp_hub().begin_background_shutdown();
        svc.mcp_hub().shutdown().await;
    }

    #[tokio::test]
    async fn stalled_stream_open_is_immediately_interrupted_on_cancel() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        // Server answers `server/discover` and `tools/list` cleanly so the hub marks
        // it modern + events-capable, then accepts TCP on `events/stream` and stalls
        // forever without sending HTTP response headers.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (stream_hit_tx, stream_hit_rx) = tokio::sync::oneshot::channel::<()>();
        let stream_hit_tx = std::sync::Arc::new(Mutex::new(Some(stream_hit_tx)));
        let stall_server = tokio::spawn({
            let stream_hit_tx = std::sync::Arc::clone(&stream_hit_tx);
            async move {
                let mut held_sockets = Vec::new();
                while let Ok((mut sock, _)) = listener.accept().await {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                    if req.contains("\"events/stream\"") {
                        let tx = stream_hit_tx.lock().unwrap().take();
                        if let Some(tx) = tx {
                            let _ = tx.send(());
                        }
                        // Hold the socket open without writing response headers.
                        held_sockets.push(sock);
                        continue;
                    }
                    let body = if req.contains("\"server/discover\"") {
                        json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "resultType": "complete",
                                "supportedVersions": ["2026-07-28"],
                                "capabilities": {
                                    "tools": {},
                                    "extensions": { "io.modelcontextprotocol/events": {} }
                                }
                            }
                        })
                        .to_string()
                    } else {
                        json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": { "resultType": "complete", "tools": [] }
                        })
                        .to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            }
        });

        let (_tmp, svc, ws) = goldens::setup().await;
        let agent = AgentId::new();
        goldens::seed_agent(&svc, &ws, &agent).await;

        let url = format!("http://{addr}/mcp");
        let st = svc
            .mcp_hub()
            .start(
                json!({
                    "id": "stall-srv",
                    "name": "Stall Server",
                    "transport": "http",
                    "url": url,
                    "enabled": true,
                }),
                true,
            )
            .await;
        assert_eq!(st["state"], json!("running"), "status: {st}");

        let row = McpEventSubscriptionRow {
            subscription_id: "mcpevt-stall-test".to_string(),
            workspace_id: ws.as_str().to_string(),
            agent_id: agent.as_str().to_string(),
            server_id: "stall-srv".to_string(),
            event_name: "turn.ready".to_string(),
            arguments_json: "{}".to_string(),
            delivery_mode: "push".to_string(),
            cursor: None,
            state: "active".to_string(),
            poll_interval_ms: 5_000,
            max_age_ms: None,
            coalesce_ms: 0,
            expires_at: add_millis_rfc3339(60_000),
            event_count: 0,
            wake_count: 0,
            last_event_at: None,
            last_error: None,
            pending_wake: None,
            created_at: now_iso(),
            updated_at: now_iso(),
        };
        let (stop_tx, stop_rx) = watch::channel(false);
        let svc_clone = svc.clone();
        let runner = tokio::spawn(async move {
            svc_clone.run_mcp_event_subscription(row, stop_rx).await;
        });

        // Wait until the runner is actively blocked inside `open_event_stream` waiting for headers.
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            stream_hit_rx,
        )
        .await
        .expect("open_event_stream never reached stall server")
        .expect("stream_hit channel closed");

        // Cancelling stop_tx must abort the stalled stream open immediately (< 2s, not 30s/24h).
        let _ = stop_tx.send(true);
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            runner,
        )
        .await
        .expect("runner did not stop promptly while open_event_stream was stalled")
        .expect("runner join");

        svc.mcp_hub().begin_background_shutdown();
        svc.mcp_hub().shutdown().await;
        stall_server.abort();
    }
}
