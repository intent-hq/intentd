//! MCP 2026-07-28 Multi Round-Trip Request (`input_required`) elicitation manager
//! (PROTOCOL §5.22.4 / §6.5).
//!
//! Pending elicitations live strictly in daemon memory with a bounded 5-minute
//! TTL. They are enabled ONLY for interactive agent turns (never background
//! hooks, remote proxies, or non-interactive daemon calls). Submitted form
//! `content` flows only into the retrying MCP `inputResponses` payload and is
//! never emitted on `mcp.elicitation:resolved` events.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use intent_core::events::{MCP_ELICITATION_REQUESTED, MCP_ELICITATION_RESOLVED};
use intent_core::{now_iso, Error, Result, WorkspaceId};
use serde_json::{json, Map, Value};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::{system_actor, EventBus, NewEvent};

/// Maximum number of `input_required` retry rounds permitted for a single
/// MCP request before failing closed.
pub(crate) const MAX_MRTR_ROUNDS: usize = 5;

/// Default TTL for an interactive elicitation prompt (5 minutes, §5.22.4).
pub(crate) const ELICITATION_TTL: Duration = Duration::from_secs(300);

/// User's response to a pending elicitation request.
#[derive(Debug, Clone)]
pub(crate) struct ElicitationResponse {
    pub(crate) action: String,
    pub(crate) content: Option<Value>,
}

/// Interactive context threaded into `McpHub::call_tool_with_elicitation` when
/// an interactive agent turn calls an external MCP tool.
#[derive(Clone)]
pub(crate) struct ElicitationContext {
    pub(crate) manager: Arc<McpElicitationManager>,
    pub(crate) event_bus: Option<EventBus>,
    pub(crate) workspace_id: String,
    pub(crate) agent_id: String,
    pub(crate) server_id: String,
    pub(crate) server_name: String,
    pub(crate) ttl: Duration,
}

impl ElicitationContext {
    pub(crate) fn new(
        manager: Arc<McpElicitationManager>,
        event_bus: Option<EventBus>,
        workspace_id: String,
        agent_id: String,
        server_id: String,
        server_name: String,
    ) -> Self {
        Self {
            manager,
            event_bus,
            workspace_id,
            agent_id,
            server_id,
            server_name,
            ttl: ELICITATION_TTL,
        }
    }
}

struct PendingEntry {
    request_id: String,
    workspace_id: String,
    agent_id: String,
    server_id: String,
    server_name: String,
    mode: String,
    message: String,
    requested_schema: Option<Value>,
    url: Option<String>,
    created_at: String,
    expires_at: String,
    expires_at_instant: Instant,
    response_tx: Option<oneshot::Sender<ElicitationResponse>>,
}

impl PendingEntry {
    fn to_wire_json(&self) -> Value {
        let mut obj = json!({
            "requestId": self.request_id,
            "workspaceId": self.workspace_id,
            "agentId": self.agent_id,
            "serverId": self.server_id,
            "serverName": self.server_name,
            "mode": self.mode,
            "message": self.message,
            "createdAt": self.created_at,
            "expiresAt": self.expires_at,
        });
        if let Some(schema) = &self.requested_schema {
            obj["requestedSchema"] = schema.clone();
        }
        if let Some(url) = &self.url {
            obj["url"] = json!(url);
        }
        obj
    }
}

/// In-memory registry of pending interactive MCP elicitation prompts.
#[derive(Default)]
pub struct McpElicitationManager {
    pending: Mutex<HashMap<String, PendingEntry>>,
}

impl McpElicitationManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            pending: Mutex::new(HashMap::new()),
        }
    }

    /// Register a new pending elicitation and return `(wire_json, receiver)`.
    #[expect(
        clippy::too_many_arguments,
        reason = "wire projection fields for McpElicitationRequest (§5.22.4)"
    )]
    pub(crate) fn register(
        &self,
        workspace_id: &str,
        agent_id: &str,
        server_id: &str,
        server_name: &str,
        mode: &str,
        message: &str,
        requested_schema: Option<Value>,
        url: Option<String>,
        ttl: Duration,
    ) -> (String, Value, oneshot::Receiver<ElicitationResponse>) {
        let request_id = Uuid::new_v4().to_string();
        let now = Utc::now();
        let created_at = now.to_rfc3339();
        let ttl_ms = i64::try_from(ttl.as_millis()).unwrap_or(300_000);
        let expires_at = (now + chrono::Duration::milliseconds(ttl_ms)).to_rfc3339();
        let (tx, rx) = oneshot::channel();
        let entry = PendingEntry {
            request_id: request_id.clone(),
            workspace_id: workspace_id.to_string(),
            agent_id: agent_id.to_string(),
            server_id: server_id.to_string(),
            server_name: server_name.to_string(),
            mode: mode.to_string(),
            message: message.to_string(),
            requested_schema,
            url,
            created_at,
            expires_at,
            expires_at_instant: Instant::now() + ttl,
            response_tx: Some(tx),
        };
        let wire = entry.to_wire_json();
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(request_id.clone(), entry);
        (request_id, wire, rx)
    }

    /// List currently pending (non-expired) elicitations, optionally scoped to
    /// `workspace_id`, sorted oldest-first by `createdAt`.
    #[must_use]
    pub fn list(&self, workspace_id: Option<&str>) -> Value {
        let now = Instant::now();
        let mut items: Vec<(String, Value)> = {
            let guard = self
                .pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .values()
                .filter(|e| e.expires_at_instant > now)
                .filter(|e| workspace_id.is_none_or(|ws| e.workspace_id == ws))
                .map(|e| (e.created_at.clone(), e.to_wire_json()))
                .collect()
        };
        items.sort_by(|a, b| a.0.cmp(&b.0));
        let elicitations: Vec<Value> = items.into_iter().map(|(_, v)| v).collect();
        json!({ "elicitations": elicitations })
    }

    /// Resolve a pending elicitation request for `workspace_id`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidParams`] for an unknown `action` or non-object
    /// `content`, and [`Error::NotFound`] if `request_id` is not pending in
    /// `workspace_id`.
    pub(crate) fn respond(
        &self,
        workspace_id: &str,
        request_id: &str,
        action: &str,
        content: Option<Value>,
    ) -> Result<Value> {
        if !matches!(action, "accept" | "decline" | "cancel") {
            return Err(Error::InvalidParams(format!(
                "invalid elicitation action `{action}`: expected accept, decline, or cancel"
            )));
        }
        let normalized_content = match content {
            None | Some(Value::Null) => None,
            Some(Value::Object(obj)) => Some(Value::Object(obj)),
            Some(_) => {
                return Err(Error::InvalidParams(
                    "elicitation content must be a JSON object".to_string(),
                ));
            }
        };
        let removed = {
            let mut guard = self
                .pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.get(request_id) {
                Some(entry) if entry.workspace_id == workspace_id => guard.remove(request_id),
                _ => None,
            }
        };
        let Some(mut entry) = removed else {
            return Err(Error::NotFound(format!(
                "pending elicitation `{request_id}` not found"
            )));
        };
        if let Some(tx) = entry.response_tx.take() {
            let _ = tx.send(ElicitationResponse {
                action: action.to_string(),
                content: normalized_content,
            });
        }
        Ok(json!({ "ok": true, "requestId": request_id }))
    }

    /// Remove a pending elicitation on timeout or drop without panicking.
    pub(crate) fn remove(&self, request_id: &str) -> bool {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(request_id)
            .is_some()
    }

    /// Cancel every pending elicitation matching `predicate`, returning their
    /// `(workspace_id, request_id)` pairs so callers can emit resolved events.
    fn cancel_where(&self, predicate: impl Fn(&PendingEntry) -> bool) -> Vec<(String, String)> {
        let mut cancelled = Vec::new();
        let removed: Vec<PendingEntry> = {
            let mut guard = self
                .pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let ids: Vec<String> = guard
                .iter()
                .filter(|(_, e)| predicate(e))
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter().filter_map(|id| guard.remove(&id)).collect()
        };
        for entry in removed {
            cancelled.push((entry.workspace_id, entry.request_id));
            // Dropping `entry.response_tx` wakes the awaiting MRTR loop with
            // `RecvError`, which terminates the wait cleanly.
        }
        cancelled
    }

    pub(crate) fn cancel_for_agent(&self, agent_id: &str) -> Vec<(String, String)> {
        self.cancel_where(|e| e.agent_id == agent_id)
    }

    pub(crate) fn cancel_for_workspace(&self, workspace_id: &str) -> Vec<(String, String)> {
        self.cancel_where(|e| e.workspace_id == workspace_id)
    }

    pub(crate) fn cancel_for_server(&self, server_id: &str) -> Vec<(String, String)> {
        self.cancel_where(|e| e.server_id == server_id)
    }

    pub(crate) fn cancel_for_workspace_server(
        &self,
        workspace_id: &str,
        server_id: &str,
    ) -> Vec<(String, String)> {
        self.cancel_where(|e| e.workspace_id == workspace_id && e.server_id == server_id)
    }

    pub fn shutdown(&self) {
        let _ = self.cancel_where(|_| true);
    }
}

/// Emit a transient `mcp.elicitation:requested` event.
pub(crate) fn emit_elicitation_requested(
    event_bus: Option<&EventBus>,
    workspace_id: &str,
    elicitation: &Value,
) {
    let Some(bus) = event_bus else {
        return;
    };
    let ev = NewEvent {
        event_type: MCP_ELICITATION_REQUESTED.to_string(),
        timestamp: now_iso(),
        actor: system_actor(),
        workspace_id: WorkspaceId(workspace_id.to_string()),
        data: json!({
            "workspaceId": workspace_id,
            "elicitation": elicitation,
        }),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
    };
    let _ = bus.publish_transient(&ev);
}

/// Emit a transient `mcp.elicitation:resolved` event. Never includes submitted
/// form `content`.
pub(crate) fn emit_elicitation_resolved(
    event_bus: Option<&EventBus>,
    workspace_id: &str,
    request_id: &str,
    action: &str,
) {
    let Some(bus) = event_bus else {
        return;
    };
    let ev = NewEvent {
        event_type: MCP_ELICITATION_RESOLVED.to_string(),
        timestamp: now_iso(),
        actor: system_actor(),
        workspace_id: WorkspaceId(workspace_id.to_string()),
        data: json!({
            "workspaceId": workspace_id,
            "requestId": request_id,
            "action": action,
        }),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
    };
    let _ = bus.publish_transient(&ev);
}

/// Guard that removes a pending elicitation if the awaiting future is dropped
/// before resolving.
struct PendingGuard<'a> {
    manager: &'a McpElicitationManager,
    request_id: String,
    armed: bool,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.manager.remove(&self.request_id);
        }
    }
}

/// Validate a URL-mode elicitation target: only `http` / `https` URLs are
/// surfaced to the desktop UI.
fn validate_elicitation_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    let parsed = url::Url::parse(trimmed)
        .map_err(|_| Error::Internal("mcp elicitation url is not a valid URL".to_string()))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(Error::Internal(format!(
            "mcp elicitation url scheme `{}` is not allowed",
            parsed.scheme()
        )));
    }
    Ok(trimmed.to_string())
}

/// Build the retry `params` object for an MRTR `input_required` response.
///
/// - Validates that at least one of `input_requests` or `request_state` is
///   present (MCP 2026-07-28 MRTR server requirement #6).
/// - For each entry in `input_requests`, prompts the user via
///   [`McpElicitationManager`] (supporting `elicitation/create` in `form` and
///   `url` modes) and builds the corresponding `ElicitResult` entry in
///   `inputResponses`.
/// - Echoes `requestState` verbatim if and only if present on this round
///   (never inspects, modifies, or leaks a prior round's state).
pub(crate) async fn resolve_mrtr_retry_params(
    base_params: &Value,
    input_requests: Option<&Value>,
    request_state: Option<&str>,
    ctx: &ElicitationContext,
) -> Result<Value> {
    if input_requests.is_none() && request_state.is_none() {
        return Err(Error::Internal(
            "mcp input_required result missing both inputRequests and requestState".to_string(),
        ));
    }

    let mut retry_obj = base_params.as_object().cloned().unwrap_or_default();
    retry_obj.remove("inputResponses");
    retry_obj.remove("requestState");

    if let Some(requests_val) = input_requests {
        let requests_map = requests_val.as_object().ok_or_else(|| {
            Error::Internal("mcp input_required inputRequests must be an object".to_string())
        })?;
        let mut responses = Map::with_capacity(requests_map.len());
        for (key, req_obj) in requests_map {
            let method = req_obj
                .get("method")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    Error::Internal(format!(
                        "mcp inputRequest `{key}` is missing a string method"
                    ))
                })?;
            if method != "elicitation/create" {
                return Err(Error::Unsupported(format!(
                    "mcp inputRequest `{key}` uses unsupported method `{method}`"
                )));
            }
            let params = req_obj
                .get("params")
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    Error::Internal(format!(
                        "mcp elicitation/create `{key}` is missing params object"
                    ))
                })?;
            let mode = params.get("mode").and_then(Value::as_str).unwrap_or("form");
            if !matches!(mode, "form" | "url") {
                return Err(Error::Unsupported(format!(
                    "mcp elicitation/create `{key}` uses unsupported mode `{mode}`"
                )));
            }
            let message = params
                .get("message")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    Error::Internal(format!("mcp elicitation/create `{key}` is missing message"))
                })?;
            let requested_schema = if mode == "form" {
                params.get("requestedSchema").cloned()
            } else {
                None
            };
            let url = if mode == "url" {
                let raw_url = params.get("url").and_then(Value::as_str).ok_or_else(|| {
                    Error::Internal(format!("mcp url-mode elicitation `{key}` is missing url"))
                })?;
                Some(validate_elicitation_url(raw_url)?)
            } else {
                None
            };

            let (request_id, wire, rx) = ctx.manager.register(
                &ctx.workspace_id,
                &ctx.agent_id,
                &ctx.server_id,
                &ctx.server_name,
                mode,
                message,
                requested_schema,
                url,
                ctx.ttl,
            );
            let mut guard = PendingGuard {
                manager: &ctx.manager,
                request_id: request_id.clone(),
                armed: true,
            };
            emit_elicitation_requested(ctx.event_bus.as_ref(), &ctx.workspace_id, &wire);

            let _interactive_wait_guard = intent_js::enter_interactive_wait();
            match tokio::time::timeout(ctx.ttl, rx).await {
                Ok(Ok(resp)) => {
                    guard.armed = false;
                    let mut elicit_result = json!({ "action": resp.action });
                    if resp.action == "accept" {
                        if let Some(content) = resp.content {
                            elicit_result["content"] = content;
                        }
                    }
                    responses.insert(key.clone(), elicit_result);
                }
                Ok(Err(_)) => {
                    guard.armed = false;
                    emit_elicitation_resolved(
                        ctx.event_bus.as_ref(),
                        &ctx.workspace_id,
                        &request_id,
                        "cancel",
                    );
                    return Err(Error::Internal(
                        "mcp elicitation was cancelled before completion".to_string(),
                    ));
                }
                Err(_) => {
                    guard.armed = false;
                    ctx.manager.remove(&request_id);
                    emit_elicitation_resolved(
                        ctx.event_bus.as_ref(),
                        &ctx.workspace_id,
                        &request_id,
                        "timeout",
                    );
                    return Err(Error::Internal("mcp elicitation timed out".to_string()));
                }
            }
        }
        retry_obj.insert("inputResponses".to_string(), Value::Object(responses));
    }

    if let Some(state) = request_state {
        retry_obj.insert("requestState".to_string(), Value::String(state.to_string()));
    }

    Ok(Value::Object(retry_obj))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SubscriptionFilter;

    async fn test_bus() -> EventBus {
        let store = intent_store::Store::open_in_memory().await.unwrap();
        EventBus::new(store)
    }

    async fn recv_one(sub: &mut crate::Subscription) -> intent_core::Event {
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("timed out waiting for event")
        .expect("event subscription closed")
        .into_iter()
        .next()
        .expect("empty event batch")
    }

    fn test_ctx(
        manager: Arc<McpElicitationManager>,
        event_bus: EventBus,
        ttl: Duration,
    ) -> ElicitationContext {
        ElicitationContext {
            manager,
            event_bus: Some(event_bus),
            workspace_id: "ws-1".to_string(),
            agent_id: "agent-1".to_string(),
            server_id: "srv-1".to_string(),
            server_name: "Demo Server".to_string(),
            ttl,
        }
    }

    #[tokio::test]
    async fn resolve_mrtr_form_accept_builds_input_responses_and_echoes_opaque_state() {
        let manager = Arc::new(McpElicitationManager::new());
        let event_bus = test_bus().await;
        let mut rx_events = event_bus.subscribe(SubscriptionFilter::default());
        let ctx = test_ctx(
            Arc::clone(&manager),
            event_bus.clone(),
            Duration::from_secs(5),
        );

        let base = json!({ "name": "deploy", "arguments": { "env": "prod" } });
        let input_requests = json!({
            "confirm_user": {
                "method": "elicitation/create",
                "params": {
                    "mode": "form",
                    "message": "Enter target tag",
                    "requestedSchema": {
                        "type": "object",
                        "properties": { "tag": { "type": "string" } },
                        "required": ["tag"]
                    }
                }
            }
        });
        let opaque_state = "opaque.jwt.state==1234";

        let mgr_for_responder = Arc::clone(&manager);
        let bus_for_responder = event_bus.clone();
        let responder = tokio::spawn(async move {
            let ev = recv_one(&mut rx_events).await;
            assert_eq!(ev.event_type, MCP_ELICITATION_REQUESTED);
            let req_id = ev.data["elicitation"]["requestId"]
                .as_str()
                .unwrap()
                .to_string();
            assert_eq!(ev.data["elicitation"]["mode"], json!("form"));

            // Listed while pending in ws-1, invisible in ws-2.
            let list_ws1 = mgr_for_responder.list(Some("ws-1"));
            assert_eq!(list_ws1["elicitations"].as_array().unwrap().len(), 1);
            let list_ws2 = mgr_for_responder.list(Some("ws-2"));
            assert!(list_ws2["elicitations"].as_array().unwrap().is_empty());

            // Wrong workspace cannot answer.
            assert!(mgr_for_responder
                .respond("ws-2", &req_id, "accept", Some(json!({ "tag": "v1" })))
                .is_err());

            // Correct workspace answers with secret form field.
            let out = mgr_for_responder
                .respond(
                    "ws-1",
                    &req_id,
                    "accept",
                    Some(json!({ "tag": "v2.0-secret" })),
                )
                .unwrap();
            assert_eq!(out, json!({ "ok": true, "requestId": req_id }));
            emit_elicitation_resolved(Some(&bus_for_responder), "ws-1", &req_id, "accept");

            // Resolved event must NOT leak submitted form content.
            let resolved_ev = recv_one(&mut rx_events).await;
            assert_eq!(resolved_ev.event_type, MCP_ELICITATION_RESOLVED);
            assert_eq!(resolved_ev.data["action"], json!("accept"));
            assert!(
                !resolved_ev.data.to_string().contains("v2.0-secret"),
                "resolved event leaked submitted content: {}",
                resolved_ev.data
            );
        });

        let retry =
            resolve_mrtr_retry_params(&base, Some(&input_requests), Some(opaque_state), &ctx)
                .await
                .unwrap();
        responder.await.unwrap();

        assert_eq!(retry["name"], json!("deploy"));
        assert_eq!(retry["arguments"], json!({ "env": "prod" }));
        assert_eq!(retry["requestState"], json!(opaque_state));
        assert_eq!(
            retry["inputResponses"]["confirm_user"],
            json!({ "action": "accept", "content": { "tag": "v2.0-secret" } })
        );
    }

    #[tokio::test]
    async fn resolve_mrtr_request_state_only_retries_immediately_without_input_responses() {
        let manager = Arc::new(McpElicitationManager::new());
        let event_bus = test_bus().await;
        let ctx = test_ctx(manager, event_bus, Duration::from_secs(5));
        let base = json!({ "name": "step", "arguments": {} });
        let retry = resolve_mrtr_retry_params(&base, None, Some("state-only-token"), &ctx)
            .await
            .unwrap();
        assert_eq!(retry["requestState"], json!("state-only-token"));
        assert!(retry.get("inputResponses").is_none());
    }

    #[tokio::test]
    async fn resolve_mrtr_omits_request_state_when_server_omits_it() {
        let manager = Arc::new(McpElicitationManager::new());
        let event_bus = test_bus().await;
        let mut rx_events = event_bus.subscribe(SubscriptionFilter::default());
        let ctx = test_ctx(Arc::clone(&manager), event_bus, Duration::from_secs(5));
        let base = json!({
            "name": "step",
            "arguments": {},
            "requestState": "stale-from-prev-round"
        });
        let input_requests = json!({
            "u": {
                "method": "elicitation/create",
                "params": {
                    "mode": "url",
                    "message": "Authorize in browser",
                    "url": "https://example.com/authorize"
                }
            }
        });

        let mgr_resp = Arc::clone(&manager);
        let task = tokio::spawn(async move {
            let ev = recv_one(&mut rx_events).await;
            let req_id = ev.data["elicitation"]["requestId"]
                .as_str()
                .unwrap()
                .to_string();
            mgr_resp.respond("ws-1", &req_id, "decline", None).unwrap();
        });

        let retry = resolve_mrtr_retry_params(&base, Some(&input_requests), None, &ctx)
            .await
            .unwrap();
        task.await.unwrap();
        assert!(retry.get("requestState").is_none());
        assert_eq!(retry["inputResponses"]["u"], json!({ "action": "decline" }));
    }

    #[tokio::test]
    async fn resolve_mrtr_rejects_missing_both_fields_and_invalid_url_scheme() {
        let manager = Arc::new(McpElicitationManager::new());
        let event_bus = test_bus().await;
        let ctx = test_ctx(manager, event_bus, Duration::from_secs(5));
        let base = json!({ "name": "t", "arguments": {} });

        assert!(resolve_mrtr_retry_params(&base, None, None, &ctx)
            .await
            .is_err());

        let bad_url = json!({
            "x": {
                "method": "elicitation/create",
                "params": {
                    "mode": "url",
                    "message": "Click",
                    "url": "javascript:alert(1)"
                }
            }
        });
        assert!(resolve_mrtr_retry_params(&base, Some(&bad_url), None, &ctx)
            .await
            .is_err());

        let bad_method = json!({
            "s": {
                "method": "sampling/createMessage",
                "params": {}
            }
        });
        let err = resolve_mrtr_retry_params(&base, Some(&bad_method), None, &ctx)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
    }

    #[tokio::test]
    async fn resolve_mrtr_times_out_and_emits_timeout_resolution() {
        let manager = Arc::new(McpElicitationManager::new());
        let event_bus = test_bus().await;
        let mut rx_events = event_bus.subscribe(SubscriptionFilter::default());
        let ctx = test_ctx(Arc::clone(&manager), event_bus, Duration::from_millis(40));
        let base = json!({ "name": "t", "arguments": {} });
        let reqs = json!({
            "q": {
                "method": "elicitation/create",
                "params": { "mode": "form", "message": "Wait" }
            }
        });

        let err = resolve_mrtr_retry_params(&base, Some(&reqs), None, &ctx)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("timed out"), "{err}");

        let ev1 = recv_one(&mut rx_events).await;
        assert_eq!(ev1.event_type, MCP_ELICITATION_REQUESTED);
        let ev2 = recv_one(&mut rx_events).await;
        assert_eq!(ev2.event_type, MCP_ELICITATION_RESOLVED);
        assert_eq!(ev2.data["action"], json!("timeout"));
        assert!(manager.list(Some("ws-1"))["elicitations"]
            .as_array()
            .unwrap()
            .is_empty());
    }
}
