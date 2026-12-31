//! `ws.agent.*` bindings (WSAPI-4).
//!
//! Each entry point is a thin JS wrapper around `host({ method, args })`;
//! the Rust dispatch here routes to the shared [`WorkspaceApi`]. Caller
//! attribution (parent auto-subscribe on `create`, SUB-1 sender watch on
//! `send`/`sendToTask`, depth guard on `create`/`wakeOrCreate`, and the
//! `-32603` gate on `reportToParent`/`requestDiscussion`/`reportBlocker`) is
//! threaded through the `caller_agent_id` argument that WSAPI-2 already
//! carries on the MCP seam.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use intent_core::config::{DEFAULT_MAX_TOP_LEVEL_AGENTS, MAX_DELEGATION_DEPTH_LIMIT};
use intent_core::settings_file::AgentFeaturesSettings;
use intent_core::{
    model::{AgentDelegateInput, AgentWakeCreateOptions, BatchTaskEntry},
    placement::AgentPlacement,
    AgentCreateExtra, AgentId, AgentStatus, AgentWakeOrCreateInput, Error, MessageOrigin, NoteId,
    WorkspaceApi, WorkspaceId, MAX_DELEGATION_DEPTH,
};
use serde_json::{json, Value};

use super::{
    map_err, opt_bool, opt_str, opt_vec_str, req_str, strip_agent_hidden_fields, EvalBudget,
};

/// SUB-1 blurb surfaced by `send` / `sendToTask` when the sender is auto-
/// subscribed to the target's completion (parity with the TS `SendMessageTool`
/// and the identical constant in `dispatch.rs`).
const SENDER_WATCH_NOTIFICATION: &str = "You will be notified when the agent responds.";

/// Time held back from the `workspace_api` eval budget so a `send` /
/// `sendToTask` whose daemon-side delivery is still in flight returns its
/// explicit in-flight error before the transport aborts the eval
/// (intent-hq/intent#5387). Capped at half the remaining budget so a
/// compressed test budget still leaves a real wait.
const SEND_WAIT_MARGIN: Duration = Duration::from_secs(2);

/// How long a `send` / `sendToTask` binding waits for the daemon-side
/// delivery when `remaining` is left of the eval budget before returning
/// the in-flight error.
fn send_wait_ceiling(remaining: Duration) -> Duration {
    remaining.saturating_sub(SEND_WAIT_MARGIN.min(remaining / 2))
}

/// Whether a send that completed AFTER its binding already returned the
/// in-flight error ended in a non-delivery the caller never saw: the op's
/// `ok: false` / `success: false` shapes (e.g. `sendToTask` with no assignee)
/// or a single-pending-message refusal.
fn is_send_non_delivery(result: &Value) -> bool {
    result.get("ok").and_then(Value::as_bool) == Some(false)
        || result.get("success").and_then(Value::as_bool) == Some(false)
        || result.get("refused").and_then(Value::as_bool) == Some(true)
}

/// The bounded, content-free projection of a late non-delivery result for
/// the outcome log: outcome flags, the reason, and the pending id / queue
/// count of a refusal — never the refusal's `queue` (it carries previews of
/// every queued message, unrelated ones included) or any other payload.
fn late_non_delivery_outcome(result: &Value) -> Value {
    const KEYS: [&str; 7] = [
        "ok",
        "success",
        "delivered",
        "refused",
        "error",
        "pendingMessageId",
        "queueLength",
    ];
    let mut out = serde_json::Map::new();
    if let Some(obj) = result.as_object() {
        for key in KEYS {
            if let Some(v) = obj.get(key) {
                out.insert(key.to_string(), v.clone());
            }
        }
    }
    Value::Object(out)
}

/// The observable tail of a detached send (intent-hq/intent#5387): once the
/// binding's waiter is gone — it returned the in-flight error, or the host
/// future was dropped while it waited — nothing else sees the delivery's
/// outcome, so it is logged here under `send` (the pre-minted `messageId` /
/// task the error named) — a late failure is a WARN the operator can
/// correlate, not a silently dropped `Result`.
fn log_late_send_outcome(send: &str, elapsed_ms: u128, result: Result<Value, String>) {
    match result {
        Ok(result) if is_send_non_delivery(&result) => tracing::warn!(
            send,
            elapsed_ms,
            outcome = %late_non_delivery_outcome(&result),
            "agent send completed WITHOUT delivering after its binding stopped waiting"
        ),
        Ok(_) => tracing::info!(
            send,
            elapsed_ms,
            "agent send completed after its binding stopped waiting"
        ),
        Err(error) => tracing::warn!(
            send,
            elapsed_ms,
            %error,
            "agent send FAILED after its binding stopped waiting"
        ),
    }
}

/// Mint the durable message id for a `ws.agent.send` BEFORE the daemon-side
/// delivery starts (same `user-msg-<uuid>` shape the services layer mints),
/// so a timed-out send can name the id its queue entry / transcript row
/// carries.
pub(crate) fn new_send_message_id() -> String {
    format!("user-msg-{}", uuid::Uuid::new_v4())
}

/// The retired-caller guard `workspace_host_dispatch` applies to every other
/// frame, run here as the first step of a spawned send operation
/// (`RETIRED_SEND_METHODS`, intent-hq/intent#5387) so the store read cannot
/// be cancelled by the eval-timeout drop. `Err` carries the same retired
/// error the dispatch guard returns; the caller enqueues nothing after it.
async fn refuse_if_caller_retired(
    api: &Arc<dyn WorkspaceApi>,
    caller: Option<&AgentId>,
) -> Result<(), String> {
    if let Some(caller) = caller {
        if api.agent_is_retired(caller.clone()).await {
            return Err(crate::mcp_server::dispatch::retired_caller_error());
        }
    }
    Ok(())
}

/// Run the daemon-side half of a `send` / `sendToTask` on a spawned task so
/// dropping the host future (the eval-budget timeout in `intent-js` cancels
/// every pending `await`) cannot cancel the delivery mid-flight
/// (intent-hq/intent#5387). Waits at most [`send_wait_ceiling`] of the
/// eval's REMAINING budget for the result — earlier host frames in the same
/// eval already spent part of it; past that, returns `in_flight_error` (fed
/// the milliseconds waited) while the task keeps running to completion.
/// Outcome observation is attached at spawn time, independent of this
/// waiter's lifetime: the result travels over a oneshot, and when nobody is
/// left to receive it — the wait elapsed, or the host future holding the
/// receiver was dropped mid-wait — the spawned side itself hands it to
/// [`log_late_send_outcome`] under `send_label`.
///
/// The spawned task re-binds the request's task-local `Caller` (the calling
/// agent) so the service calls it makes reach the fail-closed capability
/// gates bound; a bare spawn would arrive unbound and be refused.
pub(crate) async fn spawn_send_within_budget<F>(
    eval_budget: EvalBudget,
    send_label: String,
    fut: F,
    in_flight_error: impl FnOnce(u128) -> String,
) -> Result<Value, String>
where
    F: std::future::Future<Output = Result<Value, String>> + Send + 'static,
{
    let wait = send_wait_ceiling(eval_budget.remaining());
    let started = Instant::now();
    let (tx, rx) = tokio::sync::oneshot::channel::<Result<Value, String>>();
    let op = match intent_core::current_caller() {
        Some(caller) => tokio::spawn(intent_core::with_caller(caller, fut)),
        None => tokio::spawn(fut),
    };
    tokio::spawn(async move {
        let result = match op.await {
            Ok(result) => result,
            Err(join_err) => Err(format!(
                "agent send task panicked or was cancelled: {join_err}"
            )),
        };
        if let Err(unobserved) = tx.send(result) {
            log_late_send_outcome(&send_label, started.elapsed().as_millis(), unobserved);
        }
    });
    match tokio::time::timeout(wait, rx).await {
        Ok(Ok(result)) => result,
        Ok(Err(_closed)) => Err("agent send task ended without a result".to_string()),
        Err(_elapsed) => Err(in_flight_error(wait.as_millis())),
    }
}

pub(crate) const PRELUDE: &str = r"
    globalThis.ws = globalThis.ws || {};
    ws.agent = {
        create: (name, message, opts) =>
            host({ method: 'agent.create', args: { name, message, ...(opts || {}) } }),
        delegate: (opts) => host({ method: 'agent.delegate', args: { ...(opts || {}) } }),
        send: (agentId, message, priority, messageMetadata) => {
            const opts = priority !== null && typeof priority === 'object' ? priority : { priority };
            return host({ method: 'agent.send', args: { agentId, message, messageMetadata, ...opts } });
        },
        sendToTask: (taskNoteId, message, priority, messageMetadata) => {
            const opts = priority !== null && typeof priority === 'object' ? priority : { priority };
            return host({ method: 'agent.sendToTask', args: { taskNoteId, message, messageMetadata, ...opts } });
        },
        subscribe: (eventTypes, opts) =>
            host({ method: 'agent.subscribe', args: { eventTypes, ...(opts || {}) } }),
        unsubscribe: (subscriptionId) =>
            host({ method: 'agent.unsubscribe', args: { subscriptionId } }),
        watch: (agentId) => host({ method: 'agent.watch', args: { agentId } }),
        unwatch: (subscriptionIdOrAgentId) => {
            const s = subscriptionIdOrAgentId == null ? '' : String(subscriptionIdOrAgentId);
            const args = s === '' ? {} : s.startsWith('agent-') ? { agentId: s } : { subscriptionId: s };
            return host({ method: 'agent.unwatch', args });
        },
        list: (optsOrIncludeCompleted) => {
            const o = optsOrIncludeCompleted;
            const args = o !== null && typeof o === 'object' ? { ...o } : { includeCompleted: o };
            return host({ method: 'agent.list', args });
        },
        listSpecialists: () => host({ method: 'agent.listSpecialists', args: {} }),
        status: (agentId) => host({ method: 'agent.status', args: { agentId } }),
        getQueue: (agentId) => host({ method: 'agent.getQueue', args: { agentId } }),
        removeQueuedMessage: (agentId, messageId) =>
            host({ method: 'agent.removeQueuedMessage', args: { agentId, messageId } }),
        diagnostics: (opts) =>
            host({ method: 'agent.diagnostics', args: { ...(opts || {}) } }),
        snapshot: () => host({ method: 'agent.snapshot', args: {} }),
        compact: (instructions) => host({ method: 'agent.compact', args: { instructions } }),
        wakeOrCreate: (taskNoteId, contextMessage, model, messageMetadata, reasoningEffort, options) =>
            host({ method: 'agent.wakeOrCreate', args: { taskNoteId, contextMessage, model, messageMetadata, reasoningEffort, options } }),
        readConversation: (agentId, opts) =>
            host({ method: 'agent.readConversation', args: { agentId, ...(opts || {}) } }),
        getMessageBlock: (agentId, messageId, blockId, opts) =>
            host({ method: 'agent.getMessageBlock', args: { agentId, messageId, blockId, ...(opts || {}) } }),
        summary: (agentId) => host({ method: 'agent.summary', args: { agentId } }),
        stop: (agentId, opts) =>
            host({ method: 'agent.stop', args: { agentId, ...(opts || {}) } }),
        delete: (agentId) => host({ method: 'agent.delete', args: { agentId } }),
        reportToParent: (report) =>
            host({ method: 'agent.reportToParent', args: { report } }),
        requestDiscussion: (reason) =>
            host({ method: 'agent.requestDiscussion', args: { reason } }),
        reportBlocker: (reason) =>
            host({ method: 'agent.reportBlocker', args: { reason } }),
        resolveBlocker: (reason) =>
            host({ method: 'agent.resolveBlocker', args: { reason } }),
        retire: (reason, ...extra) =>
            extra.length > 0
                ? Promise.reject(new Error('cannot retire: ws.agent.retire(reason?) takes at most one optional reason string and only retires the calling agent itself (not a target agent ID). To retire a finished/idle sub-agent, use ws.agent.retireChild(agentId, reason?) (or ws.agent.stop(agentId, { reason? }) to force-stop and retire a running one; use ws.agent.delete(agentId) only to remove it).'))
                : host({ method: 'agent.retire', args: { reason } }),
        retireChild: (agentId, reason, ...extra) =>
            extra.length > 0
                ? Promise.reject(new Error('cannot retireChild: ws.agent.retireChild(agentId, reason?) takes at most two arguments (agentId and an optional reason string).'))
                : host({ method: 'agent.retireChild', args: { agentId, reason } }),
    };
";

/// The experimental `ws.agent.machineModels` installer, added after
/// [`PRELUDE`] only where the backend serves `remoteMachines.models`
/// (`remoteMachineModels: 1`); elsewhere the binding is absent. Takes
/// `(nodeId?, { provider?, model? }?)` or the options object alone.
pub(crate) const MACHINE_MODELS_PRELUDE: &str = r"
    ws.agent.machineModels = (nodeId, opts) => {
        const o = nodeId !== null && typeof nodeId === 'object' ? nodeId : { ...(opts || {}), nodeId };
        return host({ method: 'agent.machineModels', args: { nodeId: o.nodeId, provider: o.provider, model: o.model } });
    };
";

/// The `ws.agent.requestDiscussion` / `ws.agent.reportBlocker` installer
/// lines inside [`PRELUDE`], removed when `agentFeatures.attentionRequests`
/// is off (a unit test guards that this segment still matches the prelude
/// verbatim).
pub(crate) const ATTENTION_PRELUDE_SEGMENT: &str = "        requestDiscussion: (reason) =>\n            host({ method: 'agent.requestDiscussion', args: { reason } }),\n        reportBlocker: (reason) =>\n            host({ method: 'agent.reportBlocker', args: { reason } }),\n        resolveBlocker: (reason) =>\n            host({ method: 'agent.resolveBlocker', args: { reason } }),\n";

/// The `ws.agent.retire` installer lines inside [`PRELUDE`], removed when
/// `agentFeatures.peerAgents` is explicitly off (a unit test guards that
/// this segment still matches the prelude verbatim).
pub(crate) const RETIRE_PRELUDE_SEGMENT: &str = "        retire: (reason, ...extra) =>\n            extra.length > 0\n                ? Promise.reject(new Error('cannot retire: ws.agent.retire(reason?) takes at most one optional reason string and only retires the calling agent itself (not a target agent ID). To retire a finished/idle sub-agent, use ws.agent.retireChild(agentId, reason?) (or ws.agent.stop(agentId, { reason? }) to force-stop and retire a running one; use ws.agent.delete(agentId) only to remove it).'))\n                : host({ method: 'agent.retire', args: { reason } }),\n";

/// Feature-aware `ws.agent` prelude: with `agentFeatures.attentionRequests`
/// off the attention-request and recovery installers are omitted, and with
/// `agentFeatures.peerAgents` off the `retire` installer is omitted, so agent
/// code touching them fails with a clear `not a function` `TypeError`. Every other
/// `ws.agent.*` method (including `reportToParent`) stays un-gated. With
/// both toggles on this borrows [`PRELUDE`] byte-identically.
pub(crate) fn prelude_for(features: &AgentFeaturesSettings) -> Cow<'static, str> {
    if features.attention_requests && features.peer_agents {
        return Cow::Borrowed(PRELUDE);
    }
    let mut js = PRELUDE.to_string();
    if !features.attention_requests {
        js = js.replacen(ATTENTION_PRELUDE_SEGMENT, "", 1);
    }
    if !features.peer_agents {
        js = js.replacen(RETIRE_PRELUDE_SEGMENT, "", 1);
    }
    Cow::Owned(js)
}

/// Every `ws.agent.*` result passes through
/// [`strip_agent_hidden_fields`] (see `bindings/mod.rs`): the agent must never
/// read the user's `notificationsMuted` preference. `eval_budget` is the
/// caller's `workspace_api` wall-clock budget; `send` / `sendToTask` bound
/// their wait on the daemon-side delivery by it (intent-hq/intent#5387).
pub(crate) async fn dispatch(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    eval_budget: EvalBudget,
    method: &str,
    args: &Value,
) -> Result<Value, String> {
    // No caller re-scope here: the host binds the frame's agent as the
    // ambient caller for every binding, hooks included.
    let mut out = dispatch_inner(api, ws, caller, eval_budget, method, args).await?;
    strip_agent_hidden_fields(&mut out);
    Ok(out)
}

async fn dispatch_inner(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    eval_budget: EvalBudget,
    method: &str,
    args: &Value,
) -> Result<Value, String> {
    match method {
        "create" => create(api, ws, caller, args).await,
        "delegate" => delegate(api, ws, caller, args).await,
        "send" => send(api, ws, caller, eval_budget, args).await,
        "sendToTask" => send_to_task(api, ws, caller, eval_budget, args).await,
        "subscribe" => subscribe(api, ws, caller, args).await,
        "unsubscribe" => unsubscribe(api, ws, args).await,
        "watch" => watch(api, ws, caller, args).await,
        "unwatch" => unwatch(api, ws, caller, args).await,
        "list" => list(api, ws, args).await,
        "listSpecialists" => list_specialists(api, ws).await,
        "machineModels" => machine_models(api, ws, args).await,
        "status" => status(api, ws, caller, args).await,
        "getQueue" => get_queue(api, ws, caller, args).await,
        "removeQueuedMessage" => remove_queued_message(api, ws, caller, args).await,
        "diagnostics" => diagnostics(api, ws, args).await,
        "snapshot" => snapshot(api, ws, caller).await,
        "compact" => compact(api, ws, caller, args).await,
        "wakeOrCreate" => wake_or_create(api, ws, caller, args).await,
        "readConversation" => read_conversation(api, ws, args).await,
        "getMessageBlock" => get_message_block(api, ws, args).await,
        "summary" => summary(api, ws, args).await,
        "reportToParent" => report_to_parent(api, ws, caller, args).await,
        "requestDiscussion" => request_attention(api, ws, caller, "discussion", args).await,
        "reportBlocker" => request_attention(api, ws, caller, "blocker", args).await,
        "resolveBlocker" => {
            let reason = req_str(args, "reason").map_err(|_| "reason is required".to_string())?;
            let v = api
                .agent_resolve_blocker(ws.clone(), reason, caller.cloned())
                .await
                .map_err(map_err)?;
            Ok(merge_ok(v))
        }
        "retire" => retire(api, ws, caller, args).await,
        "retireChild" => retire_child(api, ws, caller, args).await,
        "stop" => end_descendant(api, ws, caller, args, false).await,
        "delete" => end_descendant(api, ws, caller, args, true).await,
        other => Err(format!("host: unknown method `agent.{other}`")),
    }
}

/// `ws.agent.machineModels`: the backend's `remoteMachines.models` for
/// this workspace's agent, in process. Refused as unknown where the backend
/// does not serve it.
async fn machine_models(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    if !api.remote_machines_capability() {
        return Err("host: unknown method `agent.machineModels`".to_string());
    }
    let mut params = serde_json::Map::new();
    for key in ["nodeId", "provider", "model"] {
        match args.get(key) {
            None | Some(Value::Null) => {}
            Some(Value::String(value)) => {
                params.insert(key.to_owned(), Value::String(value.clone()));
            }
            Some(_) => return Err(format!("{key} must be a string")),
        }
    }
    api.agent_machine_models(ws.clone(), Value::Object(params))
        .await
        .map_err(map_err)
}

/// The optional `placement` argument: absent means a local agent; `null`
/// and anything that is not a valid placement object are rejected.
fn placement_arg(args: &Value) -> Result<Option<AgentPlacement>, String> {
    match args.get("placement") {
        None => Ok(None),
        Some(Value::Null) => Err(
            "placement must be an object such as { target: \"remote\", os: \"macos\" }; omit it for a local agent".to_string(),
        ),
        Some(value) => serde_json::from_value(value.clone())
            .map(Some)
            .map_err(|e| format!("invalid placement: {e}")),
    }
}

/// The optional `isolated` argument: a boolean; `null` reads as omitted.
fn isolated_arg(args: &Value) -> Result<Option<bool>, String> {
    match args.get("isolated") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(isolated)) => Ok(Some(*isolated)),
        Some(other) => Err(format!("isolated must be true or false, got: {other}")),
    }
}

/// `ws.agent.create` options (beside `name` and `message`).
const CREATE_OPTIONS: &[&str] = &[
    "name",
    "message",
    "model",
    "specialist",
    "provider",
    "reasoningEffort",
    "taskNoteId",
    "isBackground",
    "behaviorPrompt",
    "idempotencyKey",
    "messageMetadata",
    "topLevel",
    "placement",
    "isolated",
];

/// `ws.agent.delegate` options.
const DELEGATE_OPTIONS: &[&str] = &[
    "taskNoteId",
    "noteId",
    "taskText",
    "agentInstructions",
    "specialist",
    "model",
    "provider",
    "reasoningEffort",
    "behaviorPrompt",
    "waitMode",
    "skipAutoCommit",
    "isolation",
    "force",
    "placement",
    "isolated",
    "tasks",
    "greedy",
];

/// `ws.agent.wakeOrCreate` `options.create` members.
const WAKE_CREATE_OPTIONS: &[&str] = &[
    "name",
    "specialist",
    "provider",
    "agentType",
    "model",
    "reasoningEffort",
    "contextReferences",
    "metadata",
    "skipAutoCommit",
    "placement",
    "isolated",
];

/// Refuse a misplaced `placement` member or an unknown option, so a typo
/// fails instead of being ignored.
fn check_options(args: &Value, what: &str, accepted: &[&str]) -> Result<(), String> {
    match args.as_object() {
        Some(map) => intent_core::placement::check_option_keys(map, what, accepted),
        None => Ok(()),
    }
}

/// Where an agent runs, for a create result: `{ target: "local" }` on this
/// backend, else the placement target with the machine's id and name. A
/// placed agent with no machine bound (a cloud sandbox starting or gone)
/// reports its target alone, never `local`.
async fn runs_on(api: &Arc<dyn WorkspaceApi>, ws: &WorkspaceId, agent_id: &str) -> Option<Value> {
    let agent = api
        .agent_get(AgentId::from(agent_id), Some(ws.clone()))
        .await
        .ok()?;
    let placed = agent
        .placement
        .as_ref()
        .filter(|p| !p.runs_on_backend().unwrap_or(false));
    let target = match placed {
        Some(p) if p.is_cloud() => "e2b",
        Some(_) => "remote",
        None if agent.node_id.is_some() => "remote",
        None => return Some(json!({ "target": "local" })),
    };
    let mut where_ = json!({ "target": target });
    if let Some(node_id) = agent.node_id {
        where_["nodeId"] = json!(node_id);
        where_["nodeName"] = json!(agent.node_name);
    }
    Some(where_)
}

/// Add `runsOn` to a result (and to each started batch entry) that names a
/// created or woken agent.
async fn add_runs_on(api: &Arc<dyn WorkspaceApi>, ws: &WorkspaceId, out: &mut Value) {
    if let Some(id) = out
        .get("agentId")
        .and_then(Value::as_str)
        .map(str::to_string)
    {
        if let Some(where_) = runs_on(api, ws, &id).await {
            out["runsOn"] = where_;
        }
    }
    if let Some(entries) = out.get_mut("tasks").and_then(Value::as_array_mut) {
        for entry in entries {
            if let Some(id) = entry
                .get("agentId")
                .and_then(Value::as_str)
                .map(str::to_string)
            {
                if let Some(where_) = runs_on(api, ws, &id).await {
                    entry["runsOn"] = where_;
                }
            }
        }
    }
}

/// Copy a remote launch's notice and node into a binding result.
fn remote_fields(created: &Value, out: &mut Value) {
    let Some(out) = out.as_object_mut() else {
        return;
    };
    if let Some(notice) = created.get("notice").filter(|v| v.is_string()) {
        out.insert("notice".to_string(), notice.clone());
    }
    let agent = created.get("agent").unwrap_or(created);
    for key in ["nodeId", "nodeName"] {
        if let Some(value) = agent.get(key).filter(|v| v.is_string()) {
            out.insert(key.to_string(), value.clone());
        }
    }
}

async fn create(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    check_options(args, "ws.agent.create", CREATE_OPTIONS)?;
    if opt_bool(args, "topLevel").unwrap_or(false) {
        return create_top_level(api, ws, caller, args).await;
    }
    let name = req_str(args, "name").map_err(|_| "name is required".to_string())?;
    let initial_message =
        req_str(args, "message").map_err(|_| "message is required".to_string())?;
    let mut caller_depth: i64 = 0;
    if let Some(c) = caller {
        let max_depth = max_delegation_depth(api).await;
        if let Ok(caller_lite) = api.agent_get(c.clone(), Some(ws.clone())).await {
            caller_depth = caller_lite.metadata.delegation_depth.unwrap_or(0);
        }
        if caller_depth >= max_depth {
            return Err(format!(
                "Cannot create sub-agent: maximum delegation depth ({max_depth}) reached. You are at depth {caller_depth}. Please complete this task directly instead of delegating further."
            ));
        }
    }
    let task_note_id = opt_str(args, "taskNoteId");
    let is_background = opt_bool(args, "isBackground").unwrap_or(true);
    let mut metadata = serde_json::Map::new();
    metadata.insert(
        "initialMessage".to_string(),
        Value::String(initial_message.clone()),
    );
    metadata.insert("isBackground".to_string(), Value::Bool(is_background));
    if let Some(c) = caller {
        metadata.insert(
            "createdByAgentId".to_string(),
            Value::String(c.as_str().to_string()),
        );
        metadata.insert("delegationDepth".to_string(), Value::from(caller_depth + 1));
    }
    if let Some(bp) = opt_str(args, "behaviorPrompt") {
        metadata.insert("behaviorPrompt".to_string(), Value::String(bp));
    }
    if let Some(tn) = &task_note_id {
        metadata.insert("taskNoteId".to_string(), Value::String(tn.clone()));
    }
    let extra = AgentCreateExtra {
        metadata: Some(Value::Object(metadata)),
        is_background: Some(is_background),
        provider: opt_str(args, "provider"),
        reasoning_effort: opt_str(args, "reasoningEffort"),
        placement: placement_arg(args)?,
        isolated: isolated_arg(args)?,
        ..AgentCreateExtra::default()
    };
    let created = api
        .agent_create(
            ws.clone(),
            Some(name),
            opt_str(args, "model"),
            opt_str(args, "specialist"),
            caller.cloned(),
            opt_str(args, "idempotencyKey").or_else(|| Some(uuid::Uuid::new_v4().to_string())),
            extra,
        )
        .await
        .map_err(map_err)?;
    let agent_id = created["agent"]["id"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    let agent_name = created["agent"]["name"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    if let Some(tn) = task_note_id {
        // `ws.agent.create` with a taskNoteId is an explicit "create and
        // assign in one step" — keep the assignment best-effort and
        // unguarded (`force`) as before; the occupancy guard applies to
        // `agent.delegate` / `task.assignAgent`.
        let _ = api
            .assign_agent(
                ws.clone(),
                NoteId::from_string(tn),
                agent_id.clone(),
                Some(true),
            )
            .await;
    }
    let child = AgentId::from(agent_id.as_str());
    // Auto-subscribe caller to child completion (AS-5) — parity with the
    // WSAPI-2 `create_agent` tool path in `dispatch.rs`. Failure is
    // non-fatal (the child still runs) but is logged so SUB/AS drops are
    // diagnosable in production.
    let mut subscription_id: Option<String> = None;
    if let Some(c) = caller {
        match api
            .agent_watch_completion(ws.clone(), c.clone(), child.clone())
            .await
        {
            Ok(v) => {
                subscription_id = v
                    .get("subscriptionId")
                    .and_then(Value::as_str)
                    .map(String::from);
            }
            Err(e) => {
                tracing::warn!(agent = %agent_id, error = %e, "agent.create: failed to register completion watch");
            }
        }
    }
    // Deliver the initial message so the child actually starts its first
    // turn — parity with the WSAPI-2 path. Failure is non-fatal (the
    // session already exists) but is logged. The service names the caller
    // as the sender (`attribute_turn_sender`).
    let kickoff_metadata = explicit_metadata(args);
    if let Err(e) = api
        .agent_send_message(
            ws.clone(),
            child,
            initial_message,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            kickoff_metadata,
            MessageOrigin::Automatic,
        )
        .await
    {
        tracing::warn!(agent = %agent_id, error = %e, "agent.create: failed to start child turn");
    }
    let mut out = json!({
        "ok": true,
        "id": agent_id,
        "agentId": agent_id,
        "name": agent_name,
        "subscriptionId": subscription_id,
    });
    super::insert_agent_links(ws.as_str(), &mut out);
    remote_fields(&created, &mut out);
    add_runs_on(api, ws, &mut out).await;
    Ok(out)
}

/// Maximum sub-agent delegation depth, read live from `agents.maxDelegationDepth`
/// with [`MAX_DELEGATION_DEPTH`] as the fallback when the settings read fails or
/// returns an out-of-range value. `settings.get` normalizes number settings to
/// the float wire shape (e.g. `2.0`), so the value is read as `f64` — `as_i64`
/// would return `None` for floats and silently ignore user overrides.
#[expect(clippy::cast_possible_truncation)]
async fn max_delegation_depth(api: &Arc<dyn WorkspaceApi>) -> i64 {
    api.settings_get("agents.maxDelegationDepth".to_string())
        .await
        .ok()
        .and_then(|v| v.get("value").and_then(Value::as_f64))
        .filter(|n| {
            n.is_finite()
                && *n >= 0.0
                && *n <= f64::from(MAX_DELEGATION_DEPTH_LIMIT)
                && n.fract() == 0.0
        })
        .map_or(MAX_DELEGATION_DEPTH, |n| n as i64)
}

/// Cap on live top-level agents for `ws.agent.create({ topLevel: true })`,
/// read from `agents.maxTopLevelAgents` (settings) with the compiled default
/// as the fallback when the settings read fails. `settings.get` normalizes
/// number settings to the float wire shape (e.g. `20.0`), so the value is
/// read as `f64` — `as_u64` would return `None` for floats and silently
/// ignore user overrides.
#[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
async fn max_top_level_agents(api: &Arc<dyn WorkspaceApi>) -> u64 {
    api.settings_get("agents.maxTopLevelAgents".to_string())
        .await
        .ok()
        .and_then(|v| v.get("value").and_then(Value::as_f64))
        .filter(|n| n.is_finite() && *n >= 0.0)
        .map_or(u64::from(DEFAULT_MAX_TOP_LEVEL_AGENTS), |n| n as u64)
}

/// Live (non-deleted, non-retired) TOP-LEVEL (depth-0, parentless) agents in
/// the workspace — the population `agents.maxTopLevelAgents` caps on the
/// top-level-create path. Depth is read like the `create` depth guard:
/// session `delegationDepth` metadata, absent reads as 0; parentless is
/// required so a child row with scrubbed metadata never counts.
fn count_live_top_level(agents: &[intent_core::AgentLite]) -> u64 {
    agents
        .iter()
        .filter(|a| {
            a.status != AgentStatus::Deleted
                && a.retired_at.is_none()
                && a.parent_agent_id.is_none()
                && a.metadata.delegation_depth.unwrap_or(0) == 0
        })
        .count() as u64
}

/// The daemon-prepended sponsor preamble on a spawned peer's initial
/// message: names the sponsor, states the peer's independent co-equal
/// standing (no reporting obligation — `reportToParent` does not apply),
/// and points at `ws.agent.list` / `ws.agent.send` for team coordination.
fn sponsor_preamble(sponsor_id: &AgentId, sponsor_name: Option<&str>) -> String {
    let sponsor = match sponsor_name {
        Some(n) => format!("{n} ({})", sponsor_id.as_str()),
        None => sponsor_id.as_str().to_string(),
    };
    format!(
        "[You were spawned as an independent top-level agent by {sponsor} (your sponsor). \
         You are a co-equal peer, not a sub-agent: you have no parent and no obligation to \
         report progress or status to your sponsor — `ws.agent.reportToParent` does not \
         apply to you. Use `ws.agent.list` to discover the other agents in this workspace \
         and `ws.agent.send` to reach them.]\n\n"
    )
}

/// `ws.agent.create({ topLevel: true })`: create an INDEPENDENT top-level
/// agent — depth 0, no `parentAgentId`, no `createdByAgentId`, no
/// auto-subscribe of the caller — with metadata `sponsorAgentId` = caller
/// and the sponsor preamble prepended to the delivered initial message.
/// Top-level agents are FOREGROUND by default (`isBackground: false`).
/// Guarded by the `agents.maxTopLevelAgents` cap on live (non-deleted,
/// non-retired) top-level agents; the depth guard never applies (the new
/// agent is depth 0). Feature-gated behind `agentFeatures.peerAgents`
/// (arg-conditional at the dispatch layer) and restricted to FOREGROUND
/// TOP-LEVEL callers: sub-agents are denied at the dispatch layer, and
/// background callers are denied here by reading the caller's persisted
/// `isBackground` metadata. `taskNoteId` is rejected — task assignment
/// stays a delegation concept.
async fn create_top_level(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let caller = caller.ok_or_else(|| {
        "create with topLevel: true requires an agent caller identity".to_string()
    })?;
    let name = req_str(args, "name").map_err(|_| "name is required".to_string())?;
    let initial_message =
        req_str(args, "message").map_err(|_| "message is required".to_string())?;
    if opt_str(args, "taskNoteId").is_some() {
        return Err(
            "topLevel: true cannot be combined with taskNoteId — a top-level agent is \
             independent; use ws.agent.delegate (or create without topLevel) to assign a task"
                .to_string(),
        );
    }
    // Foreground-caller rule: only FOREGROUND top-level agents may create
    // independent top-level peers (parity with proposeSibling). The
    // sub-agent half of the rule is enforced at the dispatch layer; the
    // background half reads the caller's persisted `isBackground` metadata
    // here. FAIL CLOSED: a failed lookup must not skip the check — an
    // unavailable/deleted caller session cannot bypass the foreground-caller
    // restriction. The lookup also serves the sponsor name for the preamble
    // and kickoff attribution.
    let caller_lite = api
        .agent_get(caller.clone(), Some(ws.clone()))
        .await
        .map_err(|e| {
            format!(
                "create with topLevel: true could not verify the caller's session \
                 (required for the foreground-caller check): {}",
                map_err(e)
            )
        })?;
    if caller_lite.metadata.is_background {
        return Err(
            "create with topLevel: true is only available to foreground top-level agents — \
             background agents cannot create independent top-level agents; use ws.agent.create \
             or ws.agent.delegate to start sub-agents instead"
                .to_string(),
        );
    }
    // Runaway-spawn guard: reject when live top-level agents are already at
    // the `agents.maxTopLevelAgents` cap. Advisory (check-then-create, no
    // atomicity) — the cap bounds runaway loops, not a hard invariant.
    let cap = max_top_level_agents(api).await;
    let live = count_live_top_level(&api.agent_list(ws.clone()).await.map_err(map_err)?);
    if live >= cap {
        return Err(format!(
            "Cannot create top-level agent: the workspace already has {live} live top-level agents, at the `agents.maxTopLevelAgents` cap ({cap}). Retire or delete an agent, or raise the cap in settings."
        ));
    }
    let sponsor_name = Some(caller_lite.name);
    // Kickoff = daemon-prepended sponsor preamble, caller message after.
    // Persisted as `AgentSession.initial_message` (harvested from the
    // `metadata.initialMessage` create param; served by `agent.getSession`
    // only — off the AgentLite projection) AND delivered, so the stored
    // copy matches what the new agent actually received (parity with the
    // child-create path).
    let kickoff = format!(
        "{}{initial_message}",
        sponsor_preamble(caller, sponsor_name.as_deref())
    );
    let is_background = opt_bool(args, "isBackground").unwrap_or(false);
    let mut metadata = serde_json::Map::new();
    metadata.insert("initialMessage".to_string(), Value::String(kickoff.clone()));
    metadata.insert("isBackground".to_string(), Value::Bool(is_background));
    metadata.insert(
        "sponsorAgentId".to_string(),
        Value::String(caller.as_str().to_string()),
    );
    if let Some(bp) = opt_str(args, "behaviorPrompt") {
        metadata.insert("behaviorPrompt".to_string(), Value::String(bp));
    }
    let extra = AgentCreateExtra {
        metadata: Some(Value::Object(metadata)),
        is_background: Some(is_background),
        provider: opt_str(args, "provider"),
        reasoning_effort: opt_str(args, "reasoningEffort"),
        placement: placement_arg(args)?,
        isolated: isolated_arg(args)?,
        ..AgentCreateExtra::default()
    };
    // `parent_agent_id: None` is the independence seam: the new agent is
    // created exactly like a user-created top-level agent (depth 0,
    // parentless), so the depth guard, child-linkage suppressions and
    // `reportToParent` plumbing never see the sponsor.
    let created = api
        .agent_create(
            ws.clone(),
            Some(name),
            opt_str(args, "model"),
            opt_str(args, "specialist"),
            None,
            opt_str(args, "idempotencyKey").or_else(|| Some(uuid::Uuid::new_v4().to_string())),
            extra,
        )
        .await
        .map_err(map_err)?;
    let agent_id = created["agent"]["id"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    let agent_name = created["agent"]["name"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    // NO completion watch for the caller — top-level agents are
    // independent; the sponsor is not auto-woken when the agent finishes
    // (watch explicitly with `ws.agent.watch` if desired).
    //
    // Deliver the kickoff; the service names the caller as the sender, as
    // for other agent sends. Failure is non-fatal (the session exists).
    let kickoff_metadata = explicit_metadata(args);
    if let Err(e) = api
        .agent_send_message(
            ws.clone(),
            AgentId::from(agent_id.as_str()),
            kickoff,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            kickoff_metadata,
            MessageOrigin::Automatic,
        )
        .await
    {
        tracing::warn!(agent = %agent_id, error = %e, "agent.create(topLevel): failed to start agent turn");
    }
    let mut out = json!({
        "ok": true,
        "id": agent_id,
        "agentId": agent_id,
        "name": agent_name,
        "sponsorAgentId": caller.as_str(),
    });
    super::insert_agent_links(ws.as_str(), &mut out);
    remote_fields(&created, &mut out);
    add_runs_on(api, ws, &mut out).await;
    Ok(out)
}

async fn delegate(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    check_options(args, "ws.agent.delegate", DELEGATE_OPTIONS)?;
    let tasks = match args.get("tasks").and_then(Value::as_array) {
        Some(a) => {
            let mut entries: Vec<BatchTaskEntry> = Vec::with_capacity(a.len());
            for v in a {
                if let Some(message) = v
                    .as_object()
                    .and_then(intent_core::placement::misplaced_member)
                {
                    return Err(message);
                }
                match serde_json::from_value::<BatchTaskEntry>(v.clone()) {
                    Ok(entry) => entries.push(entry),
                    Err(_) => {
                        return Err(format!(
                            "tasks entries must be task note id strings or {{ taskNoteId, specialist?, model?, provider?, reasoningEffort?, placement?, isolated? }} objects, got: {v}"
                        ));
                    }
                }
            }
            Some(entries)
        }
        None => None,
    };
    let input = AgentDelegateInput {
        task_note_id: opt_str_strict(args, "taskNoteId")?.map(NoteId::from_string),
        note_id: opt_str_strict(args, "noteId")?.map(NoteId::from_string),
        task_text: opt_str_strict(args, "taskText")?,
        agent_instructions: opt_str_strict(args, "agentInstructions")?,
        specialist: opt_str(args, "specialist"),
        model: opt_str(args, "model"),
        provider: opt_str(args, "provider"),
        reasoning_effort: opt_str(args, "reasoningEffort"),
        behavior_prompt: opt_str(args, "behaviorPrompt"),
        wait_mode: opt_str(args, "waitMode"),
        skip_auto_commit: opt_bool(args, "skipAutoCommit"),
        isolation: opt_str(args, "isolation"),
        force: opt_bool(args, "force"),
        placement: placement_arg(args)?,
        isolated: isolated_arg(args)?,
        tasks,
        // Presence-sensitive: `greedy` is REMOVED and any supplied value
        // (even `null`) must reach the service layer for its rejection.
        greedy: args.get("greedy").map(Value::as_bool),
    };
    let v = api
        .agent_delegate(ws.clone(), input, caller.cloned())
        .await
        .map_err(map_err)?;
    let mut out = merge_ok(v);
    super::insert_agent_links(ws.as_str(), &mut out);
    if let Some(tasks) = out.get_mut("tasks").and_then(Value::as_array_mut) {
        for task in tasks {
            super::insert_agent_links(ws.as_str(), task);
        }
    }
    add_runs_on(api, ws, &mut out).await;
    Ok(out)
}

/// Resolve the effective delivery priority for `ws.agent.send` /
/// `ws.agent.sendToTask`. These MCP bindings deliver with INTERRUPT priority
/// by default: an omitted (or `null`) `priority` resolves to `"interrupt"`,
/// and the explicit `priority: "queue"` opt-out restores queue-if-busy
/// delivery by mapping to `"normal"` (any value other than `"interrupt"` is
/// non-interrupt at the service layer). Every other explicit value passes
/// through unchanged. Binding-local by design: the wire-level
/// `agent.sendMessage` / `agent.sendToTask` RPC defaults (FE front door,
/// automated deliveries) are untouched.
///
/// Agent steer (PROTOCOL §5.5 "Steering a running turn"): an omitted
/// priority is [`DEFAULT_PRIORITY`]; [`resolve_default_priority`] turns it
/// into `"steer"` for a busy steerable target, else `"interrupt"`.
fn effective_priority(args: &Value) -> Option<String> {
    match opt_str(args, "priority") {
        None => Some(DEFAULT_PRIORITY.to_string()),
        Some(p) if p == "queue" => Some("normal".to_string()),
        other => other,
    }
}

/// Binding-internal marker for an omitted `priority`; never sent to the
/// service layer.
const DEFAULT_PRIORITY: &str = "default";

/// Resolve [`DEFAULT_PRIORITY`] against the target's live state: steer a
/// busy steerable agent, interrupt anything else. `target` is `None` when
/// the binding cannot resolve it (a task without an assignee): interrupt.
fn resolve_default_priority(
    api: &Arc<dyn WorkspaceApi>,
    priority: Option<String>,
    target: Option<&AgentId>,
) -> Option<String> {
    if priority.as_deref() != Some(DEFAULT_PRIORITY) {
        return priority;
    }
    let steer = target.is_some_and(|agent| {
        api.agent_is_busy(agent.clone()) && api.agent_is_steerable(agent.clone())
    });
    Some(if steer { "steer" } else { "interrupt" }.to_string())
}

/// Whether a default-priority steer lost a race with the provider process
/// stopping: the binding then retries as an interrupt.
fn is_steer_unsupported(error: &intent_core::Error) -> bool {
    matches!(error, intent_core::Error::SteerUnsupported { .. })
}

/// `ws.agent.send`. Guarded by the single-pending-message rule: when the
/// caller (an agent) already has a pending entry in the target's queue, the
/// send is refused with an `ok: false` result echoing the target's queue —
/// see [`pending_send_refusal`]. `replacePending: true` (options-object third
/// argument) turns the refusal into a replace: the new message is sent FIRST
/// and the pending entry retracted after ([`replace_pending_entry`]), so a
/// failed send never discards the pending entry — the replace is lossless,
/// with the replace outcome reported on the result. Success results carry a
/// top-level `delivery` outcome ([`delivery_outcome`]) so `ok: true` +
/// silently-queued is unambiguous even to a sender that only glances at
/// the result. A self-targeted send (`agentId` == the caller) is rejected by
/// the service layer's `reject_self_targeted_send` guard on the
/// daemon-stamped `fromAgentId` (intent-hq/intent#5669) — an error naming
/// `ws.agent.reportToParent` / notes as the alternative, before any state
/// change.
///
/// The ENTIRE daemon-side sequence — retired-caller read → pending guard
/// read → sender-name read → send → replace retraction → sender watch —
/// runs on a spawned task under a pre-minted `messageId`
/// ([`spawn_send_within_budget`], intent-hq/intent#5387): the eval-budget
/// timeout drops the host future, and any directly-awaited step would be
/// cancelled at whatever await it was parked on — the message never
/// reaching the queue. Nothing awaits before the spawn, in this function or
/// upstream of it: `workspace_host_dispatch` skips its own retired-caller
/// read for this method ([`super::RETIRED_SEND_METHODS`]) and
/// [`refuse_if_caller_retired`] runs it as the spawned task's first step.
/// When the delivery outlives [`send_wait_ceiling`] of the eval's REMAINING
/// budget, the binding returns an explicit error naming the in-flight
/// `messageId` as an UNCONFIRMED attempt — it may still land or fail late,
/// and [`log_late_send_outcome`] records which under that id — so the
/// caller checks `ws.agent.getQueue` / `ws.agent.status` for it instead of
/// re-sending blindly. A generic eval timeout on a LATER frame of the same
/// eval says nothing about a send that already returned: check the target's
/// queue for the `messageId` before re-sending.
async fn send(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    eval_budget: EvalBudget,
    args: &Value,
) -> Result<Value, String> {
    let agent_id_str = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    let message = req_str(args, "message").map_err(|_| "message is required".to_string())?;
    let agent_id = AgentId::from(agent_id_str.as_str());
    let replace_pending = opt_bool(args, "replacePending").unwrap_or(false);
    let priority = effective_priority(args);
    let message_id = new_send_message_id();
    let api = api.clone();
    let ws = ws.clone();
    let caller = caller.cloned();
    let args = args.clone();
    let in_flight_id = message_id.clone();
    let in_flight_target = agent_id_str.clone();
    let delivery = async move {
        refuse_if_caller_retired(&api, caller.as_ref()).await?;
        let mut pending_to_replace: Option<String> = None;
        if let Some(refusal) = pending_send_refusal(&api, &ws, caller.as_ref(), &agent_id).await {
            if !replace_pending {
                return Ok(refusal);
            }
            pending_to_replace = refusal
                .get("pendingMessageId")
                .and_then(Value::as_str)
                .map(str::to_string);
        }
        let metadata = explicit_metadata(&args);
        let defaulted = priority.as_deref() == Some(DEFAULT_PRIORITY);
        let priority = resolve_default_priority(&api, priority, Some(&agent_id));
        let attempt = |priority: Option<String>| {
            api.agent_send_message(
                ws.clone(),
                agent_id.clone(),
                message.clone(),
                Some(message_id.clone()),
                None,
                None,
                priority,
                None,
                None,
                None,
                metadata.clone(),
                MessageOrigin::Automatic,
            )
        };
        let mut result = match attempt(priority.clone()).await {
            Err(e) if defaulted && is_steer_unsupported(&e) => {
                attempt(Some("interrupt".to_string())).await
            }
            other => other,
        }
        .map_err(map_err)?;
        let mut replace_report: Option<Value> = None;
        if replace_pending {
            if let Some(caller) = caller.as_ref() {
                replace_report = Some(match &pending_to_replace {
                    Some(pid) => replace_pending_entry(&api, caller, &agent_id, pid).await,
                    None => json!({ "replaced": false, "replaceOutcome": "none" }),
                });
            }
        }
        if let Some(sub) = watch_sender(&api, &ws, caller.as_ref(), &agent_id).await {
            result["subscriptionId"] = json!(sub);
            result["message"] = json!(SENDER_WATCH_NOTIFICATION);
        }
        let mut out = merge_ok(result);
        if let Some(obj) = out.as_object_mut() {
            obj.insert("agentId".to_string(), json!(agent_id_str));
            obj.entry("messageId").or_insert_with(|| json!(message_id));
            if let Some(delivery) = delivery_outcome(obj) {
                obj.insert("delivery".to_string(), json!(delivery));
            }
            merge_replace_report(obj, replace_report);
        }
        Ok(out)
    };
    let send_label = format!("messageId {in_flight_id} to {in_flight_target}");
    spawn_send_within_budget(eval_budget, send_label, delivery, move |wait_ms| {
        format!(
            "agent.send to {in_flight_target} is still in flight after {wait_ms}ms (the eval budget's remaining time): the daemon has not confirmed delivery of messageId {in_flight_id}. The attempt was NOT cancelled and keeps running in the background, but its outcome is UNCONFIRMED — it may still land or fail late. Do NOT re-send blindly: check ws.agent.getQueue(\"{in_flight_target}\") (queued entry) or ws.agent.status(\"{in_flight_target}\") for that messageId first; if it never appears, the daemon log records the late outcome under messageId {in_flight_id}."
        )
    })
    .await
}

/// `ws.agent.sendToTask`. Same single-pending-message guard as [`send`],
/// applied against the task's assigned agent (resolution failures fall
/// through so the unguarded call surfaces its existing error/`ok: false`
/// shapes — e.g. "No agent assigned to task"), the same send-first
/// `replacePending` replace path, and the same top-level
/// `delivery` outcome on success ([`delivery_outcome`] — the op nests its
/// flags under `result`). The guard's target resolution
/// (`task.assigned_agents.first()`) deliberately mirrors
/// `agent_send_to_task_op` in `intent-services` — if the op's resolution
/// ever changes, this site must change with it or the guard checks the
/// wrong agent. The op re-resolves the assignee itself, so the retraction
/// only runs when the op's resolved `agentId` matches the guard's target;
/// a mid-call reassignment retracts nothing and reports
/// `replaceOutcome: "reassigned"`. An agent caller passing
/// `replacePending: true` always gets a replace report — the fall-through
/// paths report `replaceOutcome: "none"` rather than silently ignoring the
/// option. A task whose assignee is the caller is rejected by the op's
/// self-targeted guard (intent-hq/intent#5669), same as [`send`]. The
/// entire daemon-side sequence (retired-caller read → task
/// resolution → guard read → sender-name read → send → retraction → watch)
/// is spawned and budget-bounded exactly like [`send`]
/// (intent-hq/intent#5387) — nothing awaits before the spawn; the op mints
/// the message id itself, so the in-flight error (and the late-outcome log
/// line) names the task instead.
async fn send_to_task(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    eval_budget: EvalBudget,
    args: &Value,
) -> Result<Value, String> {
    let task_note_id =
        req_str(args, "taskNoteId").map_err(|_| "taskNoteId is required".to_string())?;
    let message = req_str(args, "message").map_err(|_| "message is required".to_string())?;
    let replace_pending = opt_bool(args, "replacePending").unwrap_or(false);
    let priority = effective_priority(args);
    let api = api.clone();
    let ws = ws.clone();
    let caller = caller.cloned();
    let args = args.clone();
    let in_flight_task = task_note_id.clone();
    let delivery = async move {
        refuse_if_caller_retired(&api, caller.as_ref()).await?;
        let mut guard_target: Option<AgentId> = None;
        let mut pending_to_replace: Option<String> = None;
        if caller.is_some() {
            if let Ok(task) = api
                .get_my_task(ws.clone(), NoteId::from_string(&task_note_id))
                .await
            {
                if let Some(target) = task.assigned_agents.first() {
                    if let Some(mut refusal) =
                        pending_send_refusal(&api, &ws, caller.as_ref(), target).await
                    {
                        if !replace_pending {
                            if let Some(obj) = refusal.as_object_mut() {
                                obj.insert("taskNoteId".to_string(), json!(task_note_id));
                            }
                            return Ok(refusal);
                        }
                        pending_to_replace = refusal
                            .get("pendingMessageId")
                            .and_then(Value::as_str)
                            .map(str::to_string);
                        guard_target = Some(target.clone());
                    }
                }
            }
        }
        let metadata = explicit_metadata(&args);
        let defaulted = priority.as_deref() == Some(DEFAULT_PRIORITY);
        let priority = if defaulted {
            // Same target resolution as the guard above and the op.
            let target = api
                .get_my_task(ws.clone(), NoteId::from_string(&task_note_id))
                .await
                .ok()
                .and_then(|task| task.assigned_agents.first().cloned());
            resolve_default_priority(&api, priority, target.as_ref())
        } else {
            priority
        };
        let attempt = |priority: Option<String>| {
            api.agent_send_to_task(
                ws.clone(),
                NoteId::from_string(&task_note_id),
                message.clone(),
                priority,
                metadata.clone(),
            )
        };
        let mut result = match attempt(priority.clone()).await {
            Err(e) if defaulted && is_steer_unsupported(&e) => {
                attempt(Some("interrupt".to_string())).await
            }
            other => other,
        }
        .map_err(map_err)?;
        let target = result
            .get("agentId")
            .and_then(Value::as_str)
            .map(AgentId::from);
        let mut replace_report: Option<Value> = None;
        if replace_pending {
            if let Some(caller_id) = caller.as_ref() {
                replace_report = Some(match (&pending_to_replace, &guard_target) {
                    (Some(pid), Some(gt)) if target.as_ref() == Some(gt) => {
                        replace_pending_entry(&api, caller_id, gt, pid).await
                    }
                    (Some(_), Some(_)) => {
                        // The op resolved a different assignee (or none) than the
                        // guard did — the pending entry sits in the old assignee's
                        // queue while the new message went elsewhere. Retract
                        // nothing and say so instead of reporting a false replace.
                        json!({ "replaced": false, "replaceOutcome": "reassigned" })
                    }
                    _ => json!({ "replaced": false, "replaceOutcome": "none" }),
                });
            }
        }
        if let Some(target) = target {
            if let Some(sub) = watch_sender(&api, &ws, caller.as_ref(), &target).await {
                result["subscriptionId"] = json!(sub);
                result["message"] = json!(SENDER_WATCH_NOTIFICATION);
            }
        }
        let mut out = merge_ok(result);
        if let Some(obj) = out.as_object_mut() {
            obj.insert("taskNoteId".to_string(), json!(task_note_id));
            if let Some(delivery) = delivery_outcome(obj) {
                obj.insert("delivery".to_string(), json!(delivery));
            }
            merge_replace_report(obj, replace_report);
        }
        Ok(out)
    };
    let send_label = format!("sendToTask for task {in_flight_task}");
    spawn_send_within_budget(eval_budget, send_label, delivery, move |wait_ms| {
        format!(
            "agent.sendToTask for task {in_flight_task} is still in flight after {wait_ms}ms (the eval budget's remaining time): the daemon has not confirmed delivery to the assignee. The attempt was NOT cancelled and keeps running in the background, but its outcome is UNCONFIRMED — it may still land or fail late (e.g. no assignee). Do NOT re-send blindly: check the assignee's queue via ws.agent.getQueue (or ws.agent.status) for your message first; if it never appears, the daemon log records the late outcome for task {in_flight_task}."
        )
    })
    .await
}

async fn subscribe(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let event_types = opt_vec_str(args, "eventTypes").ok_or_else(|| {
        "eventTypes is required. Specify category wildcards like \"file:*\", \"task:*\" or specific types like \"file:changed\". Agent events are not subscribable — use ws.agent.watch(agentId) instead.".to_string()
    })?;
    if event_types.is_empty() {
        return Err(
            "eventTypes is required. Specify category wildcards like \"file:*\", \"task:*\" or specific types like \"file:changed\". Agent events are not subscribable — use ws.agent.watch(agentId) instead.".to_string(),
        );
    }
    let v = api
        .agent_subscribe(
            ws.clone(),
            caller.cloned(),
            event_types,
            opt_bool(args, "excludeSelf"),
            args.get("batchWindow").and_then(Value::as_i64),
        )
        .await
        .map_err(map_err)?;
    Ok(merge_ok(v))
}

async fn unsubscribe(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let subscription_id =
        req_str(args, "subscriptionId").map_err(|_| "subscriptionId is required".to_string())?;
    let _ = api
        .agent_unsubscribe(ws.clone(), subscription_id.clone())
        .await
        .map_err(map_err)?;
    Ok(json!({ "ok": true, "subscriptionId": subscription_id }))
}

/// `ws.agent.watch(agentId)` (monorepo#1229): explicit deliver-once
/// subscription to another agent's completion (idle with an empty pending
/// message queue, failed, deleted) with attention fan-out (blocker raised,
/// discussion requested) that does not consume the watch. Caller-only (the
/// front door has no wake target).
async fn watch(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let caller = caller.ok_or_else(|| "agent.watch is only available to agents".to_string())?;
    let agent_id_str = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    let v = api
        .agent_watch(
            ws.clone(),
            caller.clone(),
            AgentId::from(agent_id_str.as_str()),
        )
        .await
        .map_err(map_err)?;
    Ok(merge_ok(v))
}

/// `ws.agent.unwatch(subscriptionIdOrAgentId)` (monorepo#1229): remove one of
/// the caller's own watches, addressed by subscription id or watched agent id.
async fn unwatch(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let caller = caller.ok_or_else(|| "agent.unwatch is only available to agents".to_string())?;
    let subscription_id = opt_str(args, "subscriptionId").filter(|s| !s.is_empty());
    let target = opt_str(args, "agentId")
        .filter(|s| !s.is_empty())
        .map(|s| AgentId::from(s.as_str()));
    if subscription_id.is_none() && target.is_none() {
        return Err("subscriptionId or agentId is required".to_string());
    }
    let v = api
        .agent_unwatch(ws.clone(), caller.clone(), subscription_id, target)
        .await
        .map_err(map_err)?;
    Ok(merge_ok(v))
}

/// `ws.agent.list` scope filter: `"top-level"` keeps only rows with no
/// `parentAgentId`, `"subagents"` only rows with one.
///
/// `"subagents"` (and a bare `parentAgentId`) map onto the wire's
/// `agent.list { scope: "delegated", parentAgentId? }` (§5.5) — the
/// semantics match exactly (`parent_agent_id IS NOT NULL`, optionally
/// `= ?`), so the daemon filters SQL-side and the binding never loads the
/// full workspace list. `"top-level"` stays a client-side filter over the
/// default read: the binding's "no parent" is WIDER than the wire's
/// `topLevel` bin (which also excludes unparented background agents), and
/// the option names / semantics are frozen for callers.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum AgentListScope {
    TopLevel,
    Subagents,
}

/// Parsed `ws.agent.list` options (`{ includeCompleted?, scope?,
/// parentAgentId? }`; the JS wrapper maps the legacy bare-boolean form to
/// `{ includeCompleted }`).
#[derive(Debug)]
struct AgentListFilter {
    include_completed: bool,
    scope: Option<AgentListScope>,
    parent_agent_id: Option<String>,
}

/// Like `opt_str`, but rejects a present-but-non-string value instead of
/// silently ignoring it (a typo'd filter must not widen the result set).
fn opt_str_strict(args: &Value, key: &str) -> Result<Option<String>, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(other) => Err(format!("{key} must be a string, got: {other}")),
    }
}

fn parse_agent_list_filter(args: &Value) -> Result<AgentListFilter, String> {
    let scope = match opt_str_strict(args, "scope")?.as_deref() {
        None => None,
        Some("top-level") => Some(AgentListScope::TopLevel),
        Some("subagents") => Some(AgentListScope::Subagents),
        Some(other) => {
            return Err(format!(
                "invalid scope \"{other}\": valid values are \"top-level\" (agents with no parent) and \"subagents\" (agents with a parent)"
            ));
        }
    };
    let parent_agent_id = opt_str_strict(args, "parentAgentId")?;
    if scope == Some(AgentListScope::TopLevel) && parent_agent_id.is_some() {
        return Err(
            "parentAgentId cannot be combined with scope \"top-level\": top-level agents have no parent. Drop one of the two filters (parentAgentId alone already returns only that agent's sub-agents)."
                .to_string(),
        );
    }
    Ok(AgentListFilter {
        include_completed: opt_bool(args, "includeCompleted").unwrap_or(false),
        scope,
        parent_agent_id,
    })
}

impl AgentListFilter {
    /// Whether a row with this status/parent survives the filter. Terminal
    /// statuses mirror the `ws.app.agents.list` `includeCompleted` set:
    /// completed / error / deleted.
    fn retains(&self, status: AgentStatus, parent_agent_id: Option<&str>) -> bool {
        let terminal = matches!(
            status,
            AgentStatus::Completed | AgentStatus::Error | AgentStatus::Deleted
        );
        if terminal && !self.include_completed {
            return false;
        }
        match self.scope {
            Some(AgentListScope::TopLevel) if parent_agent_id.is_some() => return false,
            Some(AgentListScope::Subagents) if parent_agent_id.is_none() => return false,
            _ => {}
        }
        match &self.parent_agent_id {
            Some(p) => parent_agent_id == Some(p.as_str()),
            None => true,
        }
    }
}

async fn list(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let filter = parse_agent_list_filter(args)?;
    // Soft retire: both reads exclude retired sessions, so the agent-facing
    // list never shows them (the wire `includeRetired` escape hatch is
    // FE-only by design). A `subagents` / `parentAgentId` read is served
    // by the wire's SQL-side `delegated` scope (see [`AgentListScope`]);
    // the client-side `retains` pass below then only applies the status
    // filter (its parent predicates are already satisfied).
    let rows =
        if filter.scope == Some(AgentListScope::Subagents) || filter.parent_agent_id.is_some() {
            api.agent_list_scoped(
                ws.clone(),
                intent_core::AgentListRowScope::Delegated {
                    parent_agent_id: filter.parent_agent_id.as_deref().map(AgentId::from),
                    orphaned_only: false,
                },
            )
            .await
            .map_err(map_err)?
        } else {
            api.agent_list(ws.clone()).await.map_err(map_err)?
        };
    let rows: Vec<_> = rows
        .into_iter()
        .filter(|r| filter.retains(r.status, r.parent_agent_id.as_ref().map(AgentId::as_str)))
        .collect();
    let mut out = serde_json::to_value(rows).map_err(|e| e.to_string())?;
    if let Some(items) = out.as_array_mut() {
        for item in items {
            super::insert_agent_links(ws.as_str(), item);
        }
    }
    Ok(out)
}

/// `ws.agent.listSpecialists`: the current specialist catalog projected to a
/// compact dispatch-oriented shape — prompt bodies are deliberately dropped
/// (the purpose is model/specialist selection, not prompt inspection). The
/// loader runs at call time with the workspace's path so the project tier
/// (`.intent/specialists/`) applies. The dispatch variant of the list
/// resolves the `resolvedProvider`/`resolvedModel` preview per-specialist —
/// each row against the provider a no-`model` delegate of that specialist
/// would actually spawn on (its own pin first, else the settings default) —
/// matching the session-start specialist hints.
async fn list_specialists(api: &Arc<dyn WorkspaceApi>, ws: &WorkspaceId) -> Result<Value, String> {
    // Best-effort workspace path: a workspace without a checkout (e.g. chief)
    // simply gets no project tier.
    let workspace_path = api
        .get_workspace(ws.clone())
        .await
        .ok()
        .and_then(|w| w.effective_path().map(String::from));
    let result = api
        .specialist_list_dispatch(workspace_path)
        .await
        .map_err(map_err)?;
    let specialists = result
        .get("specialists")
        .and_then(Value::as_array)
        .ok_or_else(|| "specialist.list returned invalid shape".to_string())?;
    Ok(Value::Array(
        specialists.iter().map(project_specialist_row).collect(),
    ))
}

/// Project one resolved `SpecialistDef` into the compact
/// `ws.agent.listSpecialists` row: `{ id, name, description, hidden?,
/// aliases?, defaultModel?, modelOptions }`. `defaultModel` is
/// `{ provider, model, reasoningEffort? }` with bare `model`, pairing the
/// loader's `resolvedProvider`/`resolvedModel` preview fields (what a
/// no-`model` delegate would pin) plus its `resolvedReasoningEffort` (the
/// effort a no-`reasoningEffort` delegate would apply) when the loader
/// resolved one; the whole object is omitted when the loader omitted the
/// pair — resolution yielding the provider CLI default. `modelOptions`
/// entries keep the loader's normalized triple shape
/// `{ provider?, model, hint?, reasoningEffort? }` with bare `model`,
/// dropping an empty `hint`.
fn project_specialist_row(def: &Value) -> Value {
    let mut row = serde_json::Map::new();
    for key in ["id", "name", "description"] {
        row.insert(
            key.to_string(),
            def.get(key)
                .cloned()
                .unwrap_or(Value::String(String::new())),
        );
    }
    if def.get("hidden").and_then(Value::as_bool) == Some(true) {
        row.insert("hidden".to_string(), json!(true));
    }
    if let Some(aliases) = def.get("aliases").and_then(Value::as_array) {
        if !aliases.is_empty() {
            row.insert("aliases".to_string(), Value::Array(aliases.clone()));
        }
    }
    if let (Some(provider), Some(model)) = (
        def.get("resolvedProvider").and_then(Value::as_str),
        def.get("resolvedModel").and_then(Value::as_str),
    ) {
        let mut default_model = serde_json::Map::new();
        default_model.insert("provider".to_string(), json!(provider));
        default_model.insert("model".to_string(), json!(model));
        if let Some(effort) = def.get("resolvedReasoningEffort").and_then(Value::as_str) {
            default_model.insert("reasoningEffort".to_string(), json!(effort));
        }
        row.insert("defaultModel".to_string(), Value::Object(default_model));
    }
    let options: Vec<Value> = def
        .get("modelOptions")
        .and_then(Value::as_array)
        .map(|opts| {
            opts.iter()
                .filter_map(|opt| {
                    let model = opt.get("model").and_then(Value::as_str)?;
                    let mut out = serde_json::Map::new();
                    if let Some(provider) = opt.get("provider").and_then(Value::as_str) {
                        out.insert("provider".to_string(), json!(provider));
                    }
                    out.insert("model".to_string(), json!(model));
                    if let Some(hint) = opt
                        .get("hint")
                        .and_then(Value::as_str)
                        .filter(|h| !h.is_empty())
                    {
                        out.insert("hint".to_string(), json!(hint));
                    }
                    if let Some(effort) = opt.get("reasoningEffort").and_then(Value::as_str) {
                        out.insert("reasoningEffort".to_string(), json!(effort));
                    }
                    Some(Value::Object(out))
                })
                .collect()
        })
        .unwrap_or_default();
    row.insert("modelOptions".to_string(), Value::Array(options));
    Value::Object(row)
}

/// Soft-retire inertness on the agent-facing read surface: resolve the
/// target via `agent_get` (workspace-scoped) and reject retired sessions
/// with a clear "agent is retired" error. Shared by `status` / `summary` /
/// `getQueue` — the wire-level reads (`agent.get`, `agent.getConversation`)
/// deliberately still serve retired rows so the FE can render the preserved
/// conversation read-only, and so do the transcript reads below
/// ([`require_readable_transcript`]).
/// Retired transcript reads (`agentHandOff: 1`, PROTOCOL §5.5):
/// `readConversation` and `getMessageBlock` serve a retired agent of the
/// caller's workspace read-only, so a successor can read the conversation it
/// took over. The target must still resolve in this workspace.
async fn require_readable_transcript(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    agent_id: &AgentId,
) -> Result<(), String> {
    api.agent_get(agent_id.clone(), Some(ws.clone()))
        .await
        .map(|_| ())
        .map_err(map_err)
}

async fn require_active_target(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    agent_id: &AgentId,
) -> Result<intent_core::AgentLite, String> {
    let agent = api
        .agent_get(agent_id.clone(), Some(ws.clone()))
        .await
        .map_err(map_err)?;
    if agent.retired_at.is_some() {
        return Err(format!("agent {} is retired", agent_id.as_str()));
    }
    Ok(agent)
}

/// `ws.agent.status` merges the target's pending queue into the result
/// (`queue` + `queueLength`) — MCP-side only, the wire `AgentLite` shape used
/// by `agent.get`/`agent.list` is untouched. Queue entries use the
/// `getQueue` presentation (drain order, lifted attribution) with `content`
/// truncated to [`STATUS_QUEUE_PREVIEW_MAX_CHARS`] chars (`…` appended).
async fn status(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let agent_id_str = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    let agent_id = AgentId::from(agent_id_str.as_str());
    let agent = require_active_target(api, ws, &agent_id).await?;
    let mut out = serde_json::to_value(agent).map_err(|e| e.to_string())?;
    let (queue, count) = fetch_queue_with_count(api, ws, &agent_id).await?;
    let queue: Vec<Value> = if caller == Some(&agent_id) {
        Vec::new()
    } else {
        queue.into_iter().map(truncate_entry_content).collect()
    };
    if let Some(obj) = out.as_object_mut() {
        obj.insert("queueLength".to_string(), json!(count));
        obj.insert("queue".to_string(), Value::Array(queue));
        if caller == Some(&agent_id) {
            obj.insert(
                "queueNotice".to_string(),
                json!(intent_core::SELF_QUEUE_DELIVERY_MESSAGE),
            );
        }
    }
    super::insert_agent_links(ws.as_str(), &mut out);
    Ok(out)
}

/// `ws.agent.getQueue`: the target's full pending queue — every entry
/// regardless of sender — in actual drain order (next delivery first).
/// A recipient read returns a count and explains normal delivery instead.
async fn get_queue(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let agent_id_str = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    let agent_id = AgentId::from(agent_id_str.as_str());
    let _ = require_active_target(api, ws, &agent_id).await?;
    let (queue, count) = fetch_queue_with_count(api, ws, &agent_id).await?;
    if caller == Some(&agent_id) {
        return Ok(json!({
            "ok": false, "refused": true, "agentId": agent_id_str,
            "error": intent_core::SELF_QUEUE_DELIVERY_MESSAGE,
            "queueLength": count, "queue": [],
        }));
    }
    Ok(json!({
        "ok": true,
        "agentId": agent_id_str,
        "queueLength": queue.len(),
        "queue": queue,
    }))
}

/// `ws.agent.removeQueuedMessage`: retract the caller's OWN pending message
/// from the target's queue. Ownership-guarded in the service op — an entry
/// whose `messageMetadata.fromAgentId` is not the caller (another agent's
/// send, or a user/FE entry with no attribution) is rejected.
async fn remove_queued_message(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let agent_id_str = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    let message_id = req_str(args, "messageId").map_err(|_| "messageId is required".to_string())?;
    let caller = caller
        .ok_or_else(|| "removeQueuedMessage requires an agent caller identity".to_string())?;
    let agent_id = AgentId::from(agent_id_str.as_str());
    // Workspace scoping: same defense-in-depth as getQueue — the target must
    // resolve inside the caller's workspace before any queue mutation.
    let _ = api
        .agent_get(agent_id.clone(), Some(ws.clone()))
        .await
        .map_err(map_err)?;
    let v = api
        .agent_remove_queued_message_owned(agent_id, message_id.clone(), caller.clone())
        .await
        .map_err(map_err)?;
    let mut out = merge_ok(v);
    if let Some(obj) = out.as_object_mut() {
        obj.insert("agentId".to_string(), json!(agent_id_str));
    }
    Ok(out)
}

async fn diagnostics(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let agent_id = opt_str(args, "agentId").map(|s| AgentId::from(s.as_str()));
    let task_note_id = opt_str(args, "taskNoteId").map(NoteId::from_string);
    let stale = args.get("staleRespondingAfterMs").and_then(Value::as_i64);
    let v = api
        .agent_diagnostics(ws.clone(), agent_id, task_note_id, stale, None)
        .await
        .map_err(map_err)?;
    Ok(merge_ok(v))
}

/// `ws.agent.snapshot()` — the CALLER's own state digest (no target
/// argument; always self-scoped). Deliberately never gated by
/// `agentFeatures.stateSnapshot`: the toggle governs only the per-turn
/// prompt injection, the tool stays callable.
async fn snapshot(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
) -> Result<Value, String> {
    let caller = caller.ok_or_else(|| "snapshot requires an agent caller identity".to_string())?;
    api.agent_snapshot(ws.clone(), caller.clone())
        .await
        .map_err(map_err)
}

/// `ws.agent.compact(instructions?)` — compact the CALLER's own context when
/// its current turn ends (no target argument; always self-scoped).
async fn compact(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let caller = caller.ok_or_else(|| "compact requires an agent caller identity".to_string())?;
    let instructions = match args.get("instructions") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(_) => return Err("instructions must be a string".to_string()),
    };
    api.agent_compact_self(ws.clone(), caller.clone(), instructions)
        .await
        .map_err(map_err)
}

async fn wake_or_create(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let task_note_id =
        req_str(args, "taskNoteId").map_err(|_| "taskNoteId is required".to_string())?;
    let context_message =
        req_str(args, "contextMessage").map_err(|_| "contextMessage is required".to_string())?;
    if let Some(c) = caller {
        if let Ok(caller_lite) = api.agent_get(c.clone(), Some(ws.clone())).await {
            let max_depth = max_delegation_depth(api).await;
            let depth = caller_lite.metadata.delegation_depth.unwrap_or(0);
            if depth >= max_depth {
                return Err(format!(
                    "Cannot delegate task: maximum delegation depth ({max_depth}) reached. You are at depth {depth}. Please complete this task directly instead of delegating further."
                ));
            }
        }
    }
    // The service names the caller as the sender of the context message
    // (intent-hq/intent#3721, monorepo#1015), as for `send`.
    let message_metadata = explicit_metadata(args);
    // Optional sixth argument `{ create? }`: the public create options,
    // used only when a new agent is created.
    let create = match args.get("options") {
        None | Some(Value::Null) => None,
        Some(Value::Object(options)) => {
            if let Some(key) = options.keys().find(|k| k.as_str() != "create") {
                return Err(format!(
                    "wakeOrCreate options accept only `create`, not `{key}`"
                ));
            }
            match options.get("create") {
                None | Some(Value::Null) => None,
                Some(create) => {
                    check_options(create, "wakeOrCreate options.create", WAKE_CREATE_OPTIONS)?;
                    Some(
                        serde_json::from_value::<AgentWakeCreateOptions>(create.clone())
                            .map_err(|e| format!("invalid wakeOrCreate options.create: {e}"))?,
                    )
                }
            }
        }
        Some(_) => return Err("wakeOrCreate options must be an object".to_string()),
    };
    let v = api
        .agent_wake_or_create(
            ws.clone(),
            NoteId::from_string(&task_note_id),
            context_message,
            AgentWakeOrCreateInput {
                model: opt_str(args, "model"),
                reasoning_effort: opt_str(args, "reasoningEffort"),
                caller_agent_id: caller.cloned(),
                message_metadata,
                create,
                ..Default::default()
            },
        )
        .await
        .map_err(map_err)?;
    let mut out = merge_ok(v);
    if let Some(obj) = out.as_object_mut() {
        obj.insert("taskNoteId".to_string(), json!(task_note_id));
    }
    super::insert_agent_links(ws.as_str(), &mut out);
    add_runs_on(api, ws, &mut out).await;
    Ok(out)
}

async fn read_conversation(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let agent_id_str = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    let agent_id = AgentId::from(agent_id_str.as_str());
    require_readable_transcript(api, ws, &agent_id).await?;
    let last_n = args.get("lastN").and_then(Value::as_i64);
    let page_token = opt_str(args, "pageToken");
    // Slim projection (§5.5): agents get bounded tool/image bodies like every
    // other consumer since v8.0; full blocks are read on demand via
    // `agent.getMessageBlock`. The binding always opts into the in-progress
    // tail (monorepo#3647): a coordinator reading a mid-turn child sees the
    // in-flight turn's streamed blocks so far as a trailing
    // `inProgress: true` row instead of a transcript frozen at turn start.
    let v = api
        .agent_get_conversation(
            agent_id,
            last_n,
            Some(ws.clone()),
            page_token,
            None,
            None,
            Some(intent_core::ConversationProjection::Slim),
            true,
        )
        .await
        .map_err(map_err)?;
    Ok(v)
}

/// `ws.agent.getMessageBlock`: one content block of one persisted
/// message — the on-demand hydration counterpart of the slim
/// `readConversation` above. Block ids are the served identity (persisted
/// assistant ids and the synthetic `{messageId}:{index}` ids both resolve).
/// The block is capped like the router method (PROTOCOL §5.5 "Capped and
/// paged block reads"): a large body pages through the optional
/// `{ offset?, maxBytes? }` and the result's `nextOffset`.
async fn get_message_block(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let agent_id_str = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    let agent_id = AgentId::from(agent_id_str.as_str());
    require_readable_transcript(api, ws, &agent_id).await?;
    let message_id = req_str(args, "messageId").map_err(|_| "messageId is required".to_string())?;
    let block_id = req_str(args, "blockId").map_err(|_| "blockId is required".to_string())?;
    let page = message_block_page(args)?;
    api.agent_get_message_block(agent_id, message_id, block_id, Some(ws.clone()), page)
        .await
        .map_err(map_err)
}

/// Parse the optional `offset` / `maxBytes` paging options of
/// `ws.agent.getMessageBlock`; the same messages as the router reject
/// invalid values. Agents page in [`intent_core::AGENT_MESSAGE_BLOCK_MAX_BYTES`]
/// pieces: an absent / `null` `maxBytes` defaults to it and a larger one is
/// clamped down to it (the core cap still clamps small values up).
pub(crate) fn message_block_page(args: &Value) -> Result<intent_core::MessageBlockPage, String> {
    let int = |key: &str, min: u64, msg: &str| -> Result<Option<u64>, String> {
        match args.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => v
                .as_u64()
                .filter(|n| *n >= min)
                .map(Some)
                .ok_or_else(|| msg.to_string()),
        }
    };
    Ok(intent_core::MessageBlockPage {
        offset: int("offset", 0, "offset must be a non-negative integer")?,
        max_bytes: Some(
            int("maxBytes", 1, "maxBytes must be a positive integer")?
                .map_or(intent_core::AGENT_MESSAGE_BLOCK_MAX_BYTES, |b| {
                    b.min(intent_core::AGENT_MESSAGE_BLOCK_MAX_BYTES)
                }),
        ),
    })
}

async fn summary(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let agent_id_str = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    let agent_id = AgentId::from(agent_id_str.as_str());
    let _ = require_active_target(api, ws, &agent_id).await?;
    api.agent_summary(ws.clone(), agent_id)
        .await
        .map_err(map_err)
}

async fn report_to_parent(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let report = args
        .get("report")
        .cloned()
        .ok_or_else(|| "report is required".to_string())?;
    let v = api
        .agent_report_to_parent(ws.clone(), report, caller.cloned())
        .await
        .map_err(map_err)?;
    Ok(merge_ok(v))
}

/// Shared handler behind `ws.agent.requestDiscussion` (`kind = "discussion"`)
/// and `ws.agent.reportBlocker` (`kind = "blocker"`). Available to ALL agents
/// (delegated or not, with or without a linked task); `reason` is required.
async fn request_attention(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    kind: &str,
    args: &Value,
) -> Result<Value, String> {
    let reason = req_str(args, "reason").map_err(|_| "reason is required".to_string())?;
    let v = api
        .agent_request_attention(ws.clone(), kind.to_string(), reason, caller.cloned())
        .await
        .map_err(map_err)?;
    Ok(merge_ok(v))
}

fn looks_like_agent_id(trimmed: &str) -> bool {
    trimmed
        .get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("agent-"))
        && trimmed
            .get(6..)
            .is_some_and(|rest| uuid::Uuid::parse_str(rest).is_ok())
}

fn retire_agent_id_reason_error(reason: &str) -> String {
    format!(
        "cannot retire: reason \"{reason}\" looks like an agent ID. \
         ws.agent.retire(reason?) only retires the calling agent itself \
         (its argument is a reason string, not a target agent ID). \
         To retire a finished/idle sub-agent, use ws.agent.retireChild(agentId, reason?) \
         (or ws.agent.stop(agentId, {{ reason? }}) to force-stop and retire a running one; \
         use ws.agent.delete(agentId) only to remove it)."
    )
}

/// `ws.agent.retire`: SOFT-retire the CALLER's own agent session (no target
/// argument; always self-scoped — callers can never retire other agents).
/// Sets `retiredAt` via the `agent_retire` service op: the session row and
/// its full conversation survive (still searchable), but the session is
/// INERT — excluded from default `agent.list` reads, unreachable on the
/// agent-facing MCP surface, and nothing may start a turn on it — until the
/// user/FE-initiated `agent.restore` wire method clears the mark. TERMINAL
/// for the caller: nothing after the call runs. Emits `agent:retired`; the
/// optional `reason` rides the event payload and the log line — no new
/// persistence.
///
/// FAILS (invalid params, nothing mutated) while any descendant child agent
/// is still running a turn — the error names the active children; stop or
/// wait for them first. On success the caller's settled descendants are
/// cascade-retired with it (each with the full retire cleanup), and
/// restoring the caller later does NOT restore them.
///
/// Also FAILS (invalid params, nothing mutated) when the caller is the
/// workspace's last active top-level agent (no parent, not background, not
/// retired): an agent may not leave the workspace without a visible agent.
/// This holds from a background hook too: the call is always scoped as the
/// agent caller.
async fn retire(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let caller = caller.ok_or_else(|| "retire requires an agent caller identity".to_string())?;
    check_options(args, "ws.agent.retire", &["reason"])?;
    let reason = opt_str_strict(args, "reason")?;
    if let Some(trimmed) = reason.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        if looks_like_agent_id(trimmed) || trimmed == caller.as_str() {
            return Err(retire_agent_id_reason_error(trimmed));
        }
    }
    tracing::info!(
        agent = %caller,
        workspace = %ws,
        reason = reason.as_deref().unwrap_or("(none)"),
        "agent.retire: soft-retiring agent session"
    );
    // The service's last-top-level-agent guard keys on `Caller::Agent`; the
    // host binds the frame's agent around every binding, so a hook retire
    // reaches it as the owner (dispatch `owner_scope_tests`).
    let v = api
        .agent_retire(caller.clone(), Some(ws.clone()), reason.clone())
        .await
        .map_err(map_err)?;
    let mut out = merge_ok(v);
    if let Some(obj) = out.as_object_mut() {
        obj.insert("agentId".to_string(), json!(caller.as_str()));
        obj.insert("retired".to_string(), json!(true));
        if let Some(r) = reason {
            obj.insert("reason".to_string(), json!(r));
        }
    }
    Ok(out)
}

/// `ws.agent.retireChild(agentId, reason?)`: SOFT-retire one of the caller's
/// finished/idle sub-agents (direct or deeper) and its settled descendants,
/// preserving transcripts. Refused for self, non-descendants, or while the
/// target or any descendant is currently running a turn (points to
/// `ws.agent.stop` for running sub-agents). Available regardless of
/// `agentFeatures.peerAgents`.
async fn retire_child(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let caller =
        caller.ok_or_else(|| "agent.retireChild is only available to agents".to_string())?;
    check_options(args, "ws.agent.retireChild", &["agentId", "reason"])?;
    let target = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    if target.trim().is_empty() {
        return Err("agentId is required".to_string());
    }
    let reason = opt_str_strict(args, "reason")?;
    let v = api
        .agent_retire_child(
            ws.clone(),
            caller.clone(),
            AgentId::from(target.as_str()),
            reason.clone(),
        )
        .await
        .map_err(map_err)?;
    let mut out = merge_ok(v);
    if let Some(obj) = out.as_object_mut() {
        obj.insert("agentId".to_string(), json!(target));
        obj.insert("retired".to_string(), json!(true));
        if let Some(r) = reason {
            obj.insert("reason".to_string(), json!(r));
        }
    }
    Ok(out)
}

/// `ws.agent.stop(agentId, { reason? })` / `ws.agent.delete(agentId)`: end
/// one of the caller's own sub-agents (direct or deeper) and its whole
/// subtree, wherever they run (this backend, a remote machine or an E2B
/// sandbox). `stop` retires them (the user can restore them); `delete`
/// removes them. Refused for any agent that is not the caller's descendant.
async fn end_descendant(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
    delete: bool,
) -> Result<Value, String> {
    let verb = if delete { "delete" } else { "stop" };
    let caller = caller.ok_or_else(|| format!("agent.{verb} is only available to agents"))?;
    let accepted: &[&str] = if delete {
        &["agentId"]
    } else {
        &["agentId", "reason"]
    };
    check_options(args, &format!("ws.agent.{verb}"), accepted)?;
    let target = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    let reason = opt_str_strict(args, "reason")?;
    let v = api
        .agent_end_descendant(
            ws.clone(),
            caller.clone(),
            AgentId::from(target.as_str()),
            delete,
            reason,
        )
        .await
        .map_err(map_err)?;
    Ok(merge_ok(v))
}

/// An explicit non-null `messageMetadata` arg, if the caller supplied one,
/// minus machine-run wake markers. Sender attribution is not the caller's
/// to supply: the service stamps it over these fields from the bound
/// caller (`attribute_turn_sender`); `null` is treated as absent.
fn explicit_metadata(args: &Value) -> Option<Value> {
    args.get("messageMetadata")
        .filter(|v| !v.is_null())
        .cloned()
        .map(|mut md| {
            intent_core::script_monitor::strip_machine_wake_markers(&mut md);
            md
        })
}

/// SUB-1 sender auto-subscribe: register the caller→target completion watch
/// and surface the subscription id (parity with the identical helper on
/// `WorkspaceMcpServer::watch_completion_for_sender`).
async fn watch_sender(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    target: &AgentId,
) -> Option<String> {
    let caller = caller?;
    match api
        .agent_watch_completion_for_sender(ws.clone(), caller.clone(), target.clone())
        .await
    {
        Ok(v) => v
            .get("subscriptionId")
            .and_then(Value::as_str)
            .map(String::from),
        Err(e) => {
            tracing::warn!(target = %target.0, error = %e, "agent.send: failed to register sender completion watch");
            None
        }
    }
}

/// Max `content` chars per queue entry embedded in `ws.agent.status` (same
/// preview cap as the services-side `QUEUE_PREVIEW_MAX_CHARS` used by
/// `agent.diagnostics`).
const STATUS_QUEUE_PREVIEW_MAX_CHARS: usize = 200;

/// Fetch the target's queue via `agent.getQueue` (workspace-scoped) and
/// project it into the MCP presentation via [`present_queue`].
async fn fetch_presented_queue(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    agent_id: &AgentId,
) -> Result<Vec<Value>, String> {
    fetch_queue_with_count(api, ws, agent_id)
        .await
        .map(|(queue, _)| queue)
}

/// A self read returns a count even though the service omits its entries.
async fn fetch_queue_with_count(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    agent_id: &AgentId,
) -> Result<(Vec<Value>, u64), String> {
    let v = api
        .agent_get_queue(agent_id.clone(), Some(ws.clone()))
        .await
        .map_err(map_err)?;
    let raw = v
        .get("queue")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let count = v
        .get("queueLength")
        .and_then(Value::as_u64)
        .unwrap_or(raw.len() as u64);
    Ok((present_queue(raw), count))
}

/// Single-pending-message guard on `ws.agent.send` / `ws.agent.sendToTask`:
/// when the caller (an agent) already has a pending entry in the target's
/// queue, refuse the send instead of stacking a second one. Returns
/// `Some(refusal)` — a **successful** tool result with `ok: false`, the
/// unmissable `refused: true` discriminator, an `error` naming the rule,
/// target's presented queue (drain order, [`truncate_entry_content`]'d), the
/// caller's pending entry id, and the instruction to either keep the existing
/// entry or re-send one combined message with `replacePending: true` (which
/// lands at the end of the queue). Returns `None` when the guard does not apply: no agent
/// caller identity (user/FE-origin sends are never guarded), the queue could
/// not be fetched (fall through so the unguarded send surfaces its existing
/// error shapes — e.g. the monorepo#564 unknown-id `-32602`), or the caller
/// has no pending (non-editing) entry in the queue.
///
/// The guard is advisory hygiene, not a hard invariant: it is a
/// check-then-send without atomicity, so two concurrent sends from the same
/// caller can both observe no pending entry and both park (TOCTOU). The
/// queue registry lock lives in `Services`; consumers must not assume the
/// single-pending property is enforced.
pub(crate) async fn pending_send_refusal(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    target: &AgentId,
) -> Option<Value> {
    let caller = caller?;
    let queue = fetch_presented_queue(api, ws, target).await.ok()?;
    let pending_id = caller_pending_entry(&queue, caller)?.to_string();
    let queue_length = queue.len();
    let queue: Vec<Value> = queue.into_iter().map(truncate_entry_content).collect();
    Some(json!({
        "ok": false,
        "refused": true,
        "agentId": target.as_str(),
        "error": format!(
            "send refused: only one pending message per target is allowed, and you already have a pending message (id: {pending_id}) in this agent's queue"
        ),
        "pendingMessageId": pending_id,
        "queueLength": queue_length,
        "queue": queue,
        "instruction": "Only one pending message per target is allowed. Either keep your existing entry as-is, or re-send ONE message combining everything you want to say with `replacePending: true` in the options-object third argument — it sends the new message and retracts your pending entry in a single call (the entry is only removed after the new message is accepted, so nothing is lost if the send fails; the result reports `replaced`/`replaceOutcome`). Manual removeQueuedMessage + re-send still works but is NOT atomic (the pending entry is gone even if the re-send then fails). Either way the re-sent message lands at the END of the queue.",
    }))
}

/// Execute the `replacePending` retraction against the pending entry id
/// captured from a [`pending_send_refusal`] result, returning the
/// replace-report fragment merged into the send result by
/// [`merge_replace_report`]. Runs AFTER the new message was sent, so a
/// failed send never discards the pending entry. Retraction success →
/// `replaced: true` + `replacedMessageId`; `NotFound` (entry drained /
/// delivered between the guard check and the removal) → `replaced: false` +
/// `replaceOutcome: "drained"`; any other removal error (unexpected here —
/// the refusal already established the caller's ownership) is logged and
/// reported as `replaceOutcome: "error"` so an infrastructure failure never
/// masquerades as a drained race. The new message was sent either way, so
/// the caller never has to re-drive the sequence.
async fn replace_pending_entry(
    api: &Arc<dyn WorkspaceApi>,
    caller: &AgentId,
    target: &AgentId,
    pending_id: &str,
) -> Value {
    match api
        .agent_remove_queued_message_owned(target.clone(), pending_id.to_string(), caller.clone())
        .await
    {
        Ok(_) => json!({ "replaced": true, "replacedMessageId": pending_id }),
        Err(Error::NotFound(_)) => json!({ "replaced": false, "replaceOutcome": "drained" }),
        Err(e) => {
            tracing::warn!(target_agent = %target.0, message_id = %pending_id, error = %e, "agent.send: replacePending retraction failed");
            json!({ "replaced": false, "replaceOutcome": "error" })
        }
    }
}

/// Merge a [`replace_pending_entry`] report (or a fall-through
/// `replaceOutcome` fragment) into a send result. `replaced: true` carries
/// `replacedMessageId`; `replaced: false` carries `replaceOutcome`
/// (`"drained"` — the entry delivered before it could be retracted,
/// `"none"` — there was nothing to replace, `"reassigned"` — sendToTask
/// only: the task's assignee changed mid-call so the entry was left in the
/// old assignee's queue, or `"error"` — the retraction failed for a reason
/// other than the entry draining).
fn merge_replace_report(obj: &mut serde_json::Map<String, Value>, report: Option<Value>) {
    if let Some(Value::Object(report)) = report {
        for (k, v) in report {
            obj.insert(k, v);
        }
    }
}

/// Classify a successful send result into the top-level `delivery` outcome:
/// `"queued"` (parked in the target's queue: target busy / non-interrupt
/// send — but ALSO the indefinite parks, `quarantined: true` which drains
/// only after `agent.retry` and `archivedParked: true` which drains only on
/// unarchive; both carry `queued: true`, and the underlying flag stays in
/// the result for callers that need the distinction), or `"delivered"`
/// (driving a turn now). Returns `None` for non-success shapes (e.g.
/// sendToTask's `ok: false` "No agent assigned to task") — those keep their
/// existing fields with no `delivery` claim.
///
/// A `result` object, when present, takes PRECEDENCE over top-level flags
/// (not just a fallback): `sendToTask` nests the underlying send flags
/// under `result`, and plain `send` results never carry a `result` key.
/// Nested `result.success` is deliberately not re-checked — sound because
/// `agent_send_to_task_op` only nests success shapes (inner errors
/// propagate as `Err`, no-assignee returns a `result`-less `ok: false`).
///
/// `queued: false` alone is NOT proof a turn is being driven: the
/// no-`AgentManager` store-only fallback (`agent_send_message_op`) returns
/// `{ success: true, queued: false, messageId }` after only persisting the
/// row. Every turn-driving success from `AgentManager` carries a `turnId`,
/// so `"delivered"` is claimed only on that marker — plus the interrupt
/// dedup replay (`deduplicated: true`), which delivered nothing NEW on this
/// call but whose original delivery did run, so "the message reached the
/// target's turn" still holds. A persist-only success gets no `delivery`
/// claim rather than a false "delivered".
fn delivery_outcome(obj: &serde_json::Map<String, Value>) -> Option<&'static str> {
    let ok = obj.get("ok").and_then(Value::as_bool).unwrap_or(false)
        || obj.get("success").and_then(Value::as_bool).unwrap_or(false);
    if !ok {
        return None;
    }
    let flags = match obj.get("result") {
        Some(Value::Object(inner)) => inner,
        _ => obj,
    };
    let flag = |k: &str| flags.get(k).and_then(Value::as_bool).unwrap_or(false);
    if flag("queued") {
        Some("queued")
    } else if flags.get("turnId").is_some() || flag("deduplicated") {
        Some("delivered")
    } else {
        None
    }
}

/// The id of the caller's first pending entry in a presented queue
/// (`fromAgentId` attribution equals the caller), if any. Entries flagged
/// `editing: true` are SKIPPED — the drain skips them, so they are not
/// pending deliveries and must not block a send that would deliver now.
fn caller_pending_entry<'a>(queue: &'a [Value], caller: &AgentId) -> Option<&'a str> {
    queue.iter().find_map(|e| {
        let editing = e.get("editing").and_then(Value::as_bool).unwrap_or(false);
        (!editing && e.get("fromAgentId").and_then(Value::as_str) == Some(caller.as_str()))
            .then(|| e.get("id").and_then(Value::as_str))
            .flatten()
    })
}

/// Project raw `agent.getQueue` entries into the `ws.agent.getQueue` /
/// `ws.agent.status` presentation:
///
/// - **Drain order** — next delivery first: interrupt-priority entries (in
///   arrival order among themselves) ahead of normal FIFO entries. The stored
///   queue order already IS the drain order (interrupt sends park
///   front-of-queue), so this stable sort is a defensive normalization.
///   Entries with `editing: true` (skipped by the drain) are NOT excluded:
///   they sort to the end, explicitly flagged `editing: true`.
/// - **Attribution lifted top-level** — `fromAgentId?` / `fromAgentName?` are
///   surfaced from `messageMetadata` when present (absent for user/FE-origin
///   entries), the daemon-resolved `author` (an object or an explicit
///   `null`, never absent) is kept as-is, and the bulky `messageMetadata` /
///   `imageBlocks` / `fileBlocks` payloads are dropped.
/// - **`position` renumbered** to the presented order (0 = next delivery).
fn present_queue(raw: Vec<Value>) -> Vec<Value> {
    let mut entries = raw;
    entries.sort_by_key(|e| {
        let editing = e.get("editing").and_then(Value::as_bool).unwrap_or(false);
        let interrupt = e
            .get("interruptPriority")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        match (editing, interrupt) {
            (false, true) => 0u8,
            (false, false) => 1,
            (true, _) => 2,
        }
    });
    entries
        .into_iter()
        .enumerate()
        .map(|(i, e)| {
            let mut out = serde_json::Map::new();
            for key in ["id", "content", "queuedAt", "turnId", "author"] {
                if let Some(v) = e.get(key) {
                    out.insert(key.to_string(), v.clone());
                }
            }
            out.insert("position".to_string(), json!(i));
            for key in ["interruptPriority", "editing", "requeuedAfterFailure"] {
                if e.get(key).and_then(Value::as_bool).unwrap_or(false) {
                    out.insert(key.to_string(), Value::Bool(true));
                }
            }
            if let Some(md) = e.get("messageMetadata") {
                if let Some(from) = md.get("fromAgentId").and_then(Value::as_str) {
                    out.insert("fromAgentId".to_string(), json!(from));
                    if let Some(name) = md.get("fromAgentName").and_then(Value::as_str) {
                        out.insert("fromAgentName".to_string(), json!(name));
                    }
                }
            }
            Value::Object(out)
        })
        .collect()
}

/// Truncate a presented queue entry's `content` to
/// [`STATUS_QUEUE_PREVIEW_MAX_CHARS`] chars, appending `…` when truncated.
fn truncate_entry_content(mut entry: Value) -> Value {
    let truncated = entry
        .get("content")
        .and_then(Value::as_str)
        .filter(|c| c.chars().count() > STATUS_QUEUE_PREVIEW_MAX_CHARS)
        .map(|c| {
            let mut t: String = c.chars().take(STATUS_QUEUE_PREVIEW_MAX_CHARS).collect();
            t.push('…');
            t
        });
    if let Some(t) = truncated {
        entry["content"] = Value::String(t);
    }
    entry
}

/// Merge `{ ok: true }` into a daemon-shaped result object (parity with the
/// TS `buildToolResponse` fallback that always stamps `ok: true`). Non-object
/// results (e.g. bare arrays) pass through unchanged.
fn merge_ok(mut v: Value) -> Value {
    if let Some(obj) = v.as_object_mut() {
        obj.entry("ok".to_string()).or_insert(Value::Bool(true));
    }
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Agent sends (`ws.agent.send`, `sendToTask`, `create`, `wakeOrCreate`)
    /// cannot mark a machine-run script wake: the daemon-only `remoteAgentId`
    /// and `nodeId` are stripped, so a forged wake stays fenced.
    #[test]
    fn agent_sends_strip_machine_run_wake_markers() {
        let args = json!({ "messageMetadata": {
            "type": "script_monitor_wake", "monitorId": "m",
            "remoteAgentId": "agent-x", "nodeId": "mac", "note": "kept",
        }});
        let kept = explicit_metadata(&args).expect("metadata");
        assert!(kept.get("remoteAgentId").is_none(), "{kept}");
        assert!(kept.get("nodeId").is_none(), "{kept}");
        assert_eq!(kept["note"], "kept");
        let other = json!({ "messageMetadata": { "type": "custom", "nodeId": "n" } });
        assert_eq!(explicit_metadata(&other).unwrap()["nodeId"], "n");
    }

    #[test]
    fn message_block_page_defaults_and_clamps_to_agent_page_size() {
        use intent_core::AGENT_MESSAGE_BLOCK_MAX_BYTES as AGENT_MAX;
        let page = message_block_page(&json!({})).unwrap();
        assert_eq!(page.offset, None);
        assert_eq!(page.max_bytes, Some(AGENT_MAX));
        assert_eq!(page.cap(), 102_400);
        let page = message_block_page(&json!({ "maxBytes": null, "offset": 7 })).unwrap();
        assert_eq!((page.offset, page.max_bytes), (Some(7), Some(AGENT_MAX)));
        let page = message_block_page(&json!({ "maxBytes": 480_000 })).unwrap();
        assert_eq!(page.cap(), 102_400, "agent requests clamp down to 100 KiB");
        let page = message_block_page(&json!({ "maxBytes": 50_000 })).unwrap();
        assert_eq!(page.cap(), 50_000);
        let page = message_block_page(&json!({ "maxBytes": 1 })).unwrap();
        assert_eq!(page.cap(), intent_core::MESSAGE_BLOCK_MIN_BYTES);
        assert_eq!(
            message_block_page(&json!({ "maxBytes": 0 })).unwrap_err(),
            "maxBytes must be a positive integer"
        );
        assert_eq!(
            message_block_page(&json!({ "offset": -1 })).unwrap_err(),
            "offset must be a non-negative integer"
        );
    }

    #[test]
    fn agent_list_filter_omits_terminal_rows_by_default() {
        let f = parse_agent_list_filter(&json!({})).expect("empty args parse");
        assert!(f.retains(AgentStatus::Active, None));
        assert!(f.retains(AgentStatus::RuntimeIdle, Some("agent-p")));
        for terminal in [
            AgentStatus::Completed,
            AgentStatus::Error,
            AgentStatus::Deleted,
        ] {
            assert!(!f.retains(terminal, None), "{terminal:?} must be omitted");
        }
        // The legacy boolean form arrives from the JS wrapper as
        // `{ includeCompleted: true }`.
        let f = parse_agent_list_filter(&json!({ "includeCompleted": true })).unwrap();
        for terminal in [
            AgentStatus::Completed,
            AgentStatus::Error,
            AgentStatus::Deleted,
        ] {
            assert!(f.retains(terminal, None), "{terminal:?} must be included");
        }
    }

    #[test]
    fn agent_list_filter_scope_splits_on_parent() {
        let top = parse_agent_list_filter(&json!({ "scope": "top-level" })).unwrap();
        assert!(top.retains(AgentStatus::Active, None));
        assert!(!top.retains(AgentStatus::Active, Some("agent-p")));

        let sub = parse_agent_list_filter(&json!({ "scope": "subagents" })).unwrap();
        assert!(!sub.retains(AgentStatus::Active, None));
        assert!(sub.retains(AgentStatus::Active, Some("agent-p")));
    }

    #[test]
    fn agent_list_filter_parent_agent_id_matches_only_children() {
        let f = parse_agent_list_filter(&json!({ "parentAgentId": "agent-p" })).unwrap();
        assert!(f.retains(AgentStatus::Active, Some("agent-p")));
        assert!(!f.retains(AgentStatus::Active, Some("agent-other")));
        assert!(!f.retains(AgentStatus::Active, None));
        // Terminal children stay omitted unless includeCompleted.
        assert!(!f.retains(AgentStatus::Completed, Some("agent-p")));

        // Redundant-but-consistent combo: subagents + parentAgentId.
        let f =
            parse_agent_list_filter(&json!({ "scope": "subagents", "parentAgentId": "agent-p" }))
                .unwrap();
        assert!(f.retains(AgentStatus::Active, Some("agent-p")));
        assert!(!f.retains(AgentStatus::Active, Some("agent-other")));
    }

    #[test]
    fn agent_list_filter_rejects_non_string_scope_and_parent() {
        let err = parse_agent_list_filter(&json!({ "scope": 5 })).unwrap_err();
        assert!(err.contains("scope must be a string"), "{err}");
        let err = parse_agent_list_filter(&json!({ "parentAgentId": 5 })).unwrap_err();
        assert!(err.contains("parentAgentId must be a string"), "{err}");
        // Explicit null still means "absent", matching the JS wrapper.
        let f = parse_agent_list_filter(&json!({ "scope": null, "parentAgentId": null })).unwrap();
        assert!(f.retains(AgentStatus::Active, None));
    }

    #[test]
    fn agent_list_filter_rejects_invalid_combos() {
        let err = parse_agent_list_filter(&json!({ "scope": "bogus" })).unwrap_err();
        assert!(
            err.contains("\"top-level\"") && err.contains("\"subagents\""),
            "error must name the valid values: {err}"
        );
        let err =
            parse_agent_list_filter(&json!({ "scope": "top-level", "parentAgentId": "agent-p" }))
                .unwrap_err();
        assert!(err.contains("cannot be combined"), "{err}");
    }

    fn entry(id: &str, extra: &Value) -> Value {
        let mut v = json!({
            "id": id,
            "content": format!("content-{id}"),
            "queuedAt": "2026-01-01T00:00:00Z",
            "position": 0,
        });
        if let (Some(obj), Some(ex)) = (v.as_object_mut(), extra.as_object()) {
            for (k, val) in ex {
                obj.insert(k.clone(), val.clone());
            }
        }
        v
    }

    #[test]
    fn present_queue_sorts_next_delivery_first() {
        // Deliberately scrambled input: normal, editing, interrupt, normal.
        let raw = vec![
            entry("normal-1", &json!({})),
            entry("editing-1", &json!({ "editing": true })),
            entry("interrupt-1", &json!({ "interruptPriority": true })),
            entry("normal-2", &json!({})),
        ];
        let out = present_queue(raw);
        let ids: Vec<&str> = out.iter().map(|e| e["id"].as_str().unwrap()).collect();
        assert_eq!(ids, ["interrupt-1", "normal-1", "normal-2", "editing-1"]);
        for (i, e) in out.iter().enumerate() {
            assert_eq!(e["position"], json!(i), "position renumbered: {e}");
        }
        assert_eq!(out[0]["interruptPriority"], json!(true));
        assert_eq!(out[3]["editing"], json!(true));
    }

    #[test]
    fn present_queue_keeps_interrupt_arrival_order() {
        let raw = vec![
            entry("interrupt-1", &json!({ "interruptPriority": true })),
            entry("interrupt-2", &json!({ "interruptPriority": true })),
            entry("normal-1", &json!({})),
        ];
        let out = present_queue(raw);
        let ids: Vec<&str> = out.iter().map(|e| e["id"].as_str().unwrap()).collect();
        assert_eq!(ids, ["interrupt-1", "interrupt-2", "normal-1"]);
    }

    #[test]
    fn present_queue_lifts_attribution_and_drops_bulk() {
        let raw = vec![entry(
            "attributed",
            &json!({
                "messageMetadata": {
                    "type": "agent_message",
                    "fromAgentId": "agent-abc",
                    "fromAgentName": "Sender",
                },
                "imageBlocks": [{ "type": "image", "data": "x" }],
            }),
        )];
        let out = present_queue(raw);
        assert_eq!(out[0]["fromAgentId"], json!("agent-abc"));
        assert_eq!(out[0]["fromAgentName"], json!("Sender"));
        assert!(out[0].get("messageMetadata").is_none());
        assert!(out[0].get("imageBlocks").is_none());
    }

    #[test]
    fn present_queue_user_entries_have_no_attribution() {
        let out = present_queue(vec![entry("user-entry", &json!({}))]);
        assert!(out[0].get("fromAgentId").is_none());
        assert!(out[0].get("fromAgentName").is_none());
    }

    #[test]
    fn caller_pending_entry_matches_only_the_caller() {
        let caller = AgentId::from("agent-caller");
        let queue = present_queue(vec![
            entry(
                "foreign",
                &json!({ "messageMetadata": { "fromAgentId": "agent-other" } }),
            ),
            entry("user-entry", &json!({})),
            entry(
                "own",
                &json!({ "messageMetadata": { "fromAgentId": "agent-caller" } }),
            ),
        ]);
        assert_eq!(caller_pending_entry(&queue, &caller), Some("own"));
        assert_eq!(
            caller_pending_entry(&queue, &AgentId::from("agent-unrelated")),
            None,
            "foreign + user entries never match another caller"
        );
        assert_eq!(caller_pending_entry(&[], &caller), None, "empty queue");
    }

    #[test]
    fn caller_pending_entry_skips_editing_entries() {
        let caller = AgentId::from("agent-caller");
        let queue = present_queue(vec![entry(
            "own-editing",
            &json!({
                "editing": true,
                "messageMetadata": { "fromAgentId": "agent-caller" },
            }),
        )]);
        assert_eq!(
            caller_pending_entry(&queue, &caller),
            None,
            "editing entries are skipped by the drain — not pending deliveries"
        );

        let queue = present_queue(vec![
            entry(
                "own-editing",
                &json!({
                    "editing": true,
                    "messageMetadata": { "fromAgentId": "agent-caller" },
                }),
            ),
            entry(
                "own-pending",
                &json!({ "messageMetadata": { "fromAgentId": "agent-caller" } }),
            ),
        ]);
        assert_eq!(
            caller_pending_entry(&queue, &caller),
            Some("own-pending"),
            "the non-editing entry still matches"
        );
    }

    #[test]
    fn truncate_entry_content_caps_at_200_chars() {
        let long: String = "x".repeat(300);
        let out = truncate_entry_content(json!({ "id": "e", "content": long }));
        let content = out["content"].as_str().unwrap();
        assert_eq!(content.chars().count(), STATUS_QUEUE_PREVIEW_MAX_CHARS + 1);
        assert!(content.ends_with('…'));

        let short = truncate_entry_content(json!({ "id": "e", "content": "short" }));
        assert_eq!(short["content"], json!("short"));
    }

    fn outcome(v: &Value) -> Option<&'static str> {
        delivery_outcome(v.as_object().unwrap())
    }

    #[test]
    fn delivery_outcome_classifies_send_shapes() {
        // Plain `send`: flags top-level (post-merge_ok `ok: true`). A
        // turn-driving delivery carries `turnId`.
        assert_eq!(
            outcome(&json!({
                "ok": true, "success": true, "queued": false, "turnId": "t-1"
            })),
            Some("delivered")
        );
        assert_eq!(
            outcome(&json!({ "ok": true, "success": true, "queued": true })),
            Some("queued")
        );
        // Pre-merge `success: true` alone still classifies.
        assert_eq!(
            outcome(&json!({ "success": true, "queued": false, "turnId": "t-2" })),
            Some("delivered")
        );
        // The interrupt dedup shape (no turn spawned — the original
        // delivery already ran) still reads as delivered.
        assert_eq!(
            outcome(&json!({
                "ok": true, "success": true, "queued": false, "deduplicated": true
            })),
            Some("delivered")
        );
    }

    #[test]
    fn delivery_outcome_reads_nested_send_to_task_result() {
        assert_eq!(
            outcome(&json!({
                "ok": true, "agentId": "a-1",
                "result": { "success": true, "queued": false, "turnId": "t-1" }
            })),
            Some("delivered")
        );
        assert_eq!(
            outcome(&json!({
                "ok": true, "agentId": "a-1",
                "result": { "success": true, "queued": true }
            })),
            Some("queued")
        );
    }

    #[test]
    fn delivery_outcome_skips_non_success_shapes() {
        assert_eq!(
            outcome(&json!({ "ok": false, "error": "No agent assigned to task" })),
            None
        );
        assert_eq!(outcome(&json!({ "ok": false, "refused": true })), None);
    }

    /// intent-hq/intent#5387: the send wait holds back a margin from the
    /// eval budget (28s on the 30s default) and never collapses to zero on a
    /// compressed budget (half of it at most).
    #[test]
    fn send_wait_ceiling_holds_back_margin_but_never_collapses() {
        assert_eq!(
            send_wait_ceiling(Duration::from_secs(30)),
            Duration::from_secs(28)
        );
        assert_eq!(
            send_wait_ceiling(Duration::from_millis(400)),
            Duration::from_millis(200)
        );
        assert_eq!(send_wait_ceiling(Duration::ZERO), Duration::ZERO);
    }

    /// `EvalBudget::remaining` counts down from the eval's start, so a send
    /// dispatched late in the eval waits on what is left, not a fresh
    /// `total` (intent-hq/intent#5387).
    #[test]
    fn eval_budget_remaining_counts_down_from_start() {
        let budget = EvalBudget::starting_now(Duration::from_secs(30));
        let remaining = budget.remaining();
        assert!(remaining <= Duration::from_secs(30), "{remaining:?}");
        assert!(remaining > Duration::from_secs(29), "{remaining:?}");
        assert_eq!(budget.total, Duration::from_secs(30));
        assert_eq!(
            EvalBudget::starting_now(Duration::ZERO).remaining(),
            Duration::ZERO
        );
    }

    /// A late-completing send is a WARN-worthy non-delivery when the op
    /// reported `ok: false` / `success: false` or the pending guard refused;
    /// a plain success (including a merely queued one) is not.
    #[test]
    fn is_send_non_delivery_classifies_op_shapes() {
        assert!(is_send_non_delivery(
            &json!({ "ok": false, "error": "No agent assigned to task" })
        ));
        assert!(is_send_non_delivery(&json!({ "success": false })));
        assert!(is_send_non_delivery(
            &json!({ "ok": false, "refused": true })
        ));
        assert!(!is_send_non_delivery(
            &json!({ "ok": true, "queued": true })
        ));
        assert!(!is_send_non_delivery(
            &json!({ "success": true, "turnId": "t1" })
        ));
    }

    /// The late-outcome log projects a refusal to its flags, reason, pending
    /// id and queue count — never the `queue` array (message previews).
    #[test]
    fn late_non_delivery_outcome_omits_queue_payload() {
        let refusal = json!({
            "ok": false,
            "refused": true,
            "agentId": "a-1",
            "error": "send refused: pending message (id: q-1)",
            "pendingMessageId": "q-1",
            "queueLength": 2,
            "queue": [{ "id": "q-1", "content": "SENTINEL" }, { "id": "q-2", "content": "SENTINEL" }],
            "instruction": "...",
        });
        let out = late_non_delivery_outcome(&refusal);
        assert_eq!(
            out,
            json!({
                "ok": false,
                "refused": true,
                "error": "send refused: pending message (id: q-1)",
                "pendingMessageId": "q-1",
                "queueLength": 2,
            })
        );
        assert!(!out.to_string().contains("SENTINEL"));
        assert_eq!(
            late_non_delivery_outcome(&json!("not an object")),
            json!({})
        );
    }

    /// The pre-minted send id has the services-side `user-msg-<uuid>` shape.
    #[test]
    fn new_send_message_id_has_user_msg_shape() {
        let id = new_send_message_id();
        let suffix = id.strip_prefix("user-msg-").expect("user-msg- prefix");
        assert!(uuid::Uuid::parse_str(suffix).is_ok(), "{id}");
    }

    /// The store-only fallback's persist-only success (`queued: false`, no
    /// `turnId`) drives no turn — it must NOT claim `"delivered"`.
    #[test]
    fn delivery_outcome_makes_no_claim_for_persist_only_success() {
        assert_eq!(
            outcome(&json!({ "ok": true, "success": true, "queued": false, "messageId": "m-1" })),
            None
        );
        assert_eq!(
            outcome(&json!({
                "ok": true, "agentId": "a-1",
                "result": { "success": true, "queued": false, "messageId": "m-1" }
            })),
            None
        );
    }

    mod list_specialists {
        use super::super::*;
        use intent_core::{BoxFuture, Result, Workspace};

        /// `WorkspaceApi` fake: `get_workspace` serves a row with a worktree
        /// path (so the binding forwards it as the project-tier root) and
        /// `specialist_list_dispatch` records the received path and returns
        /// resolved defs in the wire `SpecialistDef` shape — prompt bodies
        /// included, so the projection's dropping of them is actually
        /// exercised.
        struct FakeApi {
            received_path: std::sync::Mutex<Option<String>>,
        }

        impl WorkspaceApi for FakeApi {
            fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
                Box::pin(async move {
                    Ok(Workspace {
                        id,
                        title: "Agent".to_string(),
                        branch: "main".to_string(),
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        updated_at: "2026-01-01T00:00:00Z".to_string(),
                        worktree_path: Some("/tmp/ws-root".to_string()),
                        ..Default::default()
                    })
                })
            }

            fn specialist_list_dispatch(
                &self,
                workspace_path: Option<String>,
            ) -> BoxFuture<'_, Result<Value>> {
                *self.received_path.lock().unwrap() = workspace_path;
                Box::pin(async move {
                    Ok(json!({
                        "specialists": [
                            {
                                "id": "implementor",
                                "name": "Implementor",
                                "description": "Implements tasks",
                                "prompt": "You are an implementor",
                                "behaviorPrompt": "You are an implementor",
                                "source": "bundled",
                                "isCustomized": false,
                                "aliases": ["builder"],
                                "resolvedProvider": "claude",
                                "resolvedModel": "sonnet-4.5",
                                "resolvedReasoningEffort": "medium",
                                "modelOptions": [
                                    { "provider": "opencode", "model": "kimi-k3", "hint": "cheap" },
                                    { "model": "opus", "hint": "", "reasoningEffort": "high" }
                                ]
                            },
                            {
                                "id": "scout",
                                "name": "Scout",
                                "description": "Recon",
                                "prompt": "You scout",
                                "behaviorPrompt": "You scout",
                                "source": "bundled",
                                "isCustomized": false,
                                "hidden": true
                            }
                        ]
                    }))
                })
            }
        }

        #[tokio::test]
        async fn projects_compact_rows_without_prompt_bodies() {
            let fake = Arc::new(FakeApi {
                received_path: std::sync::Mutex::new(None),
            });
            let api: Arc<dyn WorkspaceApi> = fake.clone();
            let ws = WorkspaceId::from_string("ws-1");
            let out = dispatch(
                &api,
                &ws,
                None,
                EvalBudget::starting_now(Duration::from_secs(30)),
                "listSpecialists",
                &json!({}),
            )
            .await
            .unwrap();
            // The workspace's effective path reached the loader (project tier).
            assert_eq!(
                *fake.received_path.lock().unwrap(),
                Some("/tmp/ws-root".to_string())
            );
            let rows = out.as_array().unwrap();
            assert_eq!(rows.len(), 2);

            let imp = &rows[0];
            assert_eq!(imp["id"], json!("implementor"));
            assert_eq!(imp["name"], json!("Implementor"));
            assert_eq!(imp["description"], json!("Implements tasks"));
            assert_eq!(
                imp["defaultModel"],
                json!({
                    "provider": "claude",
                    "model": "sonnet-4.5",
                    "reasoningEffort": "medium"
                })
            );
            assert_eq!(imp["aliases"], json!(["builder"]));
            assert_eq!(
                imp["modelOptions"],
                json!([
                    { "provider": "opencode", "model": "kimi-k3", "hint": "cheap" },
                    { "model": "opus", "reasoningEffort": "high" }
                ])
            );
            // Prompt bodies and loader internals never reach the row.
            for key in [
                "prompt",
                "behaviorPrompt",
                "source",
                "isCustomized",
                "resolvedProvider",
                "resolvedModel",
                "resolvedReasoningEffort",
                "hidden",
            ] {
                assert!(imp.get(key).is_none(), "{key} must be omitted");
            }

            let scout = &rows[1];
            assert_eq!(scout["hidden"], json!(true));
            // No resolved preview fields → defaultModel omitted; no
            // modelOptions → empty array; no aliases → omitted.
            assert!(scout.get("defaultModel").is_none());
            assert!(scout.get("aliases").is_none());
            assert_eq!(scout["modelOptions"], json!([]));
        }

        #[tokio::test]
        async fn unknown_method_is_rejected() {
            let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi {
                received_path: std::sync::Mutex::new(None),
            });
            let ws = WorkspaceId::from_string("ws-1");
            let err = dispatch(
                &api,
                &ws,
                None,
                EvalBudget::starting_now(Duration::from_secs(30)),
                "listSpecialistsX",
                &json!({}),
            )
            .await
            .unwrap_err();
            assert_eq!(err, "host: unknown method `agent.listSpecialistsX`");
        }
    }
}
