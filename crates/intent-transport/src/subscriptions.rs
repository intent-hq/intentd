//! Snapshot-then-delta subscription fast-path (PROTOCOL §6, TB-0 §1).
//!
//! Pure, transport-agnostic helpers that mirror [`crate::events`] but emit
//! `subscription.push` frames (§3.3) instead of `events.event`. A `*.subscribe`
//! request is intercepted in [`crate::conn::process_frame`] before the JSON-RPC
//! dispatcher: the connection task subscribes to the bus, replies with the
//! `subscriptionId`, then a per-subscription forwarder materializes the snapshot
//! (seq 0) and tails live change events as `{ added, updated, removedIds }`
//! deltas (seq 1, 2, …). TB-4 wires the `note` channel end-to-end; other
//! channels (TB-5) reuse this machinery. The legacy `events.subscribe` firehose
//! (`events.event`) is left intact and coexists (Risk R1).
//!
//! For "the client says chat is stuck" triage, grep the daemon log for the
//! `intent_transport::subscription_lifecycle` INFO records ([`trace_chat_subscribe`],
//! [`trace_chat_snapshot`], [`trace_chat_forwarder_exit`], [`trace_chat_teardown`]):
//! per subscription id they show whether the subscribe arrived, whether a seq-0
//! snapshot went out, and how the forwarder ended.

use intent_core::events::{
    AGENT_COMPLETED, AGENT_CREATED, AGENT_DELETED, AGENT_FAILED, AGENT_IDLE, AGENT_MESSAGE,
    AGENT_RENAMED, AGENT_RESTORED, AGENT_RETIRED, AGENT_STARTED, AGENT_STATUS_CHANGED,
    AGENT_STREAM_END, AGENT_TOOL_CALL, AGENT_UPDATED, CHAT_STREAM_DELTA, COMMENT_ADDED,
    COMMENT_DELETED, COMMENT_RESOLVED, GIT_ROOT_REGISTERED, GIT_ROOT_UNREGISTERED,
    GIT_ROOT_UPDATED, NOTE_CREATED, NOTE_DELETED, NOTE_PRESENCE, NOTE_UPDATED, PR_LINKED,
    PR_MONITOR_CANCELLED, PR_MONITOR_CHANGED, PR_MONITOR_COMPLETED, PR_MONITOR_REGISTERED,
    PR_UNLINKED, PR_UPDATED, TASK_STATUS_CHANGED, WORKSPACE_ACTIVITY_CHANGED,
    WORKSPACE_ATTENTION_CHANGED, WORKSPACE_BACKGROUND_TASKS_RUNNING_CHANGED, WORKSPACE_CREATED,
    WORKSPACE_DELETED, WORKSPACE_DISPLAY_STATUS_CHANGED, WORKSPACE_SCRIPTS_RUNNING_CHANGED,
    WORKSPACE_UPDATED, WORKSPACE_WAITING_CHANGED,
};
use intent_core::{
    extract_spec_task_ids, note_list_slim_row, now_iso, AgentId, AgentLite, ConversationProjection,
    Error, Event, Note, NoteId, NoteListProjection, Workspace, WorkspaceApi, WorkspaceId,
    SLIM_PAGE_BUDGET_BYTES,
};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use crate::events::IdInfo;

/// Chat snapshots default to a smaller window than generic paginated RPCs.
const CHAT_SNAPSHOT_MESSAGE_LIMIT: usize = 20;
const CHAT_SNAPSHOT_MAX_MESSAGE_LIMIT: u64 = 200;

/// A subscription channel selected by the `*.subscribe` method (TB-0 §3). TB-4
/// wires the `note` collection channel end-to-end; TB-5 adds `task`, `agent`,
/// `workspace`, and `comment`, all reusing the same snapshot+delta machinery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Channel {
    Note,
    Task,
    Agent,
    Workspace,
    Comment,
    /// Per-agent chat stream (CS-0). Scoped by `agentId`; tails the
    /// `agent:stream:*` family for one agent (snapshot = newest conversation
    /// page; live deltas land in CS-3).
    Chat,
    /// Per-note presence (multiplayer w5). Scoped by `workspaceId` +
    /// `noteId`; the seq-0 snapshot is the note's current viewers and the
    /// deltas are the transient `note:presence` joined / updated / left
    /// frames. Subscribing is itself the "I am viewing" signal (the
    /// subscription holds a viewer lease released on unsubscribe / close).
    NotePresence,
    PresenceFocus,
}

/// A classified subscription fast-path request awaiting handling by the
/// connection task. Mirrors [`crate::events::FastPath`] but for `subscription.push`.
pub(crate) enum SubFastPath {
    Subscribe {
        id: IdInfo,
        channel: Channel,
        params: Map<String, Value>,
    },
    Unsubscribe {
        id: IdInfo,
        params: Map<String, Value>,
    },
}

/// Parsed params for a workspace-scoped collection channel (`note`/`task`/
/// `agent`, §6.1). `workspaceId` is required; `replaceGroup` is optional;
/// `sinceSeq` is reserved for post-v1.0 replay (§6.4) and ignored here.
/// `projection` is a note-channel-only param ([`parse_note_subscribe_params`],
/// v8.2 — mirroring `note.list`'s, monorepo#3586): the shared
/// [`parse_subscribe_params`] leaves it `None`, so the `task`/`agent`
/// channels keep ignoring the key like any other unknown param.
#[derive(Debug)]
pub(crate) struct NoteSubscribeParams {
    pub workspace_id: String,
    pub replace_group: Option<String>,
    pub projection: Option<NoteListProjection>,
    /// Note-channel-only `maxContentBytes` (truncated note reads): fixed for
    /// the subscription's lifetime, it bounds every full row's `content`
    /// with [`intent_core::note_bounded_row`]. `None` keeps rows unchanged.
    pub max_content_bytes: Option<usize>,
    /// Note-channel-only snapshot page size (bounded reads): the seq-0
    /// snapshot carries the first [`intent_core::note_read_bounds::note_list_page`]
    /// of this many notes and the push adds `nextToken` for `note.list`.
    pub snapshot_limit: usize,
}

/// Parsed `workspace.subscribe` params (§6.1). The workspace channel is global
/// (per-user, no `workspaceId` scope); `replaceGroup` and `includeRetired`
/// are honored.
#[derive(Debug)]
pub(crate) struct WorkspaceSubscribeParams {
    pub replace_group: Option<String>,
    /// `includeRetired` (default `false`): retired workspaces appear in the
    /// seq-0 snapshot and deltas only when the subscriber opts in; without
    /// it a retire transition is delivered as a `removedIds` removal.
    pub include_retired: bool,
}

/// Parsed `comment.subscribe` params (§6.1). The comment channel is per-resource:
/// both `workspaceId` and `noteId` are required; `replaceGroup` is optional.
#[derive(Debug)]
pub(crate) struct CommentSubscribeParams {
    pub workspace_id: String,
    pub note_id: String,
    pub replace_group: Option<String>,
    /// Comment-channel snapshot page size (bounded reads): the seq-0
    /// snapshot is the first `comment.list` page of this many threads and the
    /// push adds `nextToken`. Ignored by the note-presence channel.
    pub snapshot_limit: usize,
}

/// Parsed `chat.subscribe` params (CS-0). The chat channel is per-resource,
/// scoped by `agentId` (like the comment channel's `noteId`, NOT `workspaceId`);
/// `replaceGroup` is optional. `sinceMessageId` (optional) requests a resumed
/// seq-0 snapshot: only messages AFTER that id (§7.1 resume). `deltaEncoding`
/// (optional) selects the text-chunk delta encoding for the subscription's
/// lifetime (D2): `"full"`/absent for full accumulated text per chunk,
/// `"incremental"` for append-only `textDelta` fragments. `projection`
/// (optional) selects the slim conversation projection for the
/// subscription's lifetime: the seq-0 snapshot (including its live-turn
/// merge), lag-recovery snapshots, every delta re-read, AND the live
/// `tool_use`/`tool_result` deltas serve bounded tool/image block bodies
/// (§5.5) — no frame class is exempt.
/// Timeline projection mode for a `chat.subscribe` subscription (§7.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ChatTimelineMode {
    /// Default raw `messages[]` transcript subscription.
    #[default]
    Raw,
    /// Condensed visual timeline items (`items[]` + `kind: "timeline_delta"` settlement).
    Condensed,
}

#[derive(Debug)]
pub(crate) struct ChatSubscribeParams {
    pub limit: usize,
    pub agent_id: String,
    pub since_message_id: Option<String>,
    pub since_seq: Option<i64>,
    pub timeline: ChatTimelineMode,
    pub delta_encoding: DeltaEncoding,
    pub progressive_history: bool,
    pub projection: Option<ConversationProjection>,
    pub replace_group: Option<String>,
}

/// The text-chunk delta encoding for one chat subscription (CS-0 D2). Fixed at
/// subscribe time; every snapshot the subscription emits echoes the active
/// mode when it is not the default (`stamp_delta_encoding`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum DeltaEncoding {
    /// Each text/thinking chunk delta carries the FULL accumulated `text`
    /// (the pre-#2675 wire shape; the newest delta supersedes).
    #[default]
    Full,
    /// Each text/thinking chunk delta carries only the new fragment as
    /// `textDelta`; the client appends. Eliminates the quadratic wire
    /// amplification of full-text re-sends (monorepo#2675).
    Incremental,
}

/// Classify a parsed frame as a subscription fast-path request, or `None` to
/// fall through to the firehose / JSON-RPC dispatcher. Same JSON-RPC 2.0
/// envelope pre-check as [`crate::events::classify`].
pub(crate) fn classify(value: &Value) -> Option<SubFastPath> {
    let obj = value.as_object()?;
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return None;
    }
    let method = obj.get("method").and_then(Value::as_str)?;
    let id_member = obj.get("id");
    if let Some(v) = id_member {
        if !v.is_null() && !v.is_string() && !v.is_number() {
            return None;
        }
    }
    let id = IdInfo {
        present: id_member.is_some(),
        echo: id_member.cloned().unwrap_or(Value::Null),
    };
    let params = obj
        .get("params")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    match method {
        "note.subscribe" => Some(SubFastPath::Subscribe {
            id,
            channel: Channel::Note,
            params,
        }),
        "task.subscribe" => Some(SubFastPath::Subscribe {
            id,
            channel: Channel::Task,
            params,
        }),
        "workspace.subscribe" => Some(SubFastPath::Subscribe {
            id,
            channel: Channel::Workspace,
            params,
        }),
        "comment.subscribe" => Some(SubFastPath::Subscribe {
            id,
            channel: Channel::Comment,
            params,
        }),
        // `chat.*` is a new, distinct method name (no alias/deprecated path
        // collides with it), so it routes cleanly to the per-agent chat channel.
        "chat.subscribe" => Some(SubFastPath::Subscribe {
            id,
            channel: Channel::Chat,
            params,
        }),
        "presence.focus.subscribe" => Some(SubFastPath::Subscribe {
            id,
            channel: Channel::PresenceFocus,
            params,
        }),
        "note.presence.subscribe" => Some(SubFastPath::Subscribe {
            id,
            channel: Channel::NotePresence,
            params,
        }),
        // The collection `agent` channel shares the `agent.subscribe` method
        // name with the pre-existing deprecated service-style alias (router,
        // §5.5). Disambiguate by params: the alias always carries `eventTypes`,
        // the collection channel never does — so an `eventTypes`-bearing frame
        // falls through to the router (coexistence; naming reconciliation is
        // TB-6, design R1). The alias likewise requires `workspaceId` on
        // `agent.unsubscribe`, so a bare `{ subscriptionId }` is ours.
        // Workspace-aware collection clients use `events.unsubscribe` instead:
        // adding workspaceId to this bare alias would select the service path.
        "agent.subscribe" if !params.contains_key("eventTypes") => Some(SubFastPath::Subscribe {
            id,
            channel: Channel::Agent,
            params,
        }),
        "note.unsubscribe"
        | "task.unsubscribe"
        | "workspace.unsubscribe"
        | "comment.unsubscribe"
        | "chat.unsubscribe"
        | "presence.focus.unsubscribe"
        | "note.presence.unsubscribe" => Some(SubFastPath::Unsubscribe { id, params }),
        "agent.unsubscribe" if !params.contains_key("workspaceId") => {
            Some(SubFastPath::Unsubscribe { id, params })
        }
        _ => None,
    }
}

/// Validate the shared workspace-scoped collection-channel params
/// (`task`/`agent`, and the base of `note`). A missing/empty `workspaceId`
/// is a `-32602` error (these channels are workspace-scoped, §6.2).
pub(crate) fn parse_subscribe_params(
    params: &Map<String, Value>,
) -> Result<NoteSubscribeParams, String> {
    let workspace_id = match params.get("workspaceId").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return Err("workspaceId is required".to_string()),
    };
    Ok(NoteSubscribeParams {
        workspace_id,
        replace_group: replace_group(params),
        projection: None,
        max_content_bytes: None,
        snapshot_limit: intent_core::note_read_bounds::NOTE_LIST_DEFAULT_LIMIT,
    })
}

/// Validate `note.subscribe` params: the shared collection-channel params
/// plus the optional `projection` (v8.2, monorepo#3586), mirroring
/// `note.list`'s semantics (§5.2): absent / `null` / `"full"` keep the full
/// rows (`None` — byte-identical to before, so existing clients are
/// unaffected), `"slim"` serves the bounded listing rows on the seq-0
/// snapshot and every `added`/`updated` delta, anything else is `-32602`.
pub(crate) fn parse_note_subscribe_params(
    params: &Map<String, Value>,
) -> Result<NoteSubscribeParams, String> {
    let mut parsed = parse_subscribe_params(params)?;
    parsed.projection = match params.get("projection") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s == "full" => None,
        Some(Value::String(s)) if s == "slim" => Some(NoteListProjection::Slim),
        Some(_) => return Err("projection must be \"slim\" or \"full\"".to_string()),
    };
    parsed.max_content_bytes =
        crate::router::max_content_bytes_param(params).map_err(str::to_string)?;
    parsed.snapshot_limit = snapshot_limit_param(
        params,
        intent_core::note_read_bounds::NOTE_LIST_DEFAULT_LIMIT,
        intent_core::note_read_bounds::NOTE_LIST_MAX_LIMIT,
    )?;
    Ok(parsed)
}

/// The snapshot `limit` of a paged collection channel (bounded reads):
/// absent / `null` → `default`; a positive integer → clamped to `max`;
/// anything else → `-32602`.
fn snapshot_limit_param(
    params: &Map<String, Value>,
    default: usize,
    max: usize,
) -> Result<usize, String> {
    match params.get("limit") {
        None | Some(Value::Null) => Ok(default),
        Some(v) => v
            .as_u64()
            .filter(|n| *n >= 1)
            .map(|n| usize::try_from(n).unwrap_or(usize::MAX).min(max))
            .ok_or_else(|| "limit must be a positive integer".to_string()),
    }
}

/// Validate `workspace.subscribe` params. The channel is global, so only the
/// optional `replaceGroup` and `includeRetired` (strict boolean: only
/// omission means `false`; `null` or any non-boolean is `-32602`) are read
/// (§6.2).
pub(crate) fn parse_workspace_subscribe_params(
    params: &Map<String, Value>,
) -> Result<WorkspaceSubscribeParams, String> {
    let include_retired = match params.get("includeRetired") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err("includeRetired must be a boolean".to_string()),
    };
    Ok(WorkspaceSubscribeParams {
        replace_group: replace_group(params),
        include_retired,
    })
}

/// Validate `comment.subscribe` params. A missing/empty `workspaceId` or
/// `noteId` is a `-32602` error (the comment channel is note-scoped, §6.2).
pub(crate) fn parse_comment_subscribe_params(
    params: &Map<String, Value>,
) -> Result<CommentSubscribeParams, String> {
    let workspace_id = match params.get("workspaceId").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return Err("workspaceId is required".to_string()),
    };
    let note_id = match params.get("noteId").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return Err("noteId is required".to_string()),
    };
    Ok(CommentSubscribeParams {
        workspace_id,
        note_id,
        replace_group: replace_group(params),
        snapshot_limit: snapshot_limit_param(
            params,
            intent_core::note_read_bounds::COMMENT_LIST_DEFAULT_LIMIT,
            intent_core::note_read_bounds::COMMENT_LIST_MAX_LIMIT,
        )?,
    })
}

/// Optional routing-only `workspaceId` does not alter the agent selector,
/// resume cursor, projection, encoding, or connection-owned replacement group.
/// Validate `chat.subscribe` params. A missing/empty `agentId` is a `-32602`
/// error (the chat channel is per-agent, CS-0). `sinceMessageId` is optional:
/// absent / `null` / empty string all mean "no resume" (standard snapshot,
/// no `resumed` key); a present non-string value is a `-32602` error.
/// `deltaEncoding` is optional: absent / `null` / `"full"` select the default
/// full-text encoding, `"incremental"` selects append-only text deltas; any
/// other value is a `-32602` error (a silently ignored typo would leave the
/// client appending fragments the daemon never sends as fragments).
/// `limit` defaults to twenty for absent/null; otherwise it must be an integer
/// in 1–200 and is retained for every snapshot on the subscription.
pub(crate) fn parse_chat_subscribe_params(
    params: &Map<String, Value>,
) -> Result<ChatSubscribeParams, String> {
    let agent_id = match params.get("agentId").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return Err("agentId is required".to_string()),
    };
    let timeline = match params.get("timeline") {
        None | Some(Value::Null) => ChatTimelineMode::Raw,
        Some(Value::String(s)) if s == "raw" => ChatTimelineMode::Raw,
        Some(Value::String(s)) if s == "condensed" => ChatTimelineMode::Condensed,
        Some(_) => return Err("timeline must be \"raw\" or \"condensed\"".to_string()),
    };
    let max_limit = if timeline == ChatTimelineMode::Condensed {
        100
    } else {
        CHAT_SNAPSHOT_MAX_MESSAGE_LIMIT
    };
    let limit = match params.get("limit") {
        None | Some(Value::Null) => CHAT_SNAPSHOT_MESSAGE_LIMIT,
        Some(value) => value
            .as_u64()
            .filter(|limit| (1..=max_limit).contains(limit))
            .and_then(|limit| usize::try_from(limit).ok())
            .ok_or_else(|| format!("limit must be an integer between 1 and {max_limit}"))?,
    };
    let since_message_id = match params.get("sinceMessageId") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return Err("sinceMessageId must be a string".to_string()),
    };
    let since_seq = match params.get("sinceSeq") {
        None | Some(Value::Null) => None,
        Some(value) => match value.as_i64() {
            Some(seq) if seq >= 0 => Some(seq),
            _ => return Err("sinceSeq must be a non-negative integer".to_string()),
        },
    };
    let progressive_history = match params.get("historyDelivery") {
        None | Some(Value::Null) => false,
        Some(Value::String(s)) if s == "snapshot" => false,
        Some(Value::String(s)) if s == "progressive" => true,
        Some(_) => {
            return Err("historyDelivery must be \"snapshot\" or \"progressive\"".to_string())
        }
    };
    if timeline == ChatTimelineMode::Condensed {
        if since_message_id.is_some() {
            return Err(
                "sinceMessageId cannot be combined with timeline: \"condensed\"".to_string(),
            );
        }
        if progressive_history {
            return Err(
                "historyDelivery: \"progressive\" cannot be combined with timeline: \"condensed\""
                    .to_string(),
            );
        }
    } else if since_seq.is_some() {
        return Err("sinceSeq is only valid when timeline is \"condensed\"".to_string());
    }
    let delta_encoding = match params.get("deltaEncoding") {
        None | Some(Value::Null) => DeltaEncoding::Full,
        Some(Value::String(s)) if s == "full" => DeltaEncoding::Full,
        Some(Value::String(s)) if s == "incremental" => DeltaEncoding::Incremental,
        Some(_) => return Err("deltaEncoding must be \"full\" or \"incremental\"".to_string()),
    };
    // `projection` is optional: absent / `null` and the explicit `"slim"`
    // all select the slim projection — slim is the wire default since v8.0,
    // so no subscription class can receive unbudgeted tool/image bodies
    // (§5.5); any other value is `-32602` (a silently ignored typo could
    // otherwise select a projection the client did not intend).
    let projection = match params.get("projection") {
        None | Some(Value::Null) => Some(ConversationProjection::Slim),
        Some(Value::String(s)) if s == "slim" => Some(ConversationProjection::Slim),
        Some(_) => return Err("projection must be \"slim\"".to_string()),
    };
    Ok(ChatSubscribeParams {
        limit,
        agent_id,
        since_message_id,
        since_seq,
        timeline,
        delta_encoding,
        progressive_history,
        projection,
        replace_group: replace_group(params),
    })
}

/// Read the optional `replaceGroup` string shared by every channel's params.
fn replace_group(params: &Map<String, Value>) -> Option<String> {
    params
        .get("replaceGroup")
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// Echo a non-default delta encoding on a chat snapshot (CS-0 D2): every
/// snapshot an incremental subscription emits (seq-0 and lag recovery) carries
/// `deltaEncoding: "incremental"`, so the client can assert the daemon honored
/// the requested mode before appending fragments. Full mode stamps nothing —
/// default subscriptions stay byte-identical to the pre-#2675 wire shape.
pub(crate) fn stamp_delta_encoding(snapshot: &mut Value, encoding: DeltaEncoding) {
    if encoding == DeltaEncoding::Incremental {
        if let Some(obj) = snapshot.as_object_mut() {
            obj.insert("deltaEncoding".to_string(), json!("incremental"));
        }
    }
}

/// Echo negotiated history delivery on an atomic resume/recovery snapshot.
pub(crate) fn stamp_history_complete(snapshot: &mut Value, target: usize) {
    let received = snapshot["messages"].as_array().map_or(0, Vec::len);
    snapshot["historyDelivery"] = json!("progressive");
    snapshot["initialHistory"] = json!({"target":target,"received":received,"complete":true});
}

/// One bounded initial generation. Rows are held only until their individual
/// frame has been queued; subsequent reads walk below the captured boundary.
pub(crate) struct InitialHistory {
    target: usize,
    received: usize,
    before_seq: i64,
    total: Value,
    rows: std::collections::VecDeque<Value>,
}

impl InitialHistory {
    pub(crate) async fn start(
        api: &dyn WorkspaceApi,
        agent_id: &AgentId,
        target: usize,
    ) -> Result<(Value, Self), Error> {
        let mut snapshot = api.agent_history_batch(agent_id.clone(), None, 1).await?;
        // Capture the persisted boundary before the live overlay can replace
        // this row. Synthetic live ordinals must never decide which persisted
        // rows remain eligible (a count can lag an append on other API impls).
        let persisted = snapshot["messages"]
            .as_array()
            .and_then(|rows| rows.first())
            .map(|row| (row["id"].clone(), row["seq"].as_i64().unwrap_or(0)));

        overlay_live_state(
            api,
            agent_id,
            &mut snapshot,
            Some(ConversationProjection::Slim),
            1,
        )
        .await;
        let rows = snapshot["messages"].as_array().expect("history messages");
        let received = rows.len();
        let before_seq = persisted.map_or(0, |(id, seq)| {
            if rows.first().is_some_and(|row| row["id"] == id) {
                seq
            } else {
                seq.saturating_add(1)
            }
        });
        let history = Self {
            target,
            received,
            before_seq,
            total: snapshot["totalMessages"].clone(),
            rows: std::collections::VecDeque::new(),
        };
        snapshot["historyDelivery"] = json!("progressive");
        snapshot["initialHistory"] =
            json!({"target":target,"received":received,"complete":received == 0});
        snapshot["nextToken"] = Value::Null;
        snapshot["truncated"] = json!(false);
        Ok((snapshot, history))
    }

    pub(crate) fn batch_request(&self) -> Option<(i64, usize)> {
        (self.received < self.target && self.before_seq > 0 && self.rows.is_empty())
            .then_some((self.before_seq, self.target - self.received))
    }

    pub(crate) fn accept_batch(&mut self, mut batch: Value) {
        self.rows = batch["messages"]
            .as_array_mut()
            .expect("history messages")
            .drain(..)
            .collect();
        if self.rows.is_empty() {
            self.before_seq = 0;
        }
    }

    #[cfg(test)]
    async fn next(&mut self, api: &dyn WorkspaceApi, agent_id: &AgentId) -> Result<Value, Error> {
        if let Some((before, limit)) = self.batch_request() {
            self.accept_batch(
                api.agent_history_batch(agent_id.clone(), Some(before), limit)
                    .await?,
            );
        }
        Ok(self.next_frame().expect("batch loaded"))
    }

    pub(crate) fn next_frame(&mut self) -> Option<Value> {
        if self.batch_request().is_some() {
            return None;
        }

        if self.received < self.target {
            if let Some(row) = self.rows.pop_front() {
                self.before_seq = row["seq"].as_i64().expect("history seq");
                self.received += 1;
                return Some(
                    json!({"message":row,"target":self.target,"received":self.received,"complete":false}),
                );
            }
        }
        let next_token = intent_services::pagination::remint_backward_token(
            usize::try_from(self.before_seq).unwrap_or(0),
        );
        Some(
            json!({"target":self.target,"received":self.received,"complete":true,"nextToken":next_token,"truncated":next_token.is_some(),"totalMessages":self.total}),
        )
    }
}

pub(crate) fn build_history_push(subscription_id: &str, seq: u64, history: &Value) -> String {
    json!({"jsonrpc":"2.0","method":"subscription.push","params":{
        "subscriptionId":subscription_id,"kind":"history","seq":seq,"history":history
    }})
    .to_string()
}

/// Build a `subscription.push { kind: "timeline_delta", seq, timelineDelta }`
/// notification for condensed `chat.subscribe` tail settlement (§7.1).
pub(crate) fn build_timeline_delta_push(
    subscription_id: &str,
    seq: u64,
    timeline_delta: &Value,
) -> String {
    json!({
        "jsonrpc": "2.0",
        "method": "subscription.push",
        "params": {
            "subscriptionId": subscription_id,
            "kind": "timeline_delta",
            "seq": seq,
            "timelineDelta": timeline_delta,
        }
    })
    .to_string()
}

/// Build a `subscription.push { kind: "snapshot", seq, snapshot }` notification
/// (§3.3 / §6.1). `seq` is 0 for the initial full state.
pub(crate) fn build_snapshot_push(subscription_id: &str, seq: u64, snapshot: &Value) -> String {
    let frame = json!({
        "jsonrpc": "2.0",
        "method": "subscription.push",
        "params": {
            "subscriptionId": subscription_id,
            "kind": "snapshot",
            "seq": seq,
            "snapshot": snapshot,
        }
    });
    serde_json::to_string(&frame).unwrap_or_default()
}

/// [`build_snapshot_push`] for a paged collection snapshot (§6.9 "Paged
/// snapshots"): the frame additionally carries `nextToken` — `null` when the
/// snapshot is the whole collection, else the token the client passes to
/// the channel's list read for the remaining rows.
pub(crate) fn build_paged_snapshot_push(
    subscription_id: &str,
    seq: u64,
    snapshot: &Value,
    next_token: Option<&str>,
) -> String {
    let frame = json!({
        "jsonrpc": "2.0",
        "method": "subscription.push",
        "params": {
            "subscriptionId": subscription_id,
            "kind": "snapshot",
            "seq": seq,
            "snapshot": snapshot,
            "nextToken": next_token,
        }
    });
    serde_json::to_string(&frame).unwrap_or_default()
}

/// The `workspace` / `agent` seq-0 snapshot (§6.9 "Paged snapshots"): the
/// first page of the channel's list read and its continuation token, or
/// `None` for any other channel. Every caller gets the paged frame. A read
/// error degrades to an empty complete page, like [`channel_snapshot`].
pub(crate) async fn paged_collection_snapshot(
    api: &dyn WorkspaceApi,
    channel: Channel,
    workspace_id: &WorkspaceId,
    include_retired: bool,
) -> Option<(Value, Option<String>)> {
    match channel {
        Channel::Workspace => {
            let filter = intent_core::WorkspaceListFilter::new(true, include_retired);
            Some(
                match api.list_workspaces_page(filter, true, None, None).await {
                    Ok(page) => (
                        serde_json::to_value(page.workspaces)
                            .unwrap_or_else(|_| Value::Array(Vec::new())),
                        page.next_token,
                    ),
                    Err(_) => (Value::Array(Vec::new()), None),
                },
            )
        }
        Channel::Agent => Some(
            match api
                .agent_list_page(
                    workspace_id.clone(),
                    intent_core::AgentListSelection::Active,
                    None,
                    None,
                )
                .await
            {
                Ok(page) => (
                    serde_json::to_value(page.agents).unwrap_or_else(|_| Value::Array(Vec::new())),
                    page.next_token,
                ),
                Err(_) => (Value::Array(Vec::new()), None),
            },
        ),
        _ => None,
    }
}

/// Build a `subscription.push { kind: "delta", seq, delta }` notification
/// (§3.3 / §6.3). `delta` carries the per-entity `{ added, updated, removedIds }`.
pub(crate) fn build_delta_push(subscription_id: &str, seq: u64, delta: &Value) -> String {
    let frame = json!({
        "jsonrpc": "2.0",
        "method": "subscription.push",
        "params": {
            "subscriptionId": subscription_id,
            "kind": "delta",
            "seq": seq,
            "delta": delta,
        }
    });
    serde_json::to_string(&frame).unwrap_or_default()
}

/// Map one `note:*` bus change event to a note-channel delta by re-reading the
/// latest entity (TB-0 §2.2 option B). `note:created` → `added`, `note:updated`
/// → `updated`, `note:deleted` → `removedIds`. Returns `None` for events that do
/// not translate (no `noteId`, unrelated type, or a re-read miss). The
/// subscription's `projection` (v8.2, monorepo#3586) shapes the re-read rows:
/// slim serves the same bounded [`note_list_slim_row`] as the seq-0 snapshot,
/// so no note-channel frame class escapes the bound.
pub(crate) async fn note_delta(
    api: &dyn WorkspaceApi,
    workspace_id: &WorkspaceId,
    event: &Event,
    projection: Option<NoteListProjection>,
    max_content_bytes: Option<usize>,
) -> Option<Value> {
    let note_id = event.data.get("noteId").and_then(Value::as_str)?;
    match event.event_type.as_str() {
        NOTE_CREATED => {
            let note = api
                .get_note(workspace_id.clone(), NoteId::from(note_id))
                .await
                .ok()?;
            Some(json!({ "added": [note_row(note, projection, max_content_bytes)?] }))
        }
        NOTE_UPDATED => {
            let note = api
                .get_note(workspace_id.clone(), NoteId::from(note_id))
                .await
                .ok()?;
            Some(json!({ "updated": [note_row(note, projection, max_content_bytes)?] }))
        }
        NOTE_DELETED => Some(json!({ "removedIds": [note_id] })),
        _ => None,
    }
}

/// Serialize one note-channel row under the subscription's projection: full
/// (`None`) keeps the complete wire `Note` byte-identical to before;
/// [`NoteListProjection::Slim`] serves the bounded `note.list` slim row
/// (`content` → `contentPreview` + `contentLength`, §5.2). A full row under
/// `maxContentBytes` is cut by the truncated-read rule
/// ([`intent_core::note_bounded_row`]); slim rows carry no `content`, so the
/// limit has no effect on them.
fn note_row(
    note: Note,
    projection: Option<NoteListProjection>,
    max_content_bytes: Option<usize>,
) -> Option<Value> {
    match (projection, max_content_bytes) {
        (Some(NoteListProjection::Slim), _) => Some(note_list_slim_row(note)),
        (None, Some(limit)) => Some(intent_core::note_bounded_row(note, limit)),
        (None, None) => serde_json::to_value(note).ok(),
    }
}

/// Whether a channel is global (no `workspaceId` scope on its bus filter). Only
/// `workspace` is per-user/global; every other v1.0 channel is workspace-scoped.
pub(crate) fn channel_is_global(channel: Channel) -> bool {
    matches!(channel, Channel::Workspace)
}

/// The wire name of a channel, for log fields.
pub(crate) fn channel_name(channel: Channel) -> &'static str {
    match channel {
        Channel::Note => "note",
        Channel::Task => "task",
        Channel::Agent => "agent",
        Channel::Workspace => "workspace",
        Channel::Comment => "comment",
        Channel::Chat => "chat",
        Channel::NotePresence => "note.presence",
        Channel::PresenceFocus => "presence.focus",
    }
}

/// Default duration threshold in milliseconds for a subscribe fast-path
/// snapshot: a subscription whose seq-0 snapshot takes longer than this from
/// request receipt to being queued on the outbound lane draws a WARN.
///
/// The fast-path is intercepted in [`crate::conn::process_frame`] BEFORE the
/// JSON-RPC dispatcher, so it never enters the `rpc_dispatch` span the
/// `RpcProfileLayer` duration guardrail watches — this threshold is its
/// equivalent for snapshot emission (intent-hq/intent#3707).
pub const DEFAULT_SNAPSHOT_DURATION_WARN_MS: u64 = 200;
/// Env override for the subscribe fast-path snapshot duration threshold in
/// milliseconds (u64). Read once on first use; unparseable values fall back
/// to [`DEFAULT_SNAPSHOT_DURATION_WARN_MS`] (same convention as the
/// `rpc_profile` thresholds).
pub const SNAPSHOT_DURATION_WARN_ENV: &str = "INTENTD_SUBSCRIBE_SNAPSHOT_WARN_MS";

/// Target the snapshot-timing WARN events are emitted under.
const SNAPSHOT_WARN_TARGET: &str = "intent_transport::subscribe_profile";

/// Parse an override value into the snapshot duration threshold, falling back
/// to the default when absent or unparseable.
fn snapshot_warn_threshold_from(raw: Option<String>) -> Duration {
    Duration::from_millis(
        raw.and_then(|v| v.trim().parse().ok())
            .unwrap_or(DEFAULT_SNAPSHOT_DURATION_WARN_MS),
    )
}

/// The process-wide snapshot duration threshold, honoring the
/// [`SNAPSHOT_DURATION_WARN_ENV`] override (read once).
fn snapshot_warn_threshold() -> Duration {
    static THRESHOLD: OnceLock<Duration> = OnceLock::new();
    *THRESHOLD.get_or_init(|| {
        snapshot_warn_threshold_from(std::env::var(SNAPSHOT_DURATION_WARN_ENV).ok())
    })
}

/// Process-wide count of subscribe fast-path snapshots currently in flight
/// (request received, seq-0 snapshot not yet queued). Lets a slow-snapshot
/// WARN distinguish concurrent-load slowness from a request that is slow in
/// isolation.
static SNAPSHOT_IN_FLIGHT: AtomicU64 = AtomicU64::new(0);

/// Emit the slow-snapshot WARN when `elapsed` exceeds `threshold`. Returns
/// whether the WARN fired (unit-testable without a subscriber).
fn maybe_warn_slow_snapshot(
    channel: &'static str,
    scope: &str,
    elapsed: Duration,
    threshold: Duration,
    in_flight: u64,
) -> bool {
    if elapsed <= threshold {
        return false;
    }
    // `elapsed_ms` is fractional: `as_millis()` truncation would render a
    // marginal breach (e.g. 200.5ms over a 200ms budget) as equal to the
    // threshold, hiding it from threshold-based log queries.
    tracing::warn!(
        target: SNAPSHOT_WARN_TARGET,
        channel,
        scope,
        elapsed_ms = elapsed.as_secs_f64() * 1000.0,
        threshold_ms =
            u64::try_from(threshold.as_millis().min(u128::from(u64::MAX))).unwrap_or(u64::MAX),
        in_flight,
        "subscribe fast-path snapshot exceeded duration budget"
    );
    true
}

/// Times one subscribe fast-path request from receipt to its seq-0 snapshot
/// frame being queued on the outbound lane, warning above the threshold
/// (intent-hq/intent#3707). Started by the connection task when the request
/// is handled and carried into the spawned forwarder, so the measured
/// interval covers bus wiring, response enqueue, task spawn scheduling, AND
/// snapshot materialization. `scope` is the workspace id (or the agent id
/// for the chat channel; `"global"` for the global workspace channel).
///
/// Hot-path cost is one `Instant::now()` plus two relaxed atomic ops on the
/// process-wide in-flight counter; dropping without [`Self::snapshot_emitted`]
/// (send failure / connection gone) just releases the counter.
pub(crate) struct SnapshotTimer {
    channel: &'static str,
    scope: String,
    started: Instant,
    finished: bool,
}

impl SnapshotTimer {
    pub(crate) fn start(channel: Channel, scope: &str) -> Self {
        SNAPSHOT_IN_FLIGHT.fetch_add(1, Ordering::Relaxed);
        Self {
            channel: channel_name(channel),
            scope: scope.to_string(),
            started: Instant::now(),
            finished: false,
        }
    }

    /// Record that the seq-0 snapshot frame was queued for this subscription,
    /// warning when the interval since [`Self::start`] exceeded the
    /// threshold. `in_flight` in the log includes this request itself.
    pub(crate) fn snapshot_emitted(mut self) {
        self.finished = true;
        let in_flight = SNAPSHOT_IN_FLIGHT.fetch_sub(1, Ordering::Relaxed);
        maybe_warn_slow_snapshot(
            self.channel,
            &self.scope,
            self.started.elapsed(),
            snapshot_warn_threshold(),
            in_flight,
        );
    }
}

impl Drop for SnapshotTimer {
    fn drop(&mut self) {
        if !self.finished {
            SNAPSHOT_IN_FLIGHT.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// Target the chat subscription lifecycle INFO records are emitted under.
/// Content-free like the [`SNAPSHOT_WARN_TARGET`] records — channel, scope,
/// subscription id, flags, and counts only, never message content.
const LIFECYCLE_TARGET: &str = "intent_transport::subscription_lifecycle";

/// Record an accepted `chat.subscribe`: the bus subscription is wired, but the
/// forwarder is only spawned after the reply enqueue succeeds — a failed
/// enqueue closes this record with an immediate teardown record instead.
/// `since` is whether the client asked to resume (§7.1), not the id itself.
pub(crate) fn trace_chat_subscribe(scope: &str, subscription_id: &str, since: bool) {
    tracing::info!(
        target: LIFECYCLE_TARGET,
        channel = channel_name(Channel::Chat),
        scope,
        subscription_id,
        stage = "subscribe",
        since,
        "chat subscription lifecycle"
    );
}

/// Record the seq-0 snapshot a chat forwarder queued (logged after the frame
/// lands on the outbound lane, so the record never overstates progress).
/// `resumed` mirrors the snapshot's §7.1 resume-outcome key verbatim: omitted
/// when the snapshot carries no `resumed` key (no resume requested), else
/// `true`/`false` for an honored/declined resume — so the record alone
/// distinguishes "no resume attempted" from "resume failed". `page_size` is
/// the number of messages the emitted page carries.
pub(crate) fn trace_chat_snapshot(scope: &str, subscription_id: &str, snapshot: &Value) {
    let resumed = snapshot.get("resumed").and_then(serde_json::Value::as_bool);
    let page_size = snapshot
        .get("messages")
        .or_else(|| snapshot.get("items"))
        .and_then(serde_json::Value::as_array)
        .map_or(0, Vec::len);
    tracing::info!(
        target: LIFECYCLE_TARGET,
        channel = channel_name(Channel::Chat),
        scope,
        subscription_id,
        stage = "snapshot",
        resumed,
        page_size,
        "chat subscription lifecycle"
    );
}

/// Record a chat forwarder loop exiting. `reason` is a fixed vocabulary:
/// `client_closed` (the outbound lane is gone), `bus_closed`, or
/// `membership_revoked` (the subscriber lost the agent's workspace).
pub(crate) fn trace_chat_forwarder_exit(scope: &str, subscription_id: &str, reason: &'static str) {
    tracing::info!(
        target: LIFECYCLE_TARGET,
        channel = channel_name(Channel::Chat),
        scope,
        subscription_id,
        stage = "forwarder_exit",
        reason,
        "chat subscription lifecycle"
    );
}

/// Record a chat subscription leaving the connection's registry —
/// `chat.unsubscribe`, a `replaceGroup` replacement, or connection close (all
/// three abort the forwarder, so this is the only teardown signal those paths
/// produce) — or, before any registry entry exists, a subscribe whose reply
/// enqueue failed, so every subscribe record is closed by a terminal record.
pub(crate) fn trace_chat_teardown(scope: &str, subscription_id: &str) {
    tracing::info!(
        target: LIFECYCLE_TARGET,
        channel = channel_name(Channel::Chat),
        scope,
        subscription_id,
        stage = "teardown",
        "chat subscription lifecycle"
    );
}

/// The bus event types a channel tails for deltas (TB-0 §3). The `agent:stream:*`
/// chat family is intentionally excluded (deferred per design R7).
pub(crate) fn channel_event_types(channel: Channel) -> Vec<String> {
    let types: &[&str] = match channel {
        Channel::Note => &[NOTE_CREATED, NOTE_UPDATED, NOTE_DELETED],
        Channel::Task => &[
            NOTE_CREATED,
            NOTE_UPDATED,
            NOTE_DELETED,
            TASK_STATUS_CHANGED,
        ],
        Channel::Agent => &[
            AGENT_CREATED,
            AGENT_STARTED,
            AGENT_COMPLETED,
            AGENT_FAILED,
            AGENT_IDLE,
            AGENT_STATUS_CHANGED,
            AGENT_RENAMED,
            AGENT_UPDATED,
            AGENT_RETIRED,
            AGENT_RESTORED,
            AGENT_DELETED,
        ],
        Channel::Workspace => &[
            // These events are published after persistence, including content
            // activity triggers. Reuse the authorized workspace row projection.
            NOTE_CREATED,
            NOTE_UPDATED,
            AGENT_MESSAGE,
            intent_core::events::HOST_MEMBERS_CHANGED,
            WORKSPACE_CREATED,
            WORKSPACE_UPDATED,
            WORKSPACE_DELETED,
            WORKSPACE_ACTIVITY_CHANGED,
            WORKSPACE_ATTENTION_CHANGED,
            WORKSPACE_DISPLAY_STATUS_CHANGED,
            WORKSPACE_WAITING_CHANGED,
            WORKSPACE_SCRIPTS_RUNNING_CHANGED,
            WORKSPACE_BACKGROUND_TASKS_RUNNING_CHANGED,
            PR_LINKED,
            PR_UPDATED,
            PR_UNLINKED,
            GIT_ROOT_REGISTERED,
            GIT_ROOT_UPDATED,
            GIT_ROOT_UNREGISTERED,
            PR_MONITOR_REGISTERED,
            PR_MONITOR_CHANGED,
            PR_MONITOR_COMPLETED,
            PR_MONITOR_CANCELLED,
        ],
        Channel::Comment => &[COMMENT_ADDED, COMMENT_DELETED, COMMENT_RESOLVED],
        // The chat channel is the one consumer of the content-bearing
        // `chat:stream:delta` firehose (CS-0); the forwarder additionally
        // filters these to one agent by `sessionId == agentId`.
        // `agent:message` is tailed for NON-assistant rows (user/system/tool
        // persists — queue drains, direct sends, model switches) so
        // subscribers render them live without a refetch; assistant echoes
        // map to `None` (the stream + terminal reconcile owns assistant
        // content).
        Channel::Chat => &[
            CHAT_STREAM_DELTA,
            AGENT_TOOL_CALL,
            AGENT_STREAM_END,
            AGENT_MESSAGE,
            AGENT_UPDATED,
        ],
        // Transient only: the forwarder narrows the workspace-wide stream to
        // one note by `data.noteId` ([`note_presence_delta`]).
        Channel::NotePresence => &[NOTE_PRESENCE],
        Channel::PresenceFocus => &[],
    };
    types.iter().map(std::string::ToString::to_string).collect()
}

/// Materialize a channel's seq-0 snapshot as a JSON array (TB-0 §1.4). On a read
/// error the snapshot degrades to the empty array rather than failing the
/// subscription. `note_id` is required by the per-note `comment` channel.
pub(crate) async fn channel_snapshot(
    api: &dyn WorkspaceApi,
    channel: Channel,
    workspace_id: &WorkspaceId,
    note_id: Option<&NoteId>,
) -> Value {
    let empty = || Value::Array(Vec::new());
    match channel {
        Channel::Note => match api.list_notes(workspace_id).await {
            Ok(notes) => serde_json::to_value(notes).unwrap_or_else(|_| empty()),
            Err(_) => empty(),
        },
        // Task snapshot rows are note-shaped entities enriched with the
        // additive `specLinked` flag (same semantics as `task.list`, §5.4).
        // The dedicated [`task_snapshot`] also hands the forwarder the link
        // set it needs to seed the stateful task-delta mapper.
        Channel::Task => task_snapshot(api, workspace_id).await.0,
        Channel::Agent => match api.agent_list(workspace_id.clone()).await {
            Ok(agents) => serde_json::to_value(agents).unwrap_or_else(|_| empty()),
            Err(_) => empty(),
        },
        // Archived workspaces are included so the snapshot agrees with the
        // deltas (which upsert archived workspaces as `updated`); clients
        // filter by `status` (intent-hq/monorepo#775).
        // Lite list: cheap status aggregates (taskStats/displayStatus)
        // only — no notes/sessions enrichment. Full list was
        // multi-MB.
        // Retired workspaces are opt-in: the generic path never includes
        // them; `workspace.subscribe { includeRetired: true }` routes
        // through [`workspace_snapshot`] directly.
        Channel::Workspace => workspace_snapshot(api, false).await,
        Channel::Comment => match note_id {
            Some(note_id) => match api
                .comment_list(
                    workspace_id.clone(),
                    note_id.clone(),
                    None,
                    None,
                    None,
                    true,
                )
                .await
            {
                Ok(result) => serde_json::to_value(result.threads).unwrap_or_else(|_| empty()),
                Err(_) => empty(),
            },
            None => empty(),
        },
        // The chat channel uses the dedicated `chat_snapshot` /
        // `forward_chat_subscription` path (a per-agent `messages[]` object
        // snapshot, CS-0 D3), so this generic arm is unreachable. The
        // note-presence channel's snapshot is the join's return value
        // (`note_presence_join`, served by `forward_note_presence_subscription`).
        Channel::Chat | Channel::NotePresence | Channel::PresenceFocus => empty(),
    }
}

/// The `comment` channel's paged seq-0 snapshot (bounded reads): the first
/// `comment.list` page of `limit` threads (comments included) and its
/// `nextToken`. On a read error the snapshot degrades to the empty array.
pub(crate) async fn comment_snapshot_page(
    api: &dyn WorkspaceApi,
    workspace_id: &WorkspaceId,
    note_id: &NoteId,
    limit: usize,
) -> (Value, Option<String>) {
    let Ok(result) = api
        .comment_list(
            workspace_id.clone(),
            note_id.clone(),
            None,
            None,
            None,
            true,
        )
        .await
    else {
        return (Value::Array(Vec::new()), None);
    };
    let page = intent_core::note_read_bounds::PageRequest::new(Some(limit), limit, limit, None);
    match intent_core::note_read_bounds::comment_list_page(
        result.threads,
        workspace_id.as_str(),
        note_id.as_str(),
        &page,
        intent_core::note_read_bounds::NOTE_READ_BUDGET_BYTES,
    ) {
        Ok((rows, next)) => (Value::Array(rows), next),
        Err(_) => (Value::Array(Vec::new()), None),
    }
}

/// The `workspace` channel's seq-0 snapshot: the lite list with archived
/// rows (clients filter by `status`, intent-hq/monorepo#775) and retired rows
/// only when the subscriber passed `includeRetired: true`. On a read error
/// the snapshot degrades to the empty array.
pub(crate) async fn workspace_snapshot(api: &dyn WorkspaceApi, include_retired: bool) -> Value {
    let filter = intent_core::WorkspaceListFilter::new(true, include_retired);
    match api.list_workspaces_lite(filter).await {
        Ok(workspaces) => {
            serde_json::to_value(workspaces).unwrap_or_else(|_| Value::Array(Vec::new()))
        }
        Err(_) => Value::Array(Vec::new()),
    }
}

/// Materialize the chat channel's seq-0 snapshot: the newest page of
/// `agent.getConversation` as the `{ agentId, messages, truncated,
/// totalMessages, nextToken }` OBJECT (CS-0 D3), reused verbatim from the
/// existing paginated read, then — when the live-turn slot holds a message not
/// yet in that page — its partial assistant message merged in (CS-0 D5) so a
/// `chat.subscribe` arriving mid-turn reconstructs a coherent in-flight message.
///
/// **Bounded** (monorepo#958): exactly ONE conversation read, with no
/// `nextToken` follow-up and the validated subscription limit (default twenty),
/// so the snapshot fetches/decodes only its
/// bounded newest page regardless of transcript length — the paginated op
/// selects just that page SQL-side and never re-hydrates the full history.
/// Older pages stay client-pulled via `agent.getConversation { nextToken }`.
/// [`WorkspaceApi::agent_is_busy`] decides the merged message's `isStreaming`
/// flag, NOT whether to merge at all (monorepo#2104): a populated
/// `agent_live_turn` slot whose worker is gone (mid-turn crash, a flush that
/// failed with a non-UNIQUE store error and kept the slot as the only copy of
/// the content) still holds real output the user watched arrive, so it is
/// served — just never as "streaming". The invariant that survives is the one
/// that mattered: an orphaned slot MUST NOT surface a phantom *streaming*
/// message. An EMPTY orphan slot is skipped entirely, so a dead turn that
/// streamed nothing adds no blank row. On a read error the snapshot degrades to
/// an empty messages page rather than failing the subscription (matching
/// [`channel_snapshot`]'s degrade-to-empty pattern).
///
/// **Resume (§7.1).** When `since_message_id` is provided, the same bounded
/// newest page is read (still exactly ONE read — the resume is a post-filter,
/// never a second fetch), then [`apply_resume_filter`] trims it: if the id is
/// found in the page the snapshot carries only the messages AFTER it with
/// `resumed: true`; otherwise (unknown / pruned / older than the bounded page)
/// the full standard page is served with `resumed: false` so the client
/// rehydrates. The live-turn merge and activity-flags overlay apply in both
/// cases, after the filter, so an in-flight partial is never trimmed away.
pub(crate) async fn chat_snapshot(
    api: &dyn WorkspaceApi,
    agent_id: &AgentId,
    since_message_id: Option<&str>,
    projection: Option<ConversationProjection>,
    limit: usize,
) -> Value {
    let (mut snapshot, overlay) = match api
        .agent_get_conversation(
            agent_id.clone(),
            Some(i64::try_from(limit).expect("chat limit fits in i64")),
            None,
            None,
            None,
            None,
            projection,
            false,
        )
        .await
    {
        Ok(v) => (v, true),
        // A refused read (a non-member's guarded page, multiplayer w3 — or an
        // unknown agent) serves the empty page WITHOUT the live overlay: the
        // in-flight turn and activity flags are not membership-gated, so
        // overlaying them would leak the live turn the persisted page just
        // refused. A transient read error keeps the overlay only for an
        // administrator: for a collaborator the guarded read is the ONLY
        // membership check on this path, and a failure inside the guard
        // itself (store error) has verified nothing.
        Err(err) => {
            let refused = matches!(err, Error::Forbidden(_) | Error::NotFound(_));
            (
                json!({
                    "agentId": agent_id.as_str(),
                    "messages": [],
                    "truncated": false,
                    "totalMessages": 0,
                    "nextToken": Value::Null,
                }),
                !refused && !crate::context::is_non_administrator_caller(),
            )
        }
    };
    if let Some(since) = since_message_id {
        apply_resume_filter(&mut snapshot, since);
    }
    if overlay {
        overlay_live_state(api, agent_id, &mut snapshot, projection, limit).await;
    }
    snapshot
}

/// [`chat_snapshot`] for the lag self-heal path — fallible instead of
/// degrade-to-empty. A recovery snapshot is emitted at a LATER `seq` than
/// content the client already rendered, so the seq-0 degrade contract is
/// inverted here: serving `{ messages: [] }` would make the client rebuild an
/// already-rendered transcript as EMPTY on a transient read failure, strictly
/// worse than the lag it was healing. The read is retried once (same policy as
/// the terminal reconcile's re-read); a persistent failure returns `None` and
/// the caller keeps the recovery pending instead of emitting anything. Still
/// bounded: at most two page reads per attempt, no resume filter (recovery
/// always serves the full standard page).
pub(crate) async fn chat_recovery_snapshot(
    api: &dyn WorkspaceApi,
    agent_id: &AgentId,
    projection: Option<ConversationProjection>,
    limit: usize,
) -> Option<Value> {
    let read = || {
        api.agent_get_conversation(
            agent_id.clone(),
            Some(i64::try_from(limit).expect("chat limit fits in i64")),
            None,
            None,
            None,
            None,
            projection,
            false,
        )
    };
    let mut snapshot = match read().await {
        Ok(v) => v,
        Err(_) => read().await.ok()?,
    };
    overlay_live_state(api, agent_id, &mut snapshot, projection, limit).await;
    Some(snapshot)
}

/// Overlay live activity flags onto a condensed chat snapshot.
async fn overlay_condensed_activity_flags(
    api: &dyn WorkspaceApi,
    agent_id: &AgentId,
    snapshot: &mut Value,
) {
    let flags = api.agent_activity_flags(agent_id.clone()).await;
    if let (Some(obj), Some(flag_obj)) = (snapshot.as_object_mut(), flags.as_object()) {
        for (key, value) in flag_obj {
            obj.insert(key.clone(), value.clone());
        }
    }
}

/// Build the seq-0 snapshot for `chat.subscribe { timeline: "condensed" }` (§7.1).
///
/// When `since_seq` is supplied and falls within the current tail request scope
/// (fitting within `SLIM_PAGE_BUDGET_BYTES`), returns a `resumed: true` snapshot
/// carrying `replaceFromSeq`, tail `items`, and the exact older-boundary
/// `hasOlder` / `nextToken`. Otherwise returns a full bounded condensed snapshot
/// (with `resumed: false` when `since_seq` was supplied, omitted on fresh subscribes).
pub(crate) async fn condensed_chat_snapshot(
    api: &dyn WorkspaceApi,
    agent_id: &AgentId,
    since_seq: Option<i64>,
    limit: usize,
) -> Value {
    if let Some(seq) = since_seq {
        match api
            .agent_get_condensed_tail_delta(agent_id.clone(), Some(seq), limit)
            .await
        {
            Ok(resp) => {
                if resp.get("frameKind").and_then(Value::as_str) == Some("timeline_delta") {
                    let td = &resp["timelineDelta"];
                    let mut snap = json!({
                        "agentId": agent_id.as_str(),
                        "timeline": "condensed",
                        "classifierVersion": intent_core::condensed_timeline::TIMELINE_CLASSIFIER_VERSION,
                        "resumed": true,
                        "replaceFromSeq": td["replaceFromSeq"],
                        "items": td["items"],
                        "hasOlder": td["hasOlder"],
                        "nextToken": td["nextToken"],
                        "totalMessages": td["totalMessages"],
                        "turnInFlight": td["turnInFlight"],
                        "lastStreamActivityAt": resp.get("lastStreamActivityAt").cloned().unwrap_or(Value::Null),
                    });
                    overlay_condensed_activity_flags(api, agent_id, &mut snap).await;
                    return snap;
                }
                if let Some(mut snap) = resp.get("snapshot").cloned() {
                    if let Some(obj) = snap.as_object_mut() {
                        obj.insert("timeline".to_string(), json!("condensed"));
                        obj.insert("resumed".to_string(), json!(false));
                    }
                    overlay_condensed_activity_flags(api, agent_id, &mut snap).await;
                    return snap;
                }
            }
            Err(err) => {
                let refused = matches!(err, Error::Forbidden(_) | Error::NotFound(_));
                let mut snap = json!({
                    "agentId": agent_id.as_str(),
                    "timeline": "condensed",
                    "classifierVersion": intent_core::condensed_timeline::TIMELINE_CLASSIFIER_VERSION,
                    "resumed": false,
                    "items": [],
                    "totalMessages": 0,
                    "hasOlder": false,
                    "nextToken": Value::Null,
                });
                if !refused && !crate::context::is_non_administrator_caller() {
                    overlay_condensed_activity_flags(api, agent_id, &mut snap).await;
                }
                return snap;
            }
        }
    }

    let req = intent_core::condensed_timeline::CondensedTimelineRequest {
        agent_id: agent_id.clone(),
        workspace_id: None,
        limit: Some(i64::try_from(limit).unwrap_or(20)),
        next_token: None,
        around_message_id: None,
        around_seq: None,
        include_in_progress: true,
    };
    let (mut snapshot, overlay) = match api.agent_get_condensed_timeline(req).await {
        Ok(mut v) => {
            if let Some(obj) = v.as_object_mut() {
                obj.insert("timeline".to_string(), json!("condensed"));
            }
            (v, true)
        }
        Err(err) => {
            let refused = matches!(err, Error::Forbidden(_) | Error::NotFound(_));
            (
                json!({
                    "agentId": agent_id.as_str(),
                    "timeline": "condensed",
                    "classifierVersion": intent_core::condensed_timeline::TIMELINE_CLASSIFIER_VERSION,
                    "items": [],
                    "totalMessages": 0,
                    "hasOlder": false,
                    "nextToken": Value::Null,
                }),
                !refused && !crate::context::is_non_administrator_caller(),
            )
        }
    };
    if overlay {
        overlay_condensed_activity_flags(api, agent_id, &mut snapshot).await;
    }
    snapshot
}

/// Fallible condensed recovery snapshot for lag / transcript invalidation (§7.1).
pub(crate) async fn condensed_chat_recovery_snapshot(
    api: &dyn WorkspaceApi,
    agent_id: &AgentId,
    limit: usize,
) -> Option<Value> {
    let read = || {
        api.agent_get_condensed_timeline(
            intent_core::condensed_timeline::CondensedTimelineRequest {
                agent_id: agent_id.clone(),
                workspace_id: None,
                limit: Some(i64::try_from(limit).unwrap_or(20)),
                next_token: None,
                around_message_id: None,
                around_seq: None,
                include_in_progress: true,
            },
        )
    };
    let mut snapshot = match read().await {
        Ok(v) => v,
        Err(_) => read().await.ok()?,
    };
    if let Some(obj) = snapshot.as_object_mut() {
        obj.insert("timeline".to_string(), json!("condensed"));
    }
    overlay_condensed_activity_flags(api, agent_id, &mut snapshot).await;
    Some(snapshot)
}

/// Settlement outcome for a condensed subscription event (`agent:message`,
/// `agent:stream:end`, or promoted-state `agent:updated`).
pub(crate) enum CondensedSettlement {
    TimelineDelta(Value),
    ResetSnapshot(Value),
}

/// Re-project the tail scope for a condensed live settlement event.
pub(crate) async fn condensed_chat_settlement(
    api: &dyn WorkspaceApi,
    agent_id: &AgentId,
    limit: usize,
) -> Option<CondensedSettlement> {
    let resp = match api
        .agent_get_condensed_tail_delta(agent_id.clone(), None, limit)
        .await
    {
        Ok(v) => v,
        Err(_) => api
            .agent_get_condensed_tail_delta(agent_id.clone(), None, limit)
            .await
            .ok()?,
    };
    if resp.get("frameKind").and_then(Value::as_str) == Some("timeline_delta") {
        resp.get("timelineDelta")
            .cloned()
            .map(CondensedSettlement::TimelineDelta)
    } else if let Some(mut snap) = resp.get("snapshot").cloned() {
        if let Some(obj) = snap.as_object_mut() {
            obj.insert("timeline".to_string(), json!("condensed"));
            obj.insert("resumed".to_string(), json!(false));
        }
        overlay_condensed_activity_flags(api, agent_id, &mut snap).await;
        Some(CondensedSettlement::ResetSnapshot(snap))
    } else {
        None
    }
}

/// Whether an `agent:updated` event changes promoted pending-question or
/// pending-proposal state that can split a condensed timeline run.
pub(crate) fn is_condensed_promoted_update(event: &Event) -> bool {
    event.event_type == AGENT_UPDATED
        && (event.data.get("pendingQuestionsMessageId").is_some()
            || event.data.get("dismissedQuestionsMessageId").is_some()
            || event.data.get("pendingProposals").is_some()
            || event.data.get("proposalResolutions").is_some()
            || event.data.get("numQuestionsAsked").is_some()
            || event.data.get("questionsDismissed").is_some())
}

/// Overlay the live in-flight turn and activity flags onto a chat snapshot's
/// persisted page (shared by [`chat_snapshot`] and [`chat_recovery_snapshot`]).
/// The in-flight message's blocks are bounded under the subscription's
/// `projection` (the persisted page already arrived bounded from the read) —
/// without this, a slim subscriber connecting mid-turn could receive a seq-0
/// snapshot carrying a multi-MB live `tool_result`/`image` block, the exact
/// frame class the projection exists to prevent.
async fn overlay_live_state(
    api: &dyn WorkspaceApi,
    agent_id: &AgentId,
    snapshot: &mut Value,
    projection: Option<ConversationProjection>,
    limit: usize,
) {
    // Read busy BEFORE the slot, never after. The two reads are separate lock
    // acquisitions, so a turn can claim `busy` between them; `try_begin` clears a
    // stale slot under the busy lock before publishing the claim, which makes
    // `busy == true` ⇒ "the stale slot is already gone" — but only for a reader
    // in this order. Reversed, a snapshot could read the PREVIOUS turn's content
    // and then a freshly-claimed `busy`, and label stale content `isStreaming:
    // true` — the phantom-streaming state this whole gate exists to prevent. In
    // this order the residual interleaving is the harmless mirror: the new turn's
    // content labelled settled, which the next delta or snapshot corrects.
    let is_streaming = api.agent_is_busy(agent_id.clone());
    if let Some(live) = api.agent_live_turn(agent_id.clone()) {
        merge_live_turn(snapshot, agent_id, &live, is_streaming, projection, limit);
    }
    // Overlay the daemon-owned activity flags (PROTOCOL §7.1) so a client
    // arriving mid-turn renders the same `isResponding`/`isWaitingOnTool`/
    // `isWaitingForOtherAgents` (+ the companion `waitingForAgentIds` list)
    // and STAB-125 turn-liveness (`turnInFlight`/`lastStreamActivityAt`)
    // state as the `AgentLite` projection (§5.5).
    let flags = api.agent_activity_flags(agent_id.clone()).await;
    if let (Some(obj), Some(flag_obj)) = (snapshot.as_object_mut(), flags.as_object()) {
        for (key, value) in flag_obj {
            obj.insert(key.clone(), value.clone());
        }
    }
}

/// Trim a chat seq-0 snapshot to the messages AFTER `since` (§7.1 resume).
///
/// If `since` matches a message id in the bounded page, `messages` keeps only
/// the rows after it and the snapshot gains `resumed: true`; `truncated` /
/// `nextToken` are cleared (no gap exists — the client already holds
/// everything up to `since`). If `since` is not in the page (unknown, pruned,
/// or older than the bounded newest page — indistinguishable without a second
/// read, and the bounded-read contract forbids one), the page is left intact
/// and the snapshot gains `resumed: false`: the client must discard its cache
/// and rehydrate from the standard snapshot. `totalMessages` stays the
/// transcript-wide count in both cases (same semantics as the standard
/// snapshot, where `messages.len()` already ≠ `totalMessages` when truncated).
fn apply_resume_filter(snapshot: &mut Value, since: &str) {
    let Some(obj) = snapshot.as_object_mut() else {
        return;
    };
    let found_at = obj
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|arr| {
            arr.iter()
                .position(|m| m.get("id").and_then(Value::as_str) == Some(since))
        });
    match found_at {
        Some(idx) => {
            if let Some(arr) = obj.get_mut("messages").and_then(Value::as_array_mut) {
                arr.drain(..=idx);
            }
            obj.insert("resumed".to_string(), Value::Bool(true));
            obj.insert("truncated".to_string(), Value::Bool(false));
            obj.insert("nextToken".to_string(), Value::Null);
        }
        None => {
            obj.insert("resumed".to_string(), Value::Bool(false));
        }
    }
}

/// Append the live turn's assistant message to a chat snapshot's `messages` page
/// (CS-0 D5). Its `seq` is the next monotonic value (`totalMessages`, since seq
/// is contiguous from 0) and it carries `isStreaming: is_streaming` — `true`
/// while a worker still holds the turn's busy claim, as a render hint the
/// terminal reconcile clears via `streamingComplete`; `false` for an orphaned
/// slot (monorepo#2104), whose content is real but final. Idempotent: if the
/// turn's message already persisted (id present in the page) it is left
/// untouched, so a snapshot taken in the window between persist and slot-clear
/// never duplicates.
///
/// An orphaned slot with NO content blocks is skipped: there is nothing to show,
/// and a dead turn that streamed nothing must not add a blank assistant row. A
/// still-streaming turn keeps merging empty — a turn that has only just begun
/// legitimately has no blocks yet, and the client needs the id to reconcile
/// against.
///
/// **Chat count and slim page budget (§5.5).** The live row counts inside the
/// requested snapshot window. Under `projection: "slim"` the merged page is
/// re-budgeted after the append: the persisted page arrived within
/// [`SLIM_PAGE_BUDGET_BYTES`], but `slim_message_blocks` caps block *bodies*,
/// not block *count*, so a streaming turn with hundreds of capped blocks can
/// weigh MBs on its own — added beside an at-budget persisted page, the seq-0
/// frame would blow the budget the read path just enforced. The live turn is
/// the newest row and the page's anchor (always kept; if it alone is over
/// budget it is cut to fit, see `fit_oversized_slim_row`); oldest persisted rows are evicted until the page fits, with
/// `truncated`/`nextToken` re-minted at the first evicted row (row `seq` is
/// contiguous from 0, so a row's seq IS its global oldest-indexed position)
/// so the client pulls the evicted rows via `agent.getConversation` exactly
/// like any budget-trimmed page. Full (absent-projection) merges enforce only
/// the message count, without byte budgeting, mirroring the read path.
fn merge_live_turn(
    snapshot: &mut Value,
    agent_id: &AgentId,
    live: &Value,
    is_streaming: bool,
    projection: Option<ConversationProjection>,
    limit: usize,
) {
    let Some(message_id) = live.get("messageId").and_then(Value::as_str) else {
        return;
    };
    let mut blocks = live
        .get("contentBlocks")
        .cloned()
        .unwrap_or_else(|| json!([]));
    // Bound the in-flight blocks under the slim projection (§5.5). No
    // write-time thumbnail exists mid-turn, so an oversized live image
    // degrades to data-omitted + flags; the terminal reconcile re-reads the
    // persisted row and serves the real thumbnail.
    if projection == Some(ConversationProjection::Slim) {
        if let Some(arr) = blocks.as_array_mut() {
            intent_services::tool_block::slim_message_blocks(arr, None);
        }
    }
    let populated = blocks.as_array().is_some_and(|b| !b.is_empty());
    if !is_streaming && !populated {
        return;
    }
    let Some(obj) = snapshot.as_object_mut() else {
        return;
    };
    let total = obj
        .get("totalMessages")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let messages = obj.entry("messages").or_insert_with(|| json!([]));
    let Some(arr) = messages.as_array_mut() else {
        return;
    };
    if arr
        .iter()
        .any(|m| m.get("id").and_then(Value::as_str) == Some(message_id))
    {
        return;
    }
    arr.push(json!({
        "id": message_id,
        "agentId": agent_id.as_str(),
        "seq": total,
        "role": "assistant",
        "contentBlocks": blocks,
        "timestamp": now_iso(),
        "isStreaming": is_streaming,
    }));
    obj.insert("totalMessages".to_string(), json!(total + 1));
    rebudget_merged_page(obj, projection, limit);
}

/// Re-apply the §5.5 slim page budget to a chat snapshot's `messages` page
/// after the live-turn append (see [`merge_live_turn`]'s budget note). The
/// newest row — the just-appended live turn — is the anchor and always
/// serves; oldest rows are evicted until the page fits the requested message limit
/// and, for slim projection, [`SLIM_PAGE_BUDGET_BYTES`], with
/// `truncated`/`nextToken` re-minted at the
/// oldest kept row's global position (its `seq`, contiguous from 0) so the
/// evicted rows stay reachable via `agent.getConversation { nextToken }`
/// with no gaps or duplicates. Sizes are counted through the same discarding
/// writer as the read path ([`intent_services::pagination::serialized_size`]),
/// so both sides of the budget agree on what a row weighs. No-op when the
/// merged page already fits — the common case, since the persisted page
/// arrived within budget and a typical live turn is small.
fn rebudget_merged_page(
    obj: &mut Map<String, Value>,
    projection: Option<ConversationProjection>,
    limit: usize,
) {
    let Some(arr) = obj.get_mut("messages").and_then(Value::as_array_mut) else {
        return;
    };
    let mut lo = arr.len().saturating_sub(limit);
    if projection == Some(ConversationProjection::Slim) {
        // Single-row bound (§5.5): a row that alone is over the budget — in
        // practice the live turn — is cut to fit first, so the always-kept
        // anchor can no longer push the seq-0 frame past the read budget.
        let sizes: Vec<usize> = arr[lo..]
            .iter_mut()
            .map(|row| {
                let bytes = intent_services::pagination::serialized_size(row);
                match row.get_mut("contentBlocks").and_then(Value::as_array_mut) {
                    Some(blocks) if bytes > SLIM_PAGE_BUDGET_BYTES => {
                        intent_services::tool_block::fit_oversized_slim_row(
                            blocks,
                            bytes,
                            SLIM_PAGE_BUDGET_BYTES,
                        )
                    }
                    _ => bytes,
                }
            })
            .collect();
        let (byte_lo, _hi) = intent_services::pagination::budget_page(
            &sizes,
            intent_services::pagination::BudgetAnchor::Newest,
            SLIM_PAGE_BUDGET_BYTES,
        );
        lo += byte_lo;
    }
    if lo == 0 {
        return;
    }
    let boundary = arr[lo].get("seq").and_then(Value::as_u64);
    arr.drain(..lo);
    if let Some(b) = boundary {
        obj.insert("truncated".to_string(), Value::Bool(true));
        let token = intent_services::pagination::remint_backward_token(
            usize::try_from(b).expect("value fits in usize"),
        )
        .map_or(Value::Null, Value::String);
        obj.insert("nextToken".to_string(), token);
    }
}

/// Stateful, event-payload-driven delta mapper for the per-agent chat channel
/// (CS-0 D2/D4/D6). Unlike the re-read channels, in-flight chat content is not
/// persisted until `stream:end`, so the forwarder builds block deltas straight
/// from the enriched `agent:stream:*` payloads (D4) and accumulates the per-block
/// state needed to emit the FULL current block on every change (D2). A turn's
/// blocks are keyed by their stable `{messageId}:{index}` id (D1): a text block's
/// first chunk arrives as `added`, each subsequent growth as `updated`; a tool
/// call synthesizes a `tool_use` block (then a `tool_result` block on completion,
/// D6). On `stream:end` it reconciles against the now-persisted message so the
/// client's accumulated state (seq-0 snapshot + deltas) equals a fresh
/// `agent.getConversation` snapshot (the CS-3 reconciliation invariant).
pub(crate) struct ChatDeltaState {
    agent_id: String,
    /// The subscription's text-chunk encoding (D2): full accumulated text per
    /// chunk, or append-only `textDelta` fragments (monorepo#2675).
    encoding: DeltaEncoding,
    /// The subscription's conversation projection (§5.5), fixed at subscribe
    /// time like the encoding. Every delta re-read (`agent:message` rows,
    /// terminal reconcile) passes it through so the accumulated client state
    /// stays byte-identical to a fresh snapshot under the SAME projection
    /// (the CS-3 reconciliation invariant).
    projection: Option<ConversationProjection>,
    /// `blockId` → accumulated text for `text` blocks. In full mode every
    /// chunk delta re-materializes it (D2); in incremental mode it is kept
    /// (O(chunk) appends, linear memory) but consulted only by the degraded
    /// best-effort terminal frame, which must carry authoritative full text
    /// in both modes — a fragment there would clobber the client's
    /// accumulation.
    text_acc: HashMap<String, String>,
    /// Completed snapshot rows can overlap queued chunks too. Keep their
    /// bounded-page text across turn finalization, separate from live state.
    snapshot_text: HashMap<String, String>,
    /// `blockId` → union of the `media` sidecar entries (§7.1) delivered for
    /// a `text` block so far this turn. In full mode every chunk delta
    /// carries the union (the block is full state, so latest-wins conflation
    /// stays lossless); in incremental mode only the chunk's newly resolved
    /// entries travel and this union backs the degraded terminal frame.
    media_acc: HashMap<String, Map<String, Value>>,
    /// `blockId`s emitted at least once this turn (added vs updated discriminator).
    seen_ids: HashSet<String>,
    /// `blockId`s emitted live this turn (to compute orphan `removedIds` at end).
    emitted_ids: HashSet<String>,
    /// The in-flight assistant message id (block-id prefix), learned from events.
    message_id: Option<String>,
    /// Last-known block per live block id, in first-sighting order — the
    /// content of the best-effort terminal frame when the terminal reconcile's
    /// re-read fails (the client must always receive a terminal frame).
    /// Text/thinking entries are `{type, id}` markers rebuilt from
    /// [`Self::text_acc`] at emit time; other blocks keep their full JSON.
    live_blocks: Vec<(String, Value)>,
}

impl ChatDeltaState {
    /// A fresh mapper for one chat subscription (one agent). The same instance is
    /// reused across turns; `finalize` resets the per-turn accumulation. The
    /// encoding is fixed for the subscription's lifetime (chosen at subscribe
    /// time) — a lag-recovery replacement mapper must be built with the SAME
    /// encoding.
    pub(crate) fn new(
        agent_id: &AgentId,
        encoding: DeltaEncoding,
        projection: Option<ConversationProjection>,
    ) -> Self {
        Self {
            agent_id: agent_id.as_str().to_string(),
            encoding,
            projection,
            text_acc: HashMap::new(),
            snapshot_text: HashMap::new(),
            media_acc: HashMap::new(),
            seen_ids: HashSet::new(),
            emitted_ids: HashSet::new(),
            message_id: None,
            live_blocks: Vec::new(),
        }
    }

    /// Seed the per-turn accumulation from a seq-0 snapshot that carries an
    /// in-flight assistant message (CS-0 D5): the message arriving mid-turn has
    /// already streamed some blocks, so prime `message_id`, mark each block id as
    /// already seen+emitted (subsequent chunks arrive as `updated`, not `added`),
    /// and pre-load each `text` block's accumulated text. In full mode the NEXT
    /// chunk delta then carries the FULL text (D2), not just the new fragment —
    /// without this, a resuming subscriber's first chunk would restart the text
    /// from empty until the terminal reconcile. In incremental mode
    /// (monorepo#2675) deltas carry only the post-snapshot fragment, so the
    /// pre-load doesn't shape the wire — but the accumulation still backs the
    /// DEGRADED terminal frame's best-effort full text, so seeding is identical
    /// in both modes. Completed rows also seed overlap text without becoming
    /// the mapper's active turn: their queued chunks can race the page read.
    pub(crate) fn seed_from_snapshot(&mut self, snapshot: &Value) {
        if snapshot.get("timeline").and_then(Value::as_str) == Some("condensed") {
            self.seed_from_condensed_snapshot(snapshot);
            return;
        }
        let Some(messages) = snapshot.get("messages").and_then(Value::as_array) else {
            return;
        };
        self.snapshot_text.clear();
        for msg in messages {
            self.seed_history_message(msg);
        }
        let Some(msg) = messages
            .iter()
            .find(|m| m.get("isStreaming") == Some(&Value::Bool(true)))
        else {
            return;
        };
        let Some(message_id) = msg.get("id").and_then(Value::as_str) else {
            return;
        };
        self.message_id = Some(message_id.to_string());
        let mut seeded = false;
        if let Some(blocks) = msg.get("contentBlocks").and_then(Value::as_array) {
            for block in blocks {
                let Some(bid) = block.get("id").and_then(Value::as_str) else {
                    continue;
                };
                self.seen_ids.insert(bid.to_string());
                self.emitted_ids.insert(bid.to_string());
                match block.get("type").and_then(Value::as_str) {
                    Some(t) if t == "text" || t == "thinking" => {
                        self.remember_text_marker(bid, t);
                        if let Some(text) = block.get("text").and_then(Value::as_str) {
                            self.text_acc.insert(bid.to_string(), text.to_string());
                        }
                        if let Some(media) = block.get("media").and_then(Value::as_object) {
                            self.media_acc.insert(bid.to_string(), media.clone());
                        }
                    }
                    _ => self.remember_block(bid, block),
                }
                seeded = true;
            }
        }
        // A just-started streaming row with no blocks yet is still rendered
        // as streaming by the snapshot consumer. Remember a placeholder empty
        // text block under the id the first persisted block will take, so a
        // DEGRADED terminal frame still carries one `streamingComplete`
        // entity for the row — an empty frame would leave the blank row
        // permanently streaming (the delta reducer flips `isStreaming` only
        // while applying an entity). Inert on the authoritative path (which
        // never reads `live_blocks`), and upserted over by the first real
        // chunk, which takes the same `{messageId}:0` id.
        if !seeded {
            self.remember_text_marker(&format!("{message_id}:0"), "text");
        }
    }

    /// Seed overlap and active-turn streaming state from a condensed snapshot's
    /// `items[]` (either a streaming `reply` item or a trailing `updates.liveSection`).
    fn seed_from_condensed_snapshot(&mut self, snapshot: &Value) {
        let Some(items) = snapshot.get("items") else {
            return;
        };
        self.seed_from_condensed_items(items, true);
    }

    /// Seed overlap and active-turn streaming state from condensed `items[]`.
    /// Pass `clear_snapshot = true` for a full reset snapshot and `false` for a
    /// `timeline_delta` that replaces a superseded live row after `reset_turn`.
    pub(crate) fn seed_from_condensed_items(&mut self, items: &Value, clear_snapshot: bool) {
        let Some(items) = items.as_array() else {
            return;
        };
        if clear_snapshot {
            self.snapshot_text.clear();
        }
        let mut live_msg: Option<&Value> = None;
        for item in items {
            match item.get("kind").and_then(Value::as_str) {
                Some("reply") => {
                    if let Some(msgs) = item.get("messages").and_then(Value::as_array) {
                        for m in msgs {
                            self.seed_history_message(m);
                        }
                        if item.get("isStreaming") == Some(&Value::Bool(true)) {
                            live_msg = msgs.last();
                        }
                    }
                }
                Some("updates") => {
                    if let Some(m) = item.get("liveSection").and_then(|ls| ls.get("message")) {
                        self.seed_history_message(m);
                        live_msg = Some(m);
                    }
                }
                Some("request" | "notice") => {
                    if let Some(m) = item.get("message") {
                        self.seed_history_message(m);
                    }
                }
                _ => {}
            }
        }
        let Some(msg) = live_msg else {
            return;
        };
        let Some(message_id) = msg.get("id").and_then(Value::as_str) else {
            return;
        };
        self.message_id = Some(message_id.to_string());
        let mut seeded = false;
        if let Some(blocks) = msg.get("contentBlocks").and_then(Value::as_array) {
            for block in blocks {
                let Some(bid) = block.get("id").and_then(Value::as_str) else {
                    continue;
                };
                self.seen_ids.insert(bid.to_string());
                self.emitted_ids.insert(bid.to_string());
                match block.get("type").and_then(Value::as_str) {
                    Some(t) if t == "text" || t == "thinking" => {
                        self.remember_text_marker(bid, t);
                        if let Some(text) = block.get("text").and_then(Value::as_str) {
                            self.text_acc.insert(bid.to_string(), text.to_string());
                        }
                        if let Some(media) = block.get("media").and_then(Value::as_object) {
                            self.media_acc.insert(bid.to_string(), media.clone());
                        }
                    }
                    _ => self.remember_block(bid, block),
                }
                seeded = true;
            }
        }
        if !seeded {
            self.remember_text_marker(&format!("{message_id}:0"), "text");
        }
    }

    /// Historical rows share snapshot/live overlap protection, but must never
    /// replace the currently active turn's accumulation or streaming state.
    pub(crate) fn seed_history_message(&mut self, msg: &Value) {
        if let Some(blocks) = msg.get("contentBlocks").and_then(Value::as_array) {
            for block in blocks {
                if matches!(
                    block.get("type").and_then(Value::as_str),
                    Some("text" | "thinking")
                ) {
                    if let (Some(id), Some(text)) = (
                        block.get("id").and_then(Value::as_str),
                        block.get("text").and_then(Value::as_str),
                    ) {
                        self.snapshot_text.insert(id.to_string(), text.to_string());
                    }
                }
            }
        }
    }

    /// Refresh snapshot/live overlap text markers from a mid-turn `timeline_delta`
    /// without resetting the currently active turn's accumulation or seen ids.
    pub(crate) fn seed_condensed_items_history(&mut self, items: &Value) {
        let Some(arr) = items.as_array() else {
            return;
        };
        for item in arr {
            match item.get("kind").and_then(Value::as_str) {
                Some("reply") => {
                    if let Some(msgs) = item.get("messages").and_then(Value::as_array) {
                        for m in msgs {
                            self.seed_history_message(m);
                        }
                    }
                }
                Some("updates") => {
                    if let Some(m) = item.get("liveSection").and_then(|ls| ls.get("message")) {
                        self.seed_history_message(m);
                    }
                }
                Some("request" | "notice") => {
                    if let Some(m) = item.get("message") {
                        self.seed_history_message(m);
                    }
                }
                _ => {}
            }
        }
    }

    /// Map one tailed chat-channel event to a chat block delta (or `None` for
    /// an unrelated/malformed event). `chat:stream:delta`/`tool:call` build live
    /// block upserts from the payload; `stream:end` reconciles against the
    /// persisted message and resets the per-turn state; `agent:message` re-reads
    /// a persisted NON-assistant row and emits its blocks as authoritative
    /// entities.
    pub(crate) async fn delta(&mut self, api: &dyn WorkspaceApi, event: &Event) -> Option<Value> {
        match event.event_type.as_str() {
            CHAT_STREAM_DELTA | AGENT_TOOL_CALL => {
                // A steer moves the running turn to a new assistant row
                // (PROTOCOL §5.5): close the previous row before its
                // successor's first block, unless the steered row's echo
                // already closed it.
                let closed = self.close_superseded_row(api, event).await;
                let live = if event.event_type == CHAT_STREAM_DELTA {
                    self.chunk_delta(event)
                } else {
                    self.tool_delta(event)
                };
                merge_deltas(closed, live)
            }
            AGENT_STREAM_END => self.finalize(api, event).await,
            AGENT_MESSAGE => self.message_row_delta(api, event).await,
            _ => None,
        }
    }

    /// Whether a live stream event belongs to a newer assistant row than the
    /// currently tracked in-flight row (e.g. a mid-turn split or steer).
    pub(crate) fn is_superseded_message(&self, event: &Event) -> bool {
        let Some(next) = event.data.get("messageId").and_then(Value::as_str) else {
            return false;
        };
        self.message_id
            .as_deref()
            .is_some_and(|current| current != next)
    }

    /// Pure payload-mapped live delta for condensed subscriptions
    /// (`chat:stream:delta` and `agent:tool:call`), performing zero DB reads.
    pub(crate) fn live_delta(&mut self, event: &Event) -> Option<Value> {
        match event.event_type.as_str() {
            CHAT_STREAM_DELTA => self.chunk_delta(event),
            AGENT_TOOL_CALL => self.tool_delta(event),
            _ => None,
        }
    }

    /// The terminal frame for the in-flight row when `event` streams into a
    /// different assistant row of the same turn (a steer split it), and the
    /// per-turn state reset; `None` otherwise.
    async fn close_superseded_row(
        &mut self,
        api: &dyn WorkspaceApi,
        event: &Event,
    ) -> Option<Value> {
        let next = event.data.get("messageId").and_then(Value::as_str)?;
        if self
            .message_id
            .as_deref()
            .is_none_or(|current| current == next)
        {
            return None;
        }
        let closed = self.reconcile(api).await;
        self.reset_turn();
        closed
    }

    /// Map an `agent:message` echo for a persisted NON-assistant row (user /
    /// system / tool — queue drains, direct sends, wake deliveries, model
    /// switches) to an authoritative block delta, so subscribers render the
    /// row live with no refetch. Assistant echoes map to `None`: the stream +
    /// terminal reconcile owns assistant content, and emitting here would
    /// double-deliver. The payload is intentionally lean (`{ agentId,
    /// messageId, role }`), so the row is re-read via the bounded newest
    /// `agent.getConversation` page — the same source the seq-0 snapshot and
    /// terminal reconcile use, preserving byte-parity. A re-read miss (row
    /// outside the newest page, or a read error) maps to `None`; the
    /// per-turn assistant accumulation state is not touched (a queue-drain
    /// user row lands right before the turn's first chunk).
    async fn message_row_delta(&mut self, api: &dyn WorkspaceApi, event: &Event) -> Option<Value> {
        let d = &event.data;
        let role = d.get("role").and_then(Value::as_str)?;
        if role == "assistant" {
            return None;
        }
        let message_id = d.get("messageId").and_then(Value::as_str)?.to_string();
        let conv = api
            .agent_get_conversation(
                AgentId::from(self.agent_id.as_str()),
                None,
                None,
                None,
                None,
                None,
                self.projection,
                false,
            )
            .await
            .ok()?;
        let messages = conv.get("messages").and_then(Value::as_array)?;
        // A steer persists the running turn's output so far as its own row
        // right before the steered user row (PROTOCOL §5.5): when the
        // in-flight row is stored ahead of this row, close it now, in the
        // same frame, so it settles above the steered row.
        let seq_of = |id: &str| {
            messages
                .iter()
                .find(|m| m.get("id").and_then(Value::as_str) == Some(id))
                .and_then(|m| m.get("seq").and_then(Value::as_u64))
        };
        let closed = match self.message_id.clone() {
            Some(current)
                if seq_of(&current)
                    .zip(seq_of(&message_id))
                    .is_some_and(|(row, user)| row < user) =>
            {
                let closed = self.reconcile_rows(&current, messages);
                self.reset_turn();
                Some(closed)
            }
            _ => None,
        };
        let Some(msg) = messages
            .iter()
            .find(|m| m.get("id").and_then(Value::as_str) == Some(message_id.as_str()))
        else {
            tracing::debug!(
                agent = %self.agent_id,
                message = %message_id,
                "agent:message re-read miss; delta dropped"
            );
            return closed;
        };
        let role = msg.get("role").and_then(Value::as_str).unwrap_or(role);
        // Defense-in-depth: the role above is re-resolved from the persisted
        // row, so a row reporting `assistant` despite a non-assistant event
        // payload must still map to `None` (the stream + terminal reconcile
        // owns assistant content).
        if role == "assistant" {
            return closed;
        }
        let seq = msg.get("seq").and_then(Value::as_u64);
        let ts = msg.get("timestamp").and_then(Value::as_str);
        // Lift the persisted row's `metadata` onto each entity (additive) so
        // subscribers can render metadata-driven affordances live — e.g. the
        // sender attribution chip on an `agent_message`-tagged row — without
        // a refetch. Rows without metadata keep the lean entity shape.
        let metadata = msg.get("metadata").filter(|m| !m.is_null());
        // monorepo#1157: lift the row's top-level `appMessageId` (the
        // client-minted `userAppMessageId`, serialized by `AgentMessage` when
        // present) onto each entity so subscribers can dedup optimistic user
        // rows by id on the delta path. Omitted entirely when absent. The
        // null-guard is defensive: the real re-read never serves a null
        // `appMessageId` (`AgentMessage` skips the field when `None`), but a
        // hand-built row (tests, future callers) shouldn't leak `null`.
        let app_message_id = msg.get("appMessageId").filter(|v| !v.is_null());
        // Lift the re-read's resolved `author` (user rows only) onto each
        // entity so subscribers render the human author live, mirroring the
        // `agent.getConversation` row shape. Omitted when absent.
        let author = msg.get("author").filter(|v| !v.is_null());
        let Some(blocks) = msg.get("contentBlocks").and_then(Value::as_array) else {
            return closed;
        };
        let mut added = Vec::new();
        let mut updated = Vec::new();
        for (index, block) in blocks.iter().enumerate() {
            // Defense-in-depth fallback: since monorepo#1114 the re-read
            // (`agent.getConversation`) already serves blocks stamped with the
            // stable synthetic `{messageId}:{index}` (CS-0 D1), so this
            // normally sees an id on every block; keep the stamp for rows
            // reaching here id-less so re-delivery still upserts by id
            // instead of duplicating.
            let mut block = block.clone();
            let bid = if let Some(id) = block
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
            {
                id.to_string()
            } else {
                let id = format!("{message_id}:{index}");
                if let Some(obj) = block.as_object_mut() {
                    obj.insert("id".to_string(), Value::String(id.clone()));
                }
                id
            };
            let is_added = !self.seen_ids.contains(&bid);
            self.seen_ids.insert(bid.clone());
            let mut entity = self.entity_with_role(&message_id, role, block, seq, ts, true);
            if let Some(obj) = entity.as_object_mut() {
                if let Some(md) = metadata {
                    obj.insert("metadata".to_string(), md.clone());
                }
                if let Some(app_id) = app_message_id {
                    obj.insert("appMessageId".to_string(), app_id.clone());
                }
                if let Some(author) = author {
                    obj.insert("author".to_string(), author.clone());
                }
            }
            push_entity(&mut added, &mut updated, is_added, entity);
        }
        let row = (!added.is_empty() || !updated.is_empty())
            .then(|| json!({ "added": added, "updated": updated, "removedIds": [] }));
        merge_deltas(closed, row)
    }

    /// Map a `chat:stream:delta`: accumulate the chunk and emit the block
    /// (D2/D4). Text chunks — and the `thinking` chunks streamed reasoning
    /// flushes into — coalesce onto one `blockId` (`updated` on growth),
    /// carrying the FULL accumulated `text` in full mode or only the new
    /// fragment as `textDelta` in incremental mode (monorepo#2675);
    /// non-text chunks pass through as the full block (`added`), stamped with the
    /// same id the persisted block carries.
    ///
    /// A text chunk's `media` (§7.1 image dimension sidecar — the entries the
    /// chunk's completed Markdown image references resolved) is unioned into
    /// [`Self::media_acc`] for the terminal frame; the emitted block carries
    /// ONLY the chunk's own entries in BOTH encodings (§7.1's second
    /// exception to full-current-block: the client unions them into the
    /// in-flight block). Absent when the chunk resolved nothing.
    fn chunk_delta(&mut self, event: &Event) -> Option<Value> {
        let d = &event.data;
        let block_id = d.get("blockId").and_then(Value::as_str)?.to_string();
        let message_id = d.get("messageId").and_then(Value::as_str)?.to_string();
        let block_type = d.get("blockType").and_then(Value::as_str).unwrap_or("text");
        let content = d.get("content")?;
        let block = if block_type == "text" || block_type == "thinking" {
            let chunk = content.as_str().unwrap_or_default();
            let snapshot_text = self.snapshot_text.get(&block_id);
            let acc = self
                .text_acc
                .entry(block_id.clone())
                .or_insert_with(|| snapshot_text.cloned().unwrap_or_default());
            if snapshot_text.is_some() {
                self.seen_ids.insert(block_id.clone());
            }
            // The snapshot read and bus delivery overlap: queued chunks may
            // already be included in the seeded prefix. Producer offsets let
            // us discard precisely that overlap, even for repeated text.
            let chunk = if let Some(offset) = d.get("textOffset").and_then(Value::as_u64) {
                let offset = usize::try_from(offset).ok()?;
                let overlap = acc.len().saturating_sub(offset);
                if overlap >= chunk.len() {
                    return None;
                }
                chunk.get(overlap..)?
            } else {
                chunk
            };
            acc.push_str(chunk);
            let chunk_media = d.get("media").and_then(Value::as_object);
            if let Some(media) = chunk_media {
                self.media_acc
                    .entry(block_id.clone())
                    .or_default()
                    .extend(media.iter().map(|(k, v)| (k.clone(), v.clone())));
            }
            let mut block = match self.encoding {
                DeltaEncoding::Full => {
                    let mut block =
                        json!({ "type": block_type, "id": block_id, "text": acc.clone() });
                    bound_live_text(self.projection, &mut block);
                    block
                }
                // Only the fragment travels — per-chunk wire cost is
                // O(chunk), not O(accumulated text). The accumulation above
                // still runs (O(chunk) append) so the degraded best-effort
                // terminal frame can carry authoritative full text.
                DeltaEncoding::Incremental => {
                    json!({ "type": block_type, "id": block_id, "textDelta": chunk })
                }
            };
            if let Some(media) = chunk_media {
                block["media"] = Value::Object(media.clone());
            }
            // A marker only — the full text lives once in `text_acc` and the
            // best-effort frame rebuilds it at emit time, so per-chunk cost
            // stays O(chunk), not O(accumulated text).
            self.remember_text_marker(&block_id, block_type);
            block
        } else {
            let mut obj = content.as_object()?.clone();
            obj.insert("id".to_string(), Value::String(block_id.clone()));
            let block = Value::Object(obj);
            self.remember_block(&block_id, &block);
            block
        };
        self.message_id = Some(message_id.clone());
        let added = self.note_block(&block_id);
        let entity = self.entity(&message_id, block, None, None, false);
        Some(single_delta(added, &entity))
    }

    /// Map an `agent:tool:call`: synthesize a `tool_use` block matching the
    /// persisted `record_tool` shape (D6). Once the call completes WITH
    /// output, also synthesize a `tool_result` block, and — when a `completed`
    /// (not `error`) output carries a proposal-MIME resource item (§7.1) — a
    /// standalone proposal-resource block. Their ids are NOT derived from the
    /// `tool_use` id — they are read verbatim off the event (`resultBlockId` /
    /// `proposalBlockIds`), which `record_tool` stamps from the indices the
    /// blocks actually took in the durable transcript. Predicting them as
    /// `tool_use` index + 1 was wrong whenever text interleaved between a call
    /// and its completion, or a parallel call's `tool_use` already owned that
    /// index — the live block then clobbered a legitimate block on every
    /// id-keyed client until the terminal reconcile healed it
    /// (monorepo#2029). An event without the field (no such block was
    /// materialized) synthesizes nothing; a genuinely orphaned live block
    /// still self-heals at the terminal reconcile via `removedIds`.
    fn tool_delta(&mut self, event: &Event) -> Option<Value> {
        let d = &event.data;
        let block_id = d.get("blockId").and_then(Value::as_str)?.to_string();
        let message_id = d.get("messageId").and_then(Value::as_str)?.to_string();
        self.message_id = Some(message_id.clone());
        let tool_call_id = d.get("toolCallId").and_then(Value::as_str)?.to_string();
        let status = d.get("status").and_then(Value::as_str).unwrap_or("started");
        // Synthesize the `tool_use` block via the shared factory so the live
        // delta stays byte-identical to the persisted block that `record_tool`
        // writes on `agent:stream:end` — the invariant chat.subscribe relies
        // on for its terminal reconcile.
        let mut use_block = intent_services::tool_block::build_tool_use_block(
            &block_id,
            d.get("toolName").and_then(Value::as_str).unwrap_or(""),
            d.get("title").and_then(Value::as_str).unwrap_or(""),
            d.get("input").cloned().unwrap_or(Value::Null),
            &tool_call_id,
            d.get("toolKind").and_then(Value::as_str).unwrap_or(""),
            status,
            d.get("mcp"),
        );
        // A slim subscription bounds the live blocks too (§5.5) — the event
        // payload carries the FULL tool input/output, and forwarding it
        // unslimmed would hand the subscriber the very oversized frame the
        // projection opted out of, mid-turn. Same shared bounding as the
        // persisted read path, so the terminal reconcile (which re-reads
        // under the same projection) upserts byte-identical blocks.
        self.slim_block(&mut use_block);
        let use_added = self.note_block(&block_id);
        self.remember_block(&block_id, &use_block);
        let mut added = Vec::new();
        let mut updated = Vec::new();
        push_entity(
            &mut added,
            &mut updated,
            use_added,
            self.entity(&message_id, use_block, None, None, false),
        );
        let completed = status == "completed" || status == "error";
        if completed {
            let result_id = d
                .get("resultBlockId")
                .and_then(Value::as_str)
                .map(str::to_string);
            if let (Some(output), Some(result_id)) = (d.get("output"), result_id) {
                let mut result_block = json!({
                    "type": "tool_result",
                    "id": result_id,
                    "tool_use_id": tool_call_id,
                    "output": output,
                    "is_error": status == "error",
                });
                self.slim_block(&mut result_block);
                let res_added = self.note_block(&result_id);
                self.remember_block(&result_id, &result_block);
                push_entity(
                    &mut added,
                    &mut updated,
                    res_added,
                    self.entity(&message_id, result_block, None, None, false),
                );
            }
            // §7.1: the same standalone resource block(s) the persisted
            // transcript appends, even without a `tool_result`. The
            // registry-claimed canonical batch carried on the event
            // (`registeredAttachments`, deterministic attach) wins;
            // otherwise fall back to lifting a proposal-MIME resource
            // item out of a successful call's echoed output. A failed
            // call may still carry a trusted card registered before a
            // later JS error (matching `record_tool`). Each item is paired positionally
            // with the id `record_tool` gave the block it wrote for that
            // same item; an item without an id (the event carried none —
            // nothing was materialized for it) is skipped.
            let registered = d.get("registeredAttachments").and_then(Value::as_array);
            if status == "completed" || registered.is_some_and(|items| !items.is_empty()) {
                let items: Vec<Value> = d
                    .get("registeredAttachments")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_else(|| {
                        d.get("output")
                            .and_then(intent_services::tool_block::lift_proposal_resource)
                            .into_iter()
                            .collect()
                    });
                let attach_ids: Vec<&str> = d
                    .get("proposalBlockIds")
                    .and_then(Value::as_array)
                    .map(|ids| ids.iter().filter_map(Value::as_str).collect())
                    .unwrap_or_default();
                for (item, attach_id) in items.iter().zip(attach_ids) {
                    let attach_block =
                        intent_services::tool_block::build_proposal_resource_block(attach_id, item);
                    let attach_added = self.note_block(attach_id);
                    self.remember_block(attach_id, &attach_block);
                    push_entity(
                        &mut added,
                        &mut updated,
                        attach_added,
                        self.entity(&message_id, attach_block, None, None, false),
                    );
                }
            }
        }
        Some(json!({ "added": added, "updated": updated, "removedIds": [] }))
    }

    /// Finalize the turn on `agent:stream:end`: reconcile against the persisted
    /// message, then reset the per-turn accumulation so the next turn on this
    /// subscription starts clean.
    ///
    /// The turn's message id is normally learned live (`seed_from_snapshot` or
    /// the first chunk/tool delta), but a subscription that opened after the
    /// last chunk and merged no in-flight message never learns it — and would
    /// then emit no terminal frame at all, leaving the turn missing from its
    /// transcript until the client resubscribes or refetches
    /// ([monorepo#2105](https://github.com/intent-hq/monorepo/issues/2105)).
    /// The terminal event already names the row it closes, so fall back to its
    /// `messageId`: the reconcile below re-reads the same bounded page a fresh
    /// snapshot would, and with no live-emitted ids every persisted block
    /// arrives as `added` with no orphan `removedIds` — the client converges on
    /// the fresh-snapshot state, which is exactly the §7.1 invariant. The
    /// fallback is inert whenever the id is already known (the normal case) and
    /// when the event carries none (a turn that persisted no assistant row).
    async fn finalize(&mut self, api: &dyn WorkspaceApi, event: &Event) -> Option<Value> {
        if self.message_id.is_none() {
            self.message_id = event
                .data
                .get("messageId")
                .and_then(Value::as_str)
                .map(str::to_string);
        }
        let delta = self.reconcile(api).await;
        self.reset_turn();
        delta
    }

    /// Drop the per-row accumulation once its row is reconciled.
    pub(crate) fn reset_turn(&mut self) {
        self.text_acc.clear();
        self.media_acc.clear();
        self.seen_ids.clear();
        self.emitted_ids.clear();
        self.message_id = None;
        self.live_blocks.clear();
    }

    /// Re-read the now-persisted assistant message and emit a terminal delta that
    /// drives the client's accumulated state to exactly the fresh snapshot: every
    /// persisted block as `updated` (or `added` if never emitted live) carrying
    /// the authoritative `messageSeq`/`timestamp` and `streamingComplete:true`,
    /// plus `removedIds` for any block emitted live that the persisted message
    /// does not contain (e.g. a mispredicted `tool_result` index). Each entity
    /// also carries the persisted row's `metadata` verbatim when present
    /// (intent#4409 — mirrors the `agent:message` re-read lift), so a
    /// subscribe-only client renders interrupted / finish-reason state exactly
    /// as `agent.getConversation` does; rows without metadata keep the lean
    /// entity shape.
    ///
    /// The re-read is retried once, and a persistent failure still emits a
    /// terminal frame — the best-effort one built from the accumulated live
    /// state — plus a WARN. Returning `None` here would suppress the terminal
    /// frame entirely: the transcript then stays silently stale mid-turn while
    /// the turn looks ended (the lifecycle flags clear via the separate agent
    /// lifecycle lane), permanently, until the client resubscribes.
    ///
    /// Cost stays bounded regardless of transcript length: the re-read is the
    /// server-clamped newest page (SQL-side pagination, monorepo#958) and the
    /// retry re-issues that same bounded read — worst case two page reads per
    /// turn end, never full-history hydration — while the fallback frame is
    /// built purely from the already-accumulated [`Self::live_blocks`].
    async fn reconcile(&self, api: &dyn WorkspaceApi) -> Option<Value> {
        let message_id = self.message_id.clone()?;
        let read = || {
            api.agent_get_conversation(
                AgentId::from(self.agent_id.as_str()),
                None,
                None,
                None,
                None,
                None,
                self.projection,
                false,
            )
        };
        let conv = match read().await {
            Ok(conv) => conv,
            Err(first) => match read().await {
                Ok(conv) => conv,
                Err(retry) => {
                    tracing::warn!(
                        agent = %self.agent_id,
                        message = %message_id,
                        first_error = %first,
                        retry_error = %retry,
                        "terminal reconcile re-read failed twice; emitting best-effort \
                         terminal frame from accumulated live state"
                    );
                    return Some(self.best_effort_terminal(&message_id));
                }
            },
        };
        let Some(messages) = conv.get("messages").and_then(Value::as_array) else {
            // A successful read without a `messages` array should be
            // impossible (`agent.getConversation` always serves one), but
            // suppressing the frame here would reopen the exact silent-skip
            // this path exists to close — degrade the same way a failed
            // read does.
            tracing::warn!(
                agent = %self.agent_id,
                message = %message_id,
                "terminal reconcile re-read returned no messages array; emitting \
                 best-effort terminal frame from accumulated live state"
            );
            return Some(self.best_effort_terminal(&message_id));
        };
        Some(self.reconcile_rows(&message_id, messages))
    }

    /// The terminal frame for `message_id` built from a re-read page: every
    /// persisted block of the row, plus `removedIds` for live blocks the row
    /// does not contain (see [`Self::reconcile`]).
    fn reconcile_rows(&self, message_id: &str, messages: &[Value]) -> Value {
        let mut added = Vec::new();
        let mut updated = Vec::new();
        let mut persisted_ids: HashSet<String> = HashSet::new();
        if let Some(msg) = messages
            .iter()
            .find(|m| m.get("id").and_then(Value::as_str) == Some(message_id))
        {
            let seq = msg.get("seq").and_then(Value::as_u64);
            let ts = msg.get("timestamp").and_then(Value::as_str);
            let metadata = msg.get("metadata").filter(|m| !m.is_null());
            if let Some(blocks) = msg.get("contentBlocks").and_then(Value::as_array) {
                for block in blocks {
                    let Some(bid) = block.get("id").and_then(Value::as_str) else {
                        continue;
                    };
                    persisted_ids.insert(bid.to_string());
                    let is_added = !self.seen_ids.contains(bid);
                    let mut entity = self.entity(message_id, block.clone(), seq, ts, true);
                    if let (Some(obj), Some(md)) = (entity.as_object_mut(), metadata) {
                        obj.insert("metadata".to_string(), md.clone());
                    }
                    push_entity(&mut added, &mut updated, is_added, entity);
                }
            }
        }
        let mut removed: Vec<String> = self
            .emitted_ids
            .iter()
            .filter(|id| !persisted_ids.contains(*id))
            .cloned()
            .collect();
        removed.sort();
        json!({ "added": added, "updated": updated, "removedIds": removed })
    }

    /// The degraded terminal frame for a reconcile whose re-read failed twice:
    /// every accumulated live block re-emitted as `updated` (each was already
    /// delivered live or seeded from the seq-0 snapshot) stamped
    /// `streamingComplete: true`, so the client still flips out of the
    /// streaming state on the content it has. No authoritative
    /// `messageSeq`/`timestamp` (the store read failed), no `removedIds`
    /// (without the persisted message no orphan is provable), and no
    /// `metadata` (there is no persisted row to lift it from). Text/thinking
    /// entries are markers — their FULL text is rebuilt from
    /// [`Self::text_acc`] here, the one place the degraded frame needs it.
    ///
    /// When the id was learned only from the terminal event's `messageId`
    /// fallback (monorepo#2105 — the subscription opened after the last
    /// chunk), no live state was ever accumulated and this emits an empty
    /// frame: net-equal to the pre-fix `None` for that path (nothing was
    /// rendered as streaming, so nothing needs the flag).
    fn best_effort_terminal(&self, message_id: &str) -> Value {
        let updated: Vec<Value> = self
            .live_blocks
            .iter()
            .map(|(id, block)| {
                let block = match block.get("type").and_then(Value::as_str) {
                    Some(t) if block.get("text").is_none() && (t == "text" || t == "thinking") => {
                        let text = self.text_acc.get(id).map_or("", String::as_str);
                        let mut block = json!({ "type": t, "id": id, "text": text });
                        if let Some(media) = self.media_acc.get(id) {
                            block["media"] = Value::Object(media.clone());
                        }
                        bound_live_text(self.projection, &mut block);
                        block
                    }
                    _ => block.clone(),
                };
                self.entity(message_id, block, None, None, true)
            })
            .collect();
        json!({ "added": [], "updated": updated, "removedIds": [] })
    }

    /// Upsert a live block's last-known full JSON into [`Self::live_blocks`]
    /// (first-sighting order preserved) so a failed terminal reconcile can
    /// still emit it in the best-effort frame. For text/thinking blocks use
    /// [`Self::remember_text_marker`] instead — retaining their full JSON
    /// would duplicate `text_acc` on every chunk (O(N·L) copying per turn).
    fn remember_block(&mut self, block_id: &str, block: &Value) {
        match self.live_blocks.iter_mut().find(|(id, _)| id == block_id) {
            Some((_, existing)) => *existing = block.clone(),
            None => self.live_blocks.push((block_id.to_string(), block.clone())),
        }
    }

    /// Remember a text/thinking live block as a text-less `{type, id}` marker;
    /// [`Self::best_effort_terminal`] rebuilds the full block from
    /// [`Self::text_acc`] at emit time. Upserting keeps per-chunk cost
    /// O(chunk) while preserving first-sighting order.
    fn remember_text_marker(&mut self, block_id: &str, block_type: &str) {
        let marker = json!({ "type": block_type, "id": block_id });
        self.remember_block(block_id, &marker);
    }

    /// Wrap one upserted block as a delta entity: the message pointer plus the
    /// FULL block (D2). `messageSeq`/`timestamp`/`streamingComplete` are carried
    /// only on the authoritative terminal frame (mid-turn they are not yet known).
    fn entity(
        &self,
        message_id: &str,
        block: Value,
        seq: Option<u64>,
        timestamp: Option<&str>,
        streaming_complete: bool,
    ) -> Value {
        self.entity_with_role(
            message_id,
            "assistant",
            block,
            seq,
            timestamp,
            streaming_complete,
        )
    }

    /// [`Self::entity`] with an explicit role: the stream family always wraps
    /// assistant content, while the `agent:message` re-read path carries the
    /// persisted row's real role (user/system/tool).
    fn entity_with_role(
        &self,
        message_id: &str,
        role: &str,
        block: Value,
        seq: Option<u64>,
        timestamp: Option<&str>,
        streaming_complete: bool,
    ) -> Value {
        let mut e = Map::new();
        e.insert("agentId".to_string(), Value::String(self.agent_id.clone()));
        e.insert(
            "messageId".to_string(),
            Value::String(message_id.to_string()),
        );
        e.insert("role".to_string(), Value::String(role.to_string()));
        if let Some(seq) = seq {
            e.insert("messageSeq".to_string(), json!(seq));
        }
        if let Some(ts) = timestamp {
            e.insert("timestamp".to_string(), Value::String(ts.to_string()));
        }
        if streaming_complete {
            e.insert("streamingComplete".to_string(), Value::Bool(true));
        }
        e.insert("block".to_string(), block);
        Value::Object(e)
    }

    /// Record a freshly built block id as seen + emitted; returns `true` when it
    /// is the block's FIRST sighting this turn (→ `added`, else `updated`).
    fn note_block(&mut self, block_id: &str) -> bool {
        self.emitted_ids.insert(block_id.to_string());
        self.seen_ids.insert(block_id.to_string())
    }

    /// Bound a live-synthesized `tool_use`/`tool_result` block under the
    /// subscription's projection (§5.5) — a no-op for full-fidelity
    /// subscriptions. Applied BEFORE `remember_block`, so the degraded
    /// best-effort terminal frame replays the slimmed block, never the raw one.
    fn slim_block(&self, block: &mut Value) {
        if self.projection == Some(ConversationProjection::Slim) {
            intent_services::tool_block::slim_tool_block(block);
        }
    }
}

/// Single-message bound on the live text path (§7.1): under the slim
/// projection, a full-text `text` / `thinking` block whose accumulated text
/// has grown past the page budget is sent as the same preview the snapshot
/// path serves — a prefix plus `textTruncated: true` / `textBytes` — so a
/// full-mode chunk delta (or the degraded terminal frame) stays within the
/// read budget. The full text is read through `agent.getMessageBlock`, which
/// resolves the live turn. Blocks at or under the budget are untouched.
fn bound_live_text(projection: Option<ConversationProjection>, block: &mut Value) {
    if projection != Some(ConversationProjection::Slim) {
        return;
    }
    let bytes = intent_services::pagination::serialized_size(block);
    intent_services::tool_block::fit_oversized_slim_row(
        std::slice::from_mut(block),
        bytes,
        SLIM_PAGE_BUDGET_BYTES,
    );
}

/// Split one chat delta whose serialized size is over `budget` into several
/// deltas that each fit (single-message bound, §7.1). The terminal reconcile
/// and the `agent:message` row delta wrap every block of a row in its own
/// entity (message pointer, role, seq, timestamp, `metadata`, …), so a row cut
/// to fit the page budget can still produce a frame past the read budget.
/// Entities keep their order (`added` before `updated`) and their bucket;
/// `removedIds` and any other keys ride on the last delta. A delta that
/// already fits is returned unchanged, as is a single entity too large on
/// its own (it cannot be split further).
pub(crate) fn split_chat_delta(delta: Value, budget: usize) -> Vec<Value> {
    if intent_services::pagination::serialized_size(&delta) <= budget {
        return vec![delta];
    }
    let Value::Object(mut obj) = delta else {
        return vec![delta];
    };
    let mut take = |key: &str| match obj.remove(key) {
        Some(Value::Array(items)) => items,
        _ => Vec::new(),
    };
    let added = take("added");
    let updated = take("updated");
    let empty = json!({ "added": [], "updated": [], "removedIds": [] });
    let base = intent_services::pagination::serialized_size(&empty);
    let mut out = Vec::new();
    let mut cur: (Vec<Value>, Vec<Value>) = (Vec::new(), Vec::new());
    let mut size = base;
    let entries = added
        .into_iter()
        .map(|e| (true, e))
        .chain(updated.into_iter().map(|e| (false, e)));
    for (is_added, entity) in entries {
        let entity_bytes = intent_services::pagination::serialized_size(&entity) + 1;
        if size + entity_bytes > budget && !(cur.0.is_empty() && cur.1.is_empty()) {
            let (a, u) = std::mem::take(&mut cur);
            out.push(json!({ "added": a, "updated": u, "removedIds": [] }));
            size = base;
        }
        size += entity_bytes;
        if is_added {
            cur.0.push(entity);
        } else {
            cur.1.push(entity);
        }
    }
    let (a, u) = cur;
    let mut last = Map::new();
    last.insert("added".into(), Value::Array(a));
    last.insert("updated".into(), Value::Array(u));
    last.insert(
        "removedIds".into(),
        obj.remove("removedIds").unwrap_or_else(|| json!([])),
    );
    last.extend(obj);
    out.push(Value::Object(last));
    out
}

/// Build a single-entity delta envelope, routing the entity to `added` (first
/// sighting) or `updated` (a known block grown/changed).
fn single_delta(added: bool, entity: &Value) -> Value {
    if added {
        json!({ "added": [entity], "updated": [], "removedIds": [] })
    } else {
        json!({ "added": [], "updated": [entity], "removedIds": [] })
    }
}

/// Join two optional block deltas into one frame, `first`'s entities first.
fn merge_deltas(first: Option<Value>, second: Option<Value>) -> Option<Value> {
    let (mut first, second) = match (first, second) {
        (Some(first), Some(second)) => (first, second),
        (first, second) => return first.or(second),
    };
    for key in ["added", "updated", "removedIds"] {
        let extra = second
            .get(key)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if let Some(list) = first.get_mut(key).and_then(Value::as_array_mut) {
            list.extend(extra);
        } else {
            first[key] = Value::Array(extra);
        }
    }
    Some(first)
}

/// Route an entity into the `added` or `updated` bucket by first-sighting flag.
fn push_entity(added: &mut Vec<Value>, updated: &mut Vec<Value>, is_added: bool, entity: Value) {
    if is_added {
        added.push(entity);
    } else {
        updated.push(entity);
    }
}

/// Map one bus change event to a channel delta via the re-read strategy (TB-0
/// §2.2 option B). Dispatches to the per-channel mapper; returns `None` for an
/// event that does not translate (unrelated type, missing id, or re-read miss).
pub(crate) async fn channel_delta(
    api: &dyn WorkspaceApi,
    channel: Channel,
    workspace_id: &WorkspaceId,
    note_id: Option<&NoteId>,
    event: &Event,
) -> Option<Value> {
    match channel {
        // The note channel uses the dedicated `forward_note_subscription`
        // path (which threads the subscription's v8.2 projection), so this
        // generic arm is unreachable for `Note`; full rows keep it faithful.
        Channel::Note => note_delta(api, workspace_id, event, None, None).await,
        Channel::Agent => agent_delta(api, event).await,
        // The workspace channel's tombstone scoping is stateful (the
        // forwarder threads the subscriber's visible-id set); this generic
        // arm is the unscoped administrator form.
        Channel::Workspace => workspace_delta(api, event, None, false).await,
        Channel::Comment => comment_delta(api, workspace_id, note_id?, event).await,
        // The task channel uses the stateful [`task_delta`] mapper directly in
        // the forwarder: it tracks the spec's task-link set across deltas so a
        // spec-body edit can refresh flipped `specLinked` flags
        // (monorepo#2407) — so this generic stateless arm is unreachable for
        // `Task`.
        Channel::Task | Channel::Chat | Channel::NotePresence | Channel::PresenceFocus => None,
        // The chat channel uses the dedicated, stateful [`ChatDeltaState`] mapper
        // on the `forward_chat_subscription` path (CS-3) — its deltas are
        // event-payload-driven, not re-read — so this generic re-read arm is
        // unreachable for `Chat`. Likewise the note-presence channel maps its
        // transient events payload-only through [`note_presence_delta`].
    }
}

/// Map one `note:presence` bus event to a note-presence channel delta
/// `{ kind: "joined" | "updated" | "left", viewer: { principalId, login?,
/// displayName?, avatarUrl?, cursor? } }`. Payload-only (nothing to re-read:
/// presence is never persisted); events for a different note are ignored.
pub(crate) fn note_presence_delta(note_id: &NoteId, event: &Event) -> Option<Value> {
    if event.event_type != NOTE_PRESENCE {
        return None;
    }
    if event.data.get("noteId").and_then(Value::as_str)? != note_id.as_str() {
        return None;
    }
    let kind = event.data.get("kind").and_then(Value::as_str)?;
    let mut viewer = event.data.as_object()?.clone();
    viewer.remove("workspaceId");
    viewer.remove("noteId");
    viewer.remove("kind");
    Some(json!({ "kind": kind, "viewer": Value::Object(viewer) }))
}

/// Materialize the task channel's seq-0 snapshot AND the spec's
/// `intent://local/task/{id}` link set from ONE `list_notes` read (no extra
/// query — O(rows) cost contract). Snapshot rows are note-shaped entities
/// enriched with the additive `specLinked` flag (same semantics as
/// `task.list`, §5.4); the returned link set seeds the forwarder's stateful
/// [`task_delta`] mapper so later spec-body edits can be diffed against it
/// (monorepo#2407). The snapshot is the first bounded page (§6.9 "Paged
/// snapshots"): the third value is the `nextToken` the client passes to the
/// paged `task.list` for the rest (`None` when the page holds every task).
/// On a read error all degrade to empty rather than failing the subscription.
pub(crate) async fn task_snapshot(
    api: &dyn WorkspaceApi,
    workspace_id: &WorkspaceId,
) -> (Value, HashSet<String>, Option<String>) {
    match api.list_notes(workspace_id).await {
        Ok(notes) => {
            let linked = notes
                .iter()
                .find(|n| n.id.as_str() == "spec")
                .map(|n| extract_spec_task_ids(&n.content))
                .unwrap_or_default();
            let tasks: Vec<Note> = notes
                .into_iter()
                .filter(|n| n.metadata.task.is_some())
                .collect();
            let (rows, next_token) = intent_core::note_read_bounds::task_snapshot_page(
                tasks,
                &linked,
                workspace_id.as_str(),
                intent_core::note_read_bounds::TASK_LIST_DEFAULT_LIMIT,
                intent_core::note_read_bounds::NOTE_READ_BUDGET_BYTES,
            );
            (Value::Array(rows), linked, next_token)
        }
        Err(_) => (Value::Array(Vec::new()), HashSet::new(), None),
    }
}

/// Serialize a task note for the `task` channel wire, stamping the additive
/// `specLinked` flag: true iff the note id appears in `linked` (the spec
/// body's `intent://local/task/{id}` link set — same semantics as `task.list`,
/// §5.4). Serialization keeps the note shape untouched otherwise; a non-object
/// serialization is dropped (never happens for [`Note`]).
fn task_note_value(note: Note, linked: &HashSet<String>) -> Option<Value> {
    let spec_linked = linked.contains(note.id.as_str());
    let mut value = serde_json::to_value(note).ok()?;
    value
        .as_object_mut()?
        .insert("specLinked".to_string(), Value::Bool(spec_linked));
    Some(value)
}

/// Resolve `note_id`'s CURRENT spec linkage from ONE bounded
/// `get_note("spec")` read and record it in the tracked set — touching ONLY
/// that id. The set must keep reflecting what was last STAMPED onto emitted
/// rows, per id: a fresh spec read here may already contain link changes for
/// OTHER tasks whose spec `note:updated` has not reached this forwarder yet,
/// and adopting those memberships without re-emitting their rows would make
/// the later flip diff see no difference — a permanently stale subscriber
/// flag, the very bug class of monorepo#2407. A missing spec degrades to
/// unlinked (`specLinked: false`), matching `task.list`. Unlike `task_get`
/// (which propagates non-NotFound store errors), a TRANSIENT read error also
/// degrades to unlinked here: dropping the delta would lose the row change
/// itself, which is worse than a conservatively-false flag that self-corrects
/// on the task's next event (or on the next spec-body edit, whose flip diff
/// re-emits the affected rows — see [`spec_link_flip_delta`]).
async fn stamp_spec_linked(
    api: &dyn WorkspaceApi,
    workspace_id: &WorkspaceId,
    note_id: &str,
    linked: &mut HashSet<String>,
) {
    let is_linked = match api
        .get_note(workspace_id.clone(), NoteId::from("spec"))
        .await
    {
        Ok(spec) => extract_spec_task_ids(&spec.content).contains(note_id),
        Err(_) => false,
    };
    if is_linked {
        linked.insert(note_id.to_string());
    } else {
        linked.remove(note_id);
    }
}

/// Map a spec `note:updated` / `note:deleted` to `updated` rows for the
/// tasks whose `specLinked` flag flipped (monorepo#2407): ONE `list_notes`
/// read yields both the new link set (from the spec's own content; empty
/// when the spec is gone, so a deletion unlinks every tracked task) and the
/// task rows to re-emit, keeping the O(rows) cost contract — no per-task
/// scans. Ids in the symmetric difference against the tracked set that are
/// not task notes (dangling links) flip silently; an edit that leaves the
/// link set unchanged emits nothing. The tracked set is replaced so every
/// stamp the subscriber has seen agrees with it; on a read error the delta
/// is dropped and the set kept (the next spec read reconverges).
async fn spec_link_flip_delta(
    api: &dyn WorkspaceApi,
    workspace_id: &WorkspaceId,
    linked: &mut HashSet<String>,
) -> Option<Value> {
    let notes = api.list_notes(workspace_id).await.ok()?;
    let new_linked = notes
        .iter()
        .find(|n| n.id.as_str() == "spec")
        .map(|n| extract_spec_task_ids(&n.content))
        .unwrap_or_default();
    let flipped: HashSet<String> = linked.symmetric_difference(&new_linked).cloned().collect();
    let updated: Vec<Value> = notes
        .into_iter()
        .filter(|n| n.metadata.task.is_some() && flipped.contains(n.id.as_str()))
        .filter_map(|n| task_note_value(n, &new_linked))
        .collect();
    *linked = new_linked;
    if updated.is_empty() {
        None
    } else {
        Some(json!({ "updated": updated }))
    }
}

/// Map a `task` channel event by re-reading the note and keeping only task
/// notes. `note:created` → `added`, `note:updated`/`task:status-changed` →
/// `updated` when the note still projects a task or `removedIds` when the note
/// has been demoted (task block removed), `note:deleted` → `removedIds` (the
/// delete is idempotent on the client even when the removed note was not a
/// task). `added`/`updated` rows carry the additive `specLinked` flag (one
/// extra spec-note read per delta, still O(rows) — see [`task_note_value`]).
///
/// The mapper is stateful: `linked` tracks the spec's task-link set as last
/// stamped onto emitted rows (seeded from [`task_snapshot`]'s read).
/// `note:updated` AND `note:deleted` for the SPEC itself route to
/// [`spec_link_flip_delta`], which diffs the new link set against `linked`
/// (empty after a deletion) and re-emits exactly the flipped task rows
/// (monorepo#2407) instead of the old junk `removedIds: ["spec"]` demotion.
/// Per-task arms stamp the event's own row via [`stamp_spec_linked`], which
/// updates ONLY that id in `linked` — never the whole set, so link changes
/// for other tasks stay visible to the flip diff of the spec event that
/// carries them.
pub(crate) async fn task_delta(
    api: &dyn WorkspaceApi,
    workspace_id: &WorkspaceId,
    event: &Event,
    linked: &mut HashSet<String>,
) -> Option<Value> {
    let note_id = event.data.get("noteId").and_then(Value::as_str)?;
    match event.event_type.as_str() {
        NOTE_UPDATED | NOTE_DELETED if note_id == "spec" => {
            spec_link_flip_delta(api, workspace_id, linked).await
        }
        NOTE_DELETED => Some(json!({ "removedIds": [note_id] })),
        NOTE_CREATED => {
            let note = api
                .get_note(workspace_id.clone(), NoteId::from(note_id))
                .await
                .ok()?;
            note.metadata.task.as_ref()?;
            stamp_spec_linked(api, workspace_id, note_id, linked).await;
            Some(json!({ "added": [task_note_value(note, linked)?] }))
        }
        NOTE_UPDATED | TASK_STATUS_CHANGED => {
            let note = api
                .get_note(workspace_id.clone(), NoteId::from(note_id))
                .await
                .ok()?;
            if note.metadata.task.is_none() {
                return Some(json!({ "removedIds": [note_id] }));
            }
            stamp_spec_linked(api, workspace_id, note_id, linked).await;
            Some(json!({ "updated": [task_note_value(note, linked)?] }))
        }
        _ => None,
    }
}

/// Map an `agent` channel lifecycle event by re-reading the [`AgentLite`].
/// `agent:created` / `agent:restored` → `added`, `agent:deleted` /
/// `agent:retired` → `removedIds`, every other lifecycle/status event →
/// `updated`. Retirement maps to removal (and restore to re-add) because the
/// channel's seq-0 snapshot is the default `agent.list`, which excludes
/// retired rows — deltas must converge on the same state a fresh snapshot
/// would serve. The agent id is read from `data.agentId` (falling back to
/// the agent-scoped `sessionId`).
///
/// The re-read goes through `agent.get` (a detail read), so the row is
/// projected onto the list shape here ([`agent_list_row`]): a pushed delta
/// row carries exactly the keys and byte budget an `agent.list` row does
/// (intent-hq/intent#5383), rather than re-hydrating detail-only fields
/// the seq-0 snapshot stripped.
pub(crate) async fn agent_delta(api: &dyn WorkspaceApi, event: &Event) -> Option<Value> {
    let agent_id = event
        .data
        .get("agentId")
        .and_then(Value::as_str)
        .or(event.session_id.as_deref())?;
    match event.event_type.as_str() {
        AGENT_DELETED | AGENT_RETIRED => Some(json!({ "removedIds": [agent_id] })),
        AGENT_CREATED | AGENT_RESTORED => {
            let agent = api.agent_get(AgentId::from(agent_id), None).await.ok()?;
            Some(json!({ "added": [agent_list_row(agent)?] }))
        }
        AGENT_STARTED | AGENT_COMPLETED | AGENT_FAILED | AGENT_IDLE | AGENT_STATUS_CHANGED
        | AGENT_RENAMED | AGENT_UPDATED => {
            let agent = api.agent_get(AgentId::from(agent_id), None).await.ok()?;
            Some(json!({ "updated": [agent_list_row(agent)?] }))
        }
        _ => None,
    }
}

/// Project an `agent.get` re-read onto the `agent.list` row shape — the same
/// [`AgentLite::strip_detail_only_fields`] + [`AgentLite::cap_list_previews`]
/// pass `agent.list` applies to every row — so an `agent` channel delta row
/// satisfies the [`intent_core::AGENT_LIST_ROW_KEYS`] allowlist and the
/// [`intent_core::AGENT_LIST_ROW_BUDGET_BYTES`] budget like the seq-0
/// snapshot rows it upserts into.
fn agent_list_row(mut agent: AgentLite) -> Option<Value> {
    agent.strip_detail_only_fields();
    agent.cap_list_previews();
    serde_json::to_value(agent).ok()
}

/// The seed of a non-administrator `workspace` subscriber's visible-id set
/// (multiplayer w3) for a paged seq-0 snapshot: the ids of the first page when
/// it is the whole list (`next_token` is `None`), else the ids of the
/// caller's whole membership-scoped list. That read stays on the server, so
/// the frame is still one page while tombstones for rows on later pages (the
/// client loads them through `workspace.list`) are still delivered. If that
/// read fails, the seed falls back to the first page's ids: the subscriber
/// may miss a tombstone, but no id it cannot see is ever disclosed.
pub(crate) async fn visible_workspace_seed(
    api: &dyn WorkspaceApi,
    first_page: &Value,
    next_token: Option<&str>,
    include_retired: bool,
) -> HashSet<String> {
    if next_token.is_none() {
        return visible_workspace_ids(first_page);
    }
    match api
        .list_workspaces_lite(intent_core::WorkspaceListFilter::new(true, include_retired))
        .await
    {
        Ok(rows) => rows.into_iter().map(|ws| ws.id.0).collect(),
        Err(_) => visible_workspace_ids(first_page),
    }
}

/// The workspace ids a `workspace` channel subscriber has been shown so far,
/// seeded from the snapshot rows — `id` of each — and maintained by
/// [`workspace_delta`]. Only a non-administrator forwarder tracks one
/// (multiplayer w3): the channel is global, so without it a
/// `workspace:deleted` tombstone would disclose the id of a workspace the
/// subscriber was never a member of.
pub(crate) fn visible_workspace_ids(snapshot: &Value) -> HashSet<String> {
    snapshot
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| row.get("id").and_then(Value::as_str))
        .map(str::to_string)
        .collect()
}

/// Map a `workspace` channel event by re-reading the [`Workspace`]. The channel
/// is global, so the id comes from `data.workspaceId` (falling back to the
/// event's `workspaceId`). `workspace:created` → `added`, `workspace:deleted` →
/// `removedIds`, every other status/PR event → `updated`.
///
/// The virtual Chief of Staff workspace (`__chief__`) never rides a delta:
/// `workspace.list` and the seq-0 snapshot filter it at the store, and
/// `workspace.get` synthesizes it, so without this guard a Chief-scoped status
/// event would upsert Chief into subscribed clients' lists.
///
/// The re-read goes through `workspace.get` (a detail read), so the row is
/// projected onto the `workspace.list` row shape with the same
/// [`Workspace::slim_for_list`] pass `workspace.list` and the seq-0 snapshot
/// (`list_workspaces_lite`) apply as their final step: a pushed delta row
/// carries the [`intent_core::WORKSPACE_LIST_ROW_KEYS`] allowlist keys within
/// [`intent_core::WORKSPACE_LIST_ROW_BUDGET_BYTES`], `pullRequests` capped at
/// [`intent_core::WORKSPACE_LIST_PR_CAP`], `agentSummary` kept on active rows
/// and dropped on archived ones, and never the detail-only `tokenUsage` /
/// `setupScript` / `contextLinks` / uncapped PR pool.
///
/// The seq-0 snapshot rows are lighter than that on purpose: the lite path
/// never computes `agentSummary` at all (intentd#743 — no sessions
/// enrichment on the snapshot, on active rows too), and the documented
/// contract (`docs/protocol/06-events.md`, `workspace.subscribe`) is that the
/// omitted aggregate arrives via the enriched delta re-read. A delta row
/// upserting `agentSummary` into an active snapshot row is therefore the
/// intended rehydration, not a leak past the list shape — the FE HUD reads it
/// from workspace-channel updates — and `agentSummary` is allowlisted and
/// counted inside the row budget (the budget golden's worst case carries a
/// ten-agent summary).
///
/// With `visible` (a non-administrator subscriber), a `workspace:deleted`
/// tombstone is emitted only for a workspace previously shown to this
/// subscriber, and every successful re-read records the id as shown; the
/// subscriber's own unshare removes it. Without it (administrator) every
/// tombstone is emitted as before. The re-read runs under the subscriber's
/// caller, so a membership add of that caller (`workspace.members.add`, an
/// invite join — `changes.addedPrincipalId`) is the first re-read that
/// succeeds for a previously invisible workspace: it upserts as an
/// `updated` delta (the channel's documented upsert semantics), which is
/// how a connected guest's list gains the workspace without a reconnect.
///
/// Retired workspaces are opt-in (`include_retired`, from
/// `workspace.subscribe { includeRetired }`): for a subscriber that did not
/// opt in, a re-read that finds the workspace `Retired` is delivered as a
/// `removedIds` removal (retire = removal for them), and no later event
/// re-adds it.
pub(crate) async fn workspace_delta(
    api: &dyn WorkspaceApi,
    event: &Event,
    visible: Option<&mut HashSet<String>>,
    include_retired: bool,
) -> Option<Value> {
    let workspace_id = WorkspaceId::from(
        event
            .data
            .get("workspaceId")
            .and_then(Value::as_str)
            .map_or_else(|| event.workspace_id.as_str().to_string(), str::to_string),
    );
    if workspace_id.is_chief() {
        return None;
    }
    match event.event_type.as_str() {
        WORKSPACE_DELETED => {
            if let Some(visible) = visible {
                if !visible.remove(workspace_id.as_str()) {
                    return None;
                }
            }
            Some(json!({ "removedIds": [workspace_id.as_str()] }))
        }
        WORKSPACE_CREATED => {
            let ws = api.get_workspace(workspace_id.clone()).await.ok()?;
            if ws.is_retired() && !include_retired {
                return None;
            }
            if let Some(visible) = visible {
                visible.insert(workspace_id.as_str().to_string());
            }
            Some(json!({ "added": [workspace_list_row(ws)?] }))
        }
        AGENT_MESSAGE
            if !matches!(
                event.data.get("role").and_then(Value::as_str),
                Some("user" | "assistant")
            ) =>
        {
            None
        }
        NOTE_CREATED
        | NOTE_UPDATED
        | AGENT_MESSAGE
        | WORKSPACE_UPDATED
        | WORKSPACE_ACTIVITY_CHANGED
        | WORKSPACE_ATTENTION_CHANGED
        | WORKSPACE_DISPLAY_STATUS_CHANGED
        | WORKSPACE_WAITING_CHANGED
        | WORKSPACE_SCRIPTS_RUNNING_CHANGED
        | WORKSPACE_BACKGROUND_TASKS_RUNNING_CHANGED
        | PR_LINKED
        | PR_UPDATED
        | PR_UNLINKED
        | GIT_ROOT_REGISTERED
        | GIT_ROOT_UPDATED
        | GIT_ROOT_UNREGISTERED
        | PR_MONITOR_REGISTERED
        | PR_MONITOR_CHANGED
        | PR_MONITOR_COMPLETED
        | PR_MONITOR_CANCELLED => {
            // Unshare (multiplayer w3): the forwarder runs under the
            // subscriber's caller, so the member named by
            // `changes.removedPrincipalId` sees its own removal as a
            // `removedIds` delta. Any other subscriber falls through to the
            // re-read, which is `NotFound` for non-members (no delta) — a
            // non-member workspace id is never disclosed.
            if is_unshare_of_current_caller(event) {
                if let Some(visible) = visible {
                    visible.remove(workspace_id.as_str());
                }
                return Some(json!({ "removedIds": [workspace_id.as_str()] }));
            }
            let ws = api.get_workspace(workspace_id.clone()).await.ok()?;
            if ws.is_retired() && !include_retired {
                // Retire = removal for a subscriber that did not opt in. A
                // non-administrator only gets the tombstone for a workspace
                // it was shown; the administrator path emits it like
                // `workspace:deleted` does.
                if let Some(visible) = visible {
                    if !visible.remove(workspace_id.as_str()) {
                        return None;
                    }
                }
                return Some(json!({ "removedIds": [workspace_id.as_str()] }));
            }
            if let Some(visible) = visible {
                visible.insert(workspace_id.as_str().to_string());
            }
            Some(json!({ "updated": [workspace_list_row(ws)?] }))
        }
        _ => None,
    }
}

/// Project a `workspace.get` re-read onto the `workspace.list` row shape
/// ([`Workspace::slim_for_list`]: allowlist keys, row budget, PR cap, active-row
/// `agentSummary` kept / archived dropped) so a `workspace` channel delta row
/// is a `workspace.list` row. The lite seq-0 snapshot rows it upserts into
/// additionally omit `agentSummary` on every row (`list_workspaces_lite`,
/// intentd#743) — see [`workspace_delta`]: the delta is the documented path
/// by which that aggregate reaches the client, so it is deliberately not
/// stripped here.
fn workspace_list_row(mut ws: Workspace) -> Option<Value> {
    ws.slim_for_list();
    serde_json::to_value(ws).ok()
}

/// Whether `event` is a `workspace:updated` unshare whose
/// `changes.removedPrincipalId` is the current request's wire principal.
fn is_unshare_of_current_caller(event: &Event) -> bool {
    let Some(removed) = event
        .data
        .get("changes")
        .and_then(|c| c.get("removedPrincipalId"))
        .and_then(Value::as_str)
    else {
        return false;
    };
    matches!(
        intent_core::current_caller(),
        Some(intent_core::Caller::Wire { principal_id, .. }) if principal_id.as_str() == removed
    )
}

/// Map a `comment` channel event by re-reading the affected thread summary. A
/// `comment:added` for the subscribed note re-lists the threads (with their
/// comments) and emits the thread carrying the new comment as `updated` (a new
/// thread upserts by `threadId`; the client merges idempotently). Events for a
/// different note are ignored. `comment:deleted` retains the thread ID, so a
/// surviving thread is re-read and an empty thread emits `removedIds`.
pub(crate) async fn comment_delta(
    api: &dyn WorkspaceApi,
    workspace_id: &WorkspaceId,
    note_id: &NoteId,
    event: &Event,
) -> Option<Value> {
    if !matches!(
        event.event_type.as_str(),
        COMMENT_ADDED | COMMENT_DELETED | COMMENT_RESOLVED
    ) {
        return None;
    }
    let event_note = event.data.get("noteId").and_then(Value::as_str)?;
    if event_note != note_id.as_str() {
        return None;
    }
    let result = api
        .comment_list(
            workspace_id.clone(),
            note_id.clone(),
            None,
            None,
            None,
            true,
        )
        .await
        .ok()?;
    if event.event_type == COMMENT_DELETED {
        let thread_id = event.data.get("threadId").and_then(Value::as_str)?;
        return match result
            .threads
            .into_iter()
            .find(|t| t.thread_id == thread_id)
        {
            Some(thread) => Some(json!({ "updated": [serde_json::to_value(thread).ok()?] })),
            None => Some(json!({ "removedIds": [thread_id] })),
        };
    }
    if event.event_type == COMMENT_RESOLVED {
        let thread_id = event.data.get("threadId").and_then(Value::as_str)?;
        let thread = result
            .threads
            .into_iter()
            .find(|t| t.thread_id == thread_id)?;
        return Some(json!({ "updated": [serde_json::to_value(thread).ok()?] }));
    }
    let comment_id = event.data.get("commentId").and_then(Value::as_str)?;
    let thread = result.threads.into_iter().find(|t| {
        t.comments
            .as_ref()
            .is_some_and(|cs| cs.iter().any(|c| c.id == comment_id))
    })?;
    Some(json!({ "updated": [serde_json::to_value(thread).ok()?] }))
}

#[cfg(test)]
mod tests;
