//! Live prompt execution, `chat.subscribe` → ACP `session/update` streaming,
//! interactive permission bridging, and slash command handling.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use agent_client_protocol::schema::v1::{
    ContentBlock, ContentChunk, EmbeddedResourceResource, PermissionOption, PermissionOptionId,
    PermissionOptionKind, PromptResponse, RequestPermissionOutcome, RequestPermissionRequest,
    SessionUpdate, StopReason, TextContent, ToolCallId, ToolCallStatus, ToolCallUpdate,
    ToolCallUpdateFields, Usage,
};
use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use tokio::sync::mpsc;

use crate::acp::AcpPeer;
use crate::daemon::DaemonClient;
use crate::session::{
    map_tool_kind, map_tool_status, sanitize_tool_input, tool_call_from_block,
    tool_result_update_from_block, SessionState,
};

/// Drain window after `agent:stream:end` so final `chat.subscribe` deltas arrive
/// before `session/prompt` resolves.
const POST_END_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);

/// Short bounded window after `agent:stream:end` to catch `intentd`'s async
/// `workspace:tokenUsage-changed` event before resolving `session/prompt`.
const POST_END_USAGE_TIMEOUT: Duration = Duration::from_millis(150);

/// Extract text prompt and image blocks from an ACP `session/prompt` payload.
#[must_use]
pub fn extract_prompt_payload(blocks: &[ContentBlock]) -> (String, Vec<Value>) {
    let mut parts = Vec::new();
    let mut images = Vec::new();

    for block in blocks {
        match block {
            ContentBlock::Text(text) => {
                if !text.text.is_empty() {
                    parts.push(text.text.clone());
                }
            }
            ContentBlock::Image(img) => {
                images.push(json!({
                    "type": "image",
                    "mimeType": img.mime_type,
                    "data": img.data,
                }));
            }
            ContentBlock::Resource(embedded) => match &embedded.resource {
                EmbeddedResourceResource::TextResourceContents(text_res) => {
                    parts.push(format!("[Resource: {}]\n{}", text_res.uri, text_res.text));
                }
                EmbeddedResourceResource::BlobResourceContents(blob_res) => {
                    parts.push(format!(
                        "[Binary resource: {} ({})]",
                        blob_res.uri,
                        blob_res
                            .mime_type
                            .as_deref()
                            .unwrap_or("application/octet-stream")
                    ));
                }
                _ => {}
            },
            ContentBlock::ResourceLink(link) => {
                if let Some(ref desc) = link.description {
                    parts.push(format!("[Link: {} ({}) — {}]", link.name, link.uri, desc));
                } else {
                    parts.push(format!("[Link: {} ({})]", link.name, link.uri));
                }
            }
            ContentBlock::Audio(audio) => {
                parts.push(format!("[Audio attachment: {}]", audio.mime_type));
            }
            _ => {}
        }
    }

    (parts.join("\n\n"), images)
}

/// Execute one ACP `session/prompt` turn against `intentd`, streaming all
/// assistant output, reasoning, tool calls, and interactive permission prompts
/// back to the ACP client.
///
/// # Errors
///
/// Returns an error if the daemon rejects the prompt or the underlying turn fails.
pub async fn run_prompt_turn(
    daemon: &DaemonClient,
    peer: &AcpPeer,
    session: &SessionState,
    blocks: &[ContentBlock],
) -> Result<PromptResponse> {
    session.has_prompted.store(true, Ordering::SeqCst);

    let (content, image_blocks) = extract_prompt_payload(blocks);
    let trimmed = content.trim();

    if trimmed.is_empty() && image_blocks.is_empty() {
        return Ok(PromptResponse::new(StopReason::EndTurn));
    }

    // Handle local slash commands advertised in `available_commands_update`.
    if let Some(resp) = try_handle_slash_command(daemon, peer, session, trimmed).await? {
        return Ok(resp);
    }

    session.cancel_flag.store(false, Ordering::SeqCst);

    // Subscribe to both live chat blocks and lifecycle/permission events BEFORE
    // sending the prompt so no chunks or permission prompts can race ahead.
    let mut chat_sub = daemon
        .subscribe_chat(&session.session_id, &session.workspace_id, 1)
        .await
        .context("chat.subscribe failed")?;
    let mut event_sub = daemon
        .subscribe_events(
            &[
                "agent:stream:end",
                "agent:failed",
                "agent:idle",
                "agent:permission:request",
                "agent:permission:resolved",
                "workspace:tokenUsage-changed",
            ],
            Some(&session.workspace_id),
        )
        .await
        .context("events.subscribe failed")?;

    let turn_result = run_subscribed_turn(
        daemon,
        peer,
        session,
        content,
        image_blocks,
        &mut chat_sub.frames,
        &mut event_sub.frames,
    )
    .await;

    daemon
        .unsubscribe_chat(&chat_sub.id, &session.workspace_id)
        .await;
    daemon
        .unsubscribe_events(&event_sub.id, Some(&session.workspace_id))
        .await;

    turn_result
}

async fn try_handle_slash_command(
    daemon: &DaemonClient,
    peer: &AcpPeer,
    session: &SessionState,
    trimmed: &str,
) -> Result<Option<PromptResponse>> {
    if trimmed == "/status" {
        let ws = daemon
            .call(
                "workspace.get",
                json!({ "workspaceId": session.workspace_id }),
            )
            .await
            .ok();
        let agent = daemon
            .call(
                "agent.get",
                json!({
                    "agentId": session.session_id,
                    "workspaceId": session.workspace_id,
                }),
            )
            .await
            .ok();
        let ws_title = ws
            .as_ref()
            .and_then(|v| v.pointer("/workspace/title"))
            .and_then(Value::as_str)
            .unwrap_or("(untitled)");
        let branch = ws
            .as_ref()
            .and_then(|v| v.pointer("/workspace/branch"))
            .and_then(Value::as_str)
            .unwrap_or("(none)");
        let provider = agent
            .as_ref()
            .and_then(|v| v.pointer("/agent/provider"))
            .and_then(Value::as_str)
            .or(session.provider.as_deref())
            .unwrap_or("default");
        let model = agent
            .as_ref()
            .and_then(|v| v.pointer("/agent/model"))
            .and_then(Value::as_str)
            .or(session.model.as_deref())
            .unwrap_or("default");
        let policy = agent
            .as_ref()
            .and_then(|v| v.pointer("/agent/effectivePermissionPolicy"))
            .and_then(Value::as_str)
            .unwrap_or(&session.permission_policy);
        let summary = format!(
            "Intent workspace: {ws_title} (`{}`)\nBranch: `{branch}`\nDirectory: `{}`\nAgent: `{}`\nProvider: `{provider}` | Model: `{model}` | Permission mode: `{policy}`",
            session.workspace_id,
            session.cwd.display(),
            session.session_id,
        );
        peer.send_session_update(
            &session.session_id,
            SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                TextContent::new(summary),
            ))),
        );
        return Ok(Some(PromptResponse::new(StopReason::EndTurn)));
    }

    if trimmed == "/compact" || trimmed.starts_with("/compact ") {
        let follow_up = trimmed.strip_prefix("/compact").unwrap_or("").trim();
        let mut params = json!({
            "agentId": session.session_id,
            "workspaceId": session.workspace_id,
        });
        if !follow_up.is_empty() {
            params["thenMessage"] = json!({ "content": follow_up });
        }
        match daemon.call("agent.compact", params).await {
            Ok(_) => {
                peer.send_session_update(
                    &session.session_id,
                    SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                        TextContent::new("Compacted agent conversation context."),
                    ))),
                );
                return Ok(Some(PromptResponse::new(StopReason::EndTurn)));
            }
            Err(err) => bail!("agent.compact failed: {err}"),
        }
    }

    Ok(None)
}

#[derive(Default)]
struct StreamReducer {
    incremental: bool,
    emitted_text_len: HashMap<String, usize>,
    seen_tool_calls: HashSet<String>,
    seen_tool_results: HashSet<String>,
    baseline_messages: HashSet<String>,
    saw_assistant_output: bool,
    terminal_reconcile_seen: bool,
}

impl StreamReducer {
    fn ingest_snapshot(&mut self, snapshot: &Value) {
        self.incremental = snapshot["deltaEncoding"].as_str() == Some("incremental");
        if let Some(messages) = snapshot["messages"].as_array() {
            for msg in messages {
                if let Some(id) = msg["id"].as_str() {
                    self.baseline_messages.insert(id.to_owned());
                }
            }
        }
    }

    fn apply_delta(&mut self, delta: &Value, peer: &AcpPeer, session_id: &str) {
        for bucket in ["added", "updated"] {
            let Some(entities) = delta[bucket].as_array() else {
                continue;
            };
            for entity in entities {
                if entity["role"].as_str() != Some("assistant") {
                    continue;
                }
                if let Some(msg_id) = entity["messageId"].as_str() {
                    if self.baseline_messages.contains(msg_id) {
                        continue;
                    }
                }
                let streaming_complete = entity["streamingComplete"].as_bool().unwrap_or(false);
                if streaming_complete {
                    self.terminal_reconcile_seen = true;
                }
                if let Some(block) = entity.get("block") {
                    self.emit_block(block, peer, session_id);
                }
            }
        }
    }

    fn emit_block(&mut self, block: &Value, peer: &AcpPeer, session_id: &str) {
        let block_type = block["type"].as_str().unwrap_or("");
        let block_id = block["id"].as_str().unwrap_or("").to_owned();

        match block_type {
            "text" | "thinking" => {
                let delta_text = if self.incremental {
                    if let Some(frag) = block["textDelta"].as_str() {
                        if !block_id.is_empty() {
                            *self.emitted_text_len.entry(block_id).or_insert(0) += frag.len();
                        }
                        frag.to_owned()
                    } else if let Some(full) = block["text"].as_str() {
                        self.diff_full_text(&block_id, full)
                    } else {
                        String::new()
                    }
                } else if let Some(full) = block["text"].as_str() {
                    self.diff_full_text(&block_id, full)
                } else if let Some(frag) = block["textDelta"].as_str() {
                    frag.to_owned()
                } else {
                    String::new()
                };

                if !delta_text.is_empty() {
                    self.saw_assistant_output = true;
                    let chunk = ContentChunk::new(ContentBlock::Text(TextContent::new(delta_text)));
                    let update = if block_type == "thinking" {
                        SessionUpdate::AgentThoughtChunk(chunk)
                    } else {
                        SessionUpdate::AgentMessageChunk(chunk)
                    };
                    peer.send_session_update(session_id, update);
                }
            }
            "tool_use" => {
                let call_id = block["toolCallId"]
                    .as_str()
                    .or_else(|| block["id"].as_str())
                    .unwrap_or("tool-call")
                    .to_owned();
                self.saw_assistant_output = true;
                if self.seen_tool_calls.insert(call_id.clone()) {
                    peer.send_session_update(
                        session_id,
                        SessionUpdate::ToolCall(tool_call_from_block(block)),
                    );
                } else {
                    let title = block
                        .pointer("/input/_acpTitle")
                        .and_then(Value::as_str)
                        .or_else(|| block["name"].as_str())
                        .map(str::to_owned);
                    let name = block["name"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                    let kind = block
                        .pointer("/metadata/toolKind")
                        .and_then(Value::as_str)
                        .map(|k| map_tool_kind(Some(k)));
                    let status = block
                        .pointer("/metadata/status")
                        .and_then(Value::as_str)
                        .map(|s| map_tool_status(Some(s)));
                    let fields = ToolCallUpdateFields::new()
                        .title(title)
                        .name(name)
                        .kind(kind)
                        .status(status)
                        .raw_input(sanitize_tool_input(block.get("input")));
                    peer.send_session_update(
                        session_id,
                        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                            ToolCallId::new(call_id),
                            fields,
                        )),
                    );
                }
            }
            "tool_result" => {
                let key = block["tool_use_id"]
                    .as_str()
                    .or_else(|| block["toolCallId"].as_str())
                    .or_else(|| block["id"].as_str())
                    .unwrap_or("")
                    .to_owned();
                if !key.is_empty() && !self.seen_tool_results.insert(key) {
                    return;
                }
                if let Some(update) = tool_result_update_from_block(block) {
                    self.saw_assistant_output = true;
                    peer.send_session_update(session_id, SessionUpdate::ToolCallUpdate(update));
                }
            }
            _ => {}
        }
    }

    fn diff_full_text(&mut self, block_id: &str, full: &str) -> String {
        if block_id.is_empty() {
            return full.to_owned();
        }
        let sent = self
            .emitted_text_len
            .entry(block_id.to_owned())
            .or_insert(0);
        if full.len() > *sent && full.is_char_boundary(*sent) {
            let suffix = full[*sent..].to_owned();
            *sent = full.len();
            suffix
        } else {
            String::new()
        }
    }
}

async fn run_subscribed_turn(
    daemon: &DaemonClient,
    peer: &AcpPeer,
    session: &SessionState,
    content: String,
    image_blocks: Vec<Value>,
    chat_frames: &mut mpsc::UnboundedReceiver<Value>,
    event_frames: &mut mpsc::UnboundedReceiver<Value>,
) -> Result<PromptResponse> {
    let mut reducer = StreamReducer::default();
    let mut bridged_permissions: HashSet<String> = HashSet::new();

    // Capture the seq-0 snapshot before sending so `baseline_messages` and
    // `deltaEncoding` are initialized cleanly.
    if let Ok(Some(first_frame)) =
        tokio::time::timeout(Duration::from_secs(5), chat_frames.recv()).await
    {
        if first_frame.pointer("/params/kind").and_then(Value::as_str) == Some("snapshot") {
            if let Some(snap) = first_frame.pointer("/params/snapshot") {
                reducer.ingest_snapshot(snap);
            }
        }
    }

    // Capture cumulative token usage before sending so we can report the
    // per-turn delta on `PromptResponse.usage`.
    let before_usage = fetch_agent_token_usage(daemon, &session.workspace_id, &session.session_id)
        .await
        .unwrap_or_default();
    let mut after_usage: Option<AgentTokenSnapshot> = None;

    // Bridge any permission requests that were already pending before we subscribed.
    bridge_existing_pending_permissions(daemon, peer, session, &mut bridged_permissions).await;

    let mut send_params = json!({
        "agentId": session.session_id,
        "workspaceId": session.workspace_id,
        "content": content,
        "interpretCommands": true,
    });
    if !image_blocks.is_empty() {
        send_params["imageBlocks"] = Value::Array(image_blocks);
    }

    let send_res = daemon
        .call("agent.sendMessage", send_params)
        .await
        .context("agent.sendMessage failed")?;

    // `/goal` commands handled immediately by `intentd` return `{ command }` and start no turn.
    if let Some(command_result) = send_res.get("command") {
        let summary = format_goal_command_result(command_result);
        peer.send_session_update(
            &session.session_id,
            SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                TextContent::new(summary),
            ))),
        );
        return Ok(PromptResponse::new(StopReason::EndTurn));
    }

    let turn_id = send_res["turnId"].as_str().map(str::to_owned);
    let mut terminal_stop: Option<StopReason> = None;
    let mut terminal_error: Option<String> = None;

    loop {
        tokio::select! {
            biased;
            chat_frame = chat_frames.recv() => {
                let Some(frame) = chat_frame else {
                    bail!("intentd closed chat subscription during turn");
                };
                handle_chat_frame(&frame, &mut reducer, peer, &session.session_id);
            }
            event_frame = event_frames.recv() => {
                let Some(frame) = event_frame else {
                    bail!("intentd closed event subscription during turn");
                };
                let Some(ev) = frame.pointer("/params/event") else {
                    continue;
                };
                let ev_type = ev["type"].as_str().unwrap_or("");
                let data = &ev["data"];

                match ev_type {
                    "agent:permission:request" => {
                        if data["sessionId"].as_str() == Some(session.session_id.as_str()) {
                            spawn_permission_bridge(
                                daemon.clone(),
                                peer.clone(),
                                session.session_id.clone(),
                                session.workspace_id.clone(),
                                data,
                                &mut bridged_permissions,
                            );
                        }
                    }
                    "workspace:tokenUsage-changed" => {
                        if let Some(snap) =
                            parse_agent_token_usage(&data["tokenUsage"], &session.session_id)
                        {
                            after_usage = Some(snap);
                        }
                    }
                    "agent:stream:end" => {
                        if data["agentId"].as_str() != Some(session.session_id.as_str()) {
                            continue;
                        }
                        if let (Some(expected), Some(actual)) =
                            (turn_id.as_deref(), data["turnId"].as_str())
                        {
                            if expected != actual {
                                continue;
                            }
                        }
                        terminal_stop = Some(resolve_stop_reason(
                            data,
                            session.cancel_flag.load(Ordering::SeqCst),
                        ));
                        break;
                    }
                    "agent:failed" => {
                        if data["agentId"].as_str() != Some(session.session_id.as_str()) {
                            continue;
                        }
                        if let (Some(expected), Some(actual)) =
                            (turn_id.as_deref(), data["turnId"].as_str())
                        {
                            if expected != actual {
                                continue;
                            }
                        }
                        if session.cancel_flag.load(Ordering::SeqCst) {
                            terminal_stop = Some(StopReason::Cancelled);
                        } else {
                            terminal_error = Some(
                                data["error"]
                                    .as_str()
                                    .unwrap_or("intentd agent turn failed")
                                    .to_owned(),
                            );
                        }
                        break;
                    }
                    _ => {}
                }
            }
        }
    }

    // Drain any in-flight terminal reconcile deltas from `chat.subscribe` so the
    // final text/tool_result chunks are emitted before `PromptResponse` is sent.
    let deadline = tokio::time::Instant::now() + POST_END_DRAIN_TIMEOUT;
    while !reducer.terminal_reconcile_seen {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, chat_frames.recv()).await {
            Ok(Some(frame)) => handle_chat_frame(&frame, &mut reducer, peer, &session.session_id),
            _ => break,
        }
    }
    while let Ok(frame) = chat_frames.try_recv() {
        handle_chat_frame(&frame, &mut reducer, peer, &session.session_id);
    }
    while let Ok(frame) = event_frames.try_recv() {
        if frame.pointer("/params/event/type").and_then(Value::as_str)
            == Some("workspace:tokenUsage-changed")
        {
            if let Some(usage) = frame.pointer("/params/event/data/tokenUsage") {
                if let Some(snap) = parse_agent_token_usage(usage, &session.session_id) {
                    after_usage = Some(snap);
                }
            }
        }
    }

    if let Some(err_msg) = terminal_error {
        bail!("{err_msg}");
    }

    let stop_reason = terminal_stop.unwrap_or(StopReason::EndTurn);
    if stop_reason != StopReason::Cancelled
        && (after_usage.is_none() || after_usage == Some(before_usage))
    {
        let usage_deadline = tokio::time::Instant::now() + POST_END_USAGE_TIMEOUT;
        while after_usage.is_none() || after_usage == Some(before_usage) {
            let remaining = usage_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, event_frames.recv()).await {
                Ok(Some(frame)) => {
                    if frame.pointer("/params/event/type").and_then(Value::as_str)
                        == Some("workspace:tokenUsage-changed")
                    {
                        if let Some(usage) = frame.pointer("/params/event/data/tokenUsage") {
                            if let Some(snap) = parse_agent_token_usage(usage, &session.session_id)
                            {
                                after_usage = Some(snap);
                            }
                        }
                    }
                }
                _ => break,
            }
        }
    }

    if after_usage.is_none() || after_usage == Some(before_usage) {
        if let Some(snap) =
            fetch_agent_token_usage(daemon, &session.workspace_id, &session.session_id).await
        {
            after_usage = Some(snap);
        }
    }

    let mut response = PromptResponse::new(stop_reason);
    if let Some(usage) = compute_turn_usage(before_usage, after_usage) {
        response = response.usage(usage);
    }
    Ok(response)
}

fn handle_chat_frame(frame: &Value, reducer: &mut StreamReducer, peer: &AcpPeer, session_id: &str) {
    let kind = frame.pointer("/params/kind").and_then(Value::as_str);
    match kind {
        Some("delta") => {
            if let Some(delta) = frame.pointer("/params/delta") {
                reducer.apply_delta(delta, peer, session_id);
            }
        }
        Some("snapshot") => {
            if let Some(snap) = frame.pointer("/params/snapshot") {
                reducer.incremental = snap["deltaEncoding"].as_str() == Some("incremental");
            }
        }
        _ => {}
    }
}

fn resolve_stop_reason(data: &Value, cancelled: bool) -> StopReason {
    if cancelled || data["stopReason"].as_str() == Some("interrupted") {
        return StopReason::Cancelled;
    }
    match data["finishReason"].as_str() {
        Some("max_tokens") => StopReason::MaxTokens,
        Some("max_turn_requests") => StopReason::MaxTurnRequests,
        Some("refusal") => StopReason::Refusal,
        Some("cancelled") => StopReason::Cancelled,
        _ => StopReason::EndTurn,
    }
}

async fn bridge_existing_pending_permissions(
    daemon: &DaemonClient,
    peer: &AcpPeer,
    session: &SessionState,
    seen: &mut HashSet<String>,
) {
    let Ok(res) = daemon
        .call(
            "agent.pendingPermissions",
            json!({
                "agentId": session.session_id,
                "workspaceId": session.workspace_id,
            }),
        )
        .await
    else {
        return;
    };
    let Some(requests) = res["requests"].as_array() else {
        return;
    };
    for req in requests {
        spawn_permission_bridge(
            daemon.clone(),
            peer.clone(),
            session.session_id.clone(),
            session.workspace_id.clone(),
            req,
            seen,
        );
    }
}

fn spawn_permission_bridge(
    daemon: DaemonClient,
    peer: AcpPeer,
    session_id: String,
    workspace_id: String,
    data: &Value,
    seen: &mut HashSet<String>,
) {
    let Some(request_id) = data["requestId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
    else {
        return;
    };
    if !seen.insert(request_id.clone()) {
        return;
    }

    let acp_request = build_acp_permission_request(&session_id, &request_id, data);

    tokio::spawn(async move {
        // Under non-interactive policies (such as default `allow`), intentd
        // still emits `agent:permission:request` for visibility even though it
        // auto-resolved the prompt immediately. Verify the request is actually
        // waiting for a decision before prompting the ACP client.
        let still_pending = daemon
            .call(
                "agent.pendingPermissions",
                json!({
                    "agentId": session_id,
                    "workspaceId": workspace_id,
                }),
            )
            .await
            .ok()
            .and_then(|res| res["requests"].as_array().cloned())
            .is_some_and(|reqs| {
                reqs.iter()
                    .any(|r| r["requestId"].as_str() == Some(request_id.as_str()))
            });
        if !still_pending {
            return;
        }

        let outcome_json = match peer.request_permission(acp_request).await {
            Ok(resp) => match resp.outcome {
                RequestPermissionOutcome::Selected(sel) => json!({
                    "outcome": "selected",
                    "optionId": sel.option_id.0.as_ref(),
                }),
                _ => json!({ "outcome": "cancelled" }),
            },
            Err(err) => {
                tracing::warn!(
                    request_id = %request_id,
                    error = %err,
                    "ACP client failed session/request_permission; cancelling on intentd"
                );
                json!({ "outcome": "cancelled" })
            }
        };

        if let Err(err) = daemon
            .call(
                "agent.respondPermission",
                json!({
                    "requestId": request_id,
                    "workspaceId": workspace_id,
                    "outcome": outcome_json,
                }),
            )
            .await
        {
            tracing::warn!(
                request_id = %request_id,
                error = %err,
                "failed to forward permission decision to intentd"
            );
        }
    });
}

fn build_acp_permission_request(
    session_id: &str,
    request_id: &str,
    data: &Value,
) -> RequestPermissionRequest {
    let title = data["title"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("Permission requested")
        .to_owned();
    let description = data["description"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let mut fields = ToolCallUpdateFields::new()
        .title(title)
        .status(ToolCallStatus::Pending);
    if let Some(desc) = description {
        fields = fields.raw_input(json!({ "description": desc }));
    }
    let tool_call = ToolCallUpdate::new(ToolCallId::new(request_id.to_owned()), fields);

    let mut options = Vec::new();
    if let Some(arr) = data["options"].as_array() {
        for opt in arr {
            let Some(id) = opt["id"].as_str().filter(|s| !s.is_empty()) else {
                continue;
            };
            let label = opt["label"].as_str().unwrap_or(id);
            let kind = match opt["kind"].as_str() {
                Some("allow_always") => PermissionOptionKind::AllowAlways,
                Some("reject_once") => PermissionOptionKind::RejectOnce,
                Some("reject_always") => PermissionOptionKind::RejectAlways,
                Some("allow_once") => PermissionOptionKind::AllowOnce,
                _ if opt["destructive"].as_bool().unwrap_or(false) => {
                    PermissionOptionKind::RejectOnce
                }
                _ => PermissionOptionKind::AllowOnce,
            };
            options.push(PermissionOption::new(
                PermissionOptionId::new(id.to_owned()),
                label.to_owned(),
                kind,
            ));
        }
    }
    if options.is_empty() {
        options.push(PermissionOption::new(
            PermissionOptionId::new("allow_once"),
            "Allow",
            PermissionOptionKind::AllowOnce,
        ));
        options.push(PermissionOption::new(
            PermissionOptionId::new("reject_once"),
            "Deny",
            PermissionOptionKind::RejectOnce,
        ));
    }

    RequestPermissionRequest::new(session_id.to_owned(), tool_call, options)
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct AgentTokenSnapshot {
    input: u64,
    output: u64,
    cache_read: u64,
    cache_write: u64,
    thought: u64,
}

async fn fetch_agent_token_usage(
    daemon: &DaemonClient,
    workspace_id: &str,
    agent_id: &str,
) -> Option<AgentTokenSnapshot> {
    let res = daemon
        .call_with_timeout(
            "workspace.getTokenUsage",
            json!({ "workspaceId": workspace_id }),
            Duration::from_secs(3),
        )
        .await
        .ok()?;
    parse_agent_token_usage(&res["tokenUsage"], agent_id)
}

fn parse_agent_token_usage(token_usage: &Value, agent_id: &str) -> Option<AgentTokenSnapshot> {
    let row = token_usage.get("byAgentId")?.get(agent_id)?;
    Some(AgentTokenSnapshot {
        input: row["inputTokens"].as_u64().unwrap_or(0),
        output: row["outputTokens"].as_u64().unwrap_or(0),
        cache_read: row["cacheReadTokens"].as_u64().unwrap_or(0),
        cache_write: row["cacheCreationTokens"].as_u64().unwrap_or(0),
        thought: row["thoughtTokens"].as_u64().unwrap_or(0),
    })
}

fn compute_turn_usage(
    before: AgentTokenSnapshot,
    after: Option<AgentTokenSnapshot>,
) -> Option<Usage> {
    let after = after?;
    let input = after.input.saturating_sub(before.input);
    let output = after.output.saturating_sub(before.output);
    let cache_read = after.cache_read.saturating_sub(before.cache_read);
    let cache_write = after.cache_write.saturating_sub(before.cache_write);
    let thought = after.thought.saturating_sub(before.thought);
    let total = input
        .saturating_add(output)
        .saturating_add(cache_read)
        .saturating_add(cache_write)
        .saturating_add(thought);
    if total == 0 {
        return None;
    }
    let mut usage = Usage::new(total, input, output);
    if cache_read > 0 {
        usage = usage.cached_read_tokens(cache_read);
    }
    if cache_write > 0 {
        usage = usage.cached_write_tokens(cache_write);
    }
    if thought > 0 {
        usage = usage.thought_tokens(thought);
    }
    Some(usage)
}

fn format_goal_command_result(cmd: &Value) -> String {
    let action = cmd["action"].as_str().unwrap_or("updated");
    match cmd["goal"].as_str() {
        Some(goal) if !goal.is_empty() => format!("Goal {action}: {goal}"),
        _ => format!("Goal {action}."),
    }
}
