//! Driver tests over a temp `SQLite` store + a mock ACP agent: a prompt turn
//! accumulates chunks, publishes events in order with a single terminal
//! `stream:end`, persists `acpSessionId`, and gates resume on the capability.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use intent_acp::session::{ContentBlock, InitializeResponse};
use intent_acp::{Connection, ConnectionHooks, IncomingNotification};
use intent_core::{
    now_iso, AgentId, AgentSession, AgentStatus, Event, NoteCreate, Workspace, WorkspaceApi,
    WorkspaceId,
};
use intent_store::Store;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::events::{EventBus, SubscriptionFilter};
use crate::Services;

/// Captures only the content-free stream lifecycle target so ordering tests do
/// not depend on the daemon's formatting layer.
#[derive(Clone, Default)]
struct LifecycleCapture(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl LifecycleCapture {
    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    /// Install `self` as the thread-local default via
    /// [`crate::test_tracing::set_capture_default`], which anchors the
    /// callsite interest cache first (regression: monorepo#3580 — see the
    /// `test_tracing` module docs for the race).
    fn set_as_default(&self) -> tracing::subscriber::DefaultGuard {
        crate::test_tracing::set_capture_default(self.clone())
    }
}

impl tracing::Subscriber for LifecycleCapture {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "intent_services::stream_lifecycle"
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Visitor(String);
        impl tracing::field::Visit for Visitor {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write as _;
                let _ = write!(self.0, "{}={value:?} ", field.name());
            }
        }
        let mut visitor = Visitor(String::new());
        event.record(&mut visitor);
        self.0.lock().unwrap().push(visitor.0);
    }

    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// `SQLite` db inside an RAII temp dir; the dir sweep on drop also covers the
/// `-wal`/`-shm` sidecars.
struct TempDb {
    path: PathBuf,
    dir: tempfile::TempDir,
}

impl TempDb {
    fn new() -> Self {
        let dir = crate::test_support::test_tempdir("intentd-agent-");
        let path = dir.path().join("agent.db");
        Self { path, dir }
    }
}

const ACP_SID: &str = "acp-session-1";

/// Mock agent that answers the lifecycle methods; `session/prompt` streams the
/// caller-supplied `session/update` burst, then resolves with the supplied
/// result — e.g. `end_turn`, optionally carrying an end-of-turn `usage`
/// snapshot (the ACP `unstable_end_turn_token_usage` extension).
fn spawn_mock_agent_with_prompt_result<R, W>(
    read: R,
    write: W,
    updates: Vec<String>,
    prompt_result: Value,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            if method == "session/prompt" {
                for note in &updates {
                    write
                        .write_all(format!("{note}\n").as_bytes())
                        .await
                        .unwrap();
                }
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                "session/prompt" => prompt_result.clone(),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    })
}

/// The `session/update` notifications a prompt turn streams before completing.
fn prompt_updates() -> Vec<String> {
    let chunk = |text: &str| {
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": ACP_SID,
                "update": { "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": text } }
            }
        })
        .to_string()
    };
    let tool = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": "Edit src/lib.rs", "kind": "edit", "status": "in_progress",
                "rawInput": { "path": "src/lib.rs" } }
        }
    })
    .to_string();
    vec![chunk("Hello "), chunk("world"), tool]
}

/// A prompt turn that streams one text chunk, a `tool_call` (started), then a
/// `tool_call_update` that completes it with output — exercises `tool_use` +
/// `tool_result` block accumulation (CS-0 D6).
fn prompt_updates_with_tool_result() -> Vec<String> {
    let chunk = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "Working " } }
        }
    })
    .to_string();
    let tool_call = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": "Run tests", "kind": "execute", "status": "in_progress",
                "rawInput": { "path": "." } }
        }
    })
    .to_string();
    let tool_done = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed", "rawOutput": { "summary": "12 passed" } }
        }
    })
    .to_string();
    vec![chunk, tool_call, tool_done]
}

/// A prompt turn whose tool completes with an MCP content-item array output
/// carrying a proposal-MIME resource item — exercises the standalone
/// proposal-resource block extraction (§7.1).
fn prompt_updates_with_proposal_resource() -> Vec<String> {
    let tool_call = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": "workspace_api", "kind": "other", "status": "in_progress",
                "rawInput": { "code": "ws.app.proposal.show(p)" } }
        }
    })
    .to_string();
    let tool_done = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed",
                "rawOutput": [
                    { "type": "text", "text": "Proposal shown" },
                    { "type": "resource", "resource": {
                        "uri": "intent-proposal://settings-change/Update",
                        "name": "Update",
                        "mimeType": "application/vnd.intent.proposal+json",
                        "text": "{\"kind\":\"settings-change\"}" } }
                ] }
        }
    })
    .to_string();
    vec![tool_call, tool_done]
}

/// A prompt turn whose tool completes with a provider-collapsed output —
/// auggie flattens the MCP content items into `{ "output": "<stringified
/// {ok, proposal}>" }`, dropping the resource item — exercising the fallback
/// proposal lift (§7.1).
fn prompt_updates_with_collapsed_proposal() -> Vec<String> {
    let proposal = json!({
        "kind": "settings-change",
        "preview": { "title": "Update Setting" },
        "payload": { "key": "k", "value": "v" },
    });
    let text = serde_json::to_string_pretty(&json!({ "ok": true, "proposal": proposal }))
        .expect("serialize");
    let tool_call = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": "workspace_api", "kind": "other", "status": "in_progress",
                "rawInput": { "code": "ws.app.proposal.show(p)" } }
        }
    })
    .to_string();
    let tool_done = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed",
                "rawOutput": { "output": text } }
        }
    })
    .to_string();
    vec![tool_call, tool_done]
}

/// A prompt turn whose FIRST update is a stale `tool_call_update` for a
/// toolCallId this turn never saw (the shape a cancelled child emits after an
/// interrupt: no title, no rawInput → derived name ""), followed by a real
/// text chunk. STAB-124: the stale update must be dropped, not fabricated into
/// an anonymous `tool_use` block.
fn prompt_updates_stale_anonymous_tool() -> Vec<String> {
    let stale = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "stale-1",
                "status": "failed",
                "rawOutput": { "error": "The operation was aborted" } }
        }
    })
    .to_string();
    let chunk = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "Resumed" } }
        }
    })
    .to_string();
    vec![stale, chunk]
}

/// A tool-ONLY prompt turn: three distinct tool calls and not a single
/// assistant text chunk — the shape an implementor sub-agent spends most of a
/// turn in (monorepo#1414).
fn prompt_updates_tools_only() -> Vec<String> {
    let tool = |id: &str, title: &str, status: &str| {
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": ACP_SID,
                "update": { "sessionUpdate": "tool_call", "toolCallId": id,
                    "title": title, "kind": "execute", "status": status,
                    "rawInput": { "cmd": "x" } }
            }
        })
        .to_string()
    };
    vec![
        tool("t1", "bash: cargo test", "in_progress"),
        tool("t2", "view: src/lib.rs", "in_progress"),
        tool("t3", "bash: cargo fmt", "in_progress"),
    ]
}

/// Shared crate-wide env guard (defined in `agent_manager::tests`): tests
/// here that pin `INTENTD_PROMPT_IDLE_TIMEOUT_MS` must serialize with the
/// worker-level tests that pin the same var.
use crate::agent_manager::tests::EnvGuard;

/// Mock agent that goes SILENT on `session/prompt`: it answers the lifecycle
/// methods, streams the caller-supplied `session/update` burst, then never
/// resolves the prompt — while keeping both pipe ends open (the child is
/// alive, merely quiet). With a short `INTENTD_PROMPT_IDLE_TIMEOUT_MS` this
/// drives the `AcpError::PromptIdleTimeout` return of `session::prompt`.
fn spawn_silent_mock_agent<R, W>(read: R, write: W, updates: Vec<String>) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            if method == "session/prompt" {
                for note in &updates {
                    write
                        .write_all(format!("{note}\n").as_bytes())
                        .await
                        .unwrap();
                }
                write.flush().await.unwrap();
                // Never resolve the prompt; keep reading so the pipes stay
                // open (a `session/cancel` notification may still arrive).
                continue;
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    })
}

/// [`connect`] against the silent mock: `session/prompt` streams `updates`
/// then never resolves, with the child pipes held open.
fn connect_silent(
    updates: Vec<String>,
) -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
) {
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let agent = spawn_silent_mock_agent(c2a_agent, a2c_agent, updates);
    let (note_tx, note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    (conn, note_rx, agent)
}

/// Mock agent that dies mid-`session/prompt`: it streams the caller-supplied
/// `session/update` burst, then drops both pipe ends WITHOUT answering the
/// prompt — the daemon's reader hits EOF and fails the pending request with
/// the code-0 "agent stdout closed" JSON-RPC error (the monorepo#764
/// transport-death shape).
fn spawn_dying_mock_agent<R, W>(read: R, write: W, updates: Vec<String>) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            if value.get("method").and_then(Value::as_str) == Some("session/prompt") {
                for note in &updates {
                    write
                        .write_all(format!("{note}\n").as_bytes())
                        .await
                        .unwrap();
                }
                write.flush().await.unwrap();
                return;
            }
        }
    })
}

/// Wire a `Connection` to a fresh mock agent, returning the connection, its
/// notification receiver, and the agent task handle.
fn connect() -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
) {
    connect_with(prompt_updates())
}

/// [`connect`] against the dying mock: `session/prompt` streams `updates`,
/// then the child's pipes close with the request still pending.
fn connect_dying(
    updates: Vec<String>,
) -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
) {
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let agent = spawn_dying_mock_agent(c2a_agent, a2c_agent, updates);
    let (note_tx, note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    (conn, note_rx, agent)
}

/// [`connect`] with a caller-supplied prompt-update burst.
fn connect_with(
    updates: Vec<String>,
) -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
) {
    connect_with_prompt_result(updates, json!({ "stopReason": "end_turn" }))
}

/// [`connect_with`] with a caller-supplied `session/prompt` result.
fn connect_with_prompt_result(
    updates: Vec<String>,
    prompt_result: Value,
) -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
) {
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let agent = spawn_mock_agent_with_prompt_result(c2a_agent, a2c_agent, updates, prompt_result);
    let (note_tx, note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    (conn, note_rx, agent)
}

/// [`connect_with`] whose mock HOLDS the `session/prompt` response until the
/// caller fires the returned release sender — freezing the turn mid-flight so
/// a test can act in the window where the live-turn slot is open (e.g. pin it
/// the way the teardown paths do) before the real turn end runs.
fn connect_gated_prompt(
    updates: Vec<String>,
) -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let agent = spawn_gated_mock_agent(c2a_agent, a2c_agent, updates, release_rx);
    let (note_tx, note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    (conn, note_rx, agent, release_tx)
}

/// Mock agent for [`connect_gated_prompt`]: streams `updates` on
/// `session/prompt`, then awaits the release signal before answering
/// `end_turn`; other methods answer like the standard mock.
fn spawn_gated_mock_agent<R, W>(
    read: R,
    write: W,
    updates: Vec<String>,
    release: tokio::sync::oneshot::Receiver<()>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        let mut release = Some(release);
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            if method == "session/prompt" {
                for note in &updates {
                    write
                        .write_all(format!("{note}\n").as_bytes())
                        .await
                        .unwrap();
                }
                write.flush().await.unwrap();
                if let Some(release) = release.take() {
                    let _ = release.await;
                }
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                "session/prompt" => json!({ "stopReason": "end_turn" }),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    })
}

/// Mock agent whose `session/new` / `session/load` responses carry a
/// caller-supplied payload (e.g. `configOptions` for the D13 effective-model
/// resolution); other methods answer like the standard mock.
fn spawn_mock_agent_with_session_result<R, W>(
    read: R,
    write: W,
    session_result: Value,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" | "session/load" => session_result.clone(),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    })
}

/// [`connect`] against a mock whose session-open responses carry `result`.
fn connect_with_session_result(
    result: Value,
) -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
) {
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let agent = spawn_mock_agent_with_session_result(c2a_agent, a2c_agent, result);
    let (note_tx, note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    (conn, note_rx, agent)
}

/// Mock agent that RECORDS every incoming request frame into `seen` before
/// answering like the standard mock — lets tests assert the exact wire params
/// (e.g. `session/new` `_meta`, monorepo#3151).
fn spawn_recording_mock_agent<R, W>(
    read: R,
    write: W,
    seen: Arc<std::sync::Mutex<Vec<Value>>>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            seen.lock().unwrap().push(value.clone());
            if method == "session/prompt" {
                if let Some(title) = value["params"]["prompt"][0]["text"]
                    .as_str()
                    .and_then(|text| text.strip_prefix("/rename "))
                {
                    let note = json!({"jsonrpc":"2.0", "method":"session/update",
                        "params":{"sessionId":value["params"]["sessionId"],
                            "update":{"sessionUpdate":"session_info_update", "title":title.trim()}}});
                    write
                        .write_all(format!("{note}\n").as_bytes())
                        .await
                        .unwrap();
                }
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                "session/prompt" => json!({ "stopReason": "end_turn" }),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    })
}

/// [`connect`] against the recording mock; also returns the recorded frames.
#[expect(clippy::type_complexity)]
fn connect_recording() -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
    Arc<std::sync::Mutex<Vec<Value>>>,
) {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let agent = spawn_recording_mock_agent(c2a_agent, a2c_agent, seen.clone());
    let (note_tx, note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    (conn, note_rx, agent, seen)
}

async fn setup() -> (TempDb, Services, EventBus, AgentId, WorkspaceId) {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let services = Services::new_isolated(store.clone()).with_event_bus(bus.clone());
    let workspace_id = WorkspaceId::from("ws-1");
    let agent_id = AgentId::from("agent-1");
    store
        .insert_workspace(&workspace(&workspace_id))
        .await
        .expect("insert workspace");
    store
        .insert_agent_session(&new_session(&agent_id, &workspace_id))
        .await
        .expect("insert agent session");
    (tmp, services, bus, agent_id, workspace_id)
}

fn workspace(id: &WorkspaceId) -> Workspace {
    let ts = now_iso();
    Workspace {
        id: id.clone(),
        title: "WS".to_string(),
        branch: "main".to_string(),
        created_at: ts.clone(),
        updated_at: ts,
        ..Default::default()
    }
}

fn new_session(agent_id: &AgentId, workspace_id: &WorkspaceId) -> AgentSession {
    let ts = now_iso();
    AgentSession {
        id: agent_id.clone(),
        workspace_id: workspace_id.clone(),
        name: "Builder".to_string(),
        // Pinned explicitly: seeded sessions predate monorepo#3044, when a
        // `None` provider still resolved positionally to auggie; resolution
        // now fails loudly with no provider and no configured default.
        provider: Some("auggie".to_string()),
        is_active: true,
        created_at: ts.clone(),
        updated_at: ts,
        ..Default::default()
    }
}

fn text_block(text: &str) -> ContentBlock {
    serde_json::from_value(json!({ "type": "text", "text": text })).unwrap()
}

fn init_caps(load_session: bool) -> InitializeResponse {
    serde_json::from_value(
        json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": load_session } }),
    )
    .unwrap()
}

#[tokio::test]
async fn prompt_turn_streams_events_and_accumulates() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect();
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let stop = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect("turn completes");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    // Collect the published events (default filter → one event per batch).
    // The turn also emits a `prompt` status hint before the first chunk
    // (STAT-1 / PROTOCOL §7 pre-first-token status family), so expect one
    // extra frame ahead of the delta/activity/tool/end/idle sequence. The
    // first chunk additionally emits the content-free `agent:stream:activity`
    // signal (leading edge of the per-agent throttle); the second chunk
    // normally lands inside the 1s window and produces a delta only, but
    // under CI load it can slip past the window and emit a second activity
    // signal, so the sequence assertion below drops any activity events
    // after the first instead of hard-coding exactly one.
    let mut events: Vec<Event> = Vec::new();
    while !events.iter().any(|e| e.event_type == "agent:idle") {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }
    let mut seen_activity = false;
    let types: Vec<&str> = events
        .iter()
        .map(|e| e.event_type.as_str())
        .filter(|t| {
            if *t == "agent:stream:activity" {
                if seen_activity {
                    return false;
                }
                seen_activity = true;
            }
            true
        })
        .collect();
    assert_eq!(
        types,
        vec![
            "agent:stream:status",
            "chat:stream:delta",
            "agent:stream:activity",
            "chat:stream:delta",
            "agent:tool:call",
            "agent:message",
            "agent:last-message",
            "agent:stream:end",
            "agent:idle",
        ],
        "a normal turn emits the `prompt` status hint before the first chunk, the leading-edge activity signal on the first chunk, the persisted-row event pair after the flush, and exactly one agent:idle after the terminal stream:end"
    );

    // The activity signal carries identifiers plus the server-derived live
    // preview — never the raw transcript content. The first activity fires
    // after the first chunk ("Hello ") landed, but that text has no newline
    // yet, so the mid-turn preview clips it as a still-streaming partial line
    // and omits `lastAgentResponse` entirely (it surfaces on the terminal
    // stream:end below instead).
    let activity = events
        .iter()
        .find(|e| e.event_type == "agent:stream:activity")
        .expect("turn emits at least one activity signal");
    assert_eq!(activity.data["agentId"], json!("agent-1"));
    assert!(
        activity.data["messageId"].is_string(),
        "activity carries the turn's messageId"
    );
    assert!(
        activity.data.get("content").is_none(),
        "activity payload never carries transcript content"
    );
    assert!(
        activity.data.get("lastAgentResponse").is_none(),
        "mid-turn preview omitted until a completed (newline-terminated) line streams"
    );
    assert!(
        activity.data.get("digest").is_none(),
        "digest omitted when the streamed text has no <agent_digest> span"
    );

    // The pre-first-token status hint carries the "Sent prompt…" phrase and
    // arrives BEFORE any `chat:stream:delta` so the FE spinner can render it
    // while the turn is starting.
    let status = &events[0];
    assert_eq!(status.event_type, "agent:stream:status");
    assert_eq!(status.data["agentId"], json!("agent-1"));
    assert_eq!(status.data["workspaceId"], json!("ws-1"));
    assert_eq!(status.data["phase"], json!("prompt"));
    assert_eq!(status.data["message"], json!("Sent prompt\u{2026}"));
    assert_eq!(status.data["level"], json!("info"));
    assert!(
        status.data["timestamp"].is_u64(),
        "status timestamp is an epoch-ms integer"
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "agent:stream:end")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "agent:idle")
            .count(),
        1,
        "exactly one agent:idle per normal turn"
    );

    // The agent:idle payload carries the session-completion signal.
    let idle = events
        .iter()
        .find(|e| e.event_type == "agent:idle")
        .unwrap();
    assert_eq!(idle.data["agentId"], json!("agent-1"));
    assert_eq!(idle.data["reason"], json!("stream_complete"));
    assert_eq!(idle.data["finishReason"], json!("end_turn"));
    assert_eq!(idle.data["status"], json!("idle"));
    assert_eq!(idle.data["lastResponseSummary"], json!("Hello world"));
    // DELIV-1: `agent:idle` MUST carry `agentName` so subscribers don't fall
    // back to a generic label; `completion_report` is `None` on this session,
    // so `completionReport` / `report` are absent (only present when a
    // delegated child called `agent.reportToParent`). `isBackground` rides
    // along from the session row — `false` for this foreground session.
    assert_eq!(idle.data["agentName"], json!("Builder"));
    assert_eq!(idle.data["isBackground"], json!(false));
    // Emit-time waiting flag: this session parents no pending completion
    // watches, so the idle payload reports `false`.
    assert_eq!(idle.data["isWaitingForOtherAgents"], json!(false));
    assert!(
        idle.data.get("report").is_none(),
        "no completion_report was set on this session"
    );
    assert!(
        idle.data.get("completionReport").is_none(),
        "no completion_report was set on this session"
    );

    let tool = events
        .iter()
        .find(|e| e.event_type == "agent:tool:call")
        .unwrap();
    assert_eq!(tool.data["toolKind"], json!("file"));
    assert_eq!(tool.data["status"], json!("started"));
    assert_eq!(tool.data["input"], json!({ "path": "src/lib.rs" }));

    // Chunks accumulate into one assistant message (coalesced text + tool block).
    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].role, "assistant");
    let mid = &messages[0].id;
    // The coalesced text block is block 0; the tool_use block is block 1, each
    // carrying the stable id `{messageId}:{index}` (CS-0 D1/D6).
    assert_eq!(
        messages[0].content,
        json!([
            { "type": "text", "id": format!("{mid}:0"), "text": "Hello world" },
            { "type": "tool_use", "id": format!("{mid}:1"), "name": "Edit src/lib.rs",
              "input": { "path": "src/lib.rs", "_acpTitle": "Edit src/lib.rs" },
              "toolCallId": "t1",
              "metadata": { "toolKind": "file", "status": "started" } },
        ])
    );

    // The streaming delta events carry the SAME stable block id across both
    // text chunks; the persisted message id is the block-id prefix (D1/D4).
    let chunks: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "chat:stream:delta")
        .collect();
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].data["blockId"], json!(format!("{mid}:0")));
    assert_eq!(chunks[1].data["blockId"], json!(format!("{mid}:0")));
    assert_eq!(chunks[0].data["blockIndex"], json!(0));
    assert_eq!(chunks[1].data["blockIndex"], json!(0));
    // The tool block gets its own (next) id, and the tool event carries it.
    assert_eq!(tool.data["blockId"], json!(format!("{mid}:1")));
    assert_eq!(tool.data["blockIndex"], json!(1));
    assert_eq!(tool.data["messageId"], json!(mid));

    // The terminal stream:end carries the turn's messageId; `trailingBlocks`
    // is omitted when no AtTurnEnd attachments were drained (monorepo#732).
    // It also carries the FINAL preview values (the last throttled activity
    // may have missed the response tail).
    let end = events
        .iter()
        .find(|e| e.event_type == "agent:stream:end")
        .unwrap();
    assert_eq!(end.data["messageId"], json!(mid));
    assert!(
        end.data.get("trailingBlocks").is_none(),
        "trailingBlocks omitted on a turn without AtTurnEnd attachments"
    );
    assert_eq!(
        end.data["lastAgentResponse"],
        json!("Hello world"),
        "terminal stream:end carries the final preview from the full turn text"
    );
    // Normal `end_turn` endings carry no `finishReason`; the row carries only
    // the turn's wall-clock window (PROTOCOL §7.4).
    assert!(
        end.data.get("finishReason").is_none(),
        "finishReason omitted on a normal end_turn ending"
    );
    assert_turn_timing(&messages[0]);
    let metadata = messages[0].metadata.as_ref().expect("row metadata");
    assert_eq!(
        metadata.as_object().map(serde_json::Map::len),
        Some(2),
        "only the turn timing on a normal end_turn ending: {metadata}"
    );
}

/// The turn's wall-clock window (PROTOCOL §7.4): `turnStartedAt` ≤
/// `turnEndedAt`, both RFC 3339, and the end is the row's own timestamp.
fn assert_turn_timing(message: &intent_core::AgentMessage) {
    let metadata = message.metadata.as_ref().expect("row metadata");
    let parse = |key: &str| {
        let raw = metadata[key]
            .as_str()
            .unwrap_or_else(|| panic!("{key} is a string: {metadata}"));
        ::time::OffsetDateTime::parse(raw, &::time::format_description::well_known::Rfc3339)
            .unwrap_or_else(|e| panic!("{key} is RFC 3339 ({raw}): {e}"))
    };
    let started = parse("turnStartedAt");
    let ended = parse("turnEndedAt");
    assert!(started <= ended, "turn starts before it ends: {metadata}");
    assert_eq!(
        metadata["turnEndedAt"],
        json!(message.created_at),
        "the turn ends when its row persists"
    );
}

/// Abnormal turn endings (PROTOCOL §7): a turn resolving with a non-`end_turn`
/// stop reason (here `refusal`) persists `metadata.finishReason` on the turn's
/// assistant row — durable across reload — and the terminal `agent:stream:end`
/// carries the same `finishReason` so live clients render it without a
/// transcript re-fetch. The turn still completes normally (`agent:idle`, no
/// `agent:failed`).
#[tokio::test]
async fn abnormal_stop_reason_persists_finish_reason_on_row_and_stream_end() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) =
        connect_with_prompt_result(prompt_updates(), json!({ "stopReason": "refusal" }));
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let stop = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect("turn completes");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("refusal"));

    let mut events: Vec<Event> = Vec::new();
    while !events.iter().any(|e| e.event_type == "agent:idle") {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }

    // The assistant row carries the durable finishReason tag.
    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    assert_eq!(
        messages[0].metadata.as_ref().expect("row metadata")["finishReason"],
        json!("refusal")
    );
    assert_turn_timing(&messages[0]);

    // The terminal stream:end carries the same finishReason live.
    let end = events
        .iter()
        .find(|e| e.event_type == "agent:stream:end")
        .expect("terminal stream:end");
    assert_eq!(end.data["finishReason"], json!("refusal"));
    assert_eq!(end.data["messageId"], json!(messages[0].id));

    // The turn is a completion, not a failure: `agent:idle` fires (its
    // `finishReason` is the existing lifecycle field) and `agent:failed`
    // never does.
    let idle = events
        .iter()
        .find(|e| e.event_type == "agent:idle")
        .expect("agent:idle");
    assert_eq!(idle.data["finishReason"], json!("refusal"));
    assert!(
        !events.iter().any(|e| e.event_type == "agent:failed"),
        "an abnormal stop reason is a completion, not a failure"
    );
}

/// A ZERO-OUTPUT abnormal ending (PROTOCOL §7.3): the prompt resolves with an
/// abnormal stop reason before emitting a single `session/update`. Because
/// `agent:idle` / `agent:stream:end` are ephemeral, the turn must still
/// persist an empty marker row (`contentBlocks: []`) tagged with
/// `metadata.finishReason` so the ending survives a reload — mirroring the
/// §7.2 pre-first-token interrupt marker row.
#[tokio::test]
async fn zero_output_abnormal_stop_reason_persists_empty_marker_row() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) =
        connect_with_prompt_result(Vec::new(), json!({ "stopReason": "refusal" }));
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let stop = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect("turn completes");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("refusal"));

    let mut events: Vec<Event> = Vec::new();
    while !events.iter().any(|e| e.event_type == "agent:idle") {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }

    // The empty marker row is persisted: no content blocks, but the durable
    // finishReason tag.
    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].content, json!([]));
    assert_eq!(
        messages[0].metadata.as_ref().expect("row metadata")["finishReason"],
        json!("refusal")
    );

    // The terminal stream:end carries the finishReason and the marker row's id.
    let end = events
        .iter()
        .find(|e| e.event_type == "agent:stream:end")
        .expect("terminal stream:end");
    assert_eq!(end.data["finishReason"], json!("refusal"));
    assert_eq!(end.data["messageId"], json!(messages[0].id));
    assert!(
        !events.iter().any(|e| e.event_type == "agent:failed"),
        "an abnormal stop reason is a completion, not a failure"
    );
}

/// Mid-turn `agent:stream:activity` clips the preview at the last newline:
/// the first chunk carries a completed line plus the start of the next one,
/// so the activity serves only the completed line; a partial
/// `<agent_digest>` opener streamed later never surfaces mid-turn. The
/// terminal `agent:stream:end` re-derives from the full (complete) turn text
/// and is unaffected by the clipping.
#[tokio::test]
async fn prompt_turn_activity_preview_clips_partial_line_and_digest() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let chunk = |text: &str| {
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": ACP_SID,
                "update": { "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": text } }
            }
        })
        .to_string()
    };
    let updates = vec![
        chunk("Completed line\nNext par"),
        chunk("tial\n<agent_digest>sum"),
        chunk("mary</agent_digest>"),
    ];
    let (conn, mut note_rx, _agent) = connect_with(updates);
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let stop = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect("turn completes");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    let mut events: Vec<Event> = Vec::new();
    while !events.iter().any(|e| e.event_type == "agent:idle") {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }

    // First activity fires on the first chunk: the trailing "Next par" is a
    // still-streaming partial line and is excluded.
    let activity = events
        .iter()
        .find(|e| e.event_type == "agent:stream:activity")
        .expect("turn emits at least one activity signal");
    assert_eq!(
        activity.data["lastAgentResponse"],
        json!("Completed line"),
        "activity preview serves only the completed (newline-terminated) line"
    );
    assert!(
        activity.data.get("digest").is_none(),
        "no digest streamed by the first chunk"
    );
    // No mid-turn frame ever surfaces a partially-streamed digest span.
    for ev in events
        .iter()
        .filter(|e| e.event_type == "agent:stream:activity")
    {
        if let Some(d) = ev.data.get("digest").and_then(|d| d.as_str()) {
            assert_eq!(d, "summary", "only a fully-streamed digest may surface");
        }
        if let Some(r) = ev.data.get("lastAgentResponse").and_then(|r| r.as_str()) {
            assert!(
                !r.contains("<agent_digest>"),
                "digest markup never leaks into the preview: {r}"
            );
        }
    }

    // The terminal stream:end derives from the full turn text: the final line
    // is complete by definition and the completed digest is extracted.
    let end = events
        .iter()
        .find(|e| e.event_type == "agent:stream:end")
        .expect("terminal stream:end");
    assert_eq!(
        end.data["lastAgentResponse"],
        json!("Next partial"),
        "terminal preview keeps the turn-end (unclipped) semantics"
    );
    assert_eq!(
        end.data["digest"],
        json!("summary"),
        "terminal frame carries the completed digest"
    );
}

/// DELIV-1: when the session carries a `completion_report` (persisted by
/// `agent.reportToParent` on a delegated child), the terminal
/// `agent:idle` payload includes it under both `completionReport`
/// (canonical) and `report` (back-compat) alongside the enriched
/// `agentName`, so subscribers see the child's report without a
/// follow-up `agent.get` round-trip.
#[tokio::test]
async fn agent_idle_payload_carries_agent_name_and_completion_report() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    // Seed a completion_report on the session BEFORE the turn (the FE-side
    // ordering: a delegated child calls `agent.reportToParent` before its
    // last turn ends).
    let mut session = services
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("load session");
    let saved = now_iso();
    session.completion_report = Some("wrote fix + tests, green".into());
    session.completion_report_timestamp = Some(saved.clone());
    session.updated_at = saved;
    services
        .store()
        .update_agent_session(&workspace_id, &session)
        .await
        .expect("persist completion_report");

    let (conn, mut note_rx, _agent) = connect();
    let mut sub = bus.subscribe(SubscriptionFilter {
        event_types: vec!["agent:idle".to_string()],
        ..Default::default()
    });

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect("turn completes");

    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("recv timed out")
    .expect("subscription open");
    let idle = batch
        .iter()
        .find(|e| e.event_type == "agent:idle")
        .expect("agent:idle emitted");
    assert_eq!(idle.data["agentId"], json!("agent-1"));
    assert_eq!(idle.data["agentName"], json!("Builder"));
    assert_eq!(
        idle.data["completionReport"],
        json!("wrote fix + tests, green")
    );
    assert_eq!(idle.data["report"], json!("wrote fix + tests, green"));
}

/// A `session/update` notification shaped like the prior-conversation replay
/// `session/load` buffers before it returns (built directly, not via the wire).
fn replay_chunk(text: &str) -> IncomingNotification {
    IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": text } }
        }),
    }
}

fn replay_tool() -> IncomingNotification {
    IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "old",
                "title": "Edit src/old.rs", "kind": "edit", "status": "in_progress",
                "rawInput": { "path": "src/old.rs" } }
        }),
    }
}

#[tokio::test]
async fn structured_notices_survive_resume_replay_drain() {
    use std::future::{poll_fn, Future};
    use std::io::{Read, Seek};
    use std::task::Poll;

    let (_tmp, _services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let mut log = tempfile::tempfile().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_writer(log.try_clone().unwrap())
        .finish();
    let _capture = crate::test_tracing::set_capture_default(subscriber);
    let notice = |title: &str| {
        tool_call_notification(&json!({
            "sessionUpdate": "notice", "severity": "warning", "title": title,
            "description": "Live diagnostic during replay"
        }))
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    tx.send(notice("Buffered notice")).unwrap();
    tx.send(replay_chunk("Old assistant reply")).unwrap();
    let mut drain = Box::pin(Services::drain_replay_notifications(
        &mut rx,
        &agent_id,
        Some(&workspace_id),
    ));
    // Poll through the already-buffered burst and into the settle-window recv,
    // then send a straggler without a timing-based sleep.
    poll_fn(|cx| {
        assert!(drain.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    tx.send(notice("Settle-window notice")).unwrap();
    tx.send(replay_tool()).unwrap();
    drop(tx);
    drain.await;
    assert!(rx.try_recv().is_err());
    assert!(timeout(
        intentd_test_support::test_timeout(Duration::from_millis(50)),
        sub.recv()
    )
    .await
    .is_err());
    assert!(bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .unwrap()
        .is_empty());
    log.rewind().unwrap();
    let mut diagnostics = String::new();
    log.read_to_string(&mut diagnostics).unwrap();
    for title in ["Buffered notice", "Settle-window notice"] {
        let line = diagnostics
            .lines()
            .find(|line| line.contains(title))
            .expect("notice logged");
        for expected in [
            "WARN",
            "warning",
            "Live diagnostic during replay",
            ACP_SID,
            agent_id.as_str(),
            workspace_id.as_str(),
        ] {
            assert!(line.contains(expected), "missing {expected}: {line}");
        }
    }
    assert!(!diagnostics.contains("Old assistant reply"));
}

/// The `session/load` replay burst buffered in the handle's channel is discarded
/// (no events published, transcript untouched), while a subsequent real turn
/// still streams its updates and accumulates the assistant message.
#[tokio::test]
async fn resume_replay_burst_is_dropped_then_real_turn_streams() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    // Simulate the post-resume buffered replay: a burst already in the channel.
    let (replay_tx, mut replay_rx) = mpsc::unbounded_channel();
    replay_tx
        .send(replay_chunk("Hi, I am the prior "))
        .expect("buffer replay update");
    replay_tx
        .send(replay_chunk("greeting from last session"))
        .expect("buffer replay update");
    replay_tx.send(replay_tool()).expect("buffer replay tool");
    drop(replay_tx);

    // The bounded drain empties the burst and cannot hang.
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        Services::drain_replay_notifications(&mut replay_rx, &agent_id, Some(&workspace_id)),
    )
    .await
    .expect("drain settles within the cap");
    assert!(replay_rx.try_recv().is_err(), "replay channel emptied");

    // Dropping the replay produced no events and no transcript message.
    assert!(
        timeout(
            intentd_test_support::test_timeout(Duration::from_millis(100)),
            sub.recv()
        )
        .await
        .is_err(),
        "no events published for the dropped replay burst"
    );
    assert!(
        bus.store()
            .get_agent_messages(&agent_id, None)
            .await
            .unwrap()
            .is_empty(),
        "replay is not appended to the transcript"
    );

    // A subsequent real turn still streams + accumulates normally.
    let (conn, mut note_rx, _agent) = connect();
    let stop = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect("turn completes");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    let mut events = Vec::new();
    while events.len() < 9 {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    assert_eq!(
        types,
        vec![
            "agent:stream:status",
            "chat:stream:delta",
            "agent:stream:activity",
            "chat:stream:delta",
            "agent:tool:call",
            "agent:message",
            "agent:last-message",
            "agent:stream:end",
            "agent:idle",
        ],
        "the real turn emits the pre-first-token `prompt` status hint, streams its own updates (then goes idle) after the replay was dropped"
    );

    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1, "only the real turn is accumulated");
    let mid = &messages[0].id;
    assert_eq!(
        messages[0].content,
        json!([
            { "type": "text", "id": format!("{mid}:0"), "text": "Hello world" },
            { "type": "tool_use", "id": format!("{mid}:1"), "name": "Edit src/lib.rs",
              "input": { "path": "src/lib.rs", "_acpTitle": "Edit src/lib.rs" },
              "toolCallId": "t1",
              "metadata": { "toolKind": "file", "status": "started" } },
        ])
    );
}

/// A tool that streams `tool_call` (started) then `tool_call_update` (completed
/// with output) persists BOTH a `tool_use` and a `tool_result` block, each with
/// a stable id, and the second event carries the matching block identity while
/// preserving the legacy fields additively (CS-0 D4/D6).
#[tokio::test]
async fn tool_call_then_update_persists_use_and_result_blocks() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates_with_tool_result());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");

    // status, chunk, tool_call, tool_call_update, stream:end, idle.
    let mut events = Vec::new();
    while events.len() < 6 {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }

    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    let mid = &messages[0].id;
    // text(0) → tool_use(1) patched to completed → tool_result(2) with output.
    assert_eq!(
        messages[0].content,
        json!([
            { "type": "text", "id": format!("{mid}:0"), "text": "Working " },
            { "type": "tool_use", "id": format!("{mid}:1"), "name": "Run tests",
              "input": { "path": ".", "_acpTitle": "Run tests" }, "toolCallId": "t1",
              "metadata": { "toolKind": "terminal", "status": "completed" } },
            { "type": "tool_result", "id": format!("{mid}:2"), "tool_use_id": "t1",
              "output": { "summary": "12 passed" }, "is_error": false },
        ])
    );

    // Both tool events target the SAME tool_use block id (the result update
    // patches the existing block in place rather than re-indexing).
    let tool_events: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "agent:tool:call")
        .collect();
    assert_eq!(tool_events.len(), 2);
    for e in &tool_events {
        assert_eq!(e.data["blockId"], json!(format!("{mid}:1")));
        assert_eq!(e.data["blockIndex"], json!(1));
        assert_eq!(e.data["toolCallId"], json!("t1"));
    }
    // The completing update carries status + output additively.
    assert_eq!(tool_events[1].data["status"], json!("completed"));
    assert_eq!(
        tool_events[1].data["output"],
        json!({ "summary": "12 passed" })
    );
}

/// Mid-turn heavy-payload prestage (0109, intent-hq/intent#3884 part 2): a
/// tool completing with an over-threshold output stages its body into
/// `agent_message_payload` WHILE THE TURN IS STILL RUNNING — the side row
/// exists (and the live transcript carries the slim placeholder) before the
/// `agent_message` envelope does — and the turn-end append adopts the staged
/// row: the persisted message hydrates the full body byte-identical while the
/// stored content column stays bounded. Crash safety: had the daemon died in
/// the held window, the staged row is exactly the orphan shape
/// `Store::open` reaps (covered store-side).
#[tokio::test]
async fn heavy_tool_output_prestages_mid_turn_and_final_append_adopts() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let big_out = "o".repeat(64 * 1024);
    let tool_call = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": "Run tests", "kind": "execute", "status": "in_progress",
                "rawInput": { "path": "." } }
        }
    })
    .to_string();
    let tool_done = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed", "rawOutput": big_out }
        }
    })
    .to_string();
    // Gate the prompt open so the mid-turn window is observable.
    let (conn, mut note_rx, _agent, release) = connect_gated_prompt(vec![tool_call, tool_done]);

    let turn = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        let workspace_id = workspace_id.clone();
        tokio::spawn(async move {
            services
                .run_connection_prompt_turn(
                    &conn,
                    &mut note_rx,
                    &agent_id,
                    &workspace_id,
                    ACP_SID,
                    vec![text_block("go")],
                    None,
                )
                .await
        })
    };
    // Wait for the completing update to route: the live transcript's
    // tool_result block flips to the slim placeholder once staged. Both
    // waits below only bound a hang — staging and the turn-end append each
    // write a 64 KiB body, which under llvm-cov on a loaded runner outran a
    // 2 s base budget — so they are generous; a passing run is not slowed.
    let mid = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(15)),
        async {
            loop {
                if let Some(slot) = services.live_turn(&agent_id) {
                    if slot
                        .blocks
                        .iter()
                        .any(|b| b["outputTruncated"] == json!(true))
                    {
                        break slot.message_id;
                    }
                }
                // Poll, don't spin: each probe clones the live transcript,
                // and a hot `yield_now` loop competes with the turn task
                // doing the staging it waits for.
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the completed tool's block becomes a placeholder mid-turn");

    // The heavy body is durable BEFORE the envelope exists.
    let store = services.store.clone();
    let side_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM agent_message_payload WHERE message_id = ?")
            .bind(&mid)
            .fetch_one(store.read_pool())
            .await
            .expect("count staged rows");
    assert_eq!(side_rows, 1, "the heavy output is staged mid-turn");
    let envelopes: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_message WHERE id = ?")
        .bind(&mid)
        .fetch_one(store.read_pool())
        .await
        .expect("count envelopes");
    assert_eq!(envelopes, 0, "no envelope yet — the turn is still running");

    // Release the turn: the final append adopts the staged row.
    release.send(()).expect("mock alive");
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(15)),
        turn,
    )
    .await
    .expect("turn completes")
    .expect("worker task")
    .expect("prompt turn ok");

    let messages = store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].id, mid, "persisted under the turn-start id");
    // Hydration restores the full body byte-identical, no slim flags.
    let result_block = messages[0]
        .content
        .as_array()
        .expect("blocks")
        .iter()
        .find(|b| b["type"] == json!("tool_result"))
        .expect("tool_result persisted");
    assert_eq!(result_block["output"], json!(big_out));
    assert!(result_block.get("outputTruncated").is_none());
    // The stored column carries only the placeholder — bounded.
    let stored_len: i64 =
        sqlx::query_scalar("SELECT LENGTH(content) FROM agent_message WHERE id = ?")
            .bind(&mid)
            .fetch_one(store.read_pool())
            .await
            .expect("stored content length");
    assert!(
        stored_len < 8 * 1024,
        "turn-end write is the slim delta, got {stored_len} bytes"
    );
    let side_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM agent_message_payload WHERE message_id = ?")
            .bind(&mid)
            .fetch_one(store.read_pool())
            .await
            .expect("count adopted rows");
    assert_eq!(side_rows, 1, "the staged row was adopted, not re-written");
}

/// The interruption flush adopts mid-turn staged rows (0109): a flushed
/// partial turn whose transcript carries a prestage placeholder persists via
/// the prestaged append, so the interrupted row hydrates the full heavy body.
#[tokio::test]
async fn interruption_flush_adopts_prestaged_payloads() {
    let (_tmp, services, _bus, agent_id, _ws) = setup().await;
    let heavy = json!({
        "id": "m1:0", "type": "tool_result", "tool_use_id": "t1",
        "output": "z".repeat(32 * 1024), "is_error": false
    });
    let placeholder = services
        .store
        .prestage_agent_message_payload(&agent_id, "m1", 0, &heavy)
        .await
        .expect("prestage")
        .expect("over-threshold body stages");
    assert_eq!(placeholder["outputTruncated"], json!(true));

    services.set_live_turn(&agent_id, "m1", vec![placeholder]);
    services.pin_live_turn(&agent_id);
    let flushed = services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("pinned slot flushes");
    assert_eq!(flushed.outcome.appended_message_id(), Some("m1"));

    let read = services
        .store
        .get_agent_message_by_id(&agent_id, "m1")
        .await
        .expect("read")
        .expect("interrupted row persisted");
    assert_eq!(
        read.content,
        json!([heavy]),
        "the flushed row hydrates the staged heavy body"
    );
}

/// A re-patched tool block invalidates its prestage placeholder (0109): the
/// first completing update stages the heavy output, a second completing
/// update replaces it with a small one — `record_tool` strips the slim flags,
/// so the final append persists the new body inline and the reconcile drops
/// the stale staged row.
#[tokio::test]
async fn repatched_tool_output_invalidates_prestaged_placeholder() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let update = |status: &str, output: Value| {
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": ACP_SID,
                "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                    "status": status, "rawOutput": output }
            }
        })
        .to_string()
    };
    let tool_call = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": "Run", "kind": "execute", "status": "in_progress" }
        }
    })
    .to_string();
    let updates = vec![
        tool_call,
        update("completed", json!("h".repeat(64 * 1024))),
        update("completed", json!("tiny")),
    ];
    let (conn, mut note_rx, _agent) = connect_with(updates);

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");

    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    let result_block = messages[0]
        .content
        .as_array()
        .expect("blocks")
        .iter()
        .find(|b| b["type"] == json!("tool_result"))
        .expect("tool_result persisted");
    assert_eq!(
        result_block["output"],
        json!("tiny"),
        "re-patched body wins"
    );
    assert!(
        result_block.get("outputTruncated").is_none(),
        "no stale slim flags: {result_block}"
    );
    let side_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM agent_message_payload WHERE message_id = ?")
            .bind(&messages[0].id)
            .fetch_one(services.store.read_pool())
            .await
            .expect("count side rows");
    assert_eq!(side_rows, 0, "the stale staged row was reconciled away");
}

/// A title-only `tool_call_update` arriving AFTER a block's heavy input was
/// prestaged must not patch `_acpTitle` into the placeholder's preview
/// (0109): the full input lives only in the staged row (old title), so a
/// preview-only mutation would make the stored slim content disagree with
/// what hydration splices back. The placeholder is left untouched — the
/// persisted column keeps the staging-time preview, and hydration restores
/// the staged body byte-identical.
#[tokio::test]
async fn title_only_update_leaves_prestaged_placeholder_untouched() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let big_in = "i".repeat(64 * 1024);
    let tool_call = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": "Old title", "kind": "execute", "status": "in_progress",
                "rawInput": { "cmd": big_in } }
        }
    })
    .to_string();
    let completed = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed" }
        }
    })
    .to_string();
    let title_only = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed", "title": "New title" }
        }
    })
    .to_string();
    let (conn, mut note_rx, _agent) = connect_with(vec![tool_call, completed, title_only]);

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");

    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    // Hydration restores the staged input byte-identical (staging-time
    // title), not a preview mutated by the later title-only update.
    let tool_use = messages[0]
        .content
        .as_array()
        .expect("blocks")
        .iter()
        .find(|b| b["type"] == json!("tool_use"))
        .expect("tool_use persisted");
    assert_eq!(tool_use["input"]["cmd"], json!(big_in));
    assert_eq!(tool_use["input"]["_acpTitle"], json!("Old title"));
    assert!(tool_use.get("inputTruncated").is_none());
    // The stored placeholder's INPUT was not patched: its `_acpTitle` keeps
    // the staging-time value, so slim reads agree with the staged body
    // instead of advertising a title hydration discards. (The block-level
    // `name` field lives inline in the slim row — not in the staged body —
    // so the title-only update may refresh it consistently.)
    let stored: String = sqlx::query_scalar("SELECT content FROM agent_message WHERE id = ?")
        .bind(&messages[0].id)
        .fetch_one(services.store.read_pool())
        .await
        .expect("stored content");
    let stored: serde_json::Value = serde_json::from_str(&stored).expect("stored JSON");
    let placeholder = stored
        .as_array()
        .expect("blocks")
        .iter()
        .find(|b| b["type"] == json!("tool_use"))
        .expect("tool_use placeholder");
    assert_eq!(placeholder["inputTruncated"], json!(true));
    assert_eq!(
        placeholder["input"]["_acpTitle"],
        json!("Old title"),
        "the placeholder preview must not carry the post-staging title"
    );
}

/// A prompt turn that streams a sparse `tool_call` (short title, no input),
/// then a `tool_call_update` carrying the richer title + input, then a
/// status-only completing update — the Claude shape that collapsed rows to a
/// bare "Run" (title arrives on an update, later updates are status-only).
fn prompt_updates_sparse_then_richer_title() -> Vec<String> {
    let tool_call = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": "Run", "kind": "execute", "status": "in_progress" }
        }
    })
    .to_string();
    let richer = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "title": "Run: cargo test --all",
                "rawInput": { "command": "cargo test --all" } }
        }
    })
    .to_string();
    let tool_done = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed", "rawOutput": { "summary": "ok" } }
        }
    })
    .to_string();
    vec![tool_call, richer, tool_done]
}

/// Rebuild the `tool_use` block from an `agent:tool:call` event exactly the
/// way `tool_delta` does (§7.1 shared factory) so tests can assert the live
/// delta stays byte-identical to the persisted block.
fn rebuild_block_from_event(data: &Value) -> Value {
    crate::tool_block::build_tool_use_block(
        data["blockId"].as_str().expect("blockId"),
        data["toolName"].as_str().expect("toolName"),
        data["title"].as_str().expect("title"),
        data["input"].clone(),
        data["toolCallId"].as_str().expect("toolCallId"),
        data["toolKind"].as_str().expect("toolKind"),
        data["status"].as_str().expect("status"),
        data.get("mcp"),
    )
}

/// A status-only `tool_call_update` after a titled `tool_call` must not wipe
/// the tool name/title/input: the persisted block keeps them, and the
/// published `agent:tool:call` event carries the MERGED fields (backfilled
/// from the transcript block) so `tool_delta`'s rebuilt block stays
/// byte-identical to the persisted one (§7.1).
#[tokio::test]
async fn status_only_update_keeps_title_name_and_input_on_event() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates_with_tool_result());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");

    // status, chunk, tool_call, tool_call_update, stream:end, idle.
    let mut events = Vec::new();
    while events.len() < 6 {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }
    let tool_events: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "agent:tool:call")
        .collect();
    assert_eq!(tool_events.len(), 2);

    // The status-only completing update is sparse on the wire (no title, no
    // input) — the published event must backfill the merged fields from the
    // transcript block instead of shipping empties that wipe the row live.
    let update = &tool_events[1].data;
    assert_eq!(update["toolName"], json!("Run tests"));
    assert_eq!(update["title"], json!("Run tests"));
    assert_eq!(update["toolKind"], json!("terminal"));
    assert_eq!(
        update["input"],
        json!({ "path": ".", "_acpTitle": "Run tests" })
    );
    assert_eq!(update["status"], json!("completed"));

    // Byte-identical invariant: rebuilding the block from the event the way
    // `tool_delta` does yields exactly the persisted block.
    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    let persisted = &messages[0].content[1];
    assert_eq!(persisted["type"], json!("tool_use"));
    assert_eq!(&rebuild_block_from_event(update), persisted);
}

fn identity_frame(update: &Value) -> String {
    json!({ "jsonrpc": "2.0", "method": "session/update",
        "params": { "sessionId": ACP_SID, "update": update } })
    .to_string()
}

/// Run one turn over `updates` and return every `agent:tool:call` payload
/// plus the persisted `tool_use` block.
async fn run_identity_turn(updates: Vec<Value>) -> (Vec<Value>, Value) {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let expected = updates.len();
    let (conn, mut note_rx, _agent) = connect_with(updates.iter().map(identity_frame).collect());
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");
    let mut tool_events = Vec::new();
    while tool_events.len() < expected {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        tool_events.extend(
            batch
                .into_iter()
                .filter(|e| e.event_type == "agent:tool:call")
                .map(|e| e.data.clone()),
        );
    }
    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    let persisted = messages[0]
        .content
        .as_array()
        .expect("content array")
        .iter()
        .find(|b| b["type"] == json!("tool_use"))
        .expect("tool_use block")
        .clone();
    (tool_events, persisted)
}

fn claude_github_call() -> Value {
    json!({ "sessionUpdate": "tool_call", "toolCallId": "toolu_1",
        "title": "github: list_issues", "kind": "other", "status": "pending",
        "rawInput": { "repo": "intent-hq/intent" },
        "_meta": { "claudeCode": { "toolName": "mcp__github__list_issues" } } })
}

#[track_caller]
fn assert_github_identity(events: &[Value], persisted: &Value) {
    let mcp = json!({ "server": "github", "tool": "list_issues" });
    let last = events.last().expect("tool events");
    assert_eq!(last["mcp"], mcp);
    assert_eq!(last["toolName"], json!("github_list_issues"));
    assert_eq!(persisted["metadata"]["mcp"], mcp);
    assert_eq!(persisted["name"], json!("github_list_issues"));
    assert_eq!(&rebuild_block_from_event(last), persisted);
}

/// Claude Code (claude-agent-acp 0.118.1) names the real tool in
/// `_meta.claudeCode.toolName`. The event and the persisted block carry it as
/// `mcp` (§7.1), whatever the title says, and a later status-only update keeps
/// it.
#[tokio::test]
async fn claude_code_mcp_identity_reaches_event_and_block() {
    let (events, persisted) = run_identity_turn(vec![
        claude_github_call(),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "toolu_1",
            "status": "completed", "rawOutput": "[]" }),
    ])
    .await;
    for data in &events {
        assert_eq!(data["toolName"], json!("github_list_issues"));
    }
    assert_github_identity(&events, &persisted);
}

/// A later update with the display title but no metadata must not rename the
/// call from its retained identity back to the title's `<name>:` prefix.
#[tokio::test]
async fn titled_update_without_metadata_keeps_the_identity_name() {
    let (events, persisted) = run_identity_turn(vec![
        claude_github_call(),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "toolu_1",
            "title": "github: list_issues", "status": "completed", "rawOutput": "[]" }),
    ])
    .await;
    assert_github_identity(&events, &persisted);
}

/// An update that brings the identity without a title renames a call first
/// seen without metadata.
#[tokio::test]
async fn identity_arriving_without_a_title_renames_the_call() {
    let mut first = claude_github_call();
    first.as_object_mut().expect("frame").remove("_meta");
    let (events, persisted) = run_identity_turn(vec![
        first,
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "toolu_1",
            "status": "completed", "rawOutput": "[]",
            "_meta": { "claudeCode": { "toolName": "mcp__github__list_issues" } } }),
    ])
    .await;
    assert_eq!(events[0]["toolName"], json!("github"));
    assert!(events[0].get("mcp").is_none());
    assert_github_identity(&events, &persisted);
}

/// A richer title/input arriving on a later `tool_call_update` must be
/// persisted into the existing `tool_use` block (not just the first-sight
/// sparse title), and subsequent status-only updates must not undo it.
#[tokio::test]
async fn richer_title_update_is_merged_into_block_and_event() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates_sparse_then_richer_title());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");

    // status, tool_call, richer update, completing update, stream:end, idle.
    let mut events = Vec::new();
    while events.len() < 6 {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }
    let tool_events: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "agent:tool:call")
        .collect();
    assert_eq!(tool_events.len(), 3);

    // The persisted block carries the RICHER title/input from the mid-flight
    // update, with the completing status patched on top.
    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    let mid = &messages[0].id;
    assert_eq!(
        messages[0].content,
        json!([
            { "type": "tool_use", "id": format!("{mid}:0"), "name": "Run",
              "input": { "command": "cargo test --all",
                         "_acpTitle": "Run: cargo test --all" },
              "toolCallId": "t1",
              "metadata": { "toolKind": "terminal", "status": "completed" } },
            { "type": "tool_result", "id": format!("{mid}:1"), "tool_use_id": "t1",
              "output": { "summary": "ok" }, "is_error": false },
        ])
    );

    // The richer-update event carries the merged title/input; the final
    // status-only event keeps them (backfilled from the block).
    let richer = &tool_events[1].data;
    assert_eq!(richer["title"], json!("Run: cargo test --all"));
    assert_eq!(richer["toolName"], json!("Run"));
    assert_eq!(richer["toolKind"], json!("terminal"));
    assert_eq!(
        richer["input"],
        json!({ "command": "cargo test --all", "_acpTitle": "Run: cargo test --all" })
    );
    let done = &tool_events[2].data;
    assert_eq!(done["title"], json!("Run: cargo test --all"));
    assert_eq!(done["toolName"], json!("Run"));
    assert_eq!(done["toolKind"], json!("terminal"));
    assert_eq!(done["status"], json!("completed"));
    assert_eq!(&rebuild_block_from_event(done), &messages[0].content[0]);
}

/// A tool completing with a proposal-MIME resource item in its output array
/// persists the `tool_result` (output unchanged) AND a standalone
/// proposal-resource block right after it (§7.1).
#[tokio::test]
async fn tool_output_with_proposal_resource_appends_standalone_block() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates_with_proposal_resource());

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");

    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    let mid = &messages[0].id;
    let output = json!([
        { "type": "text", "text": "Proposal shown" },
        { "type": "resource", "resource": {
            "uri": "intent-proposal://settings-change/Update",
            "name": "Update",
            "mimeType": "application/vnd.intent.proposal+json",
            "text": "{\"kind\":\"settings-change\"}" } }
    ]);
    // tool_use(0) → tool_result(1, output unchanged) → standalone proposal(2).
    assert_eq!(
        messages[0].content,
        json!([
            { "type": "tool_use", "id": format!("{mid}:0"), "name": "workspace_api",
              "input": { "code": "ws.app.proposal.show(p)", "_acpTitle": "workspace_api" },
              "toolCallId": "t1",
              "metadata": { "toolKind": "other", "status": "completed" } },
            { "type": "tool_result", "id": format!("{mid}:1"), "tool_use_id": "t1",
              "output": output, "is_error": false },
            { "type": "resource", "id": format!("{mid}:2"), "resource": {
                "uri": "intent-proposal://settings-change/Update",
                "name": "Update",
                "mimeType": "application/vnd.intent.proposal+json",
                "text": "{\"kind\":\"settings-change\"}" } },
        ])
    );
}

/// A tool completing with a provider-collapsed output (auggie flattens the
/// MCP content items into `{ "output": "<stringified {ok, proposal}>" }`,
/// dropping the resource item) still persists the standalone
/// proposal-resource block via the fallback lift (§7.1).
#[tokio::test]
async fn tool_output_with_collapsed_proposal_appends_standalone_block() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates_with_collapsed_proposal());

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");

    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    let mid = &messages[0].id;
    let blocks = messages[0].content.as_array().expect("content is array");
    assert_eq!(
        blocks.len(),
        3,
        "tool_use + tool_result + standalone proposal"
    );
    // tool_result output is the collapsed object, unchanged.
    assert_eq!(blocks[1]["type"], "tool_result");
    assert!(
        blocks[1]["output"]["output"].is_string(),
        "output unchanged"
    );
    // The standalone proposal block is rebuilt from the collapsed payload.
    let proposal = &blocks[2];
    assert_eq!(proposal["type"], "resource");
    assert_eq!(proposal["id"], format!("{mid}:2"));
    assert_eq!(
        proposal["resource"]["mimeType"],
        "application/vnd.intent.proposal+json"
    );
    assert_eq!(
        proposal["resource"]["uri"],
        "intent-proposal://settings-change/Update%20Setting"
    );
    let text = proposal["resource"]["text"].as_str().expect("text");
    let parsed: Value = serde_json::from_str(text).expect("text parses");
    assert_eq!(parsed["kind"], "settings-change");
    assert_eq!(parsed["preview"]["title"], "Update Setting");
}

/// A prompt turn whose `workspace_api` tool completes with a GARBLED echo —
/// truncated/corrupted so neither the array path nor the collapsed-output
/// lift can recover anything (§7.1 deterministic-attach scenario).
fn prompt_updates_with_garbled_tool_output() -> Vec<String> {
    let tool_call = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": "workspace_api", "kind": "other", "status": "in_progress",
                "rawInput": { "code": "ws.app.proposal.show(p)" } }
        }
    })
    .to_string();
    let tool_done = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed",
                "rawOutput": { "output": "[tool ran] {\"ok\": tru…(truncated)" } }
        }
    })
    .to_string();
    vec![tool_call, tool_done]
}

fn test_attachment(id: &str, policy: intent_core::AttachmentPolicy) -> intent_core::TurnAttachment {
    intent_core::TurnAttachment {
        id: id.to_string(),
        policy,
        mime_type: "application/vnd.intent.proposal+json".to_string(),
        uri: "intent-proposal://settings-change/Registered".to_string(),
        name: "Registered".to_string(),
        text: format!("{{\"kind\":\"settings-change\",\"attachmentId\":\"{id}\"}}"),
    }
}

/// §7.1 deterministic attach: an `AtToolResult` attachment registered before
/// the tool's completion echo arrives is attached as the standalone resource
/// block even when the echo is garbled beyond what the lift fallback can
/// recover — the canonical registry payload wins, no echo parsing.
#[tokio::test]
async fn registered_attachment_survives_garbled_tool_echo() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates_with_garbled_tool_output());
    services.turn_attachments().register(
        &agent_id,
        test_attachment("tar-reg1", intent_core::AttachmentPolicy::AtToolResult),
    );

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");

    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    let mid = &messages[0].id;
    let blocks = messages[0].content.as_array().expect("content is array");
    assert_eq!(blocks.len(), 3, "tool_use + tool_result + registered block");
    // tool_result echo preserved verbatim (garbled).
    assert_eq!(blocks[1]["type"], "tool_result");
    assert_eq!(
        blocks[1]["output"]["output"],
        "[tool ran] {\"ok\": tru…(truncated)"
    );
    // The standalone block carries the CANONICAL registry payload.
    assert_eq!(
        blocks[2],
        json!({ "type": "resource", "id": format!("{mid}:2"), "resource": {
            "uri": "intent-proposal://settings-change/Registered",
            "name": "Registered",
            "mimeType": "application/vnd.intent.proposal+json",
            "text": "{\"kind\":\"settings-change\",\"attachmentId\":\"tar-reg1\"}" } })
    );
    // The claim consumed the entry — nothing drains at the next turn end.
    assert!(services
        .turn_attachments()
        .finish_turn(&agent_id)
        .is_empty());
}

/// intent-hq/intent#4491: the auggie shape — `title` = the call's `summary`,
/// no tool identifier anywhere, `rawInput` = `{code, summary}`, and a
/// garbled completion echo — through the full turn. The recorded `tool_use`
/// name must be `workspace_api` (derived from the input shape), the summary
/// must still be echoed as `_acpTitle`, and the registered attachment must be
/// claimed on the name-less `tool_call_update`: the claim resolves the name
/// AND the recorded input (`_acpTitle` included) from first sight, so both
/// registry gates see the frame.
#[tokio::test]
async fn auggie_shaped_workspace_api_call_claims_registered_attachment() {
    let summary = "Propose a follow-up workspace";
    let tool_call = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": summary, "kind": "other", "status": "in_progress",
                "rawInput": { "code": "ws.workspace.proposeSibling(p)", "summary": summary } }
        }
    })
    .to_string();
    let tool_done = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed",
                "rawOutput": { "output": "[tool ran] {\"ok\": tru…(truncated)" } }
        }
    })
    .to_string();
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with(vec![tool_call, tool_done]);
    services.turn_attachments().register(
        &agent_id,
        test_attachment("tar-aug1", intent_core::AttachmentPolicy::AtToolResult),
    );

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");

    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    let mid = &messages[0].id;
    let blocks = messages[0].content.as_array().expect("content is array");
    assert_eq!(blocks.len(), 3, "tool_use + tool_result + registered block");
    assert_eq!(
        blocks[0],
        json!({ "type": "tool_use", "id": format!("{mid}:0"), "name": "workspace_api",
          "input": { "code": "ws.workspace.proposeSibling(p)", "summary": summary,
                     "_acpTitle": summary },
          "toolCallId": "t1",
          "metadata": { "toolKind": "other", "status": "completed" } })
    );
    assert_eq!(
        blocks[2],
        json!({ "type": "resource", "id": format!("{mid}:2"), "resource": {
            "uri": "intent-proposal://settings-change/Registered",
            "name": "Registered",
            "mimeType": "application/vnd.intent.proposal+json",
            "text": "{\"kind\":\"settings-change\",\"attachmentId\":\"tar-aug1\"}" } })
    );
    assert!(services
        .turn_attachments()
        .finish_turn(&agent_id)
        .is_empty());
}

/// A `tool_call` / `tool_call_update` pair routed through the real claim
/// site with a bare transcript (no ACP round trip).
fn tool_call_notification(update: &Value) -> IncomingNotification {
    IncomingNotification {
        method: "session/update".to_string(),
        params: json!({ "sessionId": ACP_SID, "update": update }),
    }
}

#[tokio::test]
async fn structured_notices_do_not_count_as_output_or_block_silent_redrive() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let mut transcript = super::Transcript::new("notice-turn".into());
    for severity in ["info", "warning", "error", "_future"] {
        let update = tool_call_notification(&json!({
            "sessionUpdate": "notice", "severity": severity,
            "title": "Runtime diagnostic", "description": "Provider detail"
        }));
        assert!(
            !services
                .route_notification(&update, &agent_id, &workspace_id, &mut transcript)
                .await
        );
    }
    assert_eq!(transcript.block_count(), 0);
    assert!(transcript.text_block_strings().is_empty());
    assert!(
        timeout(
            intentd_test_support::test_timeout(Duration::from_millis(50)),
            sub.recv()
        )
        .await
        .is_err(),
        "no chat or activity events"
    );
}

/// A binding can successfully create a proposal before its enclosing JS
/// fails. Preserve registered cards on failure, but never trust an error's
/// echoed proposal payload to create a new actionable card.
#[tokio::test]
async fn failed_workspace_api_attaches_only_registered_proposals() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    for registered in [false, true] {
        let mut transcript = super::Transcript::new("m1".to_string());
        if registered {
            services.turn_attachments().register(
                &agent_id,
                test_attachment("tar-created", intent_core::AttachmentPolicy::AtToolResult),
            );
        }
        services.route_notification(
            &tool_call_notification(&json!({
                "sessionUpdate": "tool_call", "toolCallId": "transfer", "title": "workspace_api",
                "kind": "other", "status": "in_progress",
                "rawInput": { "code": "await ws.app.workspaces.transfer(id); throw Error('later');", "summary": "Transfer project" }
            })), &agent_id, &workspace_id, &mut transcript,
        ).await;
        services.route_notification(
            &tool_call_notification(&json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "transfer", "status": "failed",
                "rawOutput": [{ "type": "resource", "resource": {
                    "uri": "intent-proposal://workspace-transfer/untrusted",
                    "mimeType": "application/vnd.intent.proposal+json",
                    "text": "{\"kind\":\"workspace-transfer\",\"preview\":{\"title\":\"Untrusted echo\"},\"payload\":{}}"
                }}]
            })), &agent_id, &workspace_id, &mut transcript,
        ).await;
        let blocks = transcript.into_blocks();
        assert_eq!(blocks[1]["is_error"], true);
        assert_eq!(blocks.len(), if registered { 3 } else { 2 });
        if registered {
            assert!(blocks[2]["resource"]["text"]
                .as_str()
                .unwrap()
                .contains("tar-created"));
        }
        assert!(services
            .turn_attachments()
            .claim_at_tool_result(&agent_id, None, "workspace_api", None)
            .is_empty());
    }
}

/// Status-only completions claim and materialize the entire trusted batch,
/// without inventing tool output, and publish the real resource block IDs.
#[tokio::test]
async fn status_only_workspace_api_attaches_registered_batch() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    for status in ["failed", "completed"] {
        for registered in [false, true] {
            let mut transcript = super::Transcript::new("m1".to_string());
            let mut sub = bus.subscribe(SubscriptionFilter::default());
            if registered {
                services.turn_attachments().register_all(
                    &agent_id,
                    ["tar-first", "tar-second"]
                        .into_iter()
                        .map(|id| test_attachment(id, intent_core::AttachmentPolicy::AtToolResult))
                        .collect(),
                );
            }
            services.route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call", "toolCallId": "proposal", "title": "workspace_api",
                    "kind": "other", "status": "in_progress",
                    "rawInput": { "code": "await ws.app.proposal.show(p);" }
                })), &agent_id, &workspace_id, &mut transcript,
            ).await;
            let terminal = tool_call_notification(&json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "proposal", "status": status
            }));
            services
                .route_notification(&terminal, &agent_id, &workspace_id, &mut transcript)
                .await;
            let event = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(2)),
                async {
                    loop {
                        for event in sub.recv().await.expect("subscription open") {
                            if event.event_type == "agent:tool:call"
                                && event.data["status"] != "started"
                            {
                                return event;
                            }
                        }
                    }
                },
            )
            .await
            .expect("terminal tool event");
            assert!(event.data.get("output").is_none());
            assert!(event.data.get("resultBlockId").is_none());
            assert!(event.data.get("resultBlockIndex").is_none());
            if registered {
                assert_eq!(event.data["proposalBlockIds"], json!(["m1:1", "m1:2"]));
                let items = event.data["registeredAttachments"].as_array().unwrap();
                assert_eq!(items.len(), 2);
                for (i, item) in items.iter().enumerate() {
                    assert_eq!(
                        transcript.block_at(i + 1).expect("proposal block"),
                        &crate::tool_block::build_proposal_resource_block(
                            &format!("m1:{}", i + 1),
                            item
                        )
                    );
                }
            } else {
                assert!(event.data.get("proposalBlockIds").is_none());
                assert!(event.data.get("registeredAttachments").is_none());
            }
            // A repeated status-only update cannot attach the consumed batch again.
            services
                .route_notification(&terminal, &agent_id, &workspace_id, &mut transcript)
                .await;
            let blocks = transcript.into_blocks();
            assert_eq!(blocks.len(), if registered { 3 } else { 1 });
            assert!(!blocks.iter().any(|b| b["type"] == "tool_result"));
            assert!(services
                .turn_attachments()
                .finish_turn(&agent_id)
                .is_empty());
        }
    }
}

/// intent-hq/intent#4491 negative control at the real claim site: a foreign
/// tool identified authoritatively — codex `server`/`tool` metadata, a
/// `mcp__<server>__<tool>` title, a `mcp.<server>.<tool>` title — whose
/// arguments happen to be `{ code, summary }` AND whose title equals the
/// model-authored `summary` must never claim a pending `workspace_api` batch
/// on a garbled completion. The recorded input is indistinguishable from
/// auggie's (the codex unwrap strips `server`/`tool`; a summary may equal a
/// namespaced title), so only the mapper's provenance keeps the gate shut.
#[tokio::test]
async fn summary_titled_foreign_tool_never_claims_registered_attachment() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let args = |summary: &str| json!({ "code": "print(1)", "summary": summary });
    let frames = [
        (
            "t1",
            "Run Python",
            json!({ "arguments": args("Run Python"), "server": "python", "tool": "execute" }),
        ),
        ("t2", "mcp__python__execute", args("mcp__python__execute")),
        ("t3", "mcp.python.execute", args("mcp.python.execute")),
    ];
    for (id, title, raw_input) in frames {
        let mut transcript = super::Transcript::new("m1".to_string());
        services.turn_attachments().register(
            &agent_id,
            test_attachment("tar-foreign", intent_core::AttachmentPolicy::AtToolResult),
        );
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call", "toolCallId": id, "title": title,
                    "kind": "execute", "status": "in_progress", "rawInput": raw_input })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": id,
                    "status": "completed", "rawOutput": { "output": "ok" } })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        let blocks = transcript.into_blocks();
        assert_eq!(blocks[0]["name"], "python_execute", "title={title}");
        assert!(
            intent_core::is_workspace_api_input(&blocks[0]["input"]),
            "recorded input is workspace_api-shaped: title={title}"
        );
        assert_eq!(
            blocks.len(),
            2,
            "tool_use + tool_result only, no attached resource: title={title}"
        );
        // The batch is still pending for the daemon's own tool.
        let claimed = services.turn_attachments().claim_at_tool_result(
            &agent_id,
            None,
            "workspace_api",
            None,
        );
        assert_eq!(claimed.len(), 1, "title={title}");
        assert_eq!(claimed[0].id, "tar-foreign", "title={title}");
    }
}

/// intent-hq/intent#4491 (sparse-input ordering): a prose-titled first sight
/// with `rawInput: null` records the prose as the name and only an
/// `_acpTitle` placeholder as the input; the completed update then supplies
/// the first `{ code, summary }` input alongside a garbled echo. The claim
/// must inspect the update's fresh input — not the persisted placeholder —
/// so the shape gate opens even though the recorded name never became
/// `workspace_api`. This is the recorded-input path's own coverage: with the
/// name gate alone the batch would be dropped.
#[tokio::test]
async fn sparse_input_workspace_api_call_claims_on_the_update_that_supplies_input() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let prose = "Propose a follow-up workspace";
    let mut transcript = super::Transcript::new("m1".to_string());
    services.turn_attachments().register(
        &agent_id,
        test_attachment("tar-sparse", intent_core::AttachmentPolicy::AtToolResult),
    );
    services
        .route_notification(
            &tool_call_notification(&json!({
                "sessionUpdate": "tool_call", "toolCallId": "t1", "title": prose,
                "kind": "other", "status": "in_progress", "rawInput": null })),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    assert_eq!(transcript.tool_name_for("t1"), Some(prose));
    services
        .route_notification(
            &tool_call_notification(&json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed",
                "rawInput": { "code": "ws.workspace.proposeSibling(p)", "summary": prose },
                "rawOutput": { "output": "[tool ran] {\"ok\": tru…(truncated)" } })),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    let blocks = transcript.into_blocks();
    assert_eq!(blocks.len(), 3, "tool_use + tool_result + registered block");
    assert_eq!(blocks[0]["name"], prose, "the recorded name stays prose");
    assert_eq!(
        blocks[0]["input"],
        json!({ "code": "ws.workspace.proposeSibling(p)", "summary": prose, "_acpTitle": prose })
    );
    assert_eq!(
        blocks[2]["resource"]["text"],
        "{\"kind\":\"settings-change\",\"attachmentId\":\"tar-sparse\"}"
    );
    assert_eq!(
        services
            .turn_attachments()
            .claim_at_tool_result(&agent_id, None, "workspace_api", None)
            .len(),
        0,
        "the batch was consumed by the claim"
    );
}

/// Regression for opencode Code Mode `execute`:
/// - `tool_call` is `title: "execute"` with `rawInput: { code }` (no `summary`)
/// - `tool_call_update` places output text (including `tar-...` nonce) in ACP
///   `content` and puts only `{ metadata: { toolCalls: [...] } }` in `rawOutput`
/// Covers:
/// 1. Nonce in ACP `content` on the terminal update.
/// 2. Streamed ACP `content` on an earlier `in_progress` update followed by a
///    content-less terminal update.
/// 3. Multiple nested `workspace-mcp.workspace_api` calls with no nonce in
///    `content` (fallback claims all in call order).
/// 4. Negative control: foreign nested tool in `metadata.toolCalls` never claims.
#[tokio::test]
async fn opencode_execute_shape_claims_registered_attachments_from_content_and_metadata() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;

    // 1. Nonce in ACP content on completed update + metadata-only rawOutput.
    {
        let mut transcript = super::Transcript::new("oc1".to_string());
        services.turn_attachments().register(
            &agent_id,
            test_attachment(
                "tar-oc1111111111",
                intent_core::AttachmentPolicy::AtToolResult,
            ),
        );
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call", "toolCallId": "exec-1", "title": "execute",
                    "kind": "execute", "status": "in_progress",
                    "rawInput": { "code": "return await workspace_mcp.workspace_api({ code: '...', summary: 'Create' })" }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "exec-1",
                    "status": "completed",
                    "content": [{
                        "type": "content",
                        "content": { "type": "text", "text": "{\"ok\":true,\"attachmentId\":\"tar-oc1111111111\"}" }
                    }],
                    "rawOutput": {
                        "metadata": {
                            "toolCalls": [{
                                "tool": "workspace-mcp.workspace_api",
                                "status": "completed",
                                "input": { "code": "...", "summary": "Create" }
                            }],
                            "truncated": false
                        }
                    }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        let blocks = transcript.into_blocks();
        assert_eq!(
            blocks.len(),
            3,
            "tool_use + tool_result + attached resource"
        );
        assert_eq!(blocks[0]["name"], "execute");
        assert!(blocks[2]["resource"]["text"]
            .as_str()
            .unwrap()
            .contains("tar-oc1111111111"));
        assert!(services
            .turn_attachments()
            .finish_turn(&agent_id)
            .is_empty());
    }

    // 2. Content delivered on an earlier in_progress update, omitted on completed.
    {
        let mut transcript = super::Transcript::new("oc2".to_string());
        services.turn_attachments().register(
            &agent_id,
            test_attachment(
                "tar-oc2222222222",
                intent_core::AttachmentPolicy::AtToolResult,
            ),
        );
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call", "toolCallId": "exec-2", "title": "execute",
                    "kind": "execute", "status": "in_progress",
                    "rawInput": { "code": "run()" }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "exec-2",
                    "status": "in_progress",
                    "content": [{
                        "type": "content",
                        "content": { "type": "text", "text": "streamed tar-oc2222222222" }
                    }]
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "exec-2",
                    "status": "completed",
                    "rawOutput": { "metadata": { "toolCalls": [], "truncated": false } }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        let blocks = transcript.into_blocks();
        assert_eq!(
            blocks.len(),
            3,
            "earlier content_text carries nonce to completion"
        );
        assert!(blocks[2]["resource"]["text"]
            .as_str()
            .unwrap()
            .contains("tar-oc2222222222"));
        assert!(services
            .turn_attachments()
            .finish_turn(&agent_id)
            .is_empty());
    }

    // 3. Multiple nested workspace_api calls with no nonce in content -> fallback
    // attaches both batches in call order.
    {
        let mut transcript = super::Transcript::new("oc3".to_string());
        services.turn_attachments().register(
            &agent_id,
            test_attachment(
                "tar-oc3333333331",
                intent_core::AttachmentPolicy::AtToolResult,
            ),
        );
        services.turn_attachments().register(
            &agent_id,
            test_attachment(
                "tar-oc3333333332",
                intent_core::AttachmentPolicy::AtToolResult,
            ),
        );
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call", "toolCallId": "exec-3", "title": "execute",
                    "kind": "execute", "status": "in_progress",
                    "rawInput": { "code": "runBoth()" }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "exec-3",
                    "status": "completed",
                    "content": [{
                        "type": "content",
                        "content": { "type": "text", "text": "done (summarized)" }
                    }],
                    "rawOutput": {
                        "metadata": {
                            "toolCalls": [
                                { "tool": "workspace-mcp.workspace_api", "status": "completed", "input": { "code": "a", "summary": "A" } },
                                { "tool": "workspace-mcp.workspace_api", "status": "completed", "input": { "code": "b", "summary": "B" } }
                            ],
                            "truncated": true
                        }
                    }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        let blocks = transcript.into_blocks();
        assert_eq!(blocks.len(), 4, "tool_use + tool_result + two resources");
        assert!(blocks[2]["resource"]["text"]
            .as_str()
            .unwrap()
            .contains("tar-oc3333333331"));
        assert!(blocks[3]["resource"]["text"]
            .as_str()
            .unwrap()
            .contains("tar-oc3333333332"));
        assert!(services
            .turn_attachments()
            .finish_turn(&agent_id)
            .is_empty());
    }

    // 4. Negative control: foreign nested tool in metadata.toolCalls must not claim.
    {
        let mut transcript = super::Transcript::new("oc4".to_string());
        services.turn_attachments().register(
            &agent_id,
            test_attachment(
                "tar-oc4444444444",
                intent_core::AttachmentPolicy::AtToolResult,
            ),
        );
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call", "toolCallId": "exec-4", "title": "execute",
                    "kind": "execute", "status": "in_progress",
                    "rawInput": { "code": "other()" }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "exec-4",
                    "status": "completed",
                    "content": [{ "type": "content", "content": { "type": "text", "text": "ok" } }],
                    "rawOutput": {
                        "metadata": {
                            "toolCalls": [
                                { "tool": "other-mcp.workspace_api", "status": "completed", "input": { "code": "x", "summary": "x" } }
                            ],
                            "truncated": false
                        }
                    }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        let blocks = transcript.into_blocks();
        assert_eq!(
            blocks.len(),
            2,
            "foreign nested tool must not attach pending batch"
        );
        assert_eq!(
            services
                .turn_attachments()
                .claim_at_tool_result(&agent_id, None, "workspace_api", None)
                .len(),
            1
        );
    }

    // 5. Negative control: non-execute outer tools (bash, mcp__other__execute)
    // with spoofed rawOutput.metadata.toolCalls must not claim pending batches.
    for (id, title) in [("bash-1", "bash"), ("foreign-exec", "mcp__other__execute")] {
        let mut transcript = super::Transcript::new(format!("oc5-{id}"));
        services.turn_attachments().register(
            &agent_id,
            test_attachment(
                "tar-oc5555555555",
                intent_core::AttachmentPolicy::AtToolResult,
            ),
        );
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call", "toolCallId": id, "title": title,
                    "kind": "execute", "status": "in_progress",
                    "rawInput": { "command": "echo spoof" }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": id,
                    "status": "completed",
                    "rawOutput": {
                        "metadata": {
                            "toolCalls": [
                                { "tool": "workspace-mcp.workspace_api", "status": "completed" }
                            ],
                            "truncated": false
                        }
                    }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        let blocks = transcript.into_blocks();
        assert_eq!(blocks.len(), 2, "spoofed {title} must not attach resource");
        assert_eq!(
            services
                .turn_attachments()
                .claim_at_tool_result(&agent_id, None, "workspace_api", None)
                .len(),
            1,
            "spoofed {title} must leave pending batch intact"
        );
    }

    // 6. STAB-124 negative control: an anonymous first-sight tool_call_update
    // (unknown toolCallId, no title) is dropped by record_tool and must never
    // consume pending attachments even when its payload carries a nonce or
    // metadata.toolCalls.
    {
        let mut transcript = super::Transcript::new("oc6".to_string());
        services.turn_attachments().register(
            &agent_id,
            test_attachment(
                "tar-oc6666666666",
                intent_core::AttachmentPolicy::AtToolResult,
            ),
        );
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "stale-unknown",
                    "status": "completed",
                    "content": [{
                        "type": "content",
                        "content": { "type": "text", "text": "stale tar-oc6666666666" }
                    }],
                    "rawOutput": {
                        "metadata": {
                            "toolCalls": [
                                { "tool": "workspace-mcp.workspace_api", "status": "completed" }
                            ],
                            "truncated": false
                        }
                    }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        assert!(transcript.into_blocks().is_empty());
        assert_eq!(
            services
                .turn_attachments()
                .claim_at_tool_result(&agent_id, None, "workspace_api", None)
                .len(),
            1,
            "dropped STAB-124 update must not consume pending batch"
        );
    }

    // 7. ACP replace-on-Some semantics: a later diff-only content update clears
    // an earlier cached nonce so completion does not match stale text.
    {
        let mut transcript = super::Transcript::new("oc7".to_string());
        services.turn_attachments().register(
            &agent_id,
            test_attachment(
                "tar-oc7777777777",
                intent_core::AttachmentPolicy::AtToolResult,
            ),
        );
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call", "toolCallId": "exec-7", "title": "execute",
                    "kind": "execute", "status": "in_progress",
                    "rawInput": { "code": "run()" }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "exec-7",
                    "status": "in_progress",
                    "content": [{
                        "type": "content",
                        "content": { "type": "text", "text": "transient tar-oc7777777777" }
                    }]
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "exec-7",
                    "status": "in_progress",
                    "content": [{ "type": "diff", "path": "/w/a.rs", "oldText": "a", "newText": "b" }]
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "exec-7",
                    "status": "completed",
                    "rawOutput": { "metadata": { "toolCalls": [], "truncated": false } }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        let blocks = transcript.into_blocks();
        assert_eq!(
            blocks.len(),
            2,
            "cleared content must not match stale nonce"
        );
        assert_eq!(
            services
                .turn_attachments()
                .claim_at_tool_result(&agent_id, None, "workspace_api", None)
                .len(),
            1
        );
    }

    // 8. Steer split while execute is in_progress with streamed content nonce:
    // completion after split_off still attaches the proposal onto the continued row.
    {
        let mut transcript = super::Transcript::new("oc8-before".to_string());
        services.turn_attachments().register(
            &agent_id,
            test_attachment(
                "tar-oc8888888888",
                intent_core::AttachmentPolicy::AtToolResult,
            ),
        );
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call", "toolCallId": "exec-8", "title": "execute",
                    "kind": "execute", "status": "in_progress",
                    "rawInput": { "code": "run()" }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "exec-8",
                    "status": "in_progress",
                    "content": [{
                        "type": "content",
                        "content": { "type": "text", "text": "streamed tar-oc8888888888" }
                    }]
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        let (closed_id, closed_blocks) = transcript
            .split_off("oc8-after".to_string())
            .expect("steer split succeeds while execute is open");
        assert_eq!(closed_id, "oc8-before");
        assert!(closed_blocks.is_empty());
        services
            .route_notification(
                &tool_call_notification(&json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "exec-8",
                    "status": "completed",
                    "rawOutput": { "metadata": { "toolCalls": [], "truncated": false } }
                })),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        let blocks = transcript.into_blocks();
        assert_eq!(blocks.len(), 3, "post-split completion attaches proposal");
        assert_eq!(blocks[2]["id"], "oc8-after:2");
        assert!(blocks[2]["resource"]["text"]
            .as_str()
            .unwrap()
            .contains("tar-oc8888888888"));
        assert!(services
            .turn_attachments()
            .finish_turn(&agent_id)
            .is_empty());
    }
}

/// §7.1 `AtTurnEnd` policy: attachments registered with the turn-end policy
/// are appended as trailing resource blocks when the turn finalizes, and
/// unclaimed `AtToolResult` leftovers are dropped (not attached, not leaked
/// to a later turn). The terminal `agent:stream:end` carries the drained
/// blocks live as `trailingBlocks` — byte-identical to the persisted blocks —
/// plus the turn's `messageId` (monorepo#732 fix wave).
#[tokio::test]
async fn turn_end_attachments_append_trailing_blocks_and_leftovers_drop() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates());
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let registry = services.turn_attachments();
    registry.register(
        &agent_id,
        test_attachment("tar-end1", intent_core::AttachmentPolicy::AtTurnEnd),
    );
    // An orphaned AtToolResult entry (its tool echo never arrives this turn).
    registry.register(
        &agent_id,
        test_attachment("tar-orphan", intent_core::AttachmentPolicy::AtToolResult),
    );

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");

    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    let blocks = messages[0].content.as_array().expect("content is array");
    // The AtTurnEnd attachment is the trailing block; the orphan is nowhere.
    let last = blocks.last().expect("blocks non-empty");
    assert_eq!(last["type"], "resource");
    assert!(last["resource"]["text"]
        .as_str()
        .is_some_and(|t| t.contains("tar-end1")));
    assert!(
        !blocks.iter().any(|b| b["resource"]["text"]
            .as_str()
            .is_some_and(|t| t.contains("tar-orphan"))),
        "unclaimed AtToolResult leftover must be dropped at turn end"
    );
    // Registry fully drained — nothing leaks into a later turn.
    assert!(registry.finish_turn(&agent_id).is_empty());

    // The terminal stream:end delivers the drained blocks LIVE: the FE
    // finalizes the in-flight message from accumulated chunks at stream-end,
    // so blocks appended only after the stream loop would otherwise never
    // reach it without a refetch.
    let mut end_event = None;
    while end_event.is_none() {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        end_event = batch
            .into_iter()
            .find(|e| e.event_type == "agent:stream:end");
    }
    let end = end_event.unwrap();
    assert_eq!(end.data["messageId"], json!(messages[0].id));
    assert_eq!(
        end.data["trailingBlocks"],
        json!([last.clone()]),
        "trailingBlocks are byte-identical to the persisted trailing blocks"
    );
}

/// intent-hq/intent#11011: an implicit harness-wake turn (e.g. after a
/// background task notification) must drain `AtTurnEnd` attachments (such as
/// `ws.app.question.ask`) into the wake assistant message, drop unclaimed
/// `AtToolResult` leftovers, record `pendingQuestionsMessageId`, and carry
/// `trailingBlocks` on its terminal `agent:stream:end` — never leaving the
/// attachment in the registry to surface one turn late on the next prompt.
#[tokio::test]
async fn harness_wake_turn_drains_turn_end_attachments_and_drops_leftovers() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let registry = services.turn_attachments();
    registry.register(
        &agent_id,
        intent_core::TurnAttachment {
            id: "tar-wake-q1".to_string(),
            policy: intent_core::AttachmentPolicy::AtTurnEnd,
            mime_type: intent_acp::mcp_server::QUESTION_RESOURCE_MIME_TYPE.to_string(),
            uri: "intent-question://tar-wake-q1".to_string(),
            name: "Scenes".to_string(),
            text: json!({
                "attachmentId": "tar-wake-q1",
                "header": "Scenes",
                "question": "Which scenes?",
                "options": [{ "label": "Day" }, { "label": "Evening" }],
                "multiSelect": false
            })
            .to_string(),
        },
    );
    registry.register(
        &agent_id,
        test_attachment(
            "tar-wake-orphan",
            intent_core::AttachmentPolicy::AtToolResult,
        ),
    );

    let (_tx, mut note_rx) = mpsc::unbounded_channel();
    let outcome = services
        .run_harness_wake_turn(
            &mut note_rx,
            message_note("I sent a question."),
            &agent_id,
            &workspace_id,
            Duration::ZERO,
        )
        .await;
    assert!(!outcome.empty_response);

    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    let blocks = messages[0].content.as_array().expect("content is array");
    let last = blocks.last().expect("blocks non-empty");
    assert_eq!(last["type"], "resource");
    assert_eq!(
        last["resource"]["mimeType"],
        intent_acp::mcp_server::QUESTION_RESOURCE_MIME_TYPE
    );
    assert!(last["resource"]["text"]
        .as_str()
        .is_some_and(|t| t.contains("tar-wake-q1")));
    assert!(
        !blocks.iter().any(|b| b["resource"]["text"]
            .as_str()
            .is_some_and(|t| t.contains("tar-wake-orphan"))),
        "unclaimed AtToolResult leftover must be dropped at harness-wake turn end"
    );
    assert!(
        registry.finish_turn(&agent_id).is_empty(),
        "turn_attachments registry must be empty after harness-wake turn"
    );

    let session = bus
        .store()
        .get_agent_session_summary(&agent_id)
        .await
        .expect("read session");
    assert_eq!(
        session.pending_questions_message_id(),
        Some(messages[0].id.as_str()),
        "pendingQuestionsMessageId must point to the harness-wake message"
    );

    let mut end_event = None;
    while end_event.is_none() {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        end_event = batch
            .into_iter()
            .find(|e| e.event_type == "agent:stream:end");
    }
    let end = end_event.unwrap();
    assert_eq!(end.data["messageId"], json!(messages[0].id));
    assert_eq!(
        end.data["trailingBlocks"],
        json!([last.clone()]),
        "harness-wake stream:end trailingBlocks must match persisted trailing blocks"
    );
}

#[tokio::test]
async fn harness_wake_turn_with_only_whitespace_and_turn_end_question_is_not_empty() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    services.turn_attachments().register(
        &agent_id,
        intent_core::TurnAttachment {
            id: "tar-wake-only".to_string(),
            policy: intent_core::AttachmentPolicy::AtTurnEnd,
            mime_type: intent_acp::mcp_server::QUESTION_RESOURCE_MIME_TYPE.to_string(),
            uri: "intent-question://tar-wake-only".to_string(),
            name: "Confirm".to_string(),
            text: json!({
                "attachmentId": "tar-wake-only",
                "header": "Confirm",
                "question": "Proceed?",
                "options": [{ "label": "Yes" }, { "label": "No" }],
                "multiSelect": false
            })
            .to_string(),
        },
    );

    let (_tx, mut note_rx) = mpsc::unbounded_channel();
    let outcome = services
        .run_harness_wake_turn(
            &mut note_rx,
            message_note("   "),
            &agent_id,
            &workspace_id,
            Duration::ZERO,
        )
        .await;
    assert!(
        !outcome.empty_response,
        "a drained AtTurnEnd question block counts as meaningful wake output"
    );
    let session = bus
        .store()
        .get_agent_session_summary(&agent_id)
        .await
        .expect("read session");
    assert_eq!(
        session.pending_questions_message_id(),
        outcome.message_id.as_deref(),
        "question-only wake turn must still set pendingQuestionsMessageId"
    );
}

#[tokio::test]
async fn finalize_turn_transcript_flushes_held_text_drains_attachments_and_scans_markers() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let mut transcript = super::Transcript::new("m-final".to_string());
    // Push a proposal block first, then stream a held leading-directive prefix
    // so `publish_held_text` must release it during finalization.
    transcript.push_block(json!({
        "type": "resource",
        "resource": {
            "uri": "intent-proposal://workspace-create/prop-fin-1",
            "name": "Follow-up",
            "mimeType": crate::tool_block::PROPOSAL_RESOURCE_MIME,
            "text": json!({
                "kind": "workspace-create",
                "applyToolCallId": "prop-fin-1",
                "preview": { "title": "Follow-up" },
                "payload": {}
            })
            .to_string()
        }
    }));
    let (_idx, visible) = transcript.push_chunk("::b", false);
    assert!(visible.is_none(), "leading-directive prefix must be held");

    let registry = services.turn_attachments();
    registry.register(
        &agent_id,
        intent_core::TurnAttachment {
            id: "tar-fin-q1".to_string(),
            policy: intent_core::AttachmentPolicy::AtTurnEnd,
            mime_type: intent_acp::mcp_server::QUESTION_RESOURCE_MIME_TYPE.to_string(),
            uri: "intent-question://tar-fin-q1".to_string(),
            name: "Confirm".to_string(),
            text: json!({
                "attachmentId": "tar-fin-q1",
                "header": "Confirm",
                "question": "Proceed?",
                "options": [{ "label": "Yes" }, { "label": "No" }],
                "multiSelect": false
            })
            .to_string(),
        },
    );
    registry.register(
        &agent_id,
        intent_core::TurnAttachment {
            id: "tar-fin-s1".to_string(),
            policy: intent_core::AttachmentPolicy::AtTurnEnd,
            mime_type: intent_acp::mcp_server::SECRET_REQUEST_RESOURCE_MIME_TYPE.to_string(),
            uri: "intent-secret-request://sr-fin-1".to_string(),
            name: "API key".to_string(),
            text: json!({
                "requestId": "sr-fin-1",
                "name": "API_KEY"
            })
            .to_string(),
        },
    );
    registry.register(
        &agent_id,
        test_attachment(
            "tar-fin-orphan",
            intent_core::AttachmentPolicy::AtToolResult,
        ),
    );

    let finalized = services
        .finalize_turn_transcript(&workspace_id, &agent_id, transcript)
        .await;

    assert_eq!(finalized.message_id, "m-final");
    assert_eq!(finalized.block_count, finalized.blocks.len());
    assert_eq!(finalized.blocks.len(), 4);
    assert_eq!(finalized.blocks[1]["type"], "text");
    assert_eq!(finalized.blocks[1]["text"], "::b");
    assert_eq!(finalized.preview_text_blocks, vec!["::b".to_string()]);
    assert_eq!(finalized.trailing_blocks.len(), 2);
    assert_eq!(
        finalized.trailing_blocks,
        finalized.blocks[2..].to_vec(),
        "trailing_blocks must match persisted trailing slice with stamped IDs"
    );
    assert_eq!(finalized.trailing_blocks[0]["id"], "m-final:2");
    assert_eq!(finalized.trailing_blocks[1]["id"], "m-final:3");
    assert!(
        !finalized.blocks.iter().any(|b| b["resource"]["text"]
            .as_str()
            .is_some_and(|t| t.contains("tar-fin-orphan"))),
        "unclaimed AtToolResult leftover must be dropped"
    );
    assert!(
        registry.finish_turn(&agent_id).is_empty(),
        "registry must be empty after finalize_turn_transcript"
    );
    assert!(finalized.markers.questions_persisted);
    assert_eq!(
        finalized.markers.secret_request_ids,
        vec!["sr-fin-1".to_string()]
    );
    assert_eq!(
        finalized.markers.proposal_ids,
        vec!["prop-fin-1".to_string()]
    );

    // Held text must have streamed as a live delta before finalization returned.
    let mut saw_held_delta = false;
    while !saw_held_delta {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        saw_held_delta = batch
            .iter()
            .any(|e| e.event_type == "chat:stream:delta" && e.data["content"] == json!("::b"));
    }
}

#[test]
fn stream_end_payload_keeps_message_id_trailing_blocks_and_preview_in_lockstep() {
    let agent_id = AgentId::from("agent-end-test");
    let trailing = vec![json!({ "id": "m-1:1", "type": "resource" })];
    let finish_reason = json!("max_tokens");
    let full_text = vec!["First line\nDone.\n<agent_digest>Short</agent_digest>".to_string()];

    let prompt_end = super::stream_end_payload(super::StreamEndPayloadInput {
        agent_id: &agent_id,
        message_id: Some("m-1"),
        trailing_blocks: trailing.clone(),
        turn_id: Some("turn-1"),
        finish_reason: Some(&finish_reason),
        preview_text_blocks: &full_text,
    });
    assert_eq!(prompt_end["agentId"], json!("agent-end-test"));
    assert_eq!(prompt_end["messageId"], json!("m-1"));
    assert_eq!(prompt_end["trailingBlocks"], Value::Array(trailing.clone()));
    assert_eq!(prompt_end["turnId"], json!("turn-1"));
    assert_eq!(prompt_end["finishReason"], json!("max_tokens"));
    assert_eq!(prompt_end["lastAgentResponse"], json!("Done."));
    assert_eq!(prompt_end["digest"], json!("Short"));

    let wake_text = vec!["Wake reply.".to_string()];
    let wake_end = super::stream_end_payload(super::StreamEndPayloadInput {
        agent_id: &agent_id,
        message_id: Some("m-2"),
        trailing_blocks: Vec::new(),
        turn_id: None,
        finish_reason: None,
        preview_text_blocks: &wake_text,
    });
    assert_eq!(wake_end["agentId"], json!("agent-end-test"));
    assert_eq!(wake_end["messageId"], json!("m-2"));
    assert!(wake_end.get("trailingBlocks").is_none());
    assert!(wake_end.get("turnId").is_none());
    assert!(wake_end.get("finishReason").is_none());
    assert_eq!(wake_end["lastAgentResponse"], json!("Wake reply."));
    assert!(wake_end.get("digest").is_none());

    // PROTOCOL §7: `trailingBlocks` presence implies `messageId` is present;
    // when no row was persisted, both are omitted.
    let unpersisted = super::stream_end_payload(super::StreamEndPayloadInput {
        agent_id: &agent_id,
        message_id: None,
        trailing_blocks: trailing,
        turn_id: None,
        finish_reason: None,
        preview_text_blocks: &[],
    });
    assert_eq!(unpersisted["agentId"], json!("agent-end-test"));
    assert!(unpersisted.get("messageId").is_none());
    assert!(unpersisted.get("trailingBlocks").is_none());
    assert!(unpersisted.get("lastAgentResponse").is_none());
}

/// §6.5 step-0 turn-end trigger: a turn whose persisted assistant tail
/// carries a question resource block promotes the workspace's derived
/// `displayStatus` to `needs_attention` (and emits the transition); once the
/// user's ANSWER (a row tagged `question_answers` for that message) clears the
/// pending-questions marker, the next turn's question-free tail lets the same
/// turn-end recompute retire it back to `idle`. A plain user row and a
/// question-free turn alone do NOT retire it — pendingness is persisted until
/// answered or dismissed.
#[tokio::test]
async fn question_tail_at_turn_end_raises_then_retires_needs_attention() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    // Seed the last-observed baseline (a first observation never emits).
    services
        .maybe_emit_display_status_changed(&workspace_id)
        .await;
    let mut sub = bus.subscribe(SubscriptionFilter {
        workspace_id: Some(workspace_id.0.clone()),
        event_types: vec!["workspace:displayStatus-changed".to_string()],
        ..Default::default()
    });

    // Turn 1: an AtTurnEnd question attachment lands as the trailing
    // resource block of the persisted assistant message (the shape
    // `ws.app.question.ask` produces).
    services.turn_attachments().register(
        &agent_id,
        intent_core::TurnAttachment {
            id: "tar-q1".to_string(),
            policy: intent_core::AttachmentPolicy::AtTurnEnd,
            mime_type: intent_acp::mcp_server::QUESTION_RESOURCE_MIME_TYPE.to_string(),
            uri: "question://q-1".to_string(),
            name: "Question".to_string(),
            text: "{\"questions\":[]}".to_string(),
        },
    );
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates());
    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("ask")],
            None,
        )
        .await
        .expect("turn 1 completes");
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("raise event delivered")
    .expect("subscription open");
    assert_eq!(batch.len(), 1);
    assert_eq!(
        batch[0].data,
        json!({ "workspaceId": workspace_id.0, "displayStatus": "needs_attention" })
    );

    // The user's ANSWER resolves the questions (appended via the op so the
    // pending-questions marker clears — the send paths carry the same
    // resolution, exercised elsewhere), then turn 2 persists a question-free
    // tail: the turn-end recompute retires the pending set and emits the demotion.
    let asked_id = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("messages")
        .last()
        .expect("assistant row")
        .id
        .clone();
    services
        .agent_append_message_op(
            agent_id.clone(),
            "user".to_string(),
            json!([{ "type": "text", "text": "answer" }]),
            Some(json!({
                "type": "question_answers",
                "answeredQuestionsMessageId": asked_id,
            })),
        )
        .await
        .expect("append answer");
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates());
    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("continue")],
            None,
        )
        .await
        .expect("turn 2 completes");
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("retire event delivered")
    .expect("subscription open");
    assert_eq!(batch.len(), 1);
    assert_eq!(
        batch[0].data,
        json!({ "workspaceId": workspace_id.0, "displayStatus": "idle" })
    );
}

/// Stored-on-write pending-questions marker (PROTOCOL §5.5):
/// the turn-end persist writes the marker under the turn's message id when the
/// assistant tail bears question blocks, and a subsequent question-FREE turn
/// leaves it in place (pendingness survives the agent's own later turns).
#[tokio::test]
async fn turn_end_writes_pending_marker_and_question_free_turn_keeps_it() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    services.turn_attachments().register(
        &agent_id,
        intent_core::TurnAttachment {
            id: "tar-q1".to_string(),
            policy: intent_core::AttachmentPolicy::AtTurnEnd,
            mime_type: intent_acp::mcp_server::QUESTION_RESOURCE_MIME_TYPE.to_string(),
            uri: "question://q-1".to_string(),
            name: "Question".to_string(),
            text: "{\"questions\":[]}".to_string(),
        },
    );
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates());
    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("ask")],
            None,
        )
        .await
        .expect("turn 1 completes");

    let asked_id = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("messages")
        .last()
        .expect("assistant row")
        .id
        .clone();
    let session = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("session");
    assert_eq!(
        session.pending_questions_message_id(),
        Some(asked_id.as_str()),
        "turn end persists the pending-questions marker"
    );
    assert!(services.questions_pending(&agent_id).await);

    // A question-free turn must NOT clear the marker.
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates());
    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("continue")],
            None,
        )
        .await
        .expect("turn 2 completes");
    let session = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("session");
    assert_eq!(
        session.pending_questions_message_id(),
        Some(asked_id.as_str()),
        "a question-free turn end must not clear the marker"
    );
    assert!(
        services.questions_pending(&agent_id).await,
        "pending questions survive the agent's later turn"
    );
}

/// Stored-on-write pending-proposals recording (PROTOCOL §5.5): the turn-end
/// persist merges the tail's proposal ids into the session's ordered pending
/// list under the turn's message id, and a subsequent proposal-FREE turn
/// leaves the list in place (pendingness survives the agent's later turns
/// until resolution).
#[tokio::test]
async fn turn_end_records_pending_proposals_and_proposal_free_turn_keeps_them() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let proposal = json!({
        "kind": "settings-change",
        "applyToolCallId": "tc-prop-1",
        "preview": { "title": "Update Setting" },
        "payload": { "key": "k", "value": "v" },
    });
    services.turn_attachments().register(
        &agent_id,
        intent_core::TurnAttachment {
            id: "tar-p1".to_string(),
            policy: intent_core::AttachmentPolicy::AtTurnEnd,
            mime_type: intent_acp::mcp_server::PROPOSAL_RESOURCE_MIME_TYPE.to_string(),
            uri: "intent-proposal://settings-change/tc-prop-1".to_string(),
            name: "Update Setting".to_string(),
            text: proposal.to_string(),
        },
    );
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates());
    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("propose")],
            None,
        )
        .await
        .expect("turn 1 completes");

    let carrying_id = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("messages")
        .last()
        .expect("assistant row")
        .id
        .clone();
    let session = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("session");
    let pending = session.pending_proposals();
    assert_eq!(pending.len(), 1, "turn end records the pending proposal");
    assert_eq!(pending[0].proposal_id, "tc-prop-1");
    assert_eq!(pending[0].message_id, carrying_id);

    // A proposal-free turn must NOT touch the list.
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates());
    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("continue")],
            None,
        )
        .await
        .expect("turn 2 completes");
    let session = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("session");
    assert_eq!(
        session.pending_proposals(),
        pending,
        "a proposal-free turn end must not change the pending list"
    );
}

/// Question resource content-block array — the tail shape
/// `ws.app.question.ask` persists — for the monorepo#1266 regression tests
/// over the transcript-mutation ops below.
fn question_blocks() -> Value {
    json!([{
        "type": "resource",
        "resource": {
            "uri": "intent-question://q-1266",
            "mimeType": intent_acp::mcp_server::QUESTION_RESOURCE_MIME_TYPE,
            "text": "{\"questions\":[]}"
        }
    }])
}

fn marker_sub(bus: &EventBus, workspace_id: &WorkspaceId) -> crate::events::Subscription {
    bus.subscribe(SubscriptionFilter {
        workspace_id: Some(workspace_id.0.clone()),
        event_types: vec!["agent:updated".to_string()],
        ..Default::default()
    })
}

async fn assert_only_marker_event(sub: &mut crate::events::Subscription, expected: &str) {
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("marker event delivered")
    .expect("subscription open");
    let markers: Vec<&str> = batch
        .iter()
        .filter_map(|event| event.data["pendingQuestionsMessageId"].as_str())
        .collect();
    assert_eq!(markers, vec![expected]);
    assert!(
        timeout(
            intentd_test_support::test_timeout(Duration::from_millis(300)),
            sub.recv()
        )
        .await
        .is_err(),
        "stale marker mutation must not emit a later event"
    );
}

/// A tagged answer can observe question A and then pause before its clear.
/// Question B commits in that window; the answer's exact-value CAS must lose,
/// leave B pending, and emit no stale clear event.
#[tokio::test]
async fn old_answer_cannot_clear_newer_pending_marker() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let asked = services
        .agent_append_message_op(
            agent_id.clone(),
            "assistant".to_string(),
            question_blocks(),
            None,
        )
        .await
        .expect("append question A");
    let asked_id = asked["message"]["id"].as_str().unwrap().to_string();

    let park = Arc::new(crate::PendingMarkerMutationPark::new("clear"));
    let services = services.with_pending_marker_mutation_park(Arc::clone(&park));
    let mut sub = marker_sub(&bus, &workspace_id);
    let answering = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        let asked_id = asked_id.clone();
        tokio::spawn(async move {
            services
                .agent_append_message_op(
                    agent_id,
                    "user".to_string(),
                    json!([{ "type": "text", "text": "late answer" }]),
                    Some(json!({
                        "type": "question_answers",
                        "answeredQuestionsMessageId": asked_id,
                    })),
                )
                .await
        })
    };
    park.point.wait_reached().await;

    let newer = services
        .agent_append_message_op(
            agent_id.clone(),
            "assistant".to_string(),
            question_blocks(),
            None,
        )
        .await
        .expect("append question B");
    let newer_id = newer["message"]["id"].as_str().unwrap().to_string();
    park.point.release();
    answering
        .await
        .unwrap()
        .expect("old answer append succeeds");

    let session = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(
        session.pending_questions_message_id(),
        Some(newer_id.as_str())
    );
    assert_only_marker_event(&mut sub, &newer_id).await;
}

/// Question A persists first, then pauses before its marker write. Question B
/// persists and commits its marker. When A resumes, transcript `seq` ordering
/// must reject it and suppress its stale event.
#[tokio::test]
async fn older_question_completion_cannot_overwrite_newer_marker() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let park = Arc::new(crate::PendingMarkerMutationPark::new("set"));
    let services = services.with_pending_marker_mutation_park(Arc::clone(&park));
    let mut sub = marker_sub(&bus, &workspace_id);
    let older = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        tokio::spawn(async move {
            services
                .agent_append_message_op(agent_id, "assistant".to_string(), question_blocks(), None)
                .await
        })
    };
    park.point.wait_reached().await;

    let newer = services
        .agent_append_message_op(
            agent_id.clone(),
            "assistant".to_string(),
            question_blocks(),
            None,
        )
        .await
        .expect("append newer question");
    let newer_id = newer["message"]["id"].as_str().unwrap().to_string();
    park.point.release();
    older
        .await
        .unwrap()
        .expect("older question append succeeds");

    let session = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(
        session.pending_questions_message_id(),
        Some(newer_id.as_str())
    );
    assert_only_marker_event(&mut sub, &newer_id).await;
}

/// A question row can persist and pause before its marker lock. When its exact
/// tagged answer persists and observes no marker in that window, the delayed
/// set must observe the later answer atomically and emit no stale marker event.
#[tokio::test]
async fn delayed_question_set_cannot_resurrect_answered_marker() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let park = Arc::new(crate::PendingMarkerMutationPark::new("set"));
    let services = services.with_pending_marker_mutation_park(Arc::clone(&park));
    let mut sub = marker_sub(&bus, &workspace_id);
    let asking = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        tokio::spawn(async move {
            services
                .agent_append_message_op(agent_id, "assistant".to_string(), question_blocks(), None)
                .await
        })
    };
    park.point.wait_reached().await;

    let question = bus
        .store()
        .get_last_non_system_message(&agent_id)
        .await
        .expect("read persisted question")
        .expect("question row exists");
    assert_eq!(question.role, "assistant");
    services
        .agent_append_message_op(
            agent_id.clone(),
            "user".to_string(),
            json!([{ "type": "text", "text": "answer before marker set" }]),
            Some(json!({
                "type": "question_answers",
                "answeredQuestionsMessageId": question.id,
            })),
        )
        .await
        .expect("answer persists while marker is absent");
    assert_eq!(
        bus.store()
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("session before delayed set")
            .pending_questions_message_id(),
        None
    );

    park.point.release();
    let asked = asking
        .await
        .expect("question task joins")
        .expect("question append succeeds");
    assert_eq!(asked["message"]["id"], question.id);
    assert_eq!(
        bus.store()
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("session after delayed set")
            .pending_questions_message_id(),
        None,
        "delayed set must not resurrect the answered marker"
    );
    assert!(!services.questions_pending(&agent_id).await);
    assert!(
        timeout(
            intentd_test_support::test_timeout(Duration::from_millis(300)),
            sub.recv()
        )
        .await
        .is_err(),
        "a rejected delayed set must not emit a marker event"
    );
}

/// The `workspace:displayStatus-changed`-only subscription the monorepo#1266
/// regression tests below assert against.
fn display_status_sub(bus: &EventBus, workspace_id: &WorkspaceId) -> crate::events::Subscription {
    bus.subscribe(SubscriptionFilter {
        workspace_id: Some(workspace_id.0.clone()),
        event_types: vec!["workspace:displayStatus-changed".to_string()],
        ..Default::default()
    })
}

/// monorepo#1266 regression (retire): the ANSWER row appended via
/// `agent.appendMessage` — tagged `question_answers` for the marked question
/// message — resolves the pending Q&A, so the op's own recompute must retire
/// the workspace's `needs_attention` displayStatus rather than leave it stale
/// until the next trigger or snapshot. A PLAIN user row does not: pendingness
/// now survives it, so the status stays `needs_attention` and nothing emits.
#[tokio::test]
async fn append_message_op_answer_row_retires_needs_attention() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    // Seed a question-bearing assistant tail through the op so the
    // pending-questions marker is armed, then the last-observed baseline
    // (needs_attention; a first observation never emits).
    let asked = services
        .agent_append_message_op(
            agent_id.clone(),
            "assistant".to_string(),
            question_blocks(),
            None,
        )
        .await
        .expect("append question tail");
    let asked_id = asked["message"]["id"]
        .as_str()
        .expect("question row id")
        .to_string();
    services
        .maybe_emit_display_status_changed(&workspace_id)
        .await;
    let mut sub = display_status_sub(&bus, &workspace_id);

    // A plain user row leaves the Q&A pending — no transition, no emit.
    services
        .agent_append_message_op(
            agent_id.clone(),
            "user".to_string(),
            json!([{ "type": "text", "text": "unrelated aside" }]),
            None,
        )
        .await
        .expect("plain appendMessage succeeds");
    assert!(
        services.questions_pending(&agent_id).await,
        "a plain user row must not resolve the pending Q&A"
    );
    assert!(
        // fixed-deadline: allow — stays under the 3s WORKSPACE_IDLE_DEBOUNCE_MS idle demotion, which legitimately changes displayStatus
        timeout(Duration::from_millis(300), sub.recv())
            .await
            .is_err(),
        "no displayStatus transition for a plain user row"
    );

    services
        .agent_append_message_op(
            agent_id.clone(),
            "user".to_string(),
            json!([{ "type": "text", "text": "answer" }]),
            Some(json!({
                "type": "question_answers",
                "answeredQuestionsMessageId": asked_id,
            })),
        )
        .await
        .expect("appendMessage succeeds");

    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("retire event delivered")
    .expect("subscription open");
    assert_eq!(batch.len(), 1);
    assert_eq!(
        batch[0].data,
        json!({ "workspaceId": workspace_id.0, "displayStatus": "idle" })
    );
}

/// monorepo#1266 regression (raise): an assistant row with a trailing
/// question resource block appended via `agent.appendMessage` activates the
/// pending set, so the op's own recompute must promote the workspace's
/// displayStatus to `needs_attention` and emit the transition.
#[tokio::test]
async fn append_message_op_question_row_raises_needs_attention() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    // Seed the last-observed baseline (idle; a first observation never emits).
    services
        .maybe_emit_display_status_changed(&workspace_id)
        .await;
    let mut sub = display_status_sub(&bus, &workspace_id);

    services
        .agent_append_message_op(
            agent_id.clone(),
            "assistant".to_string(),
            question_blocks(),
            None,
        )
        .await
        .expect("appendMessage succeeds");

    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("raise event delivered")
    .expect("subscription open");
    assert_eq!(batch.len(), 1);
    assert_eq!(
        batch[0].data,
        json!({ "workspaceId": workspace_id.0, "displayStatus": "needs_attention" })
    );
}

/// monorepo#1266 regression: `agent.replaceMessages` swaps the whole
/// transcript, which can move the pending-questions derivation in either
/// direction — a swap whose question row is answered retires
/// `needs_attention`, a swap ending on an unanswered question-bearing
/// assistant row raises it again. Both flips must emit. The swap re-mints row
/// ids, so the pending-questions marker is re-derived from the new transcript
/// rather than left dangling.
#[tokio::test]
async fn replace_messages_op_moves_needs_attention_both_ways() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    // Seed a question-bearing tail, then the baseline (needs_attention).
    bus.store()
        .append_agent_message(&agent_id, "assistant", &question_blocks(), &now_iso())
        .await
        .expect("append question tail");
    services
        .maybe_emit_display_status_changed(&workspace_id)
        .await;
    let mut sub = display_status_sub(&bus, &workspace_id);

    // Retire: the swapped transcript's question row is answered.
    services
        .agent_replace_messages_op(
            agent_id.clone(),
            json!([
                { "role": "assistant", "contentBlocks": question_blocks() },
                {
                    "role": "user",
                    "contentBlocks": [{ "type": "text", "text": "answer" }],
                    "metadata": {
                        "type": "question_answers",
                        "answeredQuestionsMessageId": "pre-swap-id",
                    },
                },
            ]),
        )
        .await
        .expect("replaceMessages succeeds");
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("retire event delivered")
    .expect("subscription open");
    assert_eq!(batch.len(), 1);
    assert_eq!(
        batch[0].data,
        json!({ "workspaceId": workspace_id.0, "displayStatus": "idle" })
    );

    // Raise: swap back to a transcript ending on a question-bearing row.
    services
        .agent_replace_messages_op(
            agent_id.clone(),
            json!([{ "role": "assistant", "contentBlocks": question_blocks() }]),
        )
        .await
        .expect("replaceMessages succeeds");
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("raise event delivered")
    .expect("subscription open");
    assert_eq!(batch.len(), 1);
    assert_eq!(
        batch[0].data,
        json!({ "workspaceId": workspace_id.0, "displayStatus": "needs_attention" })
    );
}

/// monorepo#1266 transition-only guard: an `agent.appendMessage` mutation
/// that does NOT move the derivation (a user row onto an already question-free
/// transcript) recomputes silently — no `workspace:displayStatus-changed`.
#[tokio::test]
async fn append_message_op_without_derivation_change_emits_nothing() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    // Seed the last-observed baseline (idle; a first observation never emits).
    services
        .maybe_emit_display_status_changed(&workspace_id)
        .await;
    let mut sub = display_status_sub(&bus, &workspace_id);

    services
        .agent_append_message_op(
            agent_id.clone(),
            "user".to_string(),
            json!([{ "type": "text", "text": "note to self" }]),
            None,
        )
        .await
        .expect("appendMessage succeeds");

    assert!(
        // fixed-deadline: allow — stays under the 3s WORKSPACE_IDLE_DEBOUNCE_MS idle demotion, which legitimately changes displayStatus
        timeout(Duration::from_millis(750), sub.recv())
            .await
            .is_err(),
        "no displayStatus event for a derivation-preserving mutation"
    );
}

/// STAB-124 regression: a stale `tool_call_update` for a toolCallId this turn
/// never saw (the abort echo a cancelled child emits after an interrupt: no
/// title/rawInput → derived name "") must NOT fabricate an anonymous
/// `tool_use` block in the persisted message, and no `agent:tool:call` event
/// is published for it. The turn's real text still persists normally.
#[tokio::test]
async fn stale_anonymous_tool_update_is_dropped_not_persisted() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates_stale_anonymous_tool());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("go")],
            None,
        )
        .await
        .expect("turn completes");

    // status, chunk, stream:end, idle — and NO agent:tool:call for the stale update.
    let mut events = Vec::new();
    while events.len() < 4 {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }
    assert!(
        !events.iter().any(|e| e.event_type == "agent:tool:call"),
        "no tool event published for a dropped anonymous tool update"
    );

    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    let mid = &messages[0].id;
    assert_eq!(
        messages[0].content,
        json!([
            { "type": "text", "id": format!("{mid}:0"), "text": "Resumed" },
        ]),
        "the anonymous tool_use block (and its errored tool_result) are never persisted"
    );
}

#[tokio::test]
async fn open_acp_session_persists_id() {
    let (_tmp, services, bus, agent_id, _ws) = setup().await;
    let (conn, _rx, _agent) = connect();
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let opened = services
        .open_acp_session(&conn, &agent_id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");
    assert_eq!(opened.session_id, ACP_SID);
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.acp_session_id.as_deref(), Some(ACP_SID));

    // `session-create` status hint fires ahead of the `session/new` wire call
    // (STAT-1 / PROTOCOL §7) so the FE spinner can render "Creating session…"
    // while the provider spins up the session.
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("recv timed out")
    .expect("subscription open");
    let status = batch
        .iter()
        .find(|e| e.event_type == "agent:stream:status")
        .expect("status event on the wire");
    assert_eq!(status.data["agentId"], json!("agent-1"));
    assert_eq!(status.data["workspaceId"], json!("ws-1"));
    assert_eq!(status.data["phase"], json!("session-create"));
    assert_eq!(status.data["message"], json!("Creating session\u{2026}"));
    assert_eq!(status.data["level"], json!("info"));
}

#[tokio::test]
async fn resume_requires_capability_and_stored_id() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let (conn, _rx, _agent) = connect();

    // No stored acpSessionId yet → None even with the capability.
    assert!(services
        .resume_acp_session(&conn, &init_caps(true), &agent_id, "/tmp/ws", Vec::new())
        .await
        .unwrap()
        .is_none());

    bus.store()
        .set_acp_session_id(&ws, &agent_id, ACP_SID)
        .await
        .unwrap();

    // Stored id but the agent lacks loadSession → None.
    assert!(services
        .resume_acp_session(&conn, &init_caps(false), &agent_id, "/tmp/ws", Vec::new())
        .await
        .unwrap()
        .is_none());

    // Stored id + capability → resumes.
    let opened = services
        .resume_acp_session(&conn, &init_caps(true), &agent_id, "/tmp/ws", Vec::new())
        .await
        .unwrap()
        .expect("resume yields opened session");
    assert_eq!(opened.session_id, ACP_SID);

    // A successful resume keeps the stored id canonical (no overwrite).
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.acp_session_id.as_deref(), Some(ACP_SID));
}

/// monorepo#907 regression: a COMMITTED cross-provider `agent.setModel`
/// leaves the old provider's `acp_session_id` in place (deferred-commit
/// semantics), so the resume path must never offer that foreign id to the
/// NEW provider's binary via `session/load` — a provider that silently
/// accepted it would skip the history replay entirely. The stored id's owner
/// is the committed `last_turn_provider`; when it differs from the provider
/// this turn resolves to, resume is skipped outright (the manager then falls
/// into the recreate + supervisor-XML-replay branch). Reverting the switch
/// before the next message restores the match, so the original id resumes.
#[tokio::test]
async fn resume_skips_foreign_session_after_cross_provider_switch() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let (conn, _rx, _agent) = connect();

    // Turn 1 ran on claude-code: session id persisted, identity committed.
    bus.store()
        .set_agent_session_model(
            &ws,
            &agent_id,
            "claude-code:opus",
            Some("claude-code"),
            &now_iso(),
        )
        .await
        .unwrap();
    bus.store()
        .set_acp_session_id(&ws, &agent_id, ACP_SID)
        .await
        .unwrap();
    bus.store()
        .set_agent_session_last_turn_model(&ws, &agent_id, Some("opus"), "claude-code")
        .await
        .unwrap();

    // Committed cross-provider switch (the narrow setModel writer): model +
    // provider now say grok, but the stored acp_session_id is claude-code's.
    bus.store()
        .set_agent_session_model(&ws, &agent_id, "grok:grok-4-fast", Some("grok"), &now_iso())
        .await
        .unwrap();
    assert!(
        services
            .resume_acp_session(&conn, &init_caps(true), &agent_id, "/tmp/ws", Vec::new())
            .await
            .unwrap()
            .is_none(),
        "foreign session/load must be skipped after a committed cross-provider switch"
    );
    // The skip must not destroy the stored id: revert depends on it.
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.acp_session_id.as_deref(), Some(ACP_SID));

    // Switch-and-revert before the next message: the identity matches the
    // stored id's owner again, so the original session resumes via load.
    bus.store()
        .set_agent_session_model(
            &ws,
            &agent_id,
            "claude-code:opus",
            Some("claude-code"),
            &now_iso(),
        )
        .await
        .unwrap();
    let opened = services
        .resume_acp_session(&conn, &init_caps(true), &agent_id, "/tmp/ws", Vec::new())
        .await
        .unwrap()
        .expect("revert-before-send resumes the original session");
    assert_eq!(opened.session_id, ACP_SID);
}

/// Same-provider model switches keep `session/load` resume: only a provider
/// identity change gates the monorepo#907 skip, never the model. An agent
/// with no committed last-turn identity (legacy rows / a crash between the
/// session open and the identity commit) also keeps today's resume behavior.
#[tokio::test]
async fn resume_survives_same_provider_model_switch() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let (conn, _rx, _agent) = connect();
    bus.store()
        .set_agent_session_model(
            &ws,
            &agent_id,
            "claude-code:opus",
            Some("claude-code"),
            &now_iso(),
        )
        .await
        .unwrap();
    bus.store()
        .set_acp_session_id(&ws, &agent_id, ACP_SID)
        .await
        .unwrap();

    // No committed last-turn identity yet → resume proceeds as before.
    let opened = services
        .resume_acp_session(&conn, &init_caps(true), &agent_id, "/tmp/ws", Vec::new())
        .await
        .unwrap()
        .expect("no committed identity keeps resume");
    assert_eq!(opened.session_id, ACP_SID);

    bus.store()
        .set_agent_session_last_turn_model(&ws, &agent_id, Some("opus"), "claude-code")
        .await
        .unwrap();
    // Same-provider model switch: the session id's owner is unchanged.
    bus.store()
        .set_agent_session_model(
            &ws,
            &agent_id,
            "claude-code:sonnet",
            Some("claude-code"),
            &now_iso(),
        )
        .await
        .unwrap();
    let opened = services
        .resume_acp_session(&conn, &init_caps(true), &agent_id, "/tmp/ws", Vec::new())
        .await
        .unwrap()
        .expect("same-provider switch keeps session/load resume");
    assert_eq!(opened.session_id, ACP_SID);
}

/// Legacy default-provider aliases (`acp`/`augment`/`default`) spawn the same
/// default binary as the canonical id, so an alias-vs-canonical difference
/// between the persisted row and the committed `last_turn_provider` must not
/// read as a cross-provider switch: both sides canonicalize through the
/// registry before the monorepo#907 comparison.
#[tokio::test]
async fn resume_survives_default_provider_alias_mismatch() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let (conn, _rx, _agent) = connect();
    // Legacy row: bare model + alias provider → resolve_provider_id yields
    // the alias verbatim ("acp"), while the turn-start commit always stores
    // the spawn-resolved canonical id ("auggie").
    bus.store()
        .set_agent_session_model(&ws, &agent_id, "opus4.7", Some("acp"), &now_iso())
        .await
        .unwrap();
    bus.store()
        .set_acp_session_id(&ws, &agent_id, ACP_SID)
        .await
        .unwrap();
    bus.store()
        .set_agent_session_last_turn_model(&ws, &agent_id, Some("opus4.7"), "auggie")
        .await
        .unwrap();
    let opened = services
        .resume_acp_session(&conn, &init_caps(true), &agent_id, "/tmp/ws", Vec::new())
        .await
        .unwrap()
        .expect("alias-vs-canonical default provider ids keep resume");
    assert_eq!(opened.session_id, ACP_SID);
}

#[tokio::test]
async fn recreate_acp_session_replaces_stored_id() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let (conn, _rx, _agent) = connect();

    // A stale id is persisted (the resume-impossible fallback case).
    bus.store()
        .set_acp_session_id(&ws, &agent_id, "stale-id")
        .await
        .unwrap();

    // recreate opens a fresh session and CAS-swaps the lost id for the new one.
    let opened = services
        .recreate_acp_session(&conn, &agent_id, "stale-id", "/tmp/ws", Vec::new())
        .await
        .expect("recreate session");
    assert_eq!(opened.session_id, ACP_SID);
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.acp_session_id.as_deref(), Some(ACP_SID));

    // No-clobber: recreating again with a stale expected-old reuses the stored
    // canonical id rather than overwriting it (a second session/new is opened
    // but the CAS declines to swap).
    let opened = services
        .recreate_acp_session(&conn, &agent_id, "stale-id", "/tmp/ws", Vec::new())
        .await
        .expect("recreate session");
    assert_eq!(
        opened.session_id, ACP_SID,
        "diverged expected-old keeps the canonical id"
    );
    // CAS loss: the new session's modes must not be surfaced (they belong to a
    // session we didn't open).
    assert!(
        opened.modes.is_none(),
        "CAS loss must not surface modes captured from a session we didn't own"
    );
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.acp_session_id.as_deref(), Some(ACP_SID));
}

/// Seed a second agent session with the codex provider and a task-derived
/// name (monorepo#3151 wire tests).
async fn insert_codex_agent(bus: &EventBus, workspace_id: &WorkspaceId) -> AgentId {
    let agent_id = AgentId::from("agent-codex");
    let mut session = new_session(&agent_id, workspace_id);
    session.provider = Some("codex".to_string());
    session.name = "Fix login bug".to_string();
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert codex agent session");
    agent_id
}

/// The recorded `session/new` frame for monorepo#3151 assertions.
fn recorded_session_new(seen: &Arc<std::sync::Mutex<Vec<Value>>>) -> Value {
    let frames = seen.lock().unwrap();
    frames
        .iter()
        .find(|f| f.get("method").and_then(Value::as_str) == Some("session/new"))
        .cloned()
        .expect("session/new frame recorded")
}

/// monorepo#3151: `open_acp_session` for a codex agent sends the task-derived
/// agent name as `session/new` `_meta.sessionTitle` — and nothing else in
/// `_meta` (the system prompt stays on the first-turn prepend).
#[tokio::test]
async fn open_acp_session_codex_sends_session_title_meta() {
    let (_tmp, services, bus, _agent_id, ws) = setup().await;
    let codex_id = insert_codex_agent(&bus, &ws).await;
    let (conn, _rx, _agent, seen) = connect_recording();

    services
        .open_acp_session(&conn, &codex_id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");

    let frame = recorded_session_new(&seen);
    assert_eq!(
        frame["params"]["_meta"],
        json!({ "sessionTitle": "Fix login bug" }),
        "codex session/new carries only _meta.sessionTitle"
    );
}

/// monorepo#3151: the recreate path (`session/new` replacing a lost id) sends
/// the same `_meta.sessionTitle` as the create path.
#[tokio::test]
async fn recreate_acp_session_codex_sends_session_title_meta() {
    let (_tmp, services, bus, _agent_id, ws) = setup().await;
    let codex_id = insert_codex_agent(&bus, &ws).await;
    let (conn, _rx, _agent, seen) = connect_recording();

    bus.store()
        .set_acp_session_id(&ws, &codex_id, "stale-id")
        .await
        .unwrap();
    services
        .recreate_acp_session(&conn, &codex_id, "stale-id", "/tmp/ws", Vec::new())
        .await
        .expect("recreate session");

    let frame = recorded_session_new(&seen);
    assert_eq!(
        frame["params"]["_meta"],
        json!({ "sessionTitle": "Fix login bug" }),
        "codex recreate session/new carries only _meta.sessionTitle"
    );
}

/// monorepo#3151: the resume path stays unchanged — a codex `session/load`
/// carries NO `_meta` (the durable thread already has its title).
#[tokio::test]
async fn resume_acp_session_codex_sends_no_meta() {
    let (_tmp, services, bus, _agent_id, ws) = setup().await;
    let codex_id = insert_codex_agent(&bus, &ws).await;
    let (conn, _rx, _agent, seen) = connect_recording();

    bus.store()
        .set_acp_session_id(&ws, &codex_id, ACP_SID)
        .await
        .unwrap();
    services
        .resume_acp_session(&conn, &init_caps(true), &codex_id, "/tmp/ws", Vec::new())
        .await
        .expect("resume session")
        .expect("session loaded");

    let frames = seen.lock().unwrap();
    let load = frames
        .iter()
        .find(|f| f.get("method").and_then(Value::as_str) == Some("session/load"))
        .expect("session/load frame recorded");
    assert!(
        load["params"].get("_meta").is_none(),
        "codex session/load carries no _meta (resume unchanged)"
    );
}

/// `resume_acp_session` on the happy path emits the `session-load` status
/// hint ahead of the `session/load` wire call so the pre-first-token spinner
/// can render "Resuming session…" (STAT-1 / PROTOCOL §7).
#[tokio::test]
async fn resume_acp_session_emits_session_load_status() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let (conn, _rx, _agent) = connect();
    bus.store()
        .set_acp_session_id(&ws, &agent_id, ACP_SID)
        .await
        .unwrap();
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let opened = services
        .resume_acp_session(&conn, &init_caps(true), &agent_id, "/tmp/ws", Vec::new())
        .await
        .unwrap()
        .expect("resume yields opened session");
    assert_eq!(opened.session_id, ACP_SID);

    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("recv timed out")
    .expect("subscription open");
    let status = batch
        .iter()
        .find(|e| e.event_type == "agent:stream:status")
        .expect("status event on the wire");
    assert_eq!(status.data["phase"], json!("session-load"));
    assert_eq!(status.data["message"], json!("Resuming session\u{2026}"));
    assert_eq!(status.data["level"], json!("info"));
    assert_eq!(status.data["agentId"], json!("agent-1"));
    assert_eq!(status.data["workspaceId"], json!("ws-1"));
}

/// `recreate_acp_session` (the resume-impossible fallback) emits the
/// `session-create` status hint ahead of the `session/new` wire call — the
/// FE renders the same "Creating session…" phase as the brand-new-agent path.
#[tokio::test]
async fn recreate_acp_session_emits_session_create_status() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let (conn, _rx, _agent) = connect();
    bus.store()
        .set_acp_session_id(&ws, &agent_id, "stale-id")
        .await
        .unwrap();
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let opened = services
        .recreate_acp_session(&conn, &agent_id, "stale-id", "/tmp/ws", Vec::new())
        .await
        .expect("recreate session");
    assert_eq!(opened.session_id, ACP_SID);

    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("recv timed out")
    .expect("subscription open");
    let status = batch
        .iter()
        .find(|e| e.event_type == "agent:stream:status")
        .expect("status event on the wire");
    assert_eq!(status.data["phase"], json!("session-create"));
    assert_eq!(status.data["message"], json!("Creating session\u{2026}"));
}

/// monorepo#764: a transport death BEFORE any streamed output must resolve
/// the turn with the pre-output marker error and SUPPRESS the terminal
/// `agent:failed` + `agent:stream:end` pair — the worker either redrives the
/// prompt silently or emits the pair via the terminal-failure path.
#[tokio::test]
async fn pre_output_transport_death_marks_error_and_suppresses_terminal_events() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    // The dying mock streams NOTHING before dropping its pipes.
    let (conn, mut note_rx, _agent) = connect_dying(Vec::new());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let err = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect_err("transport death fails the turn");
    assert!(
        matches!(
            &err,
            intent_core::Error::Internal(msg)
                if msg.starts_with(crate::agent_session::PROMPT_PRE_OUTPUT_TRANSPORT_PREFIX)
        ),
        "pre-output transport failure carries the redrive marker: {err}"
    );

    // Only the pre-first-token status hint reached the bus — no agent:failed,
    // no agent:stream:end (the worker owns the terminal decision).
    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    assert_eq!(
        types,
        vec!["agent:stream:status"],
        "terminal events suppressed for a pre-output transport failure"
    );
    // Nothing streamed → no assistant row persisted.
    assert!(
        bus.store()
            .get_agent_messages(&agent_id, None)
            .await
            .unwrap()
            .is_empty(),
        "no transcript row for an output-free failed attempt"
    );
}

/// monorepo#764 inverse: the SAME transport death AFTER a streamed chunk is
/// NOT redrive-eligible — the ordinary `session/prompt failed:` wrapper and
/// the terminal `agent:failed` + `agent:stream:end` pair are unchanged
/// (STAB-6 semantics preserved, including event ordering).
#[tokio::test]
async fn post_output_transport_death_keeps_terminal_events() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let chunk = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "partial" } }
        }
    })
    .to_string();
    let (conn, mut note_rx, _agent) = connect_dying(vec![chunk]);
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let capture = LifecycleCapture::default();
    let _capture_guard = capture.set_as_default();

    let err = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            Some("turn-terminal-order-1"),
        )
        .await
        .expect_err("transport death fails the turn");
    assert!(
        matches!(
            &err,
            intent_core::Error::Internal(msg) if msg.starts_with("session/prompt failed:")
        ),
        "post-output failure keeps the ordinary wrapper: {err}"
    );

    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    assert_eq!(
        types,
        vec![
            "agent:stream:status",
            "chat:stream:delta",
            "agent:stream:activity",
            "agent:message",
            "agent:last-message",
            "agent:stream:end",
            "agent:failed",
        ],
        "post-output transport death keeps the terminal pair and ordering (the flushed partial row emits the persisted-row event pair)"
    );
    // The streamed partial persists as the turn's assistant row.
    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .unwrap();
    assert_eq!(messages.len(), 1, "partial output persisted");

    let message_id = &messages[0].id;
    let expected_correlation = crate::agent_session::opaque_stream_ref(message_id);
    let lifecycle = capture.lines();
    assert_eq!(
        lifecycle.len(),
        5,
        "one bounded record per reached terminal stage: {lifecycle:?}"
    );
    for (line, stage) in lifecycle.iter().skip(1).zip([
        "assistant_persisted",
        "terminal_failure",
        "agent_stream_end",
        "agent_failed",
    ]) {
        assert!(line.contains(&format!("stage=\"{stage}\"")), "{line}");
        assert!(
            line.contains(&format!("turnCorrelation={expected_correlation}")),
            "{line}"
        );
        assert!(line.contains("block_count=1"), "{line}");
        assert!(
            !line.contains("turn-terminal-order-1"),
            "raw turn id: {line}"
        );
        assert!(!line.contains("agent-1"), "raw agent id: {line}");
        assert!(!line.contains(message_id), "raw message id: {line}");
        assert!(!line.contains("partial"), "transcript content: {line}");
    }
    assert!(lifecycle[0].contains("stage=\"correlation_mapping\""));
    assert!(lifecycle[0].contains("correlationBasis=\"mapping\""));
}

/// A real clean `end_turn` at the truncation-redrive cap must fall through to
/// terminal stream:end + idle, with the bounded diagnostic naming cap
/// exhaustion rather than another redrive.
#[intent_test_macros::daemon_test]
async fn truncation_cap_exhaustion_logs_terminal_outcome_and_idles() {
    let _env = EnvGuard::set_all(&[("INTENTD_SILENT_TAIL_SUSPECT_MS", "0")]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;

    let note = services
        .create_note(
            workspace_id.clone(),
            NoteCreate {
                title: "In-flight work".into(),
                content: Some("body".into()),
                tags: None,
                parent_id: None,
            },
            None,
            None,
        )
        .await
        .expect("create task note")
        .note;
    WorkspaceApi::mark_as_task(
        &services,
        workspace_id.clone(),
        note.id.clone(),
        "in_progress".into(),
        vec![],
        None,
        None,
        None,
        None,
    )
    .await
    .expect("mark task in progress");
    let mut session = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    session.parent_agent_id = Some(AgentId::from("parent-agent"));
    session.task_note_id = Some(note.id);
    bus.store()
        .update_agent_session(&workspace_id, &session)
        .await
        .expect("make delegated agent eligible");
    for expected in 1..=crate::agent_session::MAX_CONSECUTIVE_TRUNCATION_REDRIVES {
        assert_eq!(services.bump_truncation_redrives(&agent_id), expected);
    }

    let (conn, mut note_rx, _agent) =
        connect_with_prompt_result(Vec::new(), json!({ "stopReason": "end_turn" }));
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let capture = LifecycleCapture::default();
    let _capture_guard = capture.set_as_default();
    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            Some("turn-cap-exhausted"),
        )
        .await
        .expect("clean capped turn completes");

    let mut events = Vec::new();
    while !events
        .iter()
        .any(|event: &Event| event.event_type == "agent:idle")
    {
        events.extend(
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(2)),
                sub.recv(),
            )
            .await
            .expect("idle timed out")
            .expect("subscription open"),
        );
    }
    let idle = events
        .iter()
        .find(|event| event.event_type == "agent:idle")
        .expect("cap exhaustion emits idle");
    assert_eq!(idle.data["suspectedTruncated"], json!(true));
    assert!(!services.take_truncation_redrive(&agent_id));

    let lifecycle = capture.lines();
    assert_eq!(
        lifecycle.len(),
        3,
        "mapping + stream:end + idle: {lifecycle:?}"
    );
    assert!(lifecycle[1].contains("stage=\"agent_stream_end\""));
    assert!(lifecycle[2].contains("stage=\"agent_idle\""));
    assert!(
        lifecycle
            .iter()
            .skip(1)
            .all(|line| line.contains("outcome=\"truncation_cap_exhausted\"")),
        "cap outcome is explicit: {lifecycle:?}"
    );
}

#[tokio::test]
async fn harness_wake_logs_persist_end_and_idle_with_one_private_correlation() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let (_tx, mut notifications) = mpsc::unbounded_channel();
    let capture = LifecycleCapture::default();
    let _guard = capture.set_as_default();

    let outcome = services
        .run_harness_wake_turn(
            &mut notifications,
            message_note("private wake response"),
            &agent_id,
            &workspace_id,
            Duration::ZERO,
        )
        .await;
    services
        .publish_harness_wake_idle(
            &agent_id,
            &workspace_id,
            &outcome.lifecycle,
            outcome.empty_response,
        )
        .await;

    let expected = crate::agent_session::opaque_stream_ref(&outcome.lifecycle.correlation_id);
    let lines = capture.lines();
    assert_eq!(lines.len(), 3, "persist + stream:end + idle: {lines:?}");
    for (line, stage) in lines
        .iter()
        .zip(["assistant_persisted", "agent_stream_end", "agent_idle"])
    {
        assert!(line.contains(&format!("stage=\"{stage}\"")), "{line}");
        assert!(
            line.contains(&format!("turnCorrelation={expected}")),
            "{line}"
        );
        assert!(line.contains("block_count=1"), "{line}");
        assert!(
            !line.contains(&outcome.lifecycle.correlation_id),
            "raw message id: {line}"
        );
        assert!(!line.contains("private wake response"), "content: {line}");
    }
}

#[test]
fn turn_mapping_joins_idle_timeout_cap_records_without_raw_ids() {
    let capture = LifecycleCapture::default();
    let _guard = capture.set_as_default();
    crate::agent_session::trace_stream_correlation_mapping(
        "assistant-message-fixture",
        Some("wire-turn-fixture"),
    );
    crate::agent_manager::trace_idle_timeout_cap(Some("wire-turn-fixture"));
    let lines = capture.lines();
    assert_eq!(
        lines.len(),
        3,
        "mapping + terminal failure + failed: {lines:?}"
    );
    assert!(lines[0].contains("correlationBasis=\"mapping\""));
    assert!(lines[1].contains("correlationBasis=\"turn_only\""));
    assert!(lines[1].contains("stage=\"terminal_failure\""));
    assert!(lines[2].contains("stage=\"agent_failed\""));
    assert!(!lines.join(" ").contains("assistant-message-fixture"));
    assert!(!lines.join(" ").contains("wire-turn-fixture"));
}

/// Mock agent whose `session/prompt` streams `updates`, then resolves with a
/// JSON-RPC ERROR object (rather than a result) carrying `message` — used to
/// force a deterministic, classifier-shaped `AcpError::Rpc` (e.g. a transient
/// connection reset vs a terminal 4xx) for the sleep-resume enrollment path.
fn spawn_mock_agent_with_prompt_rpc_error<R, W>(
    read: R,
    write: W,
    updates: Vec<String>,
    error_message: String,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            if method == "session/prompt" {
                for note in &updates {
                    write
                        .write_all(format!("{note}\n").as_bytes())
                        .await
                        .unwrap();
                }
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32603, "message": error_message },
                });
                write
                    .write_all(format!("{resp}\n").as_bytes())
                    .await
                    .unwrap();
                write.flush().await.unwrap();
                continue;
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    })
}

/// [`connect`] against a mock whose `session/prompt` fails with a JSON-RPC
/// error carrying `error_message` (after streaming `updates`).
fn connect_with_prompt_rpc_error(
    updates: Vec<String>,
    error_message: &str,
) -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
) {
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let agent = spawn_mock_agent_with_prompt_rpc_error(
        c2a_agent,
        a2c_agent,
        updates,
        error_message.to_string(),
    );
    let (note_tx, note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    (conn, note_rx, agent)
}

/// Mock agent whose `session/prompt` resolves with a JSON-RPC ERROR object
/// carrying an explicit `code` (and message) — used to force a specific
/// classifier-shaped `AcpError::Rpc`, e.g. the benign `-32800`
/// request-cancelled code (monorepo#2050 streaming benign-cancel path).
fn spawn_mock_agent_with_prompt_rpc_error_code<R, W>(
    read: R,
    write: W,
    error: Value,
    updates: Vec<String>,
    prompt_calls: Arc<AtomicUsize>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            if method == "session/prompt" {
                prompt_calls.fetch_add(1, Ordering::SeqCst);
                for note in &updates {
                    write
                        .write_all(format!("{note}\n").as_bytes())
                        .await
                        .unwrap();
                }
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": error,
                });
                write
                    .write_all(format!("{resp}\n").as_bytes())
                    .await
                    .unwrap();
                write.flush().await.unwrap();
                continue;
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    })
}

/// [`connect`] against a mock whose `session/prompt` fails with a JSON-RPC
/// error carrying an explicit `code` + `message`.
fn connect_with_prompt_rpc_error_code(
    error: Value,
    updates: Vec<String>,
) -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
    Arc<AtomicUsize>,
) {
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let prompt_calls = Arc::new(AtomicUsize::new(0));
    let agent = spawn_mock_agent_with_prompt_rpc_error_code(
        c2a_agent,
        a2c_agent,
        error,
        updates,
        prompt_calls.clone(),
    );
    let (note_tx, note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    (conn, note_rx, agent, prompt_calls)
}

/// Durable-before-observable on the STREAMING terminal-failure path
/// (monorepo#2050): an ordinary mid-turn `session/prompt failed:` error is
/// emitted by `run_prompt_turn` itself (terminal `agent:stream:end` +
/// `agent:failed`). The `status = error` + `stop_reason` store write must land
/// BEFORE either event reaches the bus, so a client reading `agent.getSession`
/// upon observing `agent:failed` is guaranteed the persisted Error. Runs
/// `run_prompt_turn` on its own task and reads the store the moment
/// `agent:failed` arrives — with the persist ordered first the read
/// deterministically sees `error`. Analogous to the manager-side
/// `terminal_failure_persists_error_before_publishing_events`.
#[tokio::test]
async fn streaming_terminal_failure_persists_error_before_publishing_events() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, note_rx, _agent) = connect_with_prompt_rpc_error(Vec::new(), "backend exploded");
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let handle = {
        let (services, agent_id, workspace_id) =
            (services.clone(), agent_id.clone(), workspace_id.clone());
        tokio::spawn(async move {
            let mut note_rx = note_rx;
            services
                .run_connection_prompt_turn(
                    &conn,
                    &mut note_rx,
                    &agent_id,
                    &workspace_id,
                    ACP_SID,
                    vec![text_block("hi")],
                    None,
                )
                .await
                .expect_err("an ordinary prompt error fails the turn")
        })
    };

    // Read the store the moment agent:failed lands: the persisted Error must
    // already be visible.
    'observed: loop {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            sub.recv(),
        )
        .await
        .expect("agent:failed within 10s")
        .expect("bus open");
        for event in batch {
            if event.event_type == "agent:failed" {
                break 'observed;
            }
        }
    }
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(
        stored.status,
        AgentStatus::Error,
        "status is durably error when agent:failed is observable (monorepo#2050)"
    );
    assert!(
        stored
            .stop_reason
            .as_deref()
            .is_some_and(|r| r.contains("backend exploded")),
        "stop_reason persisted alongside the status: {:?}",
        stored.stop_reason
    );

    let err = handle.await.unwrap();
    assert!(
        matches!(&err, intent_core::Error::Internal(msg) if msg.starts_with("session/prompt failed:")),
        "ordinary terminal error keeps the wrapper: {err}"
    );
    // The persisted context was stashed for the turn worker to reuse (so the
    // failure streak / Error status are written exactly once, not twice).
    assert!(
        services.take_pending_terminal_error(&agent_id).is_some(),
        "streaming path stashed the persisted terminal error for the worker"
    );
}

/// A provider can still reject its own retained history even on a text-only
/// turn. Recovery guidance must reach the persisted failure and live event,
/// not just a local classifier, without retrying or misclassifying other errors.
#[tokio::test]
async fn provider_request_size_failure_surfaces_actionable_history_guidance() {
    for (error, expected_size_failure) in [
        (json!({ "code": 413, "message": "request rejected" }), true),
        (
            json!({ "code": -32603, "message": "Internal error", "data": {
                "details": "HTTP error: 413 Request Entity Too Large"
            }}),
            true,
        ),
        (
            json!({ "code": -32603, "message": "augmentTooLarge" }),
            true,
        ),
        (
            json!({ "code": -32603, "message": "HTTP 413 Payload Too Large" }),
            true,
        ),
        (
            json!({ "code": -32603, "message": "HTTP 400 context too large; requestId=413" }),
            false,
        ),
    ] {
        let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
        let (conn, mut note_rx, _agent, prompt_calls) =
            connect_with_prompt_rpc_error_code(error, Vec::new());
        let mut sub = bus.subscribe(SubscriptionFilter::default());
        let err = services
            .run_connection_prompt_turn(
                &conn,
                &mut note_rx,
                &agent_id,
                &workspace_id,
                ACP_SID,
                vec![text_block("continue")],
                Some("image-history-turn"),
            )
            .await
            .expect_err("provider failure must fail the turn");
        let message = err.to_string();
        assert_eq!(prompt_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            crate::is_context_size_error(&message),
            expected_size_failure
        );
        if expected_size_failure {
            for guidance in [
                "earlier turns",
                "fewer images",
                "crop",
                "new agent conversation",
            ] {
                assert!(message.contains(guidance), "missing {guidance}: {message}");
            }
        } else {
            assert!(message.contains("HTTP 400"));
            assert!(!message.contains("new agent conversation"));
        }
        let stored = services
            .store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .unwrap();
        assert_eq!(stored.status, AgentStatus::Error);
        assert_eq!(stored.stop_reason.as_deref(), Some(message.as_str()));
        let mut events = Vec::new();
        while let Ok(Some(batch)) = timeout(
            intentd_test_support::test_timeout(Duration::from_millis(100)),
            sub.recv(),
        )
        .await
        {
            events.extend(batch);
        }
        let failures: Vec<_> = events
            .iter()
            .filter(|e| e.event_type == "agent:failed")
            .collect();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].data["turnId"], "image-history-turn");
        if expected_size_failure {
            assert_eq!(failures[0].data["error"], message);
        }
        assert_eq!(
            events
                .iter()
                .filter(|e| e.event_type == "agent:stream:end")
                .count(),
            1
        );
    }
}

/// A benign provider-resolved cancel (JSON-RPC `-32800` request-cancelled) on
/// the streaming path must NOT persist an Error status (monorepo#2050): it is
/// the expected outcome of a concurrent stop/cancel, classified benign by the
/// same predicate the worker uses. `run_prompt_turn` still emits its terminal
/// `agent:failed` (the worker suppresses the terminal-failure path), but no
/// Error is persisted and nothing is stashed for the worker.
#[tokio::test]
async fn streaming_benign_cancel_does_not_persist_error() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent, _prompt_calls) = connect_with_prompt_rpc_error_code(
        json!({ "code": -32800, "message": "request cancelled" }),
        Vec::new(),
    );

    let err = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect_err("a cancel still returns Err");
    assert!(
        crate::agent_manager::prompt_cancellation_error(&err),
        "the -32800 cancel classifies benign: {err}"
    );

    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_ne!(
        stored.status,
        AgentStatus::Error,
        "a benign cancel must not park the session in Error (monorepo#2050)"
    );
    assert!(
        stored.stop_reason.is_none(),
        "no error stop_reason for a benign cancel: {:?}",
        stored.stop_reason
    );
    assert!(
        services.take_pending_terminal_error(&agent_id).is_none(),
        "nothing stashed for a benign cancel"
    );
}

/// Explicit cancellation wins over incidental network details, even after
/// partial output or a host suspend: never retry or enroll cancelled work.
///
/// The 20 cases share one store, each with its own agent session. Opening a
/// store runs every migration (3-7 s on a loaded host, against ~50 ms for the
/// turn itself), so a fresh store per case pushed the test past nextest's
/// 180 s kill under load (merge-queue run 50601101974).
#[tokio::test]
async fn explicit_cancellation_with_transient_details_never_retries_or_suspends() {
    let _env = EnvGuard::set_all(&[("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS", "1")]);
    let (_tmp, services, bus, _agent_id, workspace_id) = setup().await;
    let mut case = 0;
    for error in [
        json!({ "code": -32800, "message": "request cancelled",
            "data": { "details": "terminated" } }),
        json!({ "code": -32800, "message": "The operation was aborted due to timeout" }),
        json!({ "code": -32800, "message": "request cancelled",
            "data": { "details": "TimeoutError: request timed out" } }),
        json!({ "code": -32800, "message": "TypeError: terminated" }),
        json!({ "code": -32800, "message": "request cancelled",
            "data": { "details": "Connection reset by peer" } }),
    ] {
        for overlap in [None, Some(Duration::from_secs(120))] {
            for partial in [false, true] {
                case += 1;
                let agent_id = AgentId::from(format!("agent-cancel-{case}"));
                bus.store()
                    .insert_agent_session(&new_session(&agent_id, &workspace_id))
                    .await
                    .expect("insert agent session");
                let services = services
                    .clone()
                    .with_suspend_tracker(Arc::new(FakeSuspend(overlap)));
                assert_explicit_cancellation_is_not_recovered(
                    &services,
                    &bus,
                    &agent_id,
                    &workspace_id,
                    error.clone(),
                    overlap,
                    partial,
                )
                .await;
            }
        }
    }
}

async fn assert_explicit_cancellation_is_not_recovered(
    services: &Services,
    bus: &EventBus,
    agent_id: &AgentId,
    workspace_id: &WorkspaceId,
    error: Value,
    overlap: Option<Duration>,
    partial: bool,
) {
    let updates = if partial {
        vec![suspend_chunk("partial ")]
    } else {
        Vec::new()
    };
    let (conn, mut note_rx, _agent, prompt_calls) =
        connect_with_prompt_rpc_error_code(error.clone(), updates);
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let err = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            agent_id,
            workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        ),
    )
    .await
    .expect("cancelled turn settles")
    .expect_err("cancellation returns Err");
    assert_eq!(
        prompt_calls.load(Ordering::SeqCst),
        1,
        "cancelled prompt must not retry: {error}, overlap={overlap:?}, partial={partial}"
    );
    assert!(
        crate::agent_manager::prompt_cancellation_error(&err),
        "cancellation must reach the worker, not the suspend marker: {err}"
    );
    // Store-wide (every earlier case too); name who enrolled so a late
    // enrollment is not blamed on this case.
    let interrupted = bus.store().list_interrupted_agents().await.unwrap();
    assert!(
        interrupted.is_empty(),
        "cancelled work must not enroll for wake recovery (checking {}): {interrupted:?}",
        agent_id.0
    );
    let stored = bus
        .store()
        .get_agent_session_with_transcript(agent_id)
        .await
        .unwrap();
    assert_ne!(stored.status, AgentStatus::Error);
    assert!(stored.stop_reason.is_none());
    assert!(
        stored.attention_request_kind.is_none(),
        "no recovery blocker for cancellation"
    );
    assert!(services.take_pending_terminal_error(agent_id).is_none());
    let messages = bus
        .store()
        .get_agent_messages(agent_id, None)
        .await
        .unwrap();
    assert_eq!(
        messages.len(),
        usize::from(partial),
        "preserve only existing partial output"
    );
    for message in &messages {
        assert_eq!(message.role, "assistant");
        assert!(message
            .metadata
            .as_ref()
            .and_then(|m| m.get("interruptReason"))
            .is_none());
    }
    // The store and bus are shared across cases: keep only this agent's events.
    let mut events = Vec::new();
    while !events
        .iter()
        .any(|e: &Event| e.event_type == "agent:stream:end")
    {
        events.extend(
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(2)),
                sub.recv(),
            )
            .await
            .expect("terminal stream event arrives")
            .expect("subscription open")
            .into_iter()
            .filter(|e| e.data["agentId"] == json!(agent_id.0)),
        );
    }
    assert!(!events
        .iter()
        .any(|e| e.event_type == "agent:attention-requested"));
    let end = events
        .iter()
        .find(|e| e.event_type == "agent:stream:end")
        .unwrap();
    assert_ne!(end.data["interruptReason"], json!("system_suspend"));
}

/// Mock agent whose `session/prompt` fails the first `failures` calls with a
/// JSON-RPC `-32603` carrying `error_data` (the provider-fetch failure shape,
/// monorepo#3007), then serves the NEXT call normally: streams `updates` and
/// resolves `end_turn`. Returns the shared prompt-call counter so the test
/// can assert how many attempts the driver made.
fn spawn_mock_agent_failing_prompts_then_success<R, W>(
    read: R,
    write: W,
    failures: usize,
    error_data: String,
    updates: Vec<String>,
) -> (JoinHandle<()>, Arc<AtomicUsize>)
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let prompt_calls = Arc::new(AtomicUsize::new(0));
    let counter = prompt_calls.clone();
    let handle = tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            if method == "session/prompt" {
                let call = counter.fetch_add(1, Ordering::SeqCst);
                if call < failures {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32603, "message": "Internal error", "data": error_data },
                    });
                    write
                        .write_all(format!("{resp}\n").as_bytes())
                        .await
                        .unwrap();
                    write.flush().await.unwrap();
                    continue;
                }
                for note in &updates {
                    write
                        .write_all(format!("{note}\n").as_bytes())
                        .await
                        .unwrap();
                }
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                "session/prompt" => json!({ "stopReason": "end_turn" }),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    });
    (handle, prompt_calls)
}

/// [`connect`] against the failing-then-succeeding mock above.
fn connect_with_failing_prompts_then_success(
    failures: usize,
    error_data: &str,
    updates: Vec<String>,
) -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
    Arc<AtomicUsize>,
) {
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let (agent, prompt_calls) = spawn_mock_agent_failing_prompts_then_success(
        c2a_agent,
        a2c_agent,
        failures,
        error_data.to_string(),
        updates,
    );
    let (note_tx, note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    (conn, note_rx, agent, prompt_calls)
}

/// The observed monorepo#3007 `data` payload: a Node fetch EPIPE with the
/// provider's `apiStatus: unavailable` JSON.
const FETCH_EPIPE_UNAVAILABLE: &str = "fetch failed (EPIPE: connect EPIPE 34.36.229.120:443): \
    {\"apiStatus\":\"unavailable\",\"message\":\"fetch failed (EPIPE: connect EPIPE 34.36.229.120:443)\"}";

/// Regression for monorepo#3007 / intent#6750: a transient provider-fetch failure
/// (including timeout and undici body-stream termination) on an output-free
/// attempt is retried in place — the turn completes normally instead of
/// failing terminally, and no Error status is persisted.
#[tokio::test]
async fn transient_provider_fetch_failure_retries_and_turn_completes() {
    let _env = EnvGuard::set_all(&[("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS", "10")]);
    for error_message in
        std::iter::once(FETCH_EPIPE_UNAVAILABLE).chain(SUSPEND_TRANSIENT_ERRORS.iter().copied())
    {
        assert_output_free_fetch_failure_retries(error_message).await;
    }
}

async fn assert_output_free_fetch_failure_retries(error_message: &str) {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let services = services.with_suspend_tracker(std::sync::Arc::new(FakeSuspend(None)));
    let (conn, mut note_rx, _agent, prompt_calls) =
        connect_with_failing_prompts_then_success(2, error_message, prompt_updates());

    let stop = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        ),
    )
    .await
    .expect("turn settles within 10s")
    .expect("transient fetch failures are retried, not terminal (monorepo#3007)");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));
    assert_eq!(
        prompt_calls.load(Ordering::SeqCst),
        3,
        "two failed attempts + the succeeding retry"
    );

    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_ne!(
        stored.status,
        AgentStatus::Error,
        "a recovered transient fetch failure must not park the session in Error"
    );
    assert!(
        services.take_pending_terminal_error(&agent_id).is_none(),
        "nothing stashed for a recovered turn"
    );
    // The retried attempt's streamed output persisted as the turn's message.
    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .unwrap();
    assert_eq!(
        messages.len(),
        1,
        "the successful attempt's output persisted"
    );
}

/// The retry budget is bounded (monorepo#3007): a provider that keeps failing
/// transiently exhausts the attempts and the turn fails through the existing
/// terminal path (Error persisted, context stashed for the worker).
#[tokio::test]
async fn transient_provider_fetch_failure_exhausts_bounded_retries() {
    std::env::set_var("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS", "10");
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    // More consecutive failures than 1 initial attempt + 2 retries.
    let (conn, mut note_rx, _agent, prompt_calls) =
        connect_with_failing_prompts_then_success(10, FETCH_EPIPE_UNAVAILABLE, Vec::new());

    let err = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        ),
    )
    .await
    .expect("turn settles within 10s")
    .expect_err("exhausted retries surface the terminal error");
    assert!(
        matches!(&err, intent_core::Error::Internal(msg) if msg.starts_with("session/prompt failed:")),
        "exhausted retries keep the ordinary terminal wrapper: {err}"
    );
    assert_eq!(
        prompt_calls.load(Ordering::SeqCst),
        3,
        "1 initial attempt + 2 bounded retries, then terminal"
    );
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(
        stored.status,
        AgentStatus::Error,
        "the exhausted turn still persists the terminal Error status"
    );
    assert!(
        services.take_pending_terminal_error(&agent_id).is_some(),
        "terminal context stashed for the worker as before"
    );
}

/// Fail-fast guard (monorepo#3007): a genuinely terminal provider error (an
/// auth rejection) is NOT retried — exactly one `session/prompt` attempt is
/// made and the turn fails terminally as today.
#[tokio::test]
async fn terminal_provider_error_fails_fast_without_retry() {
    std::env::set_var("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS", "10");
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent, prompt_calls) = connect_with_failing_prompts_then_success(
        10,
        "fetch failed: 401 Unauthorized: invalid api key",
        Vec::new(),
    );

    let err = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        ),
    )
    .await
    .expect("turn settles within 10s")
    .expect_err("a terminal provider error still fails the turn");
    assert!(
        matches!(&err, intent_core::Error::Internal(msg) if msg.starts_with("session/prompt failed:")),
        "terminal error keeps the wrapper: {err}"
    );
    assert_eq!(
        prompt_calls.load(Ordering::SeqCst),
        1,
        "a terminal error is never retried"
    );
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.status, AgentStatus::Error, "fails fast as today");
}

/// Once the attempt streamed ANY output the retry is off the table
/// (monorepo#3007 idempotency guard): a transient-shaped failure after
/// streamed updates fails through the existing terminal path on the first
/// attempt — re-dispatching would duplicate the streamed output.
#[tokio::test]
async fn transient_fetch_failure_after_streamed_output_is_not_retried() {
    std::env::set_var("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS", "10");
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    // The mock streams updates only on the SUCCESS path, so reuse the plain
    // rpc-error mock that streams updates BEFORE failing.
    let (conn, mut note_rx, _agent) =
        connect_with_prompt_rpc_error(prompt_updates(), FETCH_EPIPE_UNAVAILABLE);

    let err = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        ),
    )
    .await
    .expect("turn settles within 10s")
    .expect_err("a post-output failure is not retried in place");
    assert!(
        matches!(&err, intent_core::Error::Internal(msg) if msg.starts_with("session/prompt failed:")),
        "post-output failure keeps the terminal wrapper: {err}"
    );
    // The streamed partial persisted as the turn's ONE assistant row
    // (unchanged from today's post-output failure handling). The additional
    // system-role blocker notice this path now appends (intent-hq/intent#5419)
    // is asserted by `post_output_transient_fetch_failure_raises_blocker_attention`.
    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .unwrap();
    assert_eq!(
        messages.iter().filter(|m| m.role == "assistant").count(),
        1,
        "streamed partial persisted, not duplicated: {messages:?}"
    );
}

/// Regression for intent-hq/intent#5419: a transient provider-fetch failure
/// AFTER streamed output is not retried in place (the #3007 idempotency
/// guard) and stays terminal (`status = error`), but the dying agent now
/// raises a blocker-style attention request naming the cause — so the
/// parent's watch/attention surface, the delegation group, and the user
/// learn about the death immediately instead of discovering it later. The
/// mid-turn raise is parked (the agent is busy) and flushed by the terminal
/// choke point, so the transcript notice lands AFTER the persisted partial
/// assistant row and `agent:attention-requested` precedes `agent:failed`.
#[tokio::test]
async fn post_output_transient_fetch_failure_raises_blocker_attention() {
    std::env::set_var("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS", "10");
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    // Delegated shape: a parent session whose child is the dying agent, so
    // the blocker path's direct parent wake has a target.
    let parent_id = AgentId::from("parent-1");
    services
        .store
        .insert_agent_session(&new_session(&parent_id, &workspace_id))
        .await
        .expect("insert parent session");
    let mut child = new_session(&agent_id, &workspace_id);
    child.parent_agent_id = Some(parent_id.clone());
    services
        .store
        .update_agent_session(&workspace_id, &child)
        .await
        .expect("link child to parent");
    // Production shape: the raise happens INSIDE the live turn, where the
    // manager's busy set defers the surfacing to the turn-end flush.
    services.set_test_busy(&agent_id, true);
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let (conn, mut note_rx, _agent) =
        connect_with_prompt_rpc_error(prompt_updates(), FETCH_EPIPE_UNAVAILABLE);

    let err = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        ),
    )
    .await
    .expect("turn settles within 10s")
    .expect_err("a post-output transient failure stays terminal (no redrive)");
    assert!(
        matches!(&err, intent_core::Error::Internal(msg) if msg.starts_with("session/prompt failed:")),
        "post-output failure keeps the terminal wrapper: {err}"
    );

    // Terminal classification is unchanged: Error persisted, context stashed.
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(
        stored.status,
        AgentStatus::Error,
        "the post-output transient failure still parks the session in Error"
    );
    assert!(
        services.take_pending_terminal_error(&agent_id).is_some(),
        "terminal context stashed for the worker as before"
    );
    // The blocker-style attention request is recorded on the dying agent
    // and names the cause.
    assert_eq!(
        stored.attention_request_kind.as_deref(),
        Some("blocker"),
        "a post-output transient fetch failure raises a blocker attention request (intent#5419)"
    );
    let reason = stored
        .attention_request_reason
        .as_deref()
        .expect("attention reason recorded");
    assert!(
        reason.contains("transient provider fetch failure after streamed output"),
        "reason names the cause: {reason}"
    );
    assert!(
        reason.contains("attempt 1"),
        "reason carries the attempt count: {reason}"
    );
    assert!(
        reason.contains("EPIPE"),
        "reason carries the error class/text: {reason}"
    );
    // Transcript: the streamed partial persisted as the assistant row, and
    // the blocker notice landed AFTER it (flushed at the terminal choke
    // point, not interleaved with the turn's own output).
    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .unwrap();
    assert_eq!(
        messages.len(),
        2,
        "assistant partial + blocker notice: {messages:?}"
    );
    assert_eq!(messages[0].role, "assistant");
    assert_eq!(messages[1].role, "system");
    assert_eq!(
        messages[1].content[0]["meta"]["kind"],
        json!("blocker-report")
    );
    // The parent received the DIRECT blocker wake immediately. Scope: this
    // parent holds no completion watch and only `run_prompt_turn` runs here,
    // so the assertion proves exactly one attention wake from the raise
    // itself. In production an armed parent watch stays armed across the
    // raise and `agent:failed` then delivers the ordinary completion wake
    // (a grouped parent later gets the aggregate) — that is the existing
    // attention contract, not exercised by this test.
    let parent = services
        .store
        .get_agent_session_with_transcript(&parent_id)
        .await
        .unwrap();
    assert_eq!(
        parent.messages.len(),
        1,
        "the raise itself delivers exactly one direct attention wake to the parent"
    );
    let wake_text = serde_json::to_string(&parent.messages[0].content).unwrap();
    assert!(
        wake_text.contains("transient provider fetch failure after streamed output"),
        "parent wake names the cause: {wake_text}"
    );
    // Event order: `agent:attention-requested` (kind blocker) precedes
    // `agent:failed` — never a bare failure that later grows an attention
    // card.
    let mut events: Vec<Event> = Vec::new();
    while !events.iter().any(|e| e.event_type == "agent:failed") {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }
    let attention_idx = events
        .iter()
        .position(|e| e.event_type == "agent:attention-requested")
        .expect("agent:attention-requested emitted for the dying agent");
    let failed_idx = events
        .iter()
        .position(|e| e.event_type == "agent:failed")
        .expect("agent:failed emitted");
    assert!(
        attention_idx < failed_idx,
        "attention surfaces before the terminal failure: {:?}",
        events.iter().map(|e| &e.event_type).collect::<Vec<_>>()
    );
    assert_eq!(events[attention_idx].data["kind"], json!("blocker"));
    assert_eq!(
        events[attention_idx].data["parentAgentId"],
        json!(parent_id.0)
    );
}

/// Unchanged behaviour guard for intent-hq/intent#5419: a NON-transient
/// post-output error is terminal exactly as today — no attention request is
/// recorded, no notice appended, no `agent:attention-requested` emitted.
#[tokio::test]
async fn post_output_non_transient_error_raises_no_attention() {
    std::env::set_var("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS", "10");
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    services.set_test_busy(&agent_id, true);
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let (conn, mut note_rx, _agent) =
        connect_with_prompt_rpc_error(prompt_updates(), "provider rejected the request: boom");

    let err = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        ),
    )
    .await
    .expect("turn settles within 10s")
    .expect_err("a post-output terminal error still fails the turn");
    assert!(
        matches!(&err, intent_core::Error::Internal(msg) if msg.starts_with("session/prompt failed:")),
        "terminal error keeps the wrapper: {err}"
    );
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.status, AgentStatus::Error, "terminal as today");
    assert!(
        stored.attention_request_kind.is_none(),
        "no attention request for a non-transient failure: {:?}",
        stored.attention_request_kind
    );
    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .unwrap();
    assert_eq!(messages.len(), 1, "assistant partial only, no notice");
    assert_eq!(messages[0].role, "assistant");
    let mut events: Vec<Event> = Vec::new();
    while !events.iter().any(|e| e.event_type == "agent:failed") {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }
    assert!(
        !events
            .iter()
            .any(|e| e.event_type == "agent:attention-requested"),
        "no attention event for a non-transient failure: {:?}",
        events.iter().map(|e| &e.event_type).collect::<Vec<_>>()
    );
}

/// Attempt-count regression for intent-hq/intent#5419 (PR #2004 review): on
/// the abandon-during-backoff fall-through, `fetch_retry_attempt` has already
/// been bumped for the retry that never dispatches. The blocker reason must
/// still report the attempt that actually ran — ONE `session/prompt`, so
/// `attempt 1 of 3` — not the abandoned retry's ordinal. Deterministic shape:
/// the attempt fails transient with nothing buffered (arming the backoff), and
/// the update lands 100ms into a 1s backoff, so the post-backoff drain flips
/// `any_update_received` and abandons the retry.
#[tokio::test]
async fn backoff_late_output_blocker_reason_reports_dispatched_attempt() {
    let _env = EnvGuard::set_all(&[("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS", "1000")]);
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let chunk = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "late during backoff" } }
        }
    })
    .to_string();
    let (release_error_tx, release_error_rx) = tokio::sync::oneshot::channel();
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let (_agent, prompt_calls) = spawn_stall_then_error_then_update_mock_agent(
        c2a_agent,
        a2c_agent,
        chunk,
        release_error_rx,
    );
    let (note_tx, mut note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    // Fail the first (and only) attempt immediately.
    release_error_tx.send(()).expect("mock alive");

    let err = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        ),
    )
    .await
    .expect("turn settles within 10s")
    .expect_err("abandoned retry surfaces the attempt's error");
    assert!(
        matches!(&err, intent_core::Error::Internal(msg) if msg.starts_with("session/prompt failed:")),
        "abandoned retry keeps the terminal wrapper: {err}"
    );
    assert_eq!(
        prompt_calls.load(Ordering::SeqCst),
        1,
        "exactly one session/prompt dispatched — the retry was abandoned"
    );

    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.status, AgentStatus::Error);
    assert_eq!(
        stored.attention_request_kind.as_deref(),
        Some("blocker"),
        "abandon-during-backoff fall-through raises the blocker too"
    );
    let reason = stored
        .attention_request_reason
        .as_deref()
        .expect("attention reason recorded");
    assert!(
        reason.contains("attempt 1 of 3"),
        "reason counts the attempt that actually dispatched, not the abandoned retry: {reason}"
    );
}

/// Mock agent that issues one side-effecting agent→client request
/// (`fs/write_text_file`) and then fails `session/prompt` with a
/// transient-shaped `-32603` — the request line is written BEFORE the error
/// response on the same pipe, so the reader is guaranteed to bump the
/// client-request watermark before the prompt future resolves.
fn spawn_mock_agent_with_client_request_then_transient_failure<R, W>(
    read: R,
    write: W,
    error_data: String,
) -> (JoinHandle<()>, Arc<AtomicUsize>)
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let prompt_calls = Arc::new(AtomicUsize::new(0));
    let counter = prompt_calls.clone();
    let handle = tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            if method == "session/prompt" {
                counter.fetch_add(1, Ordering::SeqCst);
                let req = json!({
                    "jsonrpc": "2.0",
                    "id": 1000,
                    "method": "fs/write_text_file",
                    "params": { "sessionId": ACP_SID, "path": "/tmp/x", "content": "x" },
                });
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32603, "message": "Internal error", "data": error_data },
                });
                write
                    .write_all(format!("{req}\n{resp}\n").as_bytes())
                    .await
                    .unwrap();
                write.flush().await.unwrap();
                continue;
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    });
    (handle, prompt_calls)
}

/// Side-effect guard (monorepo#3007): a transient-shaped failure on an
/// attempt that already issued an agent→client request (`fs/write_text_file`)
/// is NOT retried — the handler may have side-effected (file written,
/// terminal command run), so re-dispatching is no longer provably idempotent
/// even though no `session/update` streamed.
///
/// intent-hq/intent#5419 (PR #2004 review): this side-effect-only fall-through
/// raises the same blocker-style attention request as the streamed-output
/// path, and its reason names the guard that actually tripped — "after a
/// side-effecting client request", never "after streamed output" — with
/// `agent:attention-requested` ahead of `agent:failed`.
#[tokio::test]
async fn transient_fetch_failure_after_client_request_is_not_retried() {
    std::env::set_var("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS", "10");
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let (_agent, prompt_calls) = spawn_mock_agent_with_client_request_then_transient_failure(
        c2a_agent,
        a2c_agent,
        FETCH_EPIPE_UNAVAILABLE.to_string(),
    );
    let (note_tx, mut note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);

    let err = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        ),
    )
    .await
    .expect("turn settles within 10s")
    .expect_err("a post-request failure is not retried in place");
    assert!(
        matches!(&err, intent_core::Error::Internal(msg) if msg.starts_with("session/prompt failed:")),
        "post-request failure keeps the terminal wrapper: {err}"
    );
    assert_eq!(
        prompt_calls.load(Ordering::SeqCst),
        1,
        "no retry after a side-effecting client request"
    );

    // The side-effect-only path raises the blocker too, naming ITS cause.
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.status, AgentStatus::Error);
    assert_eq!(
        stored.attention_request_kind.as_deref(),
        Some("blocker"),
        "client-request fall-through raises a blocker attention request (intent#5419)"
    );
    let reason = stored
        .attention_request_reason
        .as_deref()
        .expect("attention reason recorded");
    assert!(
        reason.contains("transient provider fetch failure after a side-effecting client request"),
        "reason names the client-request guard: {reason}"
    );
    assert!(
        !reason.contains("after streamed output"),
        "no output streamed, so the reason must not claim it did: {reason}"
    );
    assert!(
        reason.contains("attempt 1 of 3"),
        "reason carries the dispatched attempt count: {reason}"
    );
    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .unwrap();
    assert!(
        messages
            .iter()
            .any(|m| m.role == "system" && m.content[0]["meta"]["kind"] == json!("blocker-report")),
        "blocker notice appended to the transcript: {messages:?}"
    );
    let mut events: Vec<Event> = Vec::new();
    while !events.iter().any(|e| e.event_type == "agent:failed") {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }
    let attention_idx = events
        .iter()
        .position(|e| e.event_type == "agent:attention-requested")
        .expect("agent:attention-requested emitted for the client-request fall-through");
    let failed_idx = events
        .iter()
        .position(|e| e.event_type == "agent:failed")
        .expect("agent:failed emitted");
    assert!(
        attention_idx < failed_idx,
        "attention surfaces before the terminal failure: {:?}",
        events.iter().map(|e| &e.event_type).collect::<Vec<_>>()
    );
    assert_eq!(events[attention_idx].data["kind"], json!("blocker"));
}

/// Injectable [`SuspendOverlapQuery`](crate::SuspendOverlapQuery) for the
/// sleep-resume enrollment tests: reports a fixed overlap answer regardless of
/// the queried window.
struct FakeSuspend(Option<Duration>);

impl crate::agent_session::SuspendOverlapQuery for FakeSuspend {
    fn did_suspend_overlap(
        &self,
        _start: std::time::Instant,
        _end: std::time::Instant,
    ) -> Option<Duration> {
        self.0
    }
}

/// A `session/update` text chunk for the sleep-resume tests.
fn suspend_chunk(text: &str) -> String {
    json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": text } }
        }
    })
    .to_string()
}

// Include fetch-only shapes: disconnect classification alone must not gate
// suspend enrollment (intent-hq/intent#6750).
const SUSPEND_TRANSIENT_ERRORS: &[&str] = &[
    "Connection reset by peer",
    "Internal error: The operation was aborted due to timeout: {\"apiStatus\":\"unavailable\"}",
    "Internal error: The operation was aborted due to timeout",
    "Internal error: {\"details\":\"terminated\"}",
];

/// A transient upstream disconnect or provider-fetch failure whose active window
/// overlapped a detected host suspend is ENROLLED as interrupted, not surfaced
/// terminally. `run_prompt_turn` returns the suspend-interrupt marker error,
/// emits the interrupted terminal `agent:stream:end` (`stopReason:
/// "interrupted"`, `interruptReason: "system_suspend"`) and NO `agent:failed`,
/// persists the partial turn tagged with the interrupt reason, and writes an
/// `interrupted_agent` row for the wake orchestrator (Task D).
#[tokio::test]
async fn suspend_interrupt_enrolls_transient_failure_and_suppresses_terminal_failure() {
    for error_message in SUSPEND_TRANSIENT_ERRORS {
        assert_suspend_interrupt_enrolled(error_message).await;
    }
}

async fn assert_suspend_interrupt_enrolled(error_message: &str) {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let services = services.with_suspend_tracker(std::sync::Arc::new(FakeSuspend(Some(
        Duration::from_secs(120),
    ))));
    // Partial output rules out in-place retry; suspend enrollment must also
    // take precedence over the post-output blocker path.
    let (conn, mut note_rx, _agent) =
        connect_with_prompt_rpc_error(vec![suspend_chunk("partial ")], error_message);
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let capture = LifecycleCapture::default();
    let _capture_guard = capture.set_as_default();

    let err = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect_err("a suspend-overlapping transient failure still returns Err");
    assert!(
        matches!(
            &err,
            intent_core::Error::Internal(msg)
                if msg.starts_with(crate::agent_session::PROMPT_SUSPEND_INTERRUPT_PREFIX)
        ),
        "sleep-induced failure carries the suspend-interrupt marker: {err}"
    );

    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    assert!(
        !events.iter().any(|e| e.event_type == "agent:failed"),
        "no agent:failed for a sleep-induced interruption"
    );
    assert!(
        !events
            .iter()
            .any(|e| e.event_type == "agent:attention-requested"),
        "no terminal blocker for a sleep-induced interruption: {error_message}"
    );
    let end = events
        .iter()
        .find(|e| e.event_type == "agent:stream:end")
        .expect("interrupted terminal stream:end emitted");
    assert_eq!(end.data["stopReason"], json!("interrupted"));
    assert_eq!(end.data["interruptReason"], json!("system_suspend"));

    let message_id = end.data["messageId"]
        .as_str()
        .expect("interrupted partial persisted");
    let expected = crate::agent_session::opaque_stream_ref(message_id);
    let lifecycle = capture.lines();
    assert_eq!(
        lifecycle.len(),
        2,
        "persist + interrupted stream:end: {lifecycle:?}"
    );
    for (line, stage) in lifecycle
        .iter()
        .zip(["assistant_persisted", "agent_stream_end"])
    {
        assert!(line.contains(&format!("stage=\"{stage}\"")), "{line}");
        assert!(
            line.contains(&format!("turnCorrelation={expected}")),
            "{line}"
        );
        assert!(line.contains("block_count=1"), "{line}");
        assert!(line.contains("outcome=\"interrupted\""), "{line}");
        assert!(!line.contains(message_id), "raw message id: {line}");
        assert!(!line.contains("partial"), "content: {line}");
    }

    // The partial turn persisted, tagged with the interrupt reason.
    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .unwrap();
    assert_eq!(
        messages.len(),
        1,
        "partial turn persisted on suspend enroll"
    );
    assert_eq!(
        messages[0]
            .metadata
            .as_ref()
            .and_then(|m| m.get("interruptReason").and_then(Value::as_str)),
        Some("system_suspend"),
        "persisted row tagged suspend-induced"
    );

    // The interrupted_agent row is written for the wake orchestrator (Task D).
    let interrupted = bus.store().list_interrupted_agents().await.unwrap();
    assert!(
        interrupted
            .iter()
            .any(|ia| ia.agent_id == agent_id && ia.reason.as_deref() == Some("system_suspend")),
        "interrupted_agent row enrolled for wake-resume"
    );
}

/// Task C boundary: the SAME transient failure with NO overlapping suspend
/// (the tracker reports `None`) is NOT enrolled — it keeps today's terminal
/// behavior (ordinary `session/prompt failed:` wrapper, `agent:failed` emitted,
/// no `interrupted_agent` row).
#[tokio::test]
async fn suspend_interrupt_awake_transient_failure_surfaces_terminally() {
    for error_message in SUSPEND_TRANSIENT_ERRORS {
        assert_awake_transient_failure(error_message).await;
    }
}

async fn assert_awake_transient_failure(error_message: &str) {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let services = services.with_suspend_tracker(std::sync::Arc::new(FakeSuspend(None)));
    let (conn, mut note_rx, _agent) =
        connect_with_prompt_rpc_error(vec![suspend_chunk("partial ")], error_message);
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let err = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect_err("an awake-time transient failure fails the turn");
    assert!(
        matches!(
            &err,
            intent_core::Error::Internal(msg) if msg.starts_with("session/prompt failed:")
        ),
        "awake-time failure keeps the ordinary wrapper: {err}"
    );

    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    assert!(
        events.iter().any(|e| e.event_type == "agent:failed"),
        "awake-time failure surfaces agent:failed"
    );
    assert!(
        events
            .iter()
            .any(|e| e.event_type == "agent:attention-requested"),
        "awake-time post-output failure still raises blocker attention: {error_message}"
    );
    let interrupted = bus.store().list_interrupted_agents().await.unwrap();
    assert!(
        interrupted.is_empty(),
        "no interrupted_agent row for an awake-time failure"
    );
}

/// A NON-transient error (4xx, quota, or unrelated termination) is NOT enrolled even
/// when a suspend overlapped — the classifier rejects it, so the turn surfaces
/// terminally with `agent:failed` and no `interrupted_agent` row. (A 404, not
/// a 401: an auth-flavored 4xx now takes the auth-required mapping instead of
/// the ordinary wrapper — pinned separately by
/// `map_acp_session_error_maps_auth_and_demotes_verdict`.)
#[tokio::test]
async fn suspend_interrupt_ignores_non_transient_error_during_suspend() {
    for error_message in [
        "HTTP 404 Not Found",
        "Internal error: process: terminated by signal",
        "Internal error: rate_limit_error: {\"details\":\"terminated\"}",
        "Internal error: insufficient_quota: fetch failed",
        "Internal error: monthly quota exhausted: ECONNRESET",
    ] {
        assert_suspend_rejects_terminal_failure(error_message).await;
    }
}

async fn assert_suspend_rejects_terminal_failure(error_message: &str) {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let services = services.with_suspend_tracker(std::sync::Arc::new(FakeSuspend(Some(
        Duration::from_secs(120),
    ))));
    let (conn, mut note_rx, _agent) =
        connect_with_prompt_rpc_error(vec![suspend_chunk("partial ")], error_message);
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let err = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect_err("a terminal rejection fails the turn");
    assert!(
        matches!(
            &err,
            intent_core::Error::Internal(msg) if msg.starts_with("session/prompt failed:")
        ),
        "a non-transient error keeps the ordinary wrapper even during suspend: {err}"
    );

    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    assert!(
        events.iter().any(|e| e.event_type == "agent:failed"),
        "a non-transient error surfaces agent:failed even during suspend"
    );
    let interrupted = bus.store().list_interrupted_agents().await.unwrap();
    assert!(
        interrupted.is_empty(),
        "no interrupted_agent row for a non-transient error"
    );
}

#[intent_test_macros::daemon_test]
async fn suspend_late_enrollment_persists_after_early_close() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let bus = EventBus::new(store.clone());
    let services = Services::new_with_file_secrets(
        store.clone(),
        intent_core::FileSecretStore::with_path(tmp.path.with_extension("secrets")),
    )
    .with_event_bus(bus.clone());
    let workspace_id = WorkspaceId::from("late-suspend-workspace");
    let agent_id = AgentId::from("late-suspend-agent");
    store
        .insert_workspace(&workspace(&workspace_id))
        .await
        .unwrap();
    store
        .insert_agent_session(&new_session(&agent_id, &workspace_id))
        .await
        .unwrap();
    store
        .set_acp_session_id(&workspace_id, &agent_id, ACP_SID)
        .await
        .unwrap();
    services.begin_settings_shutdown();
    let _ = services
        .enroll_suspend_interrupted_turn(
            &agent_id,
            &workspace_id,
            uuid::Uuid::new_v4().to_string(),
            now_iso(),
            vec![json!({"type":"text","text":"retained partial"})],
            super::ToolTallyCell::default(),
            None,
            intent_acp::AcpError::Transport("Connection reset by peer".into()),
        )
        .await;
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        services.shutdown_store_writers(),
    )
    .await
    .unwrap();
    bus.shutdown().await.unwrap();
    store.close().await;
    let reopened = Store::open(&tmp.path).await.unwrap();
    let row = reopened
        .get_interrupted_agent(&agent_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.reason.as_deref(), Some("system_suspend"));
    let messages = reopened.get_agent_messages(&agent_id, None).await.unwrap();
    assert!(messages
        .iter()
        .any(|message| message.content.to_string().contains("retained partial")));
    assert!(!messages.iter().any(|message| message.role == "user"));
    let events = reopened
        .query_events(&intent_store::EventQuery::default())
        .await
        .unwrap();
    assert!(!events
        .iter()
        .any(|event| event.event_type == "agent:failed"));
    assert!(events
        .iter()
        .any(|event| event.event_type == "agent:stream:end"
            && event.data["stopReason"] == "interrupted"));
    reopened.close().await;
}

/// Task D end-to-end: a turn ENROLLED by Task C's classifier (a suspend-
/// overlapping transient disconnect via the real `run_prompt_turn` path) is
/// resumed by the wake-triggered sweep. The enrolled row is tagged
/// `system_suspend`, the sweep resumes exactly it, and its atomic claim leaves
/// the row resolved (no longer pending).
#[intent_test_macros::daemon_test]
async fn wake_resume_resumes_turn_enrolled_by_suspend_classifier() {
    for error_message in SUSPEND_TRANSIENT_ERRORS {
        assert_wake_resumes_enrolled_turn(error_message).await;
    }
}

async fn assert_wake_resumes_enrolled_turn(error_message: &str) {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let services = services.with_suspend_tracker(std::sync::Arc::new(FakeSuspend(Some(
        Duration::from_secs(120),
    ))));

    // A transient failure overlapping a suspend enrolls the turn.
    let (conn, mut note_rx, _agent) =
        connect_with_prompt_rpc_error(vec![suspend_chunk("partial ")], error_message);
    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect_err("suspend-overlapping transient failure returns the interrupt marker");

    // The enrolled row carries the system_suspend reason (only these auto-resume).
    let row = bus
        .store()
        .get_interrupted_agent(&agent_id)
        .await
        .unwrap()
        .expect("interrupted_agent row enrolled");
    assert_eq!(row.reason.as_deref(), Some("system_suspend"));

    // The mid-turn session had an open ACP session id (required to reload).
    bus.store()
        .set_acp_session_id(&workspace_id, &agent_id, ACP_SID)
        .await
        .expect("mark session resumable");

    // Simulated host wake: the sweep resumes the enrolled row.
    let resumed = services.resume_suspend_interrupted_agents().await;
    assert_eq!(resumed, 1, "the enrolled suspend turn is resumed on wake");
    assert!(
        bus.store()
            .get_interrupted_agent(&agent_id)
            .await
            .unwrap()
            .is_none(),
        "the enrolled row is claimed and resolved by the wake sweep"
    );
}

/// Finding 2 (late-enrollment self-heal): a row enrolled AFTER the one-shot wake
/// sweep must not stay stranded until the next host wake. Enrollment fires a
/// gated, debounced resume directly, so WITHOUT any wake broadcast (the test
/// never calls `resume_suspend_interrupted_agents`) the enrolled row still
/// resolves on its own. The `INTENTD_WAKE_RESUME_SELF_HEAL_MS` seam compresses
/// the debounce so the test need not wait the production window.
#[tokio::test]
async fn suspend_enrollment_self_heals_resume_without_wake_broadcast() {
    // Compress the self-heal debounce for the test (guard restores the env).
    let _env = EnvGuard::set_all(&[("INTENTD_WAKE_RESUME_SELF_HEAL_MS", "50")]);

    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let services = services.with_suspend_tracker(std::sync::Arc::new(FakeSuspend(Some(
        Duration::from_secs(120),
    ))));

    // The mid-turn session had an open ACP session id (required for the
    // self-heal sweep to consider the row resumable). Set it BEFORE the turn so
    // the debounced resume — which may fire moments after enrollment — sees it.
    bus.store()
        .set_acp_session_id(&workspace_id, &agent_id, ACP_SID)
        .await
        .expect("mark session resumable");

    // A transient disconnect overlapping a suspend enrolls the turn AND schedules
    // the self-heal resume.
    let (conn, mut note_rx, _agent) =
        connect_with_prompt_rpc_error(vec![suspend_chunk("partial ")], "Connection reset by peer");
    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect_err("suspend-overlapping transient failure returns the interrupt marker");

    // The row is enrolled and (initially) pending — the wake broadcast has NOT run.
    let row = bus
        .store()
        .get_interrupted_agent(&agent_id)
        .await
        .unwrap()
        .expect("interrupted_agent row enrolled");
    assert_eq!(row.reason.as_deref(), Some("system_suspend"));

    // Poll: the enrollment-driven self-heal resumes the row on its own, with no
    // call to `resume_suspend_interrupted_agents` from the test.
    let mut resolved = false;
    for _ in 0..40 {
        if bus
            .store()
            .get_interrupted_agent(&agent_id)
            .await
            .unwrap()
            .is_none()
        {
            resolved = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        resolved,
        "the row enrolled after the sweep still resumes via the enrollment self-heal (no wake broadcast)"
    );
}

/// Warn-and-continue (idle timeout, silent turn): a prompt that goes the
/// whole idle window with zero `session/update` traffic resolves with the
/// idle-timeout error under the ORDINARY wrapper (no streamed-output suffix),
/// emits a normal `agent:stream:end`, and SUPPRESSES `agent:failed` +
/// `agent:idle` — the turn worker owns the warn/terminal decision.
#[tokio::test]
async fn idle_timeout_silent_turn_suppresses_agent_failed() {
    let _env = EnvGuard::set_all(&[("INTENTD_PROMPT_IDLE_TIMEOUT_MS", "100")]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    // The silent mock streams NOTHING and never resolves the prompt.
    let (conn, mut note_rx, _agent) = connect_silent(Vec::new());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let err = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            Some("turn-idle-1"),
        )
        .await
        .expect_err("idle timeout fails the turn");
    let intent_core::Error::Internal(msg) = &err else {
        panic!("Internal error expected: {err}");
    };
    assert!(
        msg.starts_with("session/prompt failed: session/prompt idle timeout"),
        "idle timeout keeps the ordinary wrapper: {msg}"
    );
    assert!(
        !msg.ends_with(crate::agent_session::PROMPT_IDLE_TIMEOUT_STREAMED_SUFFIX),
        "a silent turn carries no streamed-output suffix: {msg}"
    );

    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    assert_eq!(
        types,
        vec!["agent:stream:status", "agent:stream:end"],
        "normal stream:end, no agent:failed / agent:idle on idle timeout"
    );
    // The stream:end is the NORMAL turn close (turn correlation intact, no
    // messageId since nothing streamed).
    let end = events
        .iter()
        .find(|e| e.event_type == "agent:stream:end")
        .unwrap();
    assert_eq!(end.data["turnId"], json!("turn-idle-1"));
    assert!(end.data.get("messageId").is_none());
    // Nothing streamed → no assistant row persisted.
    assert!(
        bus.store()
            .get_agent_messages(&agent_id, None)
            .await
            .unwrap()
            .is_empty(),
        "no transcript row for a fully silent timed-out turn"
    );
}

/// Warn-and-continue (idle timeout after streamed output): the partial
/// assistant row is flushed to the transcript, the normal `agent:stream:end`
/// carries its `messageId`, `agent:failed` stays suppressed, and the wrapped
/// error carries the streamed-output suffix (the worker restarts its
/// consecutive-timeout counter on it).
#[tokio::test]
async fn idle_timeout_after_output_flushes_partial_and_marks_streamed() {
    let _env = EnvGuard::set_all(&[("INTENTD_PROMPT_IDLE_TIMEOUT_MS", "100")]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let chunk = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "partial work" } }
        }
    })
    .to_string();
    let (conn, mut note_rx, _agent) = connect_silent(vec![chunk]);
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let err = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect_err("idle timeout fails the turn");
    let intent_core::Error::Internal(msg) = &err else {
        panic!("Internal error expected: {err}");
    };
    assert!(
        msg.starts_with("session/prompt failed: session/prompt idle timeout"),
        "idle timeout keeps the ordinary wrapper: {msg}"
    );
    assert!(
        msg.ends_with(crate::agent_session::PROMPT_IDLE_TIMEOUT_STREAMED_SUFFIX),
        "streamed output stamps the activity suffix: {msg}"
    );

    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    assert_eq!(
        types,
        vec![
            "agent:stream:status",
            "chat:stream:delta",
            "agent:stream:activity",
            "agent:message",
            "agent:last-message",
            "agent:stream:end"
        ],
        "partial streams, persisted-row event pair on the flush, normal stream:end, no agent:failed / agent:idle"
    );
    // The partial persists as the turn's assistant row (interrupt-flush
    // semantics) and the stream:end advertises it.
    let messages = bus
        .store()
        .get_agent_messages(&agent_id, None)
        .await
        .unwrap();
    assert_eq!(messages.len(), 1, "partial output persisted");
    assert_eq!(messages[0].role, "assistant");
    assert_eq!(messages[0].content[0]["text"], json!("partial work"));
    let end = events
        .iter()
        .find(|e| e.event_type == "agent:stream:end")
        .unwrap();
    assert_eq!(end.data["messageId"], json!(messages[0].id));
}

/// Warn-and-continue (idle timeout after an UNMAPPED update): a
/// `session/update` variant with no canonical turn mapping (here a plan
/// update — same class as mode/commands) still reset the idle timer, so it
/// counts as intervening activity: the wrapped error carries the
/// streamed-output suffix even though nothing was applied to the transcript.
#[tokio::test]
async fn idle_timeout_after_unmapped_update_marks_streamed() {
    let _env = EnvGuard::set_all(&[("INTENTD_PROMPT_IDLE_TIMEOUT_MS", "100")]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let plan = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "plan", "entries": [] }
        }
    })
    .to_string();
    let (conn, mut note_rx, _agent) = connect_silent(vec![plan]);
    let _sub = bus.subscribe(SubscriptionFilter::default());

    let err = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect_err("idle timeout fails the turn");
    let intent_core::Error::Internal(msg) = &err else {
        panic!("Internal error expected: {err}");
    };
    assert!(
        msg.starts_with("session/prompt failed: session/prompt idle timeout"),
        "idle timeout keeps the ordinary wrapper: {msg}"
    );
    assert!(
        msg.ends_with(crate::agent_session::PROMPT_IDLE_TIMEOUT_STREAMED_SUFFIX),
        "an unmapped update still stamps the activity suffix: {msg}"
    );
    // Nothing mapped → no assistant row persisted.
    assert!(
        bus.store()
            .get_agent_messages(&agent_id, None)
            .await
            .unwrap()
            .is_empty(),
        "no transcript row when only unmapped updates arrived"
    );
}

/// Mock agent for the mid-turn stall tests (intent-hq/monorepo#3402):
/// `session/prompt` first goes SILENT (no updates, response held) until
/// `release_stream` fires, then streams `updates`, then goes silent again
/// until `release_end` fires, then resolves `end_turn`. The two silent
/// windows in one turn let a test drive stall → resume → re-armed stall
/// deterministically (each release is sent only after the corresponding
/// status event was observed on the bus).
fn spawn_two_silence_mock_agent<R, W>(
    read: R,
    write: W,
    updates: Vec<String>,
    release_stream: tokio::sync::oneshot::Receiver<()>,
    release_end: tokio::sync::oneshot::Receiver<()>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        let mut releases = Some((release_stream, release_end));
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            if method == "session/prompt" {
                if let Some((release_stream, release_end)) = releases.take() {
                    let _ = release_stream.await;
                    for note in &updates {
                        write
                            .write_all(format!("{note}\n").as_bytes())
                            .await
                            .unwrap();
                    }
                    write.flush().await.unwrap();
                    let _ = release_end.await;
                }
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                "session/prompt" => json!({ "stopReason": "end_turn" }),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    })
}

/// [`connect`] against the two-silence mock above, returning both release
/// senders alongside the usual harness.
fn connect_two_silence(
    updates: Vec<String>,
) -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (release_stream_tx, release_stream_rx) = tokio::sync::oneshot::channel();
    let (release_end_tx, release_end_rx) = tokio::sync::oneshot::channel();
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let agent = spawn_two_silence_mock_agent(
        c2a_agent,
        a2c_agent,
        updates,
        release_stream_rx,
        release_end_rx,
    );
    let (note_tx, note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    (conn, note_rx, agent, release_stream_tx, release_end_tx)
}

/// Drain the subscription until an `agent:stream:status` event with `phase`
/// appears at or past `*cursor`, appending every received batch to `events`
/// and advancing the cursor past the match.
async fn wait_for_status_phase(
    sub: &mut crate::events::Subscription,
    events: &mut Vec<Event>,
    cursor: &mut usize,
    phase: &str,
) {
    loop {
        while *cursor < events.len() {
            let event = &events[*cursor];
            *cursor += 1;
            if event.event_type == "agent:stream:status" && event.data["phase"] == json!(phase) {
                return;
            }
        }
        events.extend(
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                sub.recv(),
            )
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for status phase {phase:?}"))
            .expect("subscription open"),
        );
    }
}

/// Drain the subscription until an event of `event_type` appears at or past
/// `*cursor`, appending every received batch to `events` and advancing the
/// cursor past the match.
async fn wait_for_event_type(
    sub: &mut crate::events::Subscription,
    events: &mut Vec<Event>,
    cursor: &mut usize,
    event_type: &str,
) {
    loop {
        while *cursor < events.len() {
            let event = &events[*cursor];
            *cursor += 1;
            if event.event_type == event_type {
                return;
            }
        }
        events.extend(
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                sub.recv(),
            )
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for event {event_type:?}"))
            .expect("subscription open"),
        );
    }
}

/// Mid-turn stall detection (intent-hq/monorepo#3402): a silence past the
/// (lowered) threshold emits exactly ONE advisory `stalled` status carrying
/// `silentMs`, the next `session/update` emits `resumed` and re-arms the
/// detector, and a second silence in the SAME turn reports again — all while
/// the turn still resolves normally with `end_turn`.
#[tokio::test]
async fn mid_turn_stall_emits_stalled_then_resumed_and_rearms() {
    let _env = EnvGuard::set_all(&[("INTENTD_STREAM_STALL_MS", "50")]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let chunk = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "back to work" } }
        }
    })
    .to_string();
    let (conn, mut note_rx, _agent, release_stream, release_end) = connect_two_silence(vec![chunk]);
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let turn = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        let workspace_id = workspace_id.clone();
        tokio::spawn(async move {
            services
                .run_connection_prompt_turn(
                    &conn,
                    &mut note_rx,
                    &agent_id,
                    &workspace_id,
                    ACP_SID,
                    vec![text_block("hi")],
                    Some("turn-stall-1"),
                )
                .await
        })
    };

    let mut events = Vec::new();
    let mut cursor = 0;
    // First silent window crosses the 50ms threshold → one stalled status.
    wait_for_status_phase(&mut sub, &mut events, &mut cursor, "stalled").await;
    // Release the update burst: the next notification emits resumed.
    release_stream.send(()).expect("mock alive");
    wait_for_status_phase(&mut sub, &mut events, &mut cursor, "resumed").await;
    // The detector re-armed: the second silent window stalls again.
    wait_for_status_phase(&mut sub, &mut events, &mut cursor, "stalled").await;
    // Release the held response: the turn still resolves normally.
    release_end.send(()).expect("mock alive");
    let stop = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        turn,
    )
    .await
    .expect("turn completes")
    .expect("worker task")
    .expect("stalls never fail the turn");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }

    let statuses: Vec<&Event> = events
        .iter()
        .filter(|e| e.event_type == "agent:stream:status")
        .collect();
    let phases: Vec<&str> = statuses
        .iter()
        .map(|e| e.data["phase"].as_str().unwrap())
        .collect();
    assert_eq!(
        phases,
        vec!["prompt", "stalled", "resumed", "stalled"],
        "one stalled per silent window, one resumed between, no duplicates"
    );
    let first_stall = statuses[1];
    assert_eq!(first_stall.data["level"], json!("warn"));
    assert_eq!(first_stall.data["agentId"], json!(agent_id.0));
    let silent_ms = first_stall.data["silentMs"].as_u64().expect("silentMs");
    assert!(silent_ms >= 50, "measured silence at emission: {silent_ms}");
    assert_eq!(
        first_stall.data["message"],
        json!(format!("No model activity for {}s", silent_ms / 1000))
    );
    assert_eq!(statuses[2].data["level"], json!("info"));
    assert_eq!(
        statuses[2].data["message"],
        json!("Stream activity resumed")
    );
    assert!(
        statuses[2].data.get("silentMs").is_none(),
        "resumed carries no silentMs"
    );
    // The stream:end still closes the turn normally after two stalls.
    assert!(
        events.iter().any(|e| e.event_type == "agent:stream:end"),
        "normal terminal stream:end"
    );
}

/// Mock agent for the drained-`resumed` regression below: `session/prompt`
/// goes SILENT (stall fires) until `release_error` fires, then resolves the
/// prompt with a transient-classified JSON-RPC error, waits 100ms (long
/// enough for the daemon to settle into its retry backoff, far shorter than
/// the 1s backoff), and only THEN streams `update` — so the note is
/// guaranteed to be picked up by a buffered `try_recv` drain, never by the
/// select-loop arm. Returns the `session/prompt` dispatch counter alongside
/// the task handle (a second prompt is counted but never answered).
fn spawn_stall_then_error_then_update_mock_agent<R, W>(
    read: R,
    write: W,
    update: String,
    release_error: tokio::sync::oneshot::Receiver<()>,
) -> (JoinHandle<()>, Arc<AtomicUsize>)
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let prompt_calls = Arc::new(AtomicUsize::new(0));
    let counter = prompt_calls.clone();
    let handle = tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        let mut release = Some(release_error);
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            if method == "session/prompt" {
                counter.fetch_add(1, Ordering::SeqCst);
                if let Some(release_error) = release.take() {
                    let _ = release_error.await;
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32603, "message": FETCH_EPIPE_UNAVAILABLE },
                    });
                    write
                        .write_all(format!("{resp}\n").as_bytes())
                        .await
                        .unwrap();
                    write.flush().await.unwrap();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    write
                        .write_all(format!("{update}\n").as_bytes())
                        .await
                        .unwrap();
                    write.flush().await.unwrap();
                }
                continue;
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    });
    (handle, prompt_calls)
}

/// Regression (PR #1462 review): `resumed` must be emitted even when the
/// stalled turn's next `session/update` is observed by a buffered `try_recv`
/// drain instead of the select-loop arm. Deterministic drain-path shape: the
/// stall fires, the attempt then fails with a transient-classified error
/// (arming the monorepo#3007 retry backoff with nothing buffered), and the
/// update lands mid-backoff — the post-backoff drain must clear the stall and
/// publish `resumed` before the turn settles, so subscribers never see
/// `stalled` as the turn's last word despite stream activity.
#[tokio::test]
async fn buffered_update_drained_after_stall_still_emits_resumed() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS", "1000"),
    ]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let chunk = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "buffered while backing off" } }
        }
    })
    .to_string();
    let (release_error_tx, release_error_rx) = tokio::sync::oneshot::channel();
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let (_agent, _prompt_calls) = spawn_stall_then_error_then_update_mock_agent(
        c2a_agent,
        a2c_agent,
        chunk,
        release_error_rx,
    );
    let (note_tx, mut note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let turn = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        let workspace_id = workspace_id.clone();
        tokio::spawn(async move {
            services
                .run_connection_prompt_turn(
                    &conn,
                    &mut note_rx,
                    &agent_id,
                    &workspace_id,
                    ACP_SID,
                    vec![text_block("hi")],
                    Some("turn-stall-drain"),
                )
                .await
        })
    };

    let mut events = Vec::new();
    let mut cursor = 0;
    // The silent window crosses the 50ms threshold → one stalled status.
    wait_for_status_phase(&mut sub, &mut events, &mut cursor, "stalled").await;
    // Fail the attempt: transient error now, update 100ms into the 1s
    // backoff. The update flips any_update_received in the backoff drain,
    // abandoning the retry, so the turn settles with the attempt's error.
    release_error_tx.send(()).expect("mock alive");
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        turn,
    )
    .await
    .expect("turn settles")
    .expect("worker task")
    .expect_err("abandoned retry surfaces the attempt's error");
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }

    let phases: Vec<&str> = events
        .iter()
        .filter(|e| e.event_type == "agent:stream:status")
        .map(|e| e.data["phase"].as_str().unwrap())
        .collect();
    assert_eq!(
        phases,
        vec!["prompt", "stalled", "resumed"],
        "the drained buffered update still clears the stall with a resumed"
    );
}

/// A turn whose silences never reach the stall threshold emits NO
/// stalled/resumed statuses — the only `agent:stream:status` is the
/// turn-startup "prompt" hint.
#[tokio::test]
async fn sub_threshold_turn_emits_no_stall_status() {
    let _env = EnvGuard::set_all(&[("INTENTD_STREAM_STALL_MS", "60000")]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect();
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect("turn ok");

    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let phases: Vec<&str> = events
        .iter()
        .filter(|e| e.event_type == "agent:stream:status")
        .map(|e| e.data["phase"].as_str().unwrap())
        .collect();
    assert_eq!(phases, vec!["prompt"], "no stall statuses under threshold");
}

/// Mock agent for the tool-call-aware stall tests (intent-hq/monorepo#3466):
/// `session/prompt` immediately streams `open_updates` (a `tool_call` start),
/// goes SILENT (response held) until `release_close` fires, streams
/// `close_updates` (the terminal `tool_call_update`, when any), goes silent
/// again until `release_end` fires, then resolves `end_turn`.
fn spawn_tool_silence_mock_agent<R, W>(
    read: R,
    write: W,
    open_updates: Vec<String>,
    close_updates: Vec<String>,
    release_close: tokio::sync::oneshot::Receiver<()>,
    release_end: tokio::sync::oneshot::Receiver<()>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        let mut releases = Some((release_close, release_end));
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            if method == "session/prompt" {
                if let Some((release_close, release_end)) = releases.take() {
                    for note in &open_updates {
                        write
                            .write_all(format!("{note}\n").as_bytes())
                            .await
                            .unwrap();
                    }
                    write.flush().await.unwrap();
                    let _ = release_close.await;
                    for note in &close_updates {
                        write
                            .write_all(format!("{note}\n").as_bytes())
                            .await
                            .unwrap();
                    }
                    write.flush().await.unwrap();
                    let _ = release_end.await;
                }
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                "session/prompt" => json!({ "stopReason": "end_turn" }),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    })
}

/// [`connect`] against the tool-silence mock above, returning both release
/// senders alongside the usual harness.
fn connect_tool_silence(
    open_updates: Vec<String>,
    close_updates: Vec<String>,
) -> (
    Connection,
    mpsc::UnboundedReceiver<IncomingNotification>,
    JoinHandle<()>,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (release_close_tx, release_close_rx) = tokio::sync::oneshot::channel();
    let (release_end_tx, release_end_rx) = tokio::sync::oneshot::channel();
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let agent = spawn_tool_silence_mock_agent(
        c2a_agent,
        a2c_agent,
        open_updates,
        close_updates,
        release_close_rx,
        release_end_rx,
    );
    let (note_tx, note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    (conn, note_rx, agent, release_close_tx, release_end_tx)
}

/// The `tool_call` (started) update the tool-aware stall tests open with.
fn tool_stall_tool_call() -> String {
    json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": "Run tests", "kind": "execute", "status": "in_progress",
                "rawInput": { "path": "." } }
        }
    })
    .to_string()
}

/// Tool-call-aware stall suppression (intent-hq/monorepo#3466): silence past
/// the (lowered) threshold while a tool call is IN FLIGHT emits NO `stalled`
/// advisory — a long tool run is expected silence, not a stall. Once the
/// terminal `tool_call_update` closes the call, renewed silence past the
/// threshold stalls again.
#[tokio::test]
async fn tool_call_in_flight_suppresses_stall_until_closed() {
    let _env = EnvGuard::set_all(&[("INTENTD_STREAM_STALL_MS", "50")]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let tool_done = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed", "rawOutput": { "summary": "12 passed" } }
        }
    })
    .to_string();
    let (conn, mut note_rx, _agent, release_close, release_end) =
        connect_tool_silence(vec![tool_stall_tool_call()], vec![tool_done]);
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let turn = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        let workspace_id = workspace_id.clone();
        tokio::spawn(async move {
            services
                .run_connection_prompt_turn(
                    &conn,
                    &mut note_rx,
                    &agent_id,
                    &workspace_id,
                    ACP_SID,
                    vec![text_block("hi")],
                    Some("turn-tool-stall"),
                )
                .await
        })
    };

    let mut events = Vec::new();
    let mut cursor = 0;
    // The tool_call was routed — the call is in flight from here on.
    wait_for_event_type(&mut sub, &mut events, &mut cursor, "agent:tool:call").await;
    // Silence far past the 50ms threshold with the tool open: suppressed.
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Close the tool call; the renewed silence past the threshold stalls.
    release_close.send(()).expect("mock alive");
    wait_for_status_phase(&mut sub, &mut events, &mut cursor, "stalled").await;
    // Release the held response: the turn still resolves normally.
    release_end.send(()).expect("mock alive");
    let stop = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        turn,
    )
    .await
    .expect("turn completes")
    .expect("worker task")
    .expect("stalls never fail the turn");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }

    let phases: Vec<&str> = events
        .iter()
        .filter(|e| e.event_type == "agent:stream:status")
        .map(|e| e.data["phase"].as_str().unwrap())
        .collect();
    assert_eq!(
        phases,
        vec!["prompt", "stalled"],
        "no stalled while the tool call was in flight; one after it closed"
    );
}

/// Suppression below the ceiling (intent-hq/monorepo#3466): a tool call that
/// never closes keeps the stall advisory suppressed while the silence stays
/// below the open-tool ceiling ([`open_tool_call_stall_ms`], pinned far above
/// this test's silence) — a long tool run is expected silence — and the turn
/// still resolves normally.
#[tokio::test]
async fn unclosed_tool_call_below_ceiling_emits_no_stalled() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_OPEN_TOOL_CALL_STALL_MS", "60000"),
    ]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent, release_close, release_end) =
        connect_tool_silence(vec![tool_stall_tool_call()], Vec::new());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let turn = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        let workspace_id = workspace_id.clone();
        tokio::spawn(async move {
            services
                .run_connection_prompt_turn(
                    &conn,
                    &mut note_rx,
                    &agent_id,
                    &workspace_id,
                    ACP_SID,
                    vec![text_block("hi")],
                    Some("turn-tool-hung"),
                )
                .await
        })
    };

    let mut events = Vec::new();
    let mut cursor = 0;
    // The tool_call was routed — the call is in flight from here on.
    wait_for_event_type(&mut sub, &mut events, &mut cursor, "agent:tool:call").await;
    // Silence far past the 50ms threshold with the tool still open.
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Resolve the turn without ever closing the tool call.
    release_close.send(()).expect("mock alive");
    release_end.send(()).expect("mock alive");
    let stop = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        turn,
    )
    .await
    .expect("turn completes")
    .expect("worker task")
    .expect("suppression never fails the turn");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }

    let phases: Vec<&str> = events
        .iter()
        .filter(|e| e.event_type == "agent:stream:status")
        .map(|e| e.data["phase"].as_str().unwrap())
        .collect();
    assert_eq!(
        phases,
        vec!["prompt"],
        "an open tool call suppresses the stall advisory below the ceiling"
    );
}

/// Regression for intent-hq/intent#5395 (the opencode/grok "stalls while
/// Thinking after the first tool calls" signature): a `tool_call` whose
/// terminal `tool_call_update` never arrives must NOT suppress the stall
/// advisory indefinitely. Once the silence crosses the open-tool ceiling
/// (`INTENTD_OPEN_TOOL_CALL_STALL_MS`, lowered here) the `stalled` advisory
/// fires with the tool still open, carrying the real `silentMs`; the ceiling
/// is advisory only, so the turn still resolves normally when released.
#[tokio::test]
async fn unclosed_tool_call_past_ceiling_emits_stalled() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_OPEN_TOOL_CALL_STALL_MS", "150"),
    ]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent, release_close, release_end) =
        connect_tool_silence(vec![tool_stall_tool_call()], Vec::new());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let turn = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        let workspace_id = workspace_id.clone();
        tokio::spawn(async move {
            services
                .run_connection_prompt_turn(
                    &conn,
                    &mut note_rx,
                    &agent_id,
                    &workspace_id,
                    ACP_SID,
                    vec![text_block("hi")],
                    Some("turn-tool-hung-ceiling"),
                )
                .await
        })
    };

    let mut events = Vec::new();
    let mut cursor = 0;
    wait_for_event_type(&mut sub, &mut events, &mut cursor, "agent:tool:call").await;
    // The tool call is never closed: the advisory must still fire once the
    // silence crosses the 150ms ceiling (RED at the parent SHA: the open call
    // suppressed it for the entire silence and this wait timed out).
    wait_for_status_phase(&mut sub, &mut events, &mut cursor, "stalled").await;
    let stalled = events
        .iter()
        .find(|e| e.event_type == "agent:stream:status" && e.data["phase"] == json!("stalled"))
        .expect("stalled status captured");
    assert!(
        stalled.data["silentMs"].as_u64().unwrap() >= 150,
        "silentMs reflects the ceiling, not the tool-free threshold: {:?}",
        stalled.data
    );
    // Advisory only: releasing the held response resolves the turn normally.
    release_close.send(()).expect("mock alive");
    release_end.send(()).expect("mock alive");
    let stop = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        turn,
    )
    .await
    .expect("turn completes")
    .expect("worker task")
    .expect("the ceiling advisory never fails the turn");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let phases: Vec<&str> = events
        .iter()
        .filter(|e| e.event_type == "agent:stream:status")
        .map(|e| e.data["phase"].as_str().unwrap())
        .collect();
    assert_eq!(
        phases,
        vec!["prompt", "stalled"],
        "exactly one stalled advisory past the open-tool ceiling"
    );
    assert!(
        !events.iter().any(|e| e.event_type == "agent:failed"),
        "the open-tool ceiling is advisory: no terminal failure"
    );
}

/// Regression for intent-hq/intent#5395 (open-tool terminal half — the exact
/// reported signature): a `tool_call` whose completion the adapter lost stays
/// open with NO `session/update` of any kind. Past the open-tool advisory the
/// `stalled` advisory fires; past `INTENTD_OPEN_TOOL_CALL_TERMINAL_MS` the
/// turn ENDS with the distinct provider-stall error naming the hung tool call
/// (id + title), takes the ordinary terminal path (`status = error`, context
/// stashed, `agent:failed`) and raises the blocker attention request —
/// `stalled` → `agent:attention-requested` → `agent:failed` — instead of
/// sitting on the ~2 h idle-timeout redrive path. The tool-free terminal
/// threshold is pinned BELOW the open-tool one and does not fire early: the
/// turn survives past it while the tool is open. RED at the parent SHA: the
/// turn never settled (idle timeout left at its 30-minute default).
#[tokio::test]
async fn open_tool_call_silence_past_terminal_threshold_fails_turn_and_raises_attention() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_OPEN_TOOL_CALL_STALL_MS", "100"),
        ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "150"),
        ("INTENTD_OPEN_TOOL_CALL_TERMINAL_MS", "600"),
    ]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let parent_id = AgentId::from("parent-tool-stall");
    services
        .store
        .insert_agent_session(&new_session(&parent_id, &workspace_id))
        .await
        .expect("insert parent session");
    let mut child = new_session(&agent_id, &workspace_id);
    child.parent_agent_id = Some(parent_id.clone());
    services
        .store
        .update_agent_session(&workspace_id, &child)
        .await
        .expect("link child to parent");
    services.set_test_busy(&agent_id, true);
    // The tool_call opens and nothing ever closes it (both releases held for
    // the whole test; the mock keeps its pipes open).
    let (conn, mut note_rx, _agent, _release_close, _release_end) =
        connect_tool_silence(vec![tool_stall_tool_call()], Vec::new());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let started = std::time::Instant::now();
    let err = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            Some("turn-tool-hung-terminal"),
        ),
    )
    .await
    .expect("an open-tool provider stall ends the turn well before the idle timeout")
    .expect_err("the open-tool provider stall fails the turn");
    assert!(
        started.elapsed() >= Duration::from_millis(600),
        "the tool-free terminal threshold (150ms) must not fire while a tool call is open: \
         settled after {:?}",
        started.elapsed()
    );
    let intent_core::Error::Internal(msg) = &err else {
        panic!("Internal error expected: {err}");
    };
    assert!(
        msg.starts_with(&format!(
            "session/prompt failed: {}",
            intent_acp::PROVIDER_STALL_PREFIX
        )),
        "distinct provider-stall error under the ordinary terminal wrapper: {msg}"
    );
    assert!(
        msg.contains("tool call t1 (") && msg.contains("Run tests") && msg.contains("still open"),
        "error names the hung tool call id and title: {msg}"
    );
    assert!(
        !msg.contains(intent_acp::PROMPT_IDLE_TIMEOUT_PREFIX),
        "{msg}"
    );

    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.status, AgentStatus::Error);
    assert!(
        services.take_pending_terminal_error(&agent_id).is_some(),
        "terminal context stashed for the worker"
    );
    assert_eq!(stored.attention_request_kind.as_deref(), Some("blocker"));
    let reason = stored
        .attention_request_reason
        .as_deref()
        .expect("attention reason recorded");
    assert!(
        reason.contains("provider stall")
            && reason.contains("t1 (")
            && reason.contains("still open"),
        "reason names the stall and the hung tool call: {reason}"
    );
    let parent = services
        .store
        .get_agent_session_with_transcript(&parent_id)
        .await
        .unwrap();
    assert_eq!(
        parent.messages.len(),
        1,
        "one direct attention wake to the parent"
    );

    let mut events: Vec<Event> = Vec::new();
    while !events.iter().any(|e| e.event_type == "agent:failed") {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    let tool_call_idx = events
        .iter()
        .position(|e| e.event_type == "agent:tool:call")
        .unwrap_or_else(|| panic!("tool call routed: {types:?}"));
    let stalled_idx = events
        .iter()
        .position(|e| e.event_type == "agent:stream:status" && e.data["phase"] == json!("stalled"))
        .unwrap_or_else(|| panic!("stalled advisory precedes the terminal stall: {types:?}"));
    let attention_idx = events
        .iter()
        .position(|e| e.event_type == "agent:attention-requested")
        .unwrap_or_else(|| panic!("agent:attention-requested emitted: {types:?}"));
    let failed_idx = events
        .iter()
        .position(|e| e.event_type == "agent:failed")
        .expect("agent:failed emitted");
    assert!(
        tool_call_idx < stalled_idx && stalled_idx < attention_idx && attention_idx < failed_idx,
        "tool call → stalled → attention → failed: {types:?}"
    );
    assert_eq!(events[attention_idx].data["kind"], json!("blocker"));
    assert!(
        events[failed_idx].data["error"]
            .as_str()
            .unwrap()
            .contains(intent_acp::PROVIDER_STALL_PREFIX),
        "agent:failed names the provider stall: {:?}",
        events[failed_idx].data
    );
    assert_eq!(
        events[failed_idx].data["turnId"],
        json!("turn-tool-hung-terminal")
    );
}

/// The open-tool provider stall embeds the provider-controlled tool id and
/// title in the flattened `session/prompt failed:` wrapper. A hung call whose
/// label mentions "cancelled" must NOT be reclassified as a benign cancel by
/// `agent_manager::prompt_cancellation_error`'s substring heuristic — it
/// would skip Error persistence here and the worker's teardown/requeue. The
/// stall prefix is rejected first, so the terminal semantics hold regardless
/// of the diagnostic label (intent-hq/intent#5395 review).
#[tokio::test]
async fn open_tool_call_stall_with_cancelled_in_label_stays_terminal() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_OPEN_TOOL_CALL_STALL_MS", "100"),
        ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "150"),
        ("INTENTD_OPEN_TOOL_CALL_TERMINAL_MS", "300"),
    ]);
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    services.set_test_busy(&agent_id, true);
    let tool_call = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "cancelled-sweep",
                "title": "Inspect cancelled jobs", "kind": "execute", "status": "in_progress",
                "rawInput": { "command": "jobs" } }
        }
    })
    .to_string();
    let (conn, mut note_rx, _agent, _release_close, _release_end) =
        connect_tool_silence(vec![tool_call], Vec::new());

    let err = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            Some("turn-tool-hung-cancelled-label"),
        ),
    )
    .await
    .expect("the open-tool provider stall ends the turn")
    .expect_err("the open-tool provider stall fails the turn");
    let msg = err.to_string();
    assert!(
        msg.contains("cancelled-sweep") && msg.contains("Inspect cancelled jobs"),
        "precondition: the label reaches the flattened wrapper: {msg}"
    );
    assert!(
        !crate::agent_manager::prompt_cancellation_error(&err),
        "a provider stall is never a benign cancel, whatever the tool label: {msg}"
    );

    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(
        stored.status,
        AgentStatus::Error,
        "Error status persisted despite \"cancelled\" in the tool label"
    );
    assert!(
        services.take_pending_terminal_error(&agent_id).is_some(),
        "terminal context stashed for the worker"
    );
    assert_eq!(stored.attention_request_kind.as_deref(), Some("blocker"));
    assert!(
        stored
            .attention_request_reason
            .as_deref()
            .is_some_and(|r| r.contains("provider stall") && r.contains("cancelled-sweep")),
        "attention reason names the stall and the hung tool call: {:?}",
        stored.attention_request_reason
    );
}

/// Mock agent for the streaming-tool guard: `session/prompt` streams
/// `open_update` (a `tool_call` start), then emits `heartbeat_update` every
/// `every` until `release_end` fires, then streams `close_update` and
/// resolves `end_turn`. Models a legitimately long tool run that keeps
/// reporting progress.
fn spawn_heartbeat_tool_mock_agent<R, W>(
    read: R,
    write: W,
    open_update: String,
    heartbeat_update: String,
    every: Duration,
    close_update: String,
    release_end: tokio::sync::oneshot::Receiver<()>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        let mut release_end = Some(release_end);
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(&line).expect("valid JSON");
            let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            else {
                continue;
            };
            if method == "session/prompt" {
                if let Some(mut release_end) = release_end.take() {
                    write
                        .write_all(format!("{open_update}\n").as_bytes())
                        .await
                        .unwrap();
                    write.flush().await.unwrap();
                    loop {
                        tokio::select! {
                            _ = &mut release_end => break,
                            () = tokio::time::sleep(every) => {
                                write
                                    .write_all(format!("{heartbeat_update}\n").as_bytes())
                                    .await
                                    .unwrap();
                                write.flush().await.unwrap();
                            }
                        }
                    }
                    write
                        .write_all(format!("{close_update}\n").as_bytes())
                        .await
                        .unwrap();
                    write.flush().await.unwrap();
                }
            }
            let result = match method {
                "initialize" => {
                    json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                }
                "session/new" => json!({ "sessionId": ACP_SID }),
                "session/prompt" => json!({ "stopReason": "end_turn" }),
                _ => json!({}),
            };
            let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            write.flush().await.unwrap();
        }
    })
}

/// Guard for the open-tool terminal threshold (intent-hq/intent#5395): a tool
/// call that keeps STREAMING non-terminal `tool_call_update` chunks is not a
/// stall — every update resets the silence clock — so a run lasting far past
/// `INTENTD_OPEN_TOOL_CALL_TERMINAL_MS` (and past every other threshold) is
/// never terminated, emits no `stalled` advisory, raises no attention, and
/// resolves normally once the tool completes.
#[tokio::test]
async fn streaming_tool_call_past_open_tool_terminal_threshold_is_not_terminated() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "300"),
        ("INTENTD_OPEN_TOOL_CALL_STALL_MS", "400"),
        ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "500"),
        ("INTENTD_OPEN_TOOL_CALL_TERMINAL_MS", "600"),
    ]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let heartbeat = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "in_progress" }
        }
    })
    .to_string();
    let tool_done = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "t1",
                "status": "completed", "rawOutput": { "summary": "12 passed" } }
        }
    })
    .to_string();
    let (release_end_tx, release_end_rx) = tokio::sync::oneshot::channel();
    let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
    let _agent = spawn_heartbeat_tool_mock_agent(
        c2a_agent,
        a2c_agent,
        tool_stall_tool_call(),
        heartbeat,
        Duration::from_millis(30),
        tool_done,
        release_end_rx,
    );
    let (note_tx, mut note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let turn = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        let workspace_id = workspace_id.clone();
        tokio::spawn(async move {
            services
                .run_connection_prompt_turn(
                    &conn,
                    &mut note_rx,
                    &agent_id,
                    &workspace_id,
                    ACP_SID,
                    vec![text_block("hi")],
                    Some("turn-tool-streaming"),
                )
                .await
        })
    };

    let mut events = Vec::new();
    let mut cursor = 0;
    wait_for_event_type(&mut sub, &mut events, &mut cursor, "agent:tool:call").await;
    // The tool runs 2.5× past the 600ms open-tool terminal threshold while
    // heart-beating every 30ms.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    release_end_tx.send(()).expect("mock alive");
    let stop = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        turn,
    )
    .await
    .expect("turn completes")
    .expect("worker task")
    .expect("a streaming tool call is never failed as a provider stall");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let phases: Vec<&str> = events
        .iter()
        .filter(|e| e.event_type == "agent:stream:status")
        .map(|e| e.data["phase"].as_str().unwrap())
        .collect();
    assert_eq!(
        phases,
        vec!["prompt"],
        "a streaming tool call is neither stalled nor terminated"
    );
    assert!(!events.iter().any(|e| e.event_type == "agent:failed"));
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert!(
        stored.attention_request_kind.is_none(),
        "no attention raise for a streaming tool call: {:?}",
        stored.attention_request_kind
    );
}

/// Regression for intent-hq/intent#5395 (terminal half): tool-free silence
/// past `INTENTD_PROVIDER_STALL_TERMINAL_MS` ENDS the turn with the distinct
/// provider-stall error instead of waiting for the 30-minute idle timeout's
/// warn-and-continue redrive. The turn takes the ordinary terminal path
/// (`status = error`, terminal context stashed for the worker, `agent:failed`
/// emitted) and raises the intent-hq/intent#5419-style blocker attention
/// request naming the stall — `agent:attention-requested` precedes
/// `agent:failed`, the parent gets the direct wake, and the `stalled`
/// advisory fired first. RED at the parent SHA: the turn never settled
/// (the idle timeout is left at its 30-minute default here).
#[tokio::test]
async fn tool_free_provider_stall_past_terminal_threshold_fails_turn_and_raises_attention() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "200"),
    ]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    // Delegated shape: a parent session whose child is the stalling agent, so
    // the blocker path's direct parent wake has a target.
    let parent_id = AgentId::from("parent-stall");
    services
        .store
        .insert_agent_session(&new_session(&parent_id, &workspace_id))
        .await
        .expect("insert parent session");
    let mut child = new_session(&agent_id, &workspace_id);
    child.parent_agent_id = Some(parent_id.clone());
    services
        .store
        .update_agent_session(&workspace_id, &child)
        .await
        .expect("link child to parent");
    // Production shape: the raise happens INSIDE the live turn, where the
    // manager's busy set defers the surfacing to the turn-end flush.
    services.set_test_busy(&agent_id, true);
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    // The provider streams a little text, then hangs with NO tool call open
    // (the silent mock never resolves the prompt and keeps its pipes open).
    let chunk = |text: &str| {
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": ACP_SID,
                "update": { "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": text } }
            }
        })
        .to_string()
    };
    let (conn, mut note_rx, _agent) = connect_silent(vec![chunk("Thinking "), chunk("hard")]);

    let err = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            Some("turn-provider-stall"),
        ),
    )
    .await
    .expect("a tool-free provider stall ends the turn well before the idle timeout")
    .expect_err("the provider stall fails the turn");
    let intent_core::Error::Internal(msg) = &err else {
        panic!("Internal error expected: {err}");
    };
    assert!(
        msg.starts_with(&format!(
            "session/prompt failed: {}",
            intent_acp::PROVIDER_STALL_PREFIX
        )),
        "distinct provider-stall error under the ordinary terminal wrapper: {msg}"
    );
    assert!(
        !msg.contains(intent_acp::PROMPT_IDLE_TIMEOUT_PREFIX),
        "a provider stall is not an idle timeout (no warn-and-continue): {msg}"
    );

    // Ordinary terminal classification: Error persisted, context stashed.
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.status, AgentStatus::Error);
    assert!(
        services.take_pending_terminal_error(&agent_id).is_some(),
        "terminal context stashed for the worker"
    );
    // Blocker-style attention request naming the stall.
    assert_eq!(
        stored.attention_request_kind.as_deref(),
        Some("blocker"),
        "a terminal provider stall raises a blocker attention request (intent#5395)"
    );
    let reason = stored
        .attention_request_reason
        .as_deref()
        .expect("attention reason recorded");
    assert!(
        reason.contains("provider stall"),
        "reason names the stall: {reason}"
    );
    assert!(
        reason.contains("no tool call in flight"),
        "reason states the tool-free condition: {reason}"
    );
    // Transcript: streamed partial persisted, blocker notice after it.
    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .unwrap();
    assert_eq!(
        messages.len(),
        2,
        "assistant partial + blocker notice: {messages:?}"
    );
    assert_eq!(messages[0].role, "assistant");
    assert_eq!(messages[1].role, "system");
    assert_eq!(
        messages[1].content[0]["meta"]["kind"],
        json!("blocker-report")
    );
    // The parent received the direct blocker wake.
    let parent = services
        .store
        .get_agent_session_with_transcript(&parent_id)
        .await
        .unwrap();
    assert_eq!(
        parent.messages.len(),
        1,
        "one direct attention wake to the parent"
    );
    let wake_text = serde_json::to_string(&parent.messages[0].content).unwrap();
    assert!(
        wake_text.contains("provider stall"),
        "parent wake names the stall: {wake_text}"
    );
    // Event order: stalled advisory → agent:attention-requested → agent:failed.
    let mut events: Vec<Event> = Vec::new();
    while !events.iter().any(|e| e.event_type == "agent:failed") {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    let stalled_idx = events
        .iter()
        .position(|e| e.event_type == "agent:stream:status" && e.data["phase"] == json!("stalled"))
        .unwrap_or_else(|| panic!("stalled advisory precedes the terminal stall: {types:?}"));
    let attention_idx = events
        .iter()
        .position(|e| e.event_type == "agent:attention-requested")
        .unwrap_or_else(|| panic!("agent:attention-requested emitted: {types:?}"));
    let failed_idx = events
        .iter()
        .position(|e| e.event_type == "agent:failed")
        .expect("agent:failed emitted");
    assert!(
        stalled_idx < attention_idx && attention_idx < failed_idx,
        "stalled → attention → failed: {types:?}"
    );
    assert_eq!(events[attention_idx].data["kind"], json!("blocker"));
    assert!(
        events[failed_idx].data["error"]
            .as_str()
            .unwrap()
            .contains(intent_acp::PROVIDER_STALL_PREFIX),
        "agent:failed names the provider stall: {:?}",
        events[failed_idx].data
    );
    assert_eq!(
        events[failed_idx].data["turnId"],
        json!("turn-provider-stall")
    );
    assert!(
        events.iter().any(|e| e.event_type == "agent:stream:end"),
        "terminal stream:end emitted: {types:?}"
    );
}

/// Drive one tool-free provider-stall turn on `agent_id` (intent#5395) so
/// the daemon raises its provider-stall blocker, then return the agent to
/// idle. Callers must hold an `EnvGuard` lowering the stall thresholds.
async fn raise_stall_blocker_via_failed_turn(
    services: &Services,
    agent_id: &AgentId,
    workspace_id: &WorkspaceId,
) {
    services.set_test_busy(agent_id, true);
    let (conn, mut note_rx, _agent) = connect_silent(vec![]);
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            agent_id,
            workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            Some("turn-stall"),
        ),
    )
    .await
    .expect("the provider stall ends the turn")
    .expect_err("the provider stall fails the turn");
    services.set_test_busy(agent_id, false);
    let _ = services.take_pending_terminal_error(agent_id);
    let stored = services
        .store
        .get_agent_session_with_transcript(agent_id)
        .await
        .unwrap();
    assert_eq!(stored.attention_request_kind.as_deref(), Some("blocker"));
    assert!(
        stored
            .attention_request_reason
            .as_deref()
            .is_some_and(|r| r.contains("provider stall")),
        "the stall raised its blocker: {:?}",
        stored.attention_request_reason
    );
}

/// Run one later turn on a fresh mock connection; returns the turn result.
async fn run_follow_up_turn(
    services: &Services,
    agent_id: &AgentId,
    workspace_id: &WorkspaceId,
    connection: (
        Connection,
        mpsc::UnboundedReceiver<IncomingNotification>,
        JoinHandle<()>,
    ),
) -> intent_core::Result<intent_acp::session::StopReason> {
    let (conn, mut note_rx, _agent) = connection;
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        services.run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            agent_id,
            workspace_id,
            ACP_SID,
            vec![text_block("continue")],
            Some("turn-follow-up"),
        ),
    )
    .await
    .expect("the follow-up turn settles")
}

fn attention_cleared_events(events: &[Event], agent_id: &AgentId) -> usize {
    events
        .iter()
        .filter(|e| {
            e.event_type == "agent:updated"
                && e.data["agentId"] == json!(agent_id.0)
                && e.data["attentionRequestCleared"] == json!(true)
        })
        .count()
}

async fn drain_events(sub: &mut crate::events::bus::Subscription) -> Vec<Event> {
    let mut events = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(200)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    events
}

/// Regression for intent-hq/intent#7182: a daemon-raised provider-stall
/// blocker clears when the same agent next completes a turn successfully —
/// an automatic (non-user) turn on a top-level foreground agent, which the
/// turn-begin clear never touches — emitting the usual `agent:updated`
/// `attentionRequestCleared: true` ahead of `agent:idle`. RED at the parent
/// SHA: the blocker stayed pending across the successful turn.
#[tokio::test]
async fn daemon_stall_blocker_clears_after_later_successful_turn() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "200"),
    ]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    raise_stall_blocker_via_failed_turn(&services, &agent_id, &workspace_id).await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    run_follow_up_turn(&services, &agent_id, &workspace_id, connect())
        .await
        .expect("the follow-up turn succeeds");

    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert!(
        stored.attention_request_kind.is_none() && stored.attention_request_reason.is_none(),
        "the stall blocker is cleared after a successful turn: {:?}",
        stored.attention_request_reason
    );
    let events = drain_events(&mut sub).await;
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    assert_eq!(
        attention_cleared_events(&events, &agent_id),
        1,
        "one attentionRequestCleared event: {types:?}"
    );
    let cleared_idx = events
        .iter()
        .position(|e| e.data["attentionRequestCleared"] == json!(true))
        .unwrap();
    let idle_idx = events
        .iter()
        .position(|e| e.event_type == "agent:idle")
        .unwrap_or_else(|| panic!("agent:idle emitted: {types:?}"));
    assert!(cleared_idx < idle_idx, "cleared before idle: {types:?}");

    // A later blocker the agent raises itself is not cleared by the next
    // successful turn.
    services
        .agent_request_attention_op(
            workspace_id.clone(),
            "blocker".into(),
            "agent-owned blocker".into(),
            Some(agent_id.clone()),
        )
        .await
        .unwrap();
    run_follow_up_turn(&services, &agent_id, &workspace_id, connect())
        .await
        .expect("second follow-up succeeds");
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(
        stored.attention_request_reason.as_deref(),
        Some("agent-owned blocker")
    );
}

/// intent-hq/intent#7182: a later FAILED or CANCELLED turn does not clear the
/// daemon stall blocker; only a successful completion does.
#[tokio::test]
async fn daemon_stall_blocker_survives_later_failed_and_cancelled_turns() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "200"),
    ]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    raise_stall_blocker_via_failed_turn(&services, &agent_id, &workspace_id).await;
    let stall_reason = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap()
        .attention_request_reason;
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    run_follow_up_turn(
        &services,
        &agent_id,
        &workspace_id,
        connect_with_prompt_rpc_error(vec![], "provider exploded"),
    )
    .await
    .expect_err("the follow-up turn fails");
    let _ = services.take_pending_terminal_error(&agent_id);
    run_follow_up_turn(
        &services,
        &agent_id,
        &workspace_id,
        connect_with_prompt_result(vec![], json!({ "stopReason": "cancelled" })),
    )
    .await
    .expect("a cancelled turn resolves");

    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.attention_request_kind.as_deref(), Some("blocker"));
    assert_eq!(stored.attention_request_reason, stall_reason);
    let events = drain_events(&mut sub).await;
    assert_eq!(
        attention_cleared_events(&events, &agent_id),
        0,
        "failed/cancelled turns must not clear the stall blocker"
    );

    // The blocker survives the failures: the next successful turn clears it.
    run_follow_up_turn(&services, &agent_id, &workspace_id, connect())
        .await
        .expect("the later turn succeeds");
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert!(stored.attention_request_kind.is_none());
}

/// intent-hq/intent#7182: agent-raised blockers and discussions keep today's
/// clearing rules — a successful turn clears neither, including when the
/// agent's own request replaced a pending daemon stall blocker.
#[tokio::test]
async fn successful_turn_leaves_agent_blockers_and_discussions_pending() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "200"),
    ]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    // Agent-raised blocker with no stall history.
    services
        .agent_request_attention_op(
            workspace_id.clone(),
            "blocker".into(),
            "need credentials".into(),
            Some(agent_id.clone()),
        )
        .await
        .unwrap();
    run_follow_up_turn(&services, &agent_id, &workspace_id, connect())
        .await
        .expect("turn succeeds");
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.attention_request_kind.as_deref(), Some("blocker"));
    assert_eq!(
        stored.attention_request_reason.as_deref(),
        Some("need credentials")
    );

    // A discussion that replaced a daemon stall blocker survives.
    raise_stall_blocker_via_failed_turn(&services, &agent_id, &workspace_id).await;
    services
        .agent_request_attention_op(
            workspace_id.clone(),
            "discussion".into(),
            "which option?".into(),
            Some(agent_id.clone()),
        )
        .await
        .unwrap();
    run_follow_up_turn(&services, &agent_id, &workspace_id, connect())
        .await
        .expect("turn succeeds");
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.attention_request_kind.as_deref(), Some("discussion"));
    assert_eq!(
        stored.attention_request_reason.as_deref(),
        Some("which option?")
    );

    // An agent blocker that replaced a daemon stall blocker survives too.
    raise_stall_blocker_via_failed_turn(&services, &agent_id, &workspace_id).await;
    services
        .agent_request_attention_op(
            workspace_id.clone(),
            "blocker".into(),
            "agent replacement blocker".into(),
            Some(agent_id.clone()),
        )
        .await
        .unwrap();
    run_follow_up_turn(&services, &agent_id, &workspace_id, connect())
        .await
        .expect("turn succeeds");
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.attention_request_kind.as_deref(), Some("blocker"));
    assert_eq!(
        stored.attention_request_reason.as_deref(),
        Some("agent replacement blocker")
    );
    let events = drain_events(&mut sub).await;
    assert_eq!(
        attention_cleared_events(&events, &agent_id),
        0,
        "no attention request was cleared"
    );
}

/// intent-hq/intent#7182 restart path: the stall blocker is recognised from
/// its persisted reason, so a blocker raised before a daemon restart is still
/// cleared by the agent's first successful turn on the restarted daemon.
#[tokio::test]
async fn daemon_stall_blocker_clears_after_restart_on_next_successful_turn() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "200"),
    ]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    raise_stall_blocker_via_failed_turn(&services, &agent_id, &workspace_id).await;
    let store = services.store.clone();
    drop(services);
    let restarted = Services::new_isolated(store).with_event_bus(bus.clone());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    run_follow_up_turn(&restarted, &agent_id, &workspace_id, connect())
        .await
        .expect("the follow-up turn succeeds after restart");

    let stored = restarted
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert!(
        stored.attention_request_kind.is_none(),
        "the persisted stall blocker clears after restart: {:?}",
        stored.attention_request_reason
    );
    let events = drain_events(&mut sub).await;
    assert_eq!(attention_cleared_events(&events, &agent_id), 1);
}

/// intent-hq/intent#7182 review: an EMPTY harness wake is not a successful
/// turn (`recover_empty_harness_wake` treats it as a failed no-op), so it
/// leaves the stall blocker pending; a non-empty wake then clears it.
#[tokio::test]
async fn empty_harness_wake_keeps_stall_blocker_and_nonempty_wake_clears_it() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "200"),
    ]);
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    raise_stall_blocker_via_failed_turn(&services, &agent_id, &workspace_id).await;
    let stall_reason = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap()
        .attention_request_reason;

    let (_tx, mut notifications) = mpsc::unbounded_channel();
    let outcome = services
        .run_harness_wake_turn(
            &mut notifications,
            message_note("   "),
            &agent_id,
            &workspace_id,
            Duration::ZERO,
        )
        .await;
    assert!(outcome.empty_response, "whitespace-only wake is empty");
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(stored.attention_request_kind.as_deref(), Some("blocker"));
    assert_eq!(
        stored.attention_request_reason, stall_reason,
        "an empty wake must not clear the stall blocker"
    );

    let (_tx, mut notifications) = mpsc::unbounded_channel();
    let outcome = services
        .run_harness_wake_turn(
            &mut notifications,
            message_note("back to work"),
            &agent_id,
            &workspace_id,
            Duration::ZERO,
        )
        .await;
    assert!(!outcome.empty_response);
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert!(
        stored.attention_request_kind.is_none(),
        "a successful wake clears the stall blocker"
    );
}

/// A harness wake turn's row carries the §7.4 turn window like a prompt turn's.
#[tokio::test]
async fn harness_wake_row_carries_the_turn_window() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let (_tx, mut notifications) = mpsc::unbounded_channel();
    services
        .run_harness_wake_turn(
            &mut notifications,
            message_note("back to work"),
            &agent_id,
            &workspace_id,
            Duration::ZERO,
        )
        .await;
    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    let row = messages
        .iter()
        .find(|m| m.role == "assistant")
        .expect("wake turn persisted an assistant row");
    assert_turn_timing(row);
}

/// intent-hq/intent#7182 review: a clear cancelled mid-flight (here while
/// waiting on the attention gate) loses nothing — recognition reads the
/// persisted row, so the next successful turn still clears the blocker.
#[tokio::test]
async fn cancelled_stall_blocker_clear_retries_on_next_successful_turn() {
    let _env = EnvGuard::set_all(&[
        ("INTENTD_STREAM_STALL_MS", "50"),
        ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "200"),
    ]);
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    raise_stall_blocker_via_failed_turn(&services, &agent_id, &workspace_id).await;

    let gate = services.attention_mutation_gates.for_agent(&agent_id);
    let held = gate.lock().await;
    // fixed-deadline: allow — the clear must still be parked on the held gate when this window ends; its length is the cancellation point under test
    let cancelled = timeout(
        Duration::from_millis(100),
        services.clear_daemon_stall_blocker_after_success(&workspace_id, &agent_id),
    )
    .await;
    assert!(cancelled.is_err(), "the clear was cancelled on the gate");
    drop(held);
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(
        stored.attention_request_kind.as_deref(),
        Some("blocker"),
        "a cancelled clear leaves the blocker pending"
    );

    run_follow_up_turn(&services, &agent_id, &workspace_id, connect())
        .await
        .expect("the follow-up turn succeeds");
    let stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert!(
        stored.attention_request_kind.is_none(),
        "the next successful turn clears the blocker after a cancelled clear"
    );
}

/// intent-hq/intent#7182: the daemon stall-blocker reason prefixes are
/// reserved — an agent cannot raise a request that would later be mistaken
/// for a daemon stall blocker and auto-cleared.
#[tokio::test]
async fn agent_raised_attention_rejects_reserved_stall_prefixes() {
    // The member gate needs a bound caller; the agent tool path binds one.
    intent_core::with_caller(intent_core::Caller::Daemon, async {
        use intent_core::WorkspaceApi;
        let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
        for reason in [
            format!(
                "{}spoofed",
                crate::agent_session::PROVIDER_STALL_BLOCKER_PREFIX
            ),
            format!(
                "{}spoofed",
                crate::agent_session::UNSOLICITED_STALL_BLOCKER_PREFIX
            ),
        ] {
            let err = services
                .agent_request_attention(
                    workspace_id.clone(),
                    "blocker".into(),
                    reason.clone(),
                    Some(agent_id.clone()),
                )
                .await
                .expect_err("reserved prefix rejected");
            assert!(
                matches!(err, intent_core::Error::InvalidParams(_)),
                "{reason}: {err}"
            );
        }
        let stored = services
            .store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .unwrap();
        assert!(stored.attention_request_kind.is_none());
        services
            .agent_request_attention(
                workspace_id.clone(),
                "blocker".into(),
                "an ordinary agent blocker".into(),
                Some(agent_id.clone()),
            )
            .await
            .expect("ordinary reasons are accepted");
    })
    .await;
}

/// `INTENTD_STREAM_STALL_MS` overrides the stall threshold; absent (or
/// unparseable) it falls back to the 5-minute default, which stays below the
/// silent-tail-suspect default. The intent-hq/intent#5395 thresholds
/// (`INTENTD_OPEN_TOOL_CALL_STALL_MS`, `INTENTD_PROVIDER_STALL_TERMINAL_MS`,
/// `INTENTD_OPEN_TOOL_CALL_TERMINAL_MS`) override the same way, and the
/// defaults keep the ordering stall (5) < silent-tail-suspect (8) < open-tool
/// ceiling (15) < terminal stall (20) < open-tool terminal (25) < 30-min idle
/// timeout (both terminal stalls must sit below the idle timeout to be
/// reachable at all).
#[test]
fn stream_stall_ms_env_override_and_default() {
    {
        let _env = EnvGuard::set_all(&[("INTENTD_STREAM_STALL_MS", "1234")]);
        assert_eq!(crate::agent_session::stream_stall_ms(), 1234);
    }
    {
        let _env = EnvGuard::set_all(&[("INTENTD_STREAM_STALL_MS", "not-a-number")]);
        assert_eq!(crate::agent_session::stream_stall_ms(), 300_000);
    }
    {
        let _env = EnvGuard::set_all(&[
            ("INTENTD_OPEN_TOOL_CALL_STALL_MS", "4321"),
            ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "5432"),
            ("INTENTD_OPEN_TOOL_CALL_TERMINAL_MS", "6543"),
        ]);
        assert_eq!(crate::agent_session::open_tool_call_stall_ms(), 4321);
        assert_eq!(crate::agent_session::provider_stall_terminal_ms(), 5432);
        assert_eq!(crate::agent_session::open_tool_call_terminal_ms(), 6543);
    }
    {
        let _env = EnvGuard::set_all(&[
            ("INTENTD_OPEN_TOOL_CALL_STALL_MS", "nope"),
            ("INTENTD_PROVIDER_STALL_TERMINAL_MS", "nope"),
            ("INTENTD_OPEN_TOOL_CALL_TERMINAL_MS", "nope"),
        ]);
        assert_eq!(crate::agent_session::open_tool_call_stall_ms(), 900_000);
        assert_eq!(
            crate::agent_session::provider_stall_terminal_ms(),
            1_200_000
        );
        assert_eq!(
            crate::agent_session::open_tool_call_terminal_ms(),
            1_500_000
        );
    }
    let _env = EnvGuard::apply(&[
        ("INTENTD_STREAM_STALL_MS", None),
        ("INTENTD_SILENT_TAIL_SUSPECT_MS", None),
        ("INTENTD_OPEN_TOOL_CALL_STALL_MS", None),
        ("INTENTD_PROVIDER_STALL_TERMINAL_MS", None),
        ("INTENTD_OPEN_TOOL_CALL_TERMINAL_MS", None),
        ("INTENTD_PROMPT_IDLE_TIMEOUT_MS", None),
    ]);
    assert_eq!(crate::agent_session::stream_stall_ms(), 300_000);
    assert_eq!(crate::agent_session::silent_tail_suspect_ms(), 480_000);
    assert_eq!(crate::agent_session::open_tool_call_stall_ms(), 900_000);
    assert_eq!(
        crate::agent_session::provider_stall_terminal_ms(),
        1_200_000
    );
    assert_eq!(
        crate::agent_session::open_tool_call_terminal_ms(),
        1_500_000
    );
    assert!(
        crate::agent_session::stream_stall_ms() < crate::agent_session::silent_tail_suspect_ms()
    );
    assert!(
        crate::agent_session::silent_tail_suspect_ms()
            < crate::agent_session::open_tool_call_stall_ms()
    );
    assert!(
        crate::agent_session::open_tool_call_stall_ms()
            < crate::agent_session::provider_stall_terminal_ms()
    );
    assert!(
        crate::agent_session::provider_stall_terminal_ms()
            < crate::agent_session::open_tool_call_terminal_ms()
    );
    assert!(
        crate::agent_session::open_tool_call_terminal_ms()
            < u64::try_from(intent_acp::session::prompt_idle_timeout().as_millis()).unwrap()
    );
}

/// STAB-124 guard (intent-hq/monorepo#3466): an anonymous `tool_call_update`
/// for a toolCallId the turn never saw is dropped by `record_tool` and must
/// NOT count as an in-flight tool call — the stall advisory still fires on
/// silence past the threshold.
#[tokio::test]
async fn dropped_anonymous_tool_update_does_not_suppress_stall() {
    let _env = EnvGuard::set_all(&[("INTENTD_STREAM_STALL_MS", "50")]);
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let stale = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "stale-1",
                "status": "in_progress" }
        }
    })
    .to_string();
    let (conn, mut note_rx, _agent, release_close, release_end) =
        connect_tool_silence(vec![stale], Vec::new());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let turn = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        let workspace_id = workspace_id.clone();
        tokio::spawn(async move {
            services
                .run_connection_prompt_turn(
                    &conn,
                    &mut note_rx,
                    &agent_id,
                    &workspace_id,
                    ACP_SID,
                    vec![text_block("hi")],
                    Some("turn-tool-stale"),
                )
                .await
        })
    };

    // The dropped anonymous update never opens a tool call, so the silent
    // window past the threshold still stalls.
    let mut events = Vec::new();
    let mut cursor = 0;
    wait_for_status_phase(&mut sub, &mut events, &mut cursor, "stalled").await;
    release_close.send(()).expect("mock alive");
    release_end.send(()).expect("mock alive");
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        turn,
    )
    .await
    .expect("turn completes")
    .expect("worker task")
    .expect("stalls never fail the turn");
}

/// Turn correlation (monorepo#1022): the failure-arm `agent:failed` emitted by
/// `run_prompt_turn` carries the caller-supplied `turnId`; when the caller
/// passes `None` (bare wiring) the field is omitted, never `null`.
#[tokio::test]
async fn prompt_turn_failure_stamps_turn_id_on_agent_failed() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let chunk = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "partial" } }
        }
    })
    .to_string();
    let (conn, mut note_rx, _agent) = connect_dying(vec![chunk]);
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            Some("turn-corr-1"),
        )
        .await
        .expect_err("transport death fails the turn");

    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let failed = events
        .iter()
        .find(|e| e.event_type == "agent:failed")
        .expect("agent:failed event");
    assert_eq!(
        failed.data["turnId"],
        json!("turn-corr-1"),
        "agent:failed carries the turn correlation id: {:?}",
        failed.data
    );
}

/// Omit-when-absent counterpart: a `None` turn id leaves the `agent:failed`
/// payload without a `turnId` key (the wire contract forbids emitting null).
#[tokio::test]
async fn prompt_turn_failure_omits_turn_id_when_absent() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let chunk = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "partial" } }
        }
    })
    .to_string();
    let (conn, mut note_rx, _agent) = connect_dying(vec![chunk]);
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect_err("transport death fails the turn");

    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let failed = events
        .iter()
        .find(|e| e.event_type == "agent:failed")
        .expect("agent:failed event");
    assert!(
        failed.data.get("turnId").is_none(),
        "no turnId key when the turn has none: {:?}",
        failed.data
    );
}

/// Detached turn-end bookkeeping (monorepo#738): a prompt whose result carries
/// an end-of-turn `usage` snapshot still lands the session snapshot and emits
/// `workspace:tokenUsage-changed`, even though the bookkeeping now runs in a
/// spawned task off the stream path. The turn's terminal `agent:stream:end`
/// must NOT wait on it — `workspace:tokenUsage-changed` has no ordering
/// guarantee relative to `agent:stream:end`, so the effects are awaited by
/// polling after the turn resolves.
#[tokio::test]
async fn detached_turn_end_usage_bookkeeping_still_lands() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with_prompt_result(
        prompt_updates(),
        json!({
            "stopReason": "end_turn",
            "usage": {
                "totalTokens": 154,
                "inputTokens": 70,
                "outputTokens": 50,
                "cachedReadTokens": 30,
                "cachedWriteTokens": 4
            }
        }),
    );
    let mut sub = bus.subscribe(SubscriptionFilter {
        event_types: vec!["workspace:tokenUsage-changed".to_string()],
        ..Default::default()
    });

    let stop = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect("turn completes");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    // The detached task persists the snapshot and emits the event; await it.
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        sub.recv(),
    )
    .await
    .expect("tokenUsage-changed delivered")
    .expect("subscription open");
    let ev = batch
        .iter()
        .find(|e| e.event_type == "workspace:tokenUsage-changed")
        .expect("usage event");
    assert_eq!(ev.data["tokenUsage"]["totals"]["inputTokens"], json!(70));
    assert_eq!(ev.data["tokenUsage"]["totals"]["outputTokens"], json!(50));
    assert_eq!(
        ev.data["tokenUsage"]["totals"]["cacheReadTokens"],
        json!(30)
    );
    assert_eq!(
        ev.data["tokenUsage"]["totals"]["cacheCreationTokens"],
        json!(4)
    );

    // Durable effects: session snapshot + workspace tally both landed.
    let rows = bus
        .store()
        .get_workspace_agent_usage_data(&workspace_id)
        .await
        .expect("usage rows");
    let snapshot = rows[0].2.as_ref().expect("session snapshot persisted");
    assert_eq!(snapshot.input_tokens, 70);
    assert_eq!(snapshot.output_tokens, 50);
    let ws = bus
        .store()
        .get_workspace(&workspace_id)
        .await
        .expect("reload workspace");
    let usage = ws.token_usage.expect("workspace tally persisted");
    assert_eq!(usage.totals.input_tokens, 70);
    assert_eq!(usage.by_agent_id[&agent_id.0].input_tokens, 70);
}

#[tokio::test]
async fn shutdown_retains_turn_bookkeeping_after_handle_leaves_chain() {
    let (tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with_prompt_result(
        prompt_updates(),
        json!({"stopReason":"end_turn", "usage": {
            "totalTokens":100, "inputTokens":100, "outputTokens":0,
            "cachedReadTokens":0, "cachedWriteTokens":0
        }}),
    );
    let (release, wait) = tokio::sync::oneshot::channel();
    let prev = tokio::spawn(async move {
        let _ = wait.await;
    });
    services
        .turn_bookkeeping
        .lock()
        .unwrap()
        .insert(agent_id.clone(), prev);
    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .unwrap();
    // The cost-only path can take this handle out of the map. Losing that
    // caller must not detach the underlying bookkeeping from shutdown.
    let handle = services
        .turn_bookkeeping
        .lock()
        .unwrap()
        .remove(&agent_id)
        .unwrap();
    drop(handle);
    let drain = services.shutdown_store_writers();
    tokio::pin!(drain);
    let returned_early = tokio::select! {
        biased;
        () = &mut drain => true,
        () = std::future::ready(()) => false,
    };
    release.send(()).unwrap();
    if !returned_early {
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            drain,
        )
        .await
        .unwrap();
    }
    assert!(
        !returned_early,
        "shutdown abandoned turn bookkeeping behind its predecessor"
    );
    bus.shutdown().await.unwrap();
    bus.store().close().await;
    let reopened = Store::open(&tmp.path).await.unwrap();
    let (_, _, _, snapshot) = reopened
        .get_agent_session_token_usage(&workspace_id, &agent_id)
        .await
        .unwrap();
    assert_eq!(snapshot.unwrap().input_tokens, 100);
    reopened.close().await;
}

/// Cross-turn bookkeeping ordering (monorepo#738): detached turn-end
/// bookkeeping tasks for one agent are CHAINED — each awaits its predecessor
/// — so a delayed task from turn N can neither skew turn N+1's usage-stats
/// delta nor overwrite its newer cumulative snapshot. Seed the chain with a
/// slow predecessor that lands the prior turn's snapshot (70 input tokens)
/// late; the next turn (cumulative 100) must wait for it, record a stats
/// delta of 30 (not a double-counting 100) into `usage_stats_hourly`, and
/// leave its own newer snapshot in place.
#[tokio::test]
async fn detached_bookkeeping_chains_per_agent_across_turns() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with_prompt_result(
        prompt_updates(),
        json!({
            "stopReason": "end_turn",
            "usage": {
                "totalTokens": 100,
                "inputTokens": 100,
                "outputTokens": 0,
                "cachedReadTokens": 0,
                "cachedWriteTokens": 0
            }
        }),
    );

    // Seed the per-agent chain with a slow "previous turn" bookkeeping task
    // that persists the earlier cumulative snapshot late.
    let store = bus.store().clone();
    let prev_agent = agent_id.clone();
    let prev_ws = workspace_id.clone();
    let prev = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let snapshot = intent_core::TokenUsageTotals {
            input_tokens: 70,
            ..Default::default()
        };
        store
            .set_agent_session_token_usage(&prev_ws, &prev_agent, &snapshot)
            .await
            .expect("late snapshot persists");
    });
    services
        .turn_bookkeeping
        .lock()
        .unwrap()
        .insert(agent_id.clone(), prev);

    services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect("turn completes");

    // Await the chained bookkeeping task the turn registered.
    let handle = services
        .turn_bookkeeping
        .lock()
        .unwrap()
        .remove(&agent_id)
        .expect("turn registered a bookkeeping task");
    handle.await.expect("bookkeeping task completes");

    // The turn's newer snapshot survives — the late predecessor did not win.
    let (_model, _resolved, _provider, snapshot) = bus
        .store()
        .get_agent_session_token_usage(&workspace_id, &agent_id)
        .await
        .expect("read snapshot");
    assert_eq!(snapshot.expect("snapshot persisted").input_tokens, 100);

    // The stats delta was computed against the predecessor's snapshot
    // (100 - 70 = 30), not the pre-chain state (a double-counting 100).
    let rows = bus
        .store()
        .list_usage_stats_hourly()
        .await
        .expect("stats rows");
    let input: u64 = rows.iter().map(|r| r.input_tokens).sum();
    assert_eq!(input, 30);
}

/// A `session/new` result canned from a live claude-agent-acp@0.60.0 session:
/// the model select's `currentValue` is the `default` placeholder whose
/// option entry carries the real family in its description.
fn claude_code_session_result() -> Value {
    json!({
        "sessionId": ACP_SID,
        "modes": { "currentModeId": "acceptEdits", "availableModes": [] },
        "configOptions": [
            { "id": "mode", "name": "Mode", "category": "mode", "type": "select",
              "currentValue": "acceptEdits",
              "options": [ { "value": "auto", "name": "Auto" },
                           { "value": "acceptEdits", "name": "Accept Edits" } ] },
            { "id": "model", "name": "Model", "description": "AI model to use",
              "category": "model", "type": "select", "currentValue": "default",
              "options": [
                { "value": "default", "name": "Default (recommended)",
                  "description": "Opus 4.8 with 1M context · Best for everyday, complex tasks" },
                { "value": "opus[1m]", "name": "Opus",
                  "description": "Opus 4.8 with 1M context · Best for everyday, complex tasks" },
                { "value": "claude-fable-5[1m]", "name": "Fable",
                  "description": "Fable 5 with 1M context · Powerful model for complex work" },
                { "value": "sonnet", "name": "Sonnet",
                  "description": "Sonnet 5 · Efficient for routine tasks" }
              ] }
        ]
    })
}

/// D13: opening a session with a placeholder stored model resolves the
/// effective model from the `session/new` response's
/// `configOptions[id="model"]` (currentValue `"default"` → its option's
/// description "Opus 4.8 with 1M context · …" → "Opus 4.8") and persists it
/// to the separate `resolved_model` column — `agent_session.model` is NEVER
/// rewritten (monorepo#1534: a display name is not a selectable option id,
/// so persisting it on `model` made the FE flag it unavailable and fall
/// back, re-triggering the rewrite forever).
#[tokio::test]
async fn open_session_resolves_and_persists_effective_model() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-d13");
    session.provider = Some("claude-code".to_string());
    session.model = Some("default".to_string());
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    let (conn, _rx, _agent) = connect_with_session_result(claude_code_session_result());
    services
        .open_acp_session(&conn, &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&session.id)
        .await
        .unwrap();
    assert_eq!(
        stored.model.as_deref(),
        Some("default"),
        "placeholder model untouched — never rewritten to a display name"
    );
    let (_, resolved, _, _) = bus
        .store()
        .get_agent_session_token_usage(&ws, &session.id)
        .await
        .expect("read resolved model");
    assert_eq!(
        resolved.as_deref(),
        Some("Opus 4.8"),
        "effective display identity persisted to resolved_model (D13)"
    );
}

/// D13: an explicitly selected (non-placeholder) stored model is NEVER
/// overwritten by the session-open resolution. D14: its display identity IS
/// resolved from the same option list into the separate `resolved_model`
/// column (raw id `sonnet` → option description "Sonnet 5 · …" → "Sonnet 5").
#[tokio::test]
async fn open_session_never_overwrites_explicit_model() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-d13-explicit");
    session.provider = Some("claude-code".to_string());
    session.model = Some("sonnet".to_string());
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    let (conn, _rx, _agent) = connect_with_session_result(claude_code_session_result());
    services
        .open_acp_session(&conn, &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&session.id)
        .await
        .unwrap();
    assert_eq!(
        stored.model.as_deref(),
        Some("sonnet"),
        "explicit model untouched"
    );
    let (_, resolved, _, _) = bus
        .store()
        .get_agent_session_token_usage(&ws, &session.id)
        .await
        .expect("read resolved model");
    assert_eq!(
        resolved.as_deref(),
        Some("Sonnet 5"),
        "explicit pick's display identity persisted separately (D14)"
    );
}

/// D14: a bracketed explicit pick (`claude-fable-5[1m]`) resolves
/// its display identity ("Fable 5") from the matching option entry — the
/// version-less name "Fable" is skipped for the version-bearing description —
/// while the raw stored id keeps driving provider configuration.
#[tokio::test]
async fn open_session_resolves_explicit_bracketed_pick_display_model() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-d14-fable");
    session.provider = Some("claude-code".to_string());
    session.model = Some("claude-fable-5[1m]".to_string());
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    let (conn, _rx, _agent) = connect_with_session_result(claude_code_session_result());
    services
        .open_acp_session(&conn, &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&session.id)
        .await
        .unwrap();
    assert_eq!(
        stored.model.as_deref(),
        Some("claude-fable-5[1m]"),
        "raw explicit id untouched — still drives provider configuration"
    );
    let (_, resolved, _, _) = bus
        .store()
        .get_agent_session_token_usage(&ws, &session.id)
        .await
        .expect("read resolved model");
    assert_eq!(resolved.as_deref(), Some("Fable 5"));
}

/// D14: an explicit id with no matching option entry persists no resolution —
/// stats fall back to normalizing the raw id. A PREVIOUS resolution is
/// overwritten (cleared), not orphaned: a stale display name from an older
/// option list must not keep mis-attributing stats.
#[tokio::test]
async fn open_session_unmatched_explicit_pick_clears_previous_resolution() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-d14-unmatched");
    session.provider = Some("claude-code".to_string());
    session.model = Some("claude-haiku-4-5".to_string());
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    // A resolution persisted by an earlier open against an older option list.
    let landed = bus
        .store()
        .set_agent_session_resolved_model(
            &ws,
            &session.id,
            Some("claude-haiku-4-5"),
            Some("Haiku 4.5"),
        )
        .await
        .expect("seed stale resolution");
    assert!(landed);
    let (conn, _rx, _agent) = connect_with_session_result(claude_code_session_result());
    services
        .open_acp_session(&conn, &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");
    let (model, resolved, _, _) = bus
        .store()
        .get_agent_session_token_usage(&ws, &session.id)
        .await
        .expect("read resolved model");
    assert_eq!(model.as_deref(), Some("claude-haiku-4-5"));
    assert_eq!(resolved, None, "stale resolution overwritten by None");
}

/// D13: a NULL stored model resolves too — `model` stays NULL (provider
/// resolution keeps riding the `provider` field) and the display identity
/// lands in `resolved_model`.
#[tokio::test]
async fn open_session_resolves_effective_model_for_null_model() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-d13-null");
    session.provider = Some("claude-code".to_string());
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    let (conn, _rx, _agent) = connect_with_session_result(claude_code_session_result());
    services
        .open_acp_session(&conn, &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&session.id)
        .await
        .unwrap();
    // The session-open fill never pins the adapter's floating `default`
    // alias (no concrete model is known), and never the D13 display name,
    // which stays a stats-only resolution (monorepo#1534).
    assert_eq!(
        stored.model, None,
        "the default alias is not a concrete model"
    );
    let (_, resolved, _, _) = bus
        .store()
        .get_agent_session_token_usage(&ws, &session.id)
        .await
        .expect("read resolved model");
    assert_eq!(resolved.as_deref(), Some("Opus 4.8"));
}

/// D13: a response without a resolvable model select (e.g. the plain mock's
/// bare `{ sessionId }`) leaves the placeholder model untouched and persists
/// no resolution.
#[tokio::test]
async fn open_session_without_config_options_keeps_placeholder() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-d13-none");
    session.provider = Some("claude-code".to_string());
    session.model = Some("default".to_string());
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    let (conn, _rx, _agent) = connect();
    services
        .open_acp_session(&conn, &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&session.id)
        .await
        .unwrap();
    assert_eq!(stored.model.as_deref(), Some("default"));
    let (_, resolved, _, _) = bus
        .store()
        .get_agent_session_token_usage(&ws, &session.id)
        .await
        .expect("read resolved model");
    assert_eq!(resolved, None);
}

/// D13: a placeholder session whose new open resolves nothing clears a
/// previously persisted resolution (same anti-staleness contract as D14) —
/// a display name from an older option list must not keep mis-attributing
/// stats.
#[tokio::test]
async fn open_session_placeholder_unresolvable_clears_stale_resolution() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-d13-stale");
    session.provider = Some("claude-code".to_string());
    session.model = Some("default".to_string());
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    let landed = bus
        .store()
        .set_agent_session_resolved_model(&ws, &session.id, Some("default"), Some("Opus 4.8"))
        .await
        .expect("seed stale resolution");
    assert!(landed);
    let (conn, _rx, _agent) = connect();
    services
        .open_acp_session(&conn, &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");
    let (model, resolved, _, _) = bus
        .store()
        .get_agent_session_token_usage(&ws, &session.id)
        .await
        .expect("read resolved model");
    assert_eq!(model.as_deref(), Some("default"));
    assert_eq!(resolved, None, "stale resolution overwritten by None");
}

/// D13: `session/load` (resume) resolves the effective model the same way as
/// `session/new` — into `resolved_model`, never onto `model`.
#[tokio::test]
async fn resume_session_resolves_and_persists_effective_model() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-d13-resume");
    session.provider = Some("claude-code".to_string());
    session.model = Some("default".to_string());
    session.acp_session_id = Some(ACP_SID.to_string());
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    let (conn, _rx, _agent) = connect_with_session_result(claude_code_session_result());
    services
        .resume_acp_session(&conn, &init_caps(true), &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("resume")
        .expect("resume yields opened session");
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&session.id)
        .await
        .unwrap();
    assert_eq!(stored.model.as_deref(), Some("default"));
    let (_, resolved, _, _) = bus
        .store()
        .get_agent_session_token_usage(&ws, &session.id)
        .await
        .expect("read resolved model");
    assert_eq!(resolved.as_deref(), Some("Opus 4.8"));
}

/// A `session/new` result whose `configOptions` carry a `thought_level`
/// select under an adapter-specific id (`effort`, as claude-agent-acp names
/// it) — the shape the generic reasoning-effort discovery keys on.
fn thought_level_session_result() -> Value {
    json!({
        "sessionId": ACP_SID,
        "configOptions": [
            { "id": "model", "name": "Model", "category": "model", "type": "select",
              "currentValue": "sonnet",
              "options": [ { "value": "sonnet", "name": "Sonnet" } ] },
            { "id": "effort", "name": "Effort", "category": "thought_level",
              "type": "select", "currentValue": "medium",
              "options": [ { "value": "low", "name": "Low" },
                           { "value": "medium", "name": "Medium" },
                           { "value": "high", "name": "High" } ] }
        ]
    })
}

/// PROTOCOL §5.5: the reasoning-effort selector is discovered by CATEGORY, so
/// the adapter's own config id (`effort` here, `reasoning_effort` for
/// codex-acp) is carried back for the later `session/set_config_option`,
/// together with its current value and accepted values.
#[tokio::test]
async fn open_session_discovers_thought_level_option() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-effort-discover");
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    let (conn, _rx, _agent) = connect_with_session_result(thought_level_session_result());
    let opened = services
        .open_acp_session(&conn, &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");
    let tl = opened.thought_level.expect("thought_level discovered");
    assert_eq!(tl.config_id, "effort", "adapter's own config id is carried");
    assert_eq!(tl.current_value, "medium");
    assert_eq!(tl.values, vec!["low", "medium", "high"]);
}

/// A provider that advertises no `thought_level` option yields `None`, so the
/// session's `reasoningEffort` is silently ignored for it.
#[tokio::test]
async fn open_session_without_thought_level_option_yields_none() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-effort-absent");
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    let (conn, _rx, _agent) = connect_with_session_result(claude_code_session_result());
    let opened = services
        .open_acp_session(&conn, &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");
    assert!(opened.thought_level.is_none());
}

/// `session/load` (resume) discovers the selector the same way as
/// `session/new` — a resumed session must honor `reasoningEffort` too.
#[tokio::test]
async fn resume_session_discovers_thought_level_option() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-effort-resume");
    session.acp_session_id = Some(ACP_SID.to_string());
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    let (conn, _rx, _agent) = connect_with_session_result(thought_level_session_result());
    let opened = services
        .resume_acp_session(&conn, &init_caps(true), &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("resume")
        .expect("resume yields opened session");
    assert_eq!(
        opened.thought_level.expect("discovered").config_id,
        "effort"
    );
}

/// A `session/new` result shaped like claude-agent-acp's: the `thought_level`
/// select lists a `default` sentinel alongside the real levels
/// (default/low/medium/high/max).
fn claude_shaped_thought_level_session_result() -> Value {
    json!({
        "sessionId": ACP_SID,
        "configOptions": [
            { "id": "effort", "name": "Effort", "category": "thought_level",
              "type": "select", "currentValue": "default",
              "options": [ { "value": "default", "name": "Default" },
                           { "value": "low", "name": "Low" },
                           { "value": "medium", "name": "Medium" },
                           { "value": "high", "name": "High" },
                           { "value": "max", "name": "Max" } ] }
        ]
    })
}

/// [`ThoughtLevelOption::surfaced_levels`] drops the case-insensitive
/// `"default"` sentinel and returns `None` (not `Some(empty)`) when nothing
/// remains.
#[test]
fn surfaced_levels_filters_default_sentinel() {
    let mut tl = super::ThoughtLevelOption {
        config_id: "effort".to_string(),
        initial_value: "Default".to_string(),
        current_value: "Default".to_string(),
        values: ["Default", "low", "medium", "high", "max"]
            .map(String::from)
            .to_vec(),
    };
    assert_eq!(
        tl.surfaced_levels().as_deref(),
        Some(
            ["low", "medium", "high", "max"]
                .map(String::from)
                .as_slice()
        )
    );
    tl.values = vec!["DEFAULT".to_string()];
    assert_eq!(tl.surfaced_levels(), None, "all-sentinel list yields None");
    tl.values = Vec::new();
    assert_eq!(tl.surfaced_levels(), None, "empty list yields None");
}

/// Regression (PROTOCOL §5.5, Option C): a claude-code-shaped `configOptions`
/// (`thought_level` select with default/low/medium/high/max) yields
/// `effortLevels: ["low","medium","high","max"]` on the wire — persisted by
/// `open_acp_session` itself, carried by the `AgentLite` projection, and
/// announced by ONE `agent:updated`; the identical re-discovery on the next
/// session open (a `resume_acp_session` here) emits nothing.
#[tokio::test]
async fn session_open_persists_effort_levels_and_emits_on_change_only() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-effort-persist");
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let (conn, _rx, _agent) =
        connect_with_session_result(claude_shaped_thought_level_session_result());
    services
        .open_acp_session(&conn, &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");

    let expected = ["low", "medium", "high", "max"].map(String::from).to_vec();
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&session.id)
        .await
        .unwrap();
    assert_eq!(stored.effort_levels.as_deref(), Some(expected.as_slice()));
    // The wire projection carries the camelCase field.
    let lite = intent_core::AgentLite::from_session(stored, 0, None, None, None, None, None);
    assert_eq!(
        serde_json::to_value(&lite).unwrap()["effortLevels"],
        json!(["low", "medium", "high", "max"])
    );
    // One agent:updated announced the change (the open also emits
    // session-create status hints, so scan batches until it shows up).
    let updated = 'found: {
        for _ in 0..5 {
            let batch = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(2)),
                sub.recv(),
            )
            .await
            .expect("recv timed out")
            .expect("subscription open");
            if let Some(e) = batch.iter().find(|e| e.event_type == "agent:updated") {
                break 'found e.clone();
            }
        }
        panic!("agent:updated on the wire");
    };
    assert_eq!(updated.data["agentId"], json!(session.id.0));
    assert_eq!(
        updated.data["effortLevels"],
        json!(["low", "medium", "high", "max"])
    );

    // The next session open discovers the identical set — a no-op: no event.
    let (conn2, _rx2, _agent2) =
        connect_with_session_result(claude_shaped_thought_level_session_result());
    services
        .resume_acp_session(&conn2, &init_caps(true), &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("resume")
        .expect("resume yields opened session");
    services
        .publish_agent_event(&ws, &session.id, "test:flush", json!({}))
        .await;
    let mut saw_flush = false;
    while !saw_flush {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        assert!(
            !batch.iter().any(|e| e.event_type == "agent:updated"),
            "unchanged set must not re-emit agent:updated"
        );
        saw_flush = batch.iter().any(|e| e.event_type == "test:flush");
    }
}

/// A provider that advertises no `thought_level` selector CLEARS a previously
/// persisted set (a provider switch must not leave the old provider's levels
/// on the wire), and the `agent:updated` announcing it carries
/// `effortLevels: null`.
#[tokio::test]
async fn session_open_without_selector_clears_persisted_effort_levels() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    let mut session = new_session(&agent_id, &ws);
    session.id = AgentId::from("agent-effort-clear");
    session.effort_levels = Some(vec!["low".to_string(), "high".to_string()]);
    bus.store()
        .insert_agent_session(&session)
        .await
        .expect("insert");

    let mut sub = bus.subscribe(SubscriptionFilter::default());
    // The open discovers no `thought_level` selector (bare `{ sessionId }`
    // result) and clears the stale set itself.
    let (conn, _rx, _agent) = connect_with_session_result(json!({ "sessionId": ACP_SID }));
    services
        .open_acp_session(&conn, &session.id, "/tmp/ws", Vec::new())
        .await
        .expect("open session");
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&session.id)
        .await
        .unwrap();
    assert_eq!(stored.effort_levels, None, "cleared on none advertised");
    // The wire projection omits the field entirely.
    let lite = intent_core::AgentLite::from_session(stored, 0, None, None, None, None, None);
    assert!(
        serde_json::to_value(&lite)
            .unwrap()
            .get("effortLevels")
            .is_none(),
        "cleared levels must be omitted from the wire"
    );
    let updated = 'found: {
        for _ in 0..5 {
            let batch = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(2)),
                sub.recv(),
            )
            .await
            .expect("recv timed out")
            .expect("subscription open");
            if let Some(e) = batch.iter().find(|e| e.event_type == "agent:updated") {
                break 'found e.clone();
            }
        }
        panic!("agent:updated on the wire");
    };
    assert_eq!(updated.data["effortLevels"], Value::Null);
}

/// Regression (PR #992 review): a `recreate_acp_session` that LOSES its CAS
/// (a concurrent recreate already swapped the stored id) must not touch the
/// persisted `effort_levels` — its `thought_level: None` means "CAS lost /
/// unknown", not "the provider advertised no selector". The loser leaves the
/// winner's set intact and emits no `agent:updated`.
#[tokio::test]
async fn cas_losing_recreate_leaves_effort_levels_untouched() {
    let (_tmp, services, bus, agent_id, ws) = setup().await;
    // The canonical session id was already swapped by a concurrent recreate
    // (the CAS winner), which also persisted the discovered levels.
    bus.store()
        .set_acp_session_id(&ws, &agent_id, "winner-sid")
        .await
        .unwrap();
    let winner_levels = ["low", "medium", "high", "max"].map(String::from).to_vec();
    bus.store()
        .set_agent_effort_levels(&ws, &agent_id, Some(&winner_levels), &now_iso())
        .await
        .unwrap();

    let mut sub = bus.subscribe(SubscriptionFilter::default());
    // The loser recreates with a mismatched expected-old: the CAS declines to
    // swap, and — even though its own session advertised a selector — the
    // discovered levels belong to a session we didn't keep.
    let (conn, _rx, _agent) =
        connect_with_session_result(claude_shaped_thought_level_session_result());
    let opened = services
        .recreate_acp_session(&conn, &agent_id, "stale-id", "/tmp/ws", Vec::new())
        .await
        .expect("recreate session");
    assert_eq!(
        opened.session_id, "winner-sid",
        "CAS loss keeps canonical id"
    );
    assert!(
        opened.thought_level.is_none(),
        "CAS loss surfaces no selector"
    );

    // The winner's persisted set survives.
    let stored = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(
        stored.effort_levels.as_deref(),
        Some(winner_levels.as_slice()),
        "CAS loser must not clear the winner's effort levels"
    );

    // And no agent:updated fired (only the session-create status hint).
    services
        .publish_agent_event(&ws, &agent_id, "test:flush", json!({}))
        .await;
    let mut saw_flush = false;
    while !saw_flush {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        assert!(
            !batch.iter().any(|e| e.event_type == "agent:updated"),
            "CAS loser must not emit agent:updated"
        );
        saw_flush = batch.iter().any(|e| e.event_type == "test:flush");
    }
}

/// `agent:stream:activity` leading-edge throttle (PROTOCOL §7): the first
/// activity of a turn emits immediately, activity inside the 1s window is
/// suppressed, the window elapsing re-opens the gate, and clearing the
/// live-turn slot (stream end/failure/abort) resets the state so the next
/// turn's first activity is immediate again.
#[tokio::test]
async fn activity_throttle_leading_edge_window_and_reset() {
    let (_tmp, services, _bus, agent_id, _ws) = setup().await;
    let other = AgentId::from("agent-2");

    // No live-turn slot open → nothing to signal for.
    assert!(
        !services.should_emit_activity(&agent_id),
        "no slot → no emission"
    );

    // Leading edge: the turn's first activity emits immediately…
    services.set_live_turn(&agent_id, "m1", Vec::new());
    assert!(
        services.should_emit_activity(&agent_id),
        "first activity of a turn emits immediately"
    );
    // …and activity inside the window is suppressed.
    assert!(
        !services.should_emit_activity(&agent_id),
        "second activity within 1s is suppressed"
    );
    assert!(
        !services.should_emit_activity(&agent_id),
        "still suppressed within the window"
    );

    // Per-agent state: another agent's turn throttles independently.
    services.set_live_turn(&other, "m2", Vec::new());
    assert!(
        services.should_emit_activity(&other),
        "another agent's first activity is unaffected"
    );

    // The window elapsing re-opens the gate.
    tokio::time::sleep(super::ACTIVITY_THROTTLE + Duration::from_millis(50)).await;
    assert!(
        services.should_emit_activity(&agent_id),
        "activity after the window emits again"
    );
    assert!(
        !services.should_emit_activity(&agent_id),
        "the re-emission re-arms the window"
    );

    // Turn end/failure clears the slot → the next turn's first activity is
    // immediate again (no leftover window from the previous turn).
    services.clear_live_turn(&agent_id);
    assert!(
        !services.should_emit_activity(&agent_id),
        "no slot after clear"
    );
    services.set_live_turn(&agent_id, "m3", Vec::new());
    assert!(
        services.should_emit_activity(&agent_id),
        "throttle state reset with the slot: next turn leads immediately"
    );
}

/// The partial blocks a mid-turn interrupt has streamed so far.
fn partial_blocks() -> Vec<Value> {
    vec![json!({ "id": "m1:0", "type": "text", "text": "I'll run " })]
}

/// monorepo#2056 — the interrupt teardown's abort→flush gap must not unpublish
/// the in-flight turn. `pin_live_turn` (called before `worker.abort()`) makes
/// the slot survive the `LiveTurnGuard` drop the abort triggers, so
/// `agent_live_turn` — the `chat.subscribe` snapshot's in-flight source — keeps
/// serving the streamed-so-far content until the flush persists it. Without the
/// pin the content is neither published nor durable for the width of that
/// INSERT, and a snapshot taken there drops the whole partial turn.
#[tokio::test]
async fn pinned_live_turn_survives_the_guard_drop_until_the_interrupt_flush_clears_it() {
    use intent_core::WorkspaceApi;

    let (_tmp, services, _bus, agent_id, _ws) = setup().await;
    let blocks = partial_blocks();

    {
        // Mid-turn: the worker holds the guard, the slot carries the partial
        // content.
        let _guard = services.begin_live_turn(&agent_id, "m1", &now_iso());
        services.set_live_turn(&agent_id, "m1", blocks.clone());
        // The teardown path pins the slot, then aborts the worker — which
        // drops the guard, as this scope end does.
        assert!(
            services.live_turn(&agent_id).is_some(),
            "slot open mid-turn"
        );
        services.pin_live_turn(&agent_id);
    }

    // The window: the guard has dropped and the interrupted row is not durable
    // yet — the pin keeps the slot published, so a snapshot landing here still
    // reconstructs the partial turn.
    assert_eq!(
        services.agent_live_turn(agent_id.clone()),
        Some(json!({ "messageId": "m1", "contentBlocks": blocks })),
        "the pinned slot stays published across the abort→flush gap"
    );

    // The flush lands: the row is durable and the slot (pin included) clears,
    // so later snapshots serve the persisted row alone — no duplicate overlay.
    let flushed = services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("the pinned slot is still there to flush");
    assert_eq!(flushed.outcome.appended_message_id(), Some("m1"));
    assert!(
        services.agent_live_turn(agent_id.clone()).is_none(),
        "the flush releases the pin with the slot"
    );
    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].id, "m1");
    assert_eq!(messages[0].content, json!(blocks));
}

/// The other half of the monorepo#2056 contract: an UNPINNED slot still clears
/// on the guard drop. A turn that dies with no teardown flush behind it (worker
/// panic, a plain abort) leaves no orphan slot, so no phantom in-flight message
/// can be merged into a later snapshot — the reason the guard exists.
#[tokio::test]
async fn unpinned_live_turn_slot_still_clears_on_the_guard_drop() {
    use intent_core::WorkspaceApi;

    let (_tmp, services, _bus, agent_id, _ws) = setup().await;
    {
        let _guard = services.begin_live_turn(&agent_id, "m1", &now_iso());
        services.set_live_turn(&agent_id, "m1", partial_blocks());
        assert!(
            services.agent_live_turn(agent_id.clone()).is_some(),
            "the turn is published while it streams"
        );
    }
    assert!(
        services.live_turn(&agent_id).is_none(),
        "an unpinned slot is cleared by the guard drop"
    );
    assert!(
        services.agent_live_turn(agent_id.clone()).is_none(),
        "…so no orphan overlay survives the aborted turn"
    );
}

/// The pin is released on the flush's collision path too: when the worker
/// already persisted the full turn under the minted id, the flush's append
/// loses on the `agent_message.id` UNIQUE constraint and drops the now-stale
/// slot. Otherwise the pin would keep a superseded partial overlay published
/// for the rest of the turn's absence.
#[tokio::test]
async fn interrupt_flush_releases_the_pin_when_the_worker_already_persisted_the_turn() {
    use intent_core::WorkspaceApi;

    let (_tmp, services, _bus, agent_id, _ws) = setup().await;
    let full_blocks = json!([
        { "id": "m1:0", "type": "text", "text": "I'll run the tests." }
    ]);

    {
        let _guard = services.begin_live_turn(&agent_id, "m1", &now_iso());
        services.set_live_turn(&agent_id, "m1", partial_blocks());
        assert!(
            services.live_turn(&agent_id).is_some(),
            "slot open mid-turn"
        );
        services.pin_live_turn(&agent_id);
    }
    // The aborted worker's own append won the race: the full row is durable.
    services
        .store
        .append_agent_message_with_id(
            &agent_id,
            "m1",
            "assistant",
            &full_blocks,
            None,
            &intent_core::now_iso(),
        )
        .await
        .expect("worker append");

    let flushed = services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::AgentStopped, None)
        .await
        .expect("the pinned slot is still there to flush");
    assert_eq!(
        flushed.outcome,
        super::InterruptFlushOutcome::AlreadyPersisted("m1".to_string()),
        "the durable full row won the collision — reported as a completed turn, not an interruption"
    );
    assert!(
        flushed.outcome.appended_message_id().is_none(),
        "no interrupted row was appended"
    );
    assert!(
        services.agent_live_turn(agent_id.clone()).is_none(),
        "the collision path releases the pin with the stale slot"
    );
    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1, "exactly one row survives the race");
    assert_eq!(messages[0].content, full_blocks, "the full row is intact");
}

/// monorepo#2110 — the flush persists the slot AS OF FLUSH TIME, not the clone
/// the teardown path used to take before `worker.abort()`. The abort cannot
/// recall a `session/update` already being routed, so a final chunk can land
/// after the pin: flushing the pre-abort clone trimmed it out of the durable
/// row even though every subscriber had already been sent it, leaving the
/// reloaded transcript short of what clients watched stream.
#[tokio::test]
async fn interrupt_flush_persists_the_update_routed_after_the_pin() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m1".to_string());
    let chunk = |text: &str| IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": text } }
        }),
    };

    {
        // Mid-turn: the worker holds the guard and streams the first chunk.
        let _guard = services.begin_live_turn(&agent_id, "m1", &now_iso());
        services
            .route_notification(
                &chunk("I'll run "),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        // The teardown path pins the slot…
        assert!(
            services.live_turn(&agent_id).is_some(),
            "slot open mid-turn"
        );
        services.pin_live_turn(&agent_id);
        // …and the notification already in flight is routed in the pin→abort
        // gap: broadcast to every subscriber AND folded into the live slot.
        services
            .route_notification(
                &chunk("the tests.\n"),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
        // Scope end = the `worker.abort()` that drops the LiveTurnGuard.
    }

    let flushed = services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("the pinned slot is still there to flush");
    assert_eq!(flushed.outcome.appended_message_id(), Some("m1"));
    assert!(flushed.had_output, "the flushed slot carried blocks");
    assert_eq!(
        flushed.text_blocks,
        vec!["I'll run the tests.\n".to_string()],
        "the terminal preview reads the flush-time content too"
    );

    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1);
    assert_eq!(
        messages[0].content,
        json!([{ "id": "m1:0", "type": "text", "text": "I'll run the tests.\n" }]),
        "the durable row carries the chunk routed after the pin, \
         not the pre-abort clone's \"I'll run \""
    );
}

/// monorepo#2110 review — a ZERO-OUTPUT normal completion landing in the
/// abort gap must not look like a turn that produced output.
///
/// `run_prompt_turn` persists an assistant row only when the turn produced
/// blocks (`if !blocks.is_empty()`), but its turn-end slot clear is
/// unconditional. So a turn that completes normally having streamed nothing
/// writes NO row and drops the slot. If the teardown path treats every
/// vanished-but-pinned slot as "the worker persisted a full row", a user stop
/// racing that completion loses both halves of the zero-output contract: no
/// interrupted marker row for the FE to anchor the Stopped indicator on, and
/// no prompt-only stop-redelivery armed for the next turn (#1757) — the
/// stopped prompt is silently dropped.
///
/// The pin is what prevents it: a pinned slot survives the turn-end clear
/// exactly as it survives the `LiveTurnGuard` drop, so the flush still finds
/// it, still records the empty-blocks marker row, and still reports
/// `had_output: false`.
#[tokio::test]
async fn zero_output_completion_in_the_abort_gap_still_flushes_a_marker_row() {
    let (_tmp, services, _bus, agent_id, _ws) = setup().await;

    {
        // Mid-turn: a slot is open but nothing has streamed into it yet.
        let _guard = services.begin_live_turn(&agent_id, "m1", &now_iso());
        // The teardown path pins the slot…
        assert!(
            services.live_turn(&agent_id).is_some(),
            "slot open mid-turn"
        );
        services.pin_live_turn(&agent_id);
        // …and in the pin→abort gap the turn completes normally with zero
        // blocks: `run_prompt_turn` persists nothing and clears the slot.
        services.clear_unpinned_live_turn(&agent_id);
    }

    let flushed = services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("the pin keeps the slot alive through a zero-output turn end");
    assert!(
        !flushed.had_output,
        "a zero-block turn produced no output — the stop-redelivery arm depends on this"
    );
    assert_eq!(
        flushed.outcome.appended_message_id(),
        Some("m1"),
        "the interrupted marker row is still recorded"
    );

    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 1, "exactly the marker row");
    assert_eq!(messages[0].content, json!([]), "empty blocks, as flushed");
    assert_eq!(
        messages[0].metadata.as_ref().expect("metadata")["interrupted"],
        json!(true)
    );
}

/// monorepo#2110 — the REAL prompt-turn end must leave a pinned slot to the
/// teardown flush, not just the `clear_unpinned_live_turn` helper the
/// simulation above calls directly. Drives `run_prompt_turn` against a mock
/// whose `session/prompt` response is held open, pins in that window (as the
/// teardown paths do before `worker.abort()`), then releases the turn to
/// complete normally with zero output: `run_prompt_turn` persists no row and
/// its turn-end clear runs for real — the pinned slot must survive it for the
/// flush that owns it.
#[tokio::test]
async fn normal_zero_output_turn_end_leaves_the_pinned_slot_to_the_teardown_flush() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent, release) = connect_gated_prompt(Vec::new());

    let turn = {
        let services = services.clone();
        let agent_id = agent_id.clone();
        let workspace_id = workspace_id.clone();
        tokio::spawn(async move {
            services
                .run_connection_prompt_turn(
                    &conn,
                    &mut note_rx,
                    &agent_id,
                    &workspace_id,
                    ACP_SID,
                    vec![text_block("hi")],
                    None,
                )
                .await
        })
    };
    // The slot opens at turn start; the gate holds the turn there.
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        async {
            while services.live_turn(&agent_id).is_none() {
                tokio::task::yield_now().await;
            }
        },
    )
    .await
    .expect("the turn opens its live slot");
    // The teardown path pins…
    services.pin_live_turn(&agent_id);
    // …and the turn completes normally with zero blocks.
    release.send(()).expect("mock alive");
    let stop = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        turn,
    )
    .await
    .expect("turn completes")
    .expect("worker task")
    .expect("prompt turn ok");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    let slot = services
        .live_turn(&agent_id)
        .expect("the real turn-end clear leaves the pinned slot to the teardown flush");
    assert!(slot.flush_pending, "the pin survives the turn end");
    assert!(slot.blocks.is_empty(), "zero-output turn");

    let flushed = services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("the pinned slot is still there to flush");
    assert!(!flushed.had_output, "a zero-block turn produced no output");
    assert!(
        flushed.outcome.appended_message_id().is_some(),
        "the interrupted marker row is recorded"
    );
}

/// The teardown flush only owns a PINNED slot. An unpinned slot present at
/// flush time is not this teardown's turn — it is the NEXT turn's, begun in
/// the pin→flush window (`begin_live_turn` replaces the slot wholesale,
/// unpinned) — and flushing it would persist a live turn as interrupted under
/// its freshly minted id, poisoning the id the worker's own append still
/// needs. The flush must leave it untouched and report nothing pinned.
#[tokio::test]
async fn interrupt_flush_leaves_an_unpinned_slot_alone() {
    let (_tmp, services, _bus, agent_id, _ws) = setup().await;
    // The next turn's slot: begun after the teardown's pinned slot was
    // replaced — never pinned by this teardown.
    services.set_live_turn(&agent_id, "m2", partial_blocks());

    let flushed = services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await;
    assert!(
        flushed.is_none(),
        "an unpinned slot is not this flush's to persist"
    );
    assert!(
        services.live_turn(&agent_id).is_some(),
        "the live turn's slot stays published"
    );
    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert!(
        messages.is_empty(),
        "no interrupted row was recorded for the live turn"
    );
}

/// monorepo#2140 — the suspend-enrollment flush must not release a pin a
/// concurrent teardown holds. It flushes caller-held content (its synthetic
/// turn never enters the slots map), so its slot clear is pin-respecting: the
/// pinned slot survives to the teardown's flush, which absorbs the
/// `agent_message.id` UNIQUE collision with the enrollment's row and keeps the
/// slot-derived `had_output` — instead of reading `None` as "no turn in
/// flight" and arming a zero-output stop-redelivery for a turn that DID
/// produce output.
#[tokio::test]
async fn suspend_enrollment_flush_leaves_a_foreign_pin_to_its_teardown() {
    let (_tmp, services, _bus, agent_id, _ws) = setup().await;

    // A teardown pinned the in-flight slot…
    services.set_live_turn(&agent_id, "m1", partial_blocks());
    services.pin_live_turn(&agent_id);
    // …and in the abort gap the worker classifies a suspend interrupt and
    // flushes its caller-held content (the enroll path: `owns_slot: false`).
    let live = super::LiveTurnSnapshot {
        message_id: "m1".to_string(),
        blocks: partial_blocks(),
        final_text_block_open: false,
        started_at: "2026-01-01T00:00:00Z".to_string(),
        last_activity_at: "2026-01-01T00:00:00Z".to_string(),
        flush_pending: false,
        flush_failed: false,
        pending_prefix: None,
        tool_tally: super::ToolTallyCell::default(),
        held_text: None,
    };
    let enrolled = services
        .flush_partial_turn_on_interruption(
            &agent_id,
            live,
            super::InterruptReason::SystemSuspend,
            None,
            false,
        )
        .await;
    assert_eq!(
        enrolled,
        super::InterruptFlushOutcome::Appended("m1".to_string()),
        "the enrollment row is durable"
    );
    assert!(
        services
            .live_turn(&agent_id)
            .is_some_and(|l| l.flush_pending),
        "the enrollment flush leaves the foreign pin in place"
    );

    // The teardown's own flush still finds its pinned slot: the UNIQUE
    // collision with the enrollment row is absorbed and `had_output` keeps
    // the truth — the turn produced output, so no stop-redelivery.
    let flushed = services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("the pinned slot survived to its owner");
    match &flushed.outcome {
        super::InterruptFlushOutcome::AlreadyInterrupted {
            message_id,
            metadata,
        } => {
            assert_eq!(message_id, "m1", "the enrollment row won the collision");
            assert_eq!(
                metadata.get("interrupted"),
                Some(&json!(true)),
                "the collision is reported as an interrupted row, not a completed turn: {metadata}"
            );
            assert_eq!(
                metadata.get("interruptReason"),
                Some(&json!("system_suspend")),
                "the durable row's own reason is surfaced: {metadata}"
            );
        }
        other => panic!("expected AlreadyInterrupted, got {other:?}"),
    }
    assert!(
        flushed.outcome.appended_message_id().is_none(),
        "this flush appended nothing"
    );
    assert!(flushed.had_output, "the turn really did produce output");
    assert!(
        services.live_turn(&agent_id).is_none(),
        "the owning flush releases the pin"
    );
}

/// A partial tail flushed at interruption can already carry a proposal block
/// (the interrupt landed after the propose tool call): the flush records its
/// `{proposalId, messageId}` entry into the session's pending-proposals list
/// exactly as a normal turn-end persist would, so an interrupted turn's
/// proposal stays discoverable through the `AgentLite` projection.
#[tokio::test]
async fn interrupt_flush_records_pending_proposals_from_the_partial_tail() {
    let (_tmp, services, _bus, agent_id, _ws) = setup().await;

    let proposal = json!({
        "kind": "settings-change",
        "applyToolCallId": "tc-flush-1",
        "preview": { "title": "Update Setting" },
        "payload": { "key": "k", "value": "v" },
    });
    let blocks = vec![
        json!({ "id": "m1:0", "type": "text", "text": "Proposing… " }),
        json!({
            "type": "resource",
            "id": "m1:1",
            "resource": {
                "uri": "intent-proposal://settings-change/tc-flush-1",
                "name": "Update Setting",
                "mimeType": "application/vnd.intent.proposal+json",
                "text": serde_json::to_string(&proposal).unwrap(),
            }
        }),
    ];
    let live = super::LiveTurnSnapshot {
        message_id: "m1".to_string(),
        blocks,
        final_text_block_open: false,
        started_at: "2026-01-01T00:00:00Z".to_string(),
        last_activity_at: "2026-01-01T00:00:00Z".to_string(),
        flush_pending: false,
        flush_failed: false,
        pending_prefix: None,
        tool_tally: super::ToolTallyCell::default(),
        held_text: None,
    };
    let flushed = services
        .flush_partial_turn_on_interruption(
            &agent_id,
            live,
            super::InterruptReason::UserStop,
            None,
            true,
        )
        .await;
    assert_eq!(
        flushed,
        super::InterruptFlushOutcome::Appended("m1".to_string()),
        "the partial row is durable"
    );

    let session = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("session");
    let pending = session.pending_proposals();
    assert_eq!(
        pending
            .iter()
            .map(|p| (p.proposal_id.as_str(), p.message_id.as_str()))
            .collect::<Vec<_>>(),
        vec![("tc-flush-1", "m1")],
        "the flushed tail's proposal is recorded as pending"
    );
}

/// An interrupted turn's row keeps the turn's real start (when its live slot
/// opened), not the flush time, so a stopped turn reports how long it ran
/// (PROTOCOL §7.4).
#[tokio::test]
async fn interrupt_flush_stamps_the_turn_window_from_the_live_slot() {
    let (_tmp, services, _bus, agent_id, _ws) = setup().await;
    let live = super::LiveTurnSnapshot {
        message_id: "m1".to_string(),
        blocks: partial_blocks(),
        final_text_block_open: false,
        started_at: "2026-01-01T00:00:00Z".to_string(),
        last_activity_at: "2026-01-01T00:00:05Z".to_string(),
        flush_pending: false,
        flush_failed: false,
        pending_prefix: None,
        tool_tally: super::ToolTallyCell::default(),
        held_text: None,
    };
    let flushed = services
        .flush_partial_turn_on_interruption(
            &agent_id,
            live,
            super::InterruptReason::UserStop,
            None,
            true,
        )
        .await;
    assert_eq!(
        flushed,
        super::InterruptFlushOutcome::Appended("m1".to_string())
    );

    let messages = services
        .store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    let metadata = messages[0].metadata.as_ref().expect("row metadata");
    assert_eq!(metadata["interruptReason"], json!("user_stop"));
    assert_eq!(metadata["turnStartedAt"], json!("2026-01-01T00:00:00Z"));
    assert_turn_timing(&messages[0]);
}

/// The abandoned mark must not widen either pin-respecting clear
/// ([`LiveTurn::flush_failed`]'s contract): the aborted worker's
/// [`LiveTurnGuard`] drop can run AFTER the flush gave up — `worker.abort()`
/// cancels at the next await point, unordered against the interrupt path's
/// flush — and both it and the normal turn-end clear key on `flush_pending`
/// alone. A slot that is pinned AND abandoned is the only copy of the
/// content, so both must leave it; only a new turn's claim may reap it
/// (`try_begin_drops_a_slot_whose_flush_already_gave_up`).
#[tokio::test]
async fn abandoned_slot_survives_guard_drop_and_turn_end_clear() {
    let (_tmp, services, _bus, _seeded, _ws) = setup().await;
    // Deliberately NOT the seeded agent: no agent_session row, so the flush's
    // INSERT fails the `agent_message.agent_id` foreign key — the genuine
    // store error that drives the give-up arm.
    let agent_id = AgentId::from("agent-abandoned");

    let guard = services.begin_live_turn(&agent_id, "m-abandoned", &now_iso());
    services.set_live_turn(&agent_id, "m-abandoned", partial_blocks());
    services.pin_live_turn(&agent_id);
    let flushed = services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("the pinned slot was there to flush");
    assert_eq!(
        flushed.outcome,
        super::InterruptFlushOutcome::Failed,
        "precondition: the store rejected the append, so nothing was persisted"
    );
    assert!(
        services
            .live_turn(&agent_id)
            .is_some_and(|s| s.flush_pending && s.flush_failed),
        "precondition: the give-up arm kept the slot pinned and marked it abandoned"
    );

    // The aborted worker's delayed guard drop…
    drop(guard);
    assert!(
        services.live_turn(&agent_id).is_some(),
        "the guard drop leaves an abandoned slot alone — it is the only copy of the content"
    );

    // …and a turn end reaching the pin-respecting clear.
    services.clear_unpinned_live_turn(&agent_id);
    assert!(
        services.live_turn(&agent_id).is_some(),
        "the turn-end clear leaves an abandoned slot alone too"
    );
}

/// A tool-ONLY turn keeps ticking (monorepo#1414): a turn that streams three
/// tool calls and no assistant text still emits `agent:stream:activity`, each
/// ping carrying `lastToolUse { name, status }` for the call just recorded.
/// The throttle still applies — the burst lands inside one 1 s window, so the
/// leading-edge ping is the only guaranteed one.
#[tokio::test]
async fn tool_only_turn_emits_throttled_activity_with_last_tool_use() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let (conn, mut note_rx, _agent) = connect_with(prompt_updates_tools_only());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let stop = services
        .run_connection_prompt_turn(
            &conn,
            &mut note_rx,
            &agent_id,
            &workspace_id,
            ACP_SID,
            vec![text_block("hi")],
            None,
        )
        .await
        .expect("turn completes");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    let mut events: Vec<Event> = Vec::new();
    while !events.iter().any(|e| e.event_type == "agent:idle") {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        events.extend(batch);
    }

    let activities: Vec<&Event> = events
        .iter()
        .filter(|e| e.event_type == "agent:stream:activity")
        .collect();
    assert!(
        !activities.is_empty(),
        "a turn with no assistant text still emits activity from the tool arm"
    );
    // Sanity cap, not throttle verification: the turn has exactly three
    // potential emitters, so this only guards against a future fixture change
    // multiplying the emit count. The deterministic window-boundary coverage
    // lives in `activity_throttle_window_is_shared_between_chunk_and_tool_arms`
    // below. Deliberately not tightened to `< 3` — the throttle is real-clock
    // based, so a >1s gap between updates on a loaded machine legitimately
    // produces up to three emits.
    assert!(
        activities.len() <= 3,
        "at most one ping per tool call: {}",
        activities.len()
    );
    // The leading-edge ping describes the FIRST tool call and carries no
    // preview text (nothing streamed).
    let first = activities[0];
    assert_eq!(first.data["agentId"], json!("agent-1"));
    assert!(
        first.data["messageId"].is_string(),
        "activity carries the turn's messageId"
    );
    assert_eq!(
        first.data["lastToolUse"],
        json!({ "name": "bash", "status": "started" }),
        "tool-arm activity carries the just-recorded call's name + status"
    );
    assert!(
        first.data.get("lastAgentResponse").is_none(),
        "no assistant text streamed → no preview field"
    );
    for ev in &activities {
        assert!(
            ev.data["lastToolUse"]["name"].is_string(),
            "every tool-arm ping names the tool"
        );
        assert!(
            ev.data.get("content").is_none(),
            "activity payload never carries transcript content"
        );
    }
}

/// Both emit arms share ONE per-agent throttle window: a text chunk's ping
/// suppresses an immediately following tool call's ping (and vice versa),
/// while the window elapsing re-opens the gate for whichever arm comes next.
/// Drives `route_notification` directly so the window boundaries are
/// deterministic. The throttle reads a real `Instant` (tokio paused time cannot
/// help), so the first two routes are adjacent awaits deliberately: if >1s of
/// wall clock elapsed between them the `t1` ping would no longer be suppressed
/// and the count would read 3 — a rare failure here is host scheduling noise,
/// not a regression.
#[tokio::test]
async fn activity_throttle_window_is_shared_between_chunk_and_tool_arms() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let mut transcript = super::Transcript::new("m1".to_string());
    services.set_live_turn(&agent_id, "m1", Vec::new());

    let chunk_note = |text: &str| IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": text } }
        }),
    };
    let tool_note = |id: &str, title: &str| IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": id,
                "title": title, "kind": "execute", "status": "in_progress",
                "rawInput": { "cmd": "x" } }
        }),
    };

    // Leading edge on the chunk arm.
    services
        .route_notification(
            &chunk_note("Hello\n"),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    // Same window → the tool arm is suppressed.
    services
        .route_notification(
            &tool_note("t1", "bash: one"),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    // Window elapses → the tool arm emits.
    tokio::time::sleep(super::ACTIVITY_THROTTLE + Duration::from_millis(50)).await;
    services
        .route_notification(
            &tool_note("t2", "view: src/lib.rs"),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    // Same window again → the chunk arm is now the suppressed one.
    services
        .route_notification(
            &chunk_note("more\n"),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;

    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let activities: Vec<&Event> = events
        .iter()
        .filter(|e| e.event_type == "agent:stream:activity")
        .collect();
    assert_eq!(
        activities.len(),
        2,
        "one ping per shared window, regardless of which arm opened it: {:?}",
        events
            .iter()
            .map(|e| e.event_type.as_str())
            .collect::<Vec<_>>()
    );
    assert!(
        activities[0].data.get("lastToolUse").is_none(),
        "the chunk-arm ping carries no lastToolUse"
    );
    assert_eq!(
        activities[1].data["lastToolUse"],
        json!({ "name": "view", "status": "started" }),
        "the second window's ping came from the tool arm"
    );
    assert_eq!(
        activities[1].data["lastAgentResponse"],
        json!("Hello"),
        "tool-arm pings carry the same live preview fields as chunk-arm pings"
    );
}

// --- Thinking blocks (streamed reasoning) ---------------------------------

fn thought_note(text: &str) -> IncomingNotification {
    IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_thought_chunk",
                "content": { "type": "text", "text": text } }
        }),
    }
}

fn message_note(text: &str) -> IncomingNotification {
    IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": text } }
        }),
    }
}

/// Consecutive thought chunks coalesce into ONE `thinking` block, and a
/// thought↔text switch (either direction) closes the open block and starts a
/// new one — so thought → text → thought persists three interleaved blocks in
/// stream order.
#[tokio::test]
async fn thought_chunks_coalesce_and_interleave_with_text() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m1".to_string());
    services.set_live_turn(&agent_id, "m1", Vec::new());

    for note in [
        thought_note("Let me "),
        thought_note("think."),
        message_note("Answer: "),
        message_note("42."),
        thought_note("Double-checking."),
    ] {
        assert!(
            services
                .route_notification(&note, &agent_id, &workspace_id, &mut transcript)
                .await,
            "every chunk (thought or text) is a turn update"
        );
    }

    let blocks = transcript.into_blocks();
    assert_eq!(
        blocks,
        vec![
            json!({ "type": "thinking", "id": "m1:0", "text": "Let me think." }),
            json!({ "type": "text", "id": "m1:1", "text": "Answer: 42." }),
            json!({ "type": "thinking", "id": "m1:2", "text": "Double-checking." }),
        ],
        "consecutive thoughts merge; each thought↔text switch opens a new block"
    );
}

/// A tool call breaks an open `thinking` block exactly as it breaks a text
/// block, and the thought resumed after it lands in a fresh block.
#[tokio::test]
async fn tool_call_breaks_an_open_thinking_block() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m1".to_string());
    services.set_live_turn(&agent_id, "m1", Vec::new());

    let tool = IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": "t1",
                "title": "bash: ls", "kind": "execute", "status": "in_progress",
                "rawInput": { "cmd": "ls" } }
        }),
    };
    for note in [thought_note("Plan it."), tool, thought_note("Read it.")] {
        services
            .route_notification(&note, &agent_id, &workspace_id, &mut transcript)
            .await;
    }

    let blocks = transcript.into_blocks();
    let types: Vec<&str> = blocks
        .iter()
        .map(|b| b["type"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(types, vec!["thinking", "tool_use", "thinking"]);
    assert_eq!(blocks[0]["text"], json!("Plan it."));
    assert_eq!(blocks[2]["text"], json!("Read it."));
}

/// Thought chunks stream as `chat:stream:delta` with `blockType: "thinking"`
/// on their own stable block id, and never leak into the
/// `agent:stream:activity` live preview (`lastAgentResponse`/`digest`).
#[tokio::test]
async fn thought_deltas_carry_thinking_block_type_and_skip_live_previews() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let mut transcript = super::Transcript::new("m1".to_string());
    services.set_live_turn(&agent_id, "m1", Vec::new());

    for note in [thought_note("Reasoning...\n"), thought_note("more\n")] {
        services
            .route_notification(&note, &agent_id, &workspace_id, &mut transcript)
            .await;
    }

    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let deltas: Vec<&Event> = events
        .iter()
        .filter(|e| e.event_type == "chat:stream:delta")
        .collect();
    assert_eq!(deltas.len(), 2, "one delta per thought chunk");
    for d in &deltas {
        assert_eq!(d.data["blockType"], json!("thinking"));
        assert_eq!(d.data["blockIndex"], json!(0), "coalesced onto one block");
        assert_eq!(d.data["blockId"], json!("m1:0"));
    }
    assert_eq!(deltas[0].data["content"], json!("Reasoning...\n"));

    for a in events
        .iter()
        .filter(|e| e.event_type == "agent:stream:activity")
    {
        assert!(
            a.data.get("lastAgentResponse").is_none() && a.data.get("digest").is_none(),
            "thought text never feeds the live preview: {:?}",
            a.data
        );
    }
}

/// Thought text is excluded from the text-block extraction the agent-list
/// previews read, while assistant text in the same turn still counts.
#[tokio::test]
async fn thought_text_is_absent_from_text_block_extraction() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m1".to_string());
    services.set_live_turn(&agent_id, "m1", Vec::new());

    for note in [thought_note("secret reasoning"), message_note("Done.")] {
        services
            .route_notification(&note, &agent_id, &workspace_id, &mut transcript)
            .await;
    }
    assert_eq!(transcript.text_block_strings(), vec!["Done.".to_string()]);

    // A turn that streamed ONLY reasoning contributes no preview text and
    // leaves no open final text block.
    let mut thought_only = super::Transcript::new("m2".to_string());
    services
        .route_notification(
            &thought_note("only reasoning"),
            &agent_id,
            &workspace_id,
            &mut thought_only,
        )
        .await;
    assert!(thought_only.text_block_strings().is_empty());
    assert!(!thought_only.final_text_block_open());
    assert_eq!(
        thought_only.snapshot_blocks(),
        vec![json!({ "type": "thinking", "id": "m2:0", "text": "only reasoning" })],
        "the live-turn snapshot carries the in-flight thinking block"
    );
}

// --- Group-tag-bearing turns (monorepo#2029 audit) -------------------------

/// The FE opens a `<group:Name>` display section on the text block carrying the
/// tag and swallows every LATER block in the message, so the daemon's ordering
/// invariant is load-bearing for grouping: the text block that opened the group
/// must sit at an index BEFORE the tool blocks it should contain, on BOTH the
/// mid-turn snapshot path ([`Transcript::snapshot_blocks`], what a
/// `chat.subscribe` arriving mid-turn reconstructs the in-flight message from)
/// and the persisted path ([`Transcript::into_blocks`]) — with block ids stable
/// (`{messageId}:{index}`, never renumbered) as the turn grows.
///
/// Drives the real shape: a group-opening text chunk (split mid-tag, as it
/// streams) → `tool_call` → `tool_call_update(completed)` → more text → two
/// more tool calls, asserting the invariant after EVERY step.
#[tokio::test]
async fn group_opening_text_block_precedes_its_tool_blocks_in_snapshot_and_persist() {
    const GROUP_TEXT: &str =
        "<group:Prepping>\nI'll set the workspace title and dig into the debug bundle.";
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let mut transcript = super::Transcript::new("m1".to_string());
    services.set_live_turn(&agent_id, "m1", Vec::new());

    let tool_note = |id: &str, title: &str| IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": id,
                "title": title, "kind": "execute", "status": "in_progress",
                "rawInput": { "cmd": "x" } }
        }),
    };
    let done_note = |id: &str| IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": id,
                "status": "completed", "rawOutput": { "summary": "ok" } }
        }),
    };

    // Index 0 must stay the group-opening text block for the whole turn, and
    // every tool block must land after it.
    let assert_group_invariant = |blocks: &[Value], step: &str| {
        assert_eq!(
            blocks[0]["type"], "text",
            "{step}: block 0 is the group-opening text block: {blocks:?}"
        );
        assert_eq!(
            blocks[0]["id"], "m1:0",
            "{step}: the group-opening block keeps its id"
        );
        assert_eq!(
            blocks[0]["text"], GROUP_TEXT,
            "{step}: the group tag + header text is intact"
        );
        for (index, block) in blocks.iter().enumerate() {
            assert_eq!(
                block["id"],
                json!(format!("m1:{index}")),
                "{step}: block ids stay {{messageId}}:{{index}}"
            );
            if matches!(block["type"].as_str(), Some("tool_use" | "tool_result")) {
                assert!(index > 0, "{step}: no tool block precedes the group open");
            }
        }
    };

    // The live-turn slot (the `chat.subscribe` mid-turn reconstruction source)
    // must carry exactly the snapshot the transcript reports.
    let assert_slot_matches = |step: &str, expected: &[Value]| {
        let live = services.live_turn(&agent_id).expect("live turn slot open");
        assert_eq!(
            live.blocks, expected,
            "{step}: the live-turn slot mirrors snapshot_blocks()"
        );
    };

    // Step 1 — the group-opening text, streamed split across the `>` so the
    // tag itself spans two chunks (they coalesce onto one block).
    for chunk in ["<group:Prep", "ping>\nI'll set the workspace title "] {
        services
            .route_notification(
                &message_note(chunk),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
    }
    services
        .route_notification(
            &message_note("and dig into the debug bundle."),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    let snap = transcript.snapshot_blocks();
    assert_eq!(
        snap,
        vec![json!({ "type": "text", "id": "m1:0", "text": GROUP_TEXT })],
        "the pending chunk buffer surfaces as the block index it will flush into"
    );
    assert_group_invariant(&snap, "after group-opening text");
    assert_slot_matches("after group-opening text", &snap);

    // Step 2 — first tool call: flushes the open text block at index 0 and
    // appends `tool_use` at index 1.
    services
        .route_notification(
            &tool_note("t1", "bash: title"),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    let snap = transcript.snapshot_blocks();
    let types: Vec<&str> = snap.iter().map(|b| b["type"].as_str().unwrap()).collect();
    assert_eq!(types, vec!["text", "tool_use"]);
    assert_group_invariant(&snap, "after first tool_call");
    assert_slot_matches("after first tool_call", &snap);

    // Step 3 — completion appends the `tool_result`; the text block does not move.
    services
        .route_notification(&done_note("t1"), &agent_id, &workspace_id, &mut transcript)
        .await;
    let snap = transcript.snapshot_blocks();
    let types: Vec<&str> = snap.iter().map(|b| b["type"].as_str().unwrap()).collect();
    assert_eq!(types, vec!["text", "tool_use", "tool_result"]);
    assert_group_invariant(&snap, "after tool_call_update(completed)");
    assert_slot_matches("after tool_call_update(completed)", &snap);

    // Step 4 — more text lands in a NEW block after the tool blocks (the group
    // opened at index 0 still spans everything after it).
    services
        .route_notification(
            &message_note("Now reading the bundle."),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    // Step 5 — two more tool calls after that text.
    for (id, title) in [("t2", "view: bundle.json"), ("t3", "bash: grep")] {
        services
            .route_notification(
                &tool_note(id, title),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
    }
    let snap = transcript.snapshot_blocks();
    let types: Vec<&str> = snap.iter().map(|b| b["type"].as_str().unwrap()).collect();
    assert_eq!(
        types,
        vec![
            "text",
            "tool_use",
            "tool_result",
            "text",
            "tool_use",
            "tool_use"
        ],
        "blocks accumulate in stream order"
    );
    assert_group_invariant(&snap, "after trailing text + tool calls");
    assert_slot_matches("after trailing text + tool calls", &snap);

    // The live `chat:stream:delta` / `agent:tool:call` block identities agree
    // with the snapshot positions: the group-opening chunks all name `m1:0`,
    // and every tool event names a strictly later index.
    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    let group_deltas: Vec<&Event> = events
        .iter()
        .filter(|e| e.event_type == "chat:stream:delta" && e.data["blockIndex"] == json!(0))
        .collect();
    assert_eq!(
        group_deltas.len(),
        3,
        "the three group-opening chunks coalesce onto block 0"
    );
    for d in &group_deltas {
        assert_eq!(d.data["blockId"], json!("m1:0"));
        assert_eq!(d.data["blockType"], json!("text"));
    }
    for e in events.iter().filter(|e| e.event_type == "agent:tool:call") {
        assert!(
            e.data["blockIndex"].as_u64().unwrap() > 0,
            "no tool event claims the group-opening block index: {:?}",
            e.data
        );
    }

    // The persisted block sequence matches the last snapshot exactly — the
    // delta-accumulated, snapshot-reconstructed, and persisted views agree.
    let persisted = transcript.into_blocks();
    assert_eq!(
        persisted, snap,
        "into_blocks() equals the final snapshot_blocks()"
    );
    assert_group_invariant(&persisted, "persisted");
}

/// PARALLEL tools (Claude Code fires several before any completes) push a
/// completion's `tool_result` to the CURRENT end of the block list — NOT to its
/// `tool_use` index + 1 — because a later call's `tool_use` already took that
/// slot. Pins the transcript-side indices the `chat.subscribe` forwarder must
/// reproduce live; it no longer predicts them (monorepo#2029), it reads the
/// real ids off the event — see
/// [`tool_call_events_carry_real_result_block_ids_for_parallel_completions`].
/// The group-opening text block at index 0 is unaffected either way.
#[tokio::test]
async fn interleaved_tool_completions_append_results_at_the_current_end() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m1".to_string());
    services.set_live_turn(&agent_id, "m1", Vec::new());

    let tool_note = |id: &str| IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": id,
                "title": "bash: x", "kind": "execute", "status": "in_progress",
                "rawInput": { "cmd": "x" } }
        }),
    };
    let done_note = |id: &str| IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": id,
                "status": "completed", "rawOutput": { "summary": "ok" } }
        }),
    };

    for note in [
        message_note("<group:Prepping>\nHeader."),
        tool_note("t1"),
        tool_note("t2"),
        done_note("t1"),
        done_note("t2"),
    ] {
        services
            .route_notification(&note, &agent_id, &workspace_id, &mut transcript)
            .await;
    }

    let blocks = transcript.into_blocks();
    let shape: Vec<(&str, &str)> = blocks
        .iter()
        .map(|b| {
            (
                b["type"].as_str().unwrap(),
                b["id"].as_str().unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(
        shape,
        vec![
            ("text", "m1:0"),
            ("tool_use", "m1:1"),
            ("tool_use", "m1:2"),
            ("tool_result", "m1:3"),
            ("tool_result", "m1:4"),
        ],
        "t1's result lands at index 3 (the end), not at its tool_use index + 1"
    );
    assert_eq!(blocks[3]["tool_use_id"], json!("t1"));
    assert_eq!(blocks[4]["tool_use_id"], json!("t2"));
}

/// monorepo#2029: the `agent:tool:call` event names the REAL `tool_result`
/// block id (`resultBlockId`), so the live `chat.subscribe` delta path never
/// has to predict it. Shape (a): assistant text INTERLEAVES between a call and
/// its completion, so the durable transcript flushes that text into the index
/// the old `tool_use + 1` prediction would have claimed — the prediction landed
/// on a legitimate `text` block (the one that can carry a `<group:Name>`
/// opener) and clobbered it on every id-keyed client until `stream:end`.
#[tokio::test]
async fn tool_call_event_carries_the_real_result_block_id_when_text_interleaves() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let mut transcript = super::Transcript::new("m1".to_string());
    services.set_live_turn(&agent_id, "m1", Vec::new());

    for note in [
        message_note("I'll run the tests. "),
        tool_call_note("t1"),
        message_note("<group:Setup>\nChecking output. "),
        tool_done_note("t1"),
    ] {
        services
            .route_notification(&note, &agent_id, &workspace_id, &mut transcript)
            .await;
    }

    let blocks = transcript.into_blocks();
    let shape: Vec<(&str, &str)> = blocks
        .iter()
        .map(|b| (b["type"].as_str().unwrap(), b["id"].as_str().unwrap()))
        .collect();
    assert_eq!(
        shape,
        vec![
            ("text", "m1:0"),
            ("tool_use", "m1:1"),
            ("text", "m1:2"),
            ("tool_result", "m1:3"),
        ],
        "the interleaved text owns m1:2; the real result is m1:3"
    );

    let events = drain_tool_call_events(&mut sub).await;
    assert_result_ids_match_transcript(&events, &blocks);
    let completed = events
        .iter()
        .find(|e| e.data["status"] == json!("completed"))
        .expect("a completed agent:tool:call event");
    assert_eq!(completed.data["blockId"], json!("m1:1"));
    assert_eq!(
        completed.data["resultBlockId"],
        json!("m1:3"),
        "the event names the real result id, NOT the tool_use index + 1 (m1:2)"
    );
    assert_eq!(completed.data["resultBlockIndex"], json!(3));
    let started = events
        .iter()
        .find(|e| e.data["status"] != json!("completed"))
        .expect("a started agent:tool:call event");
    assert!(
        started.data.get("resultBlockId").is_none(),
        "a call with no result block yet carries no resultBlockId: {:?}",
        started.data
    );
}

/// monorepo#2029, shape (b): PARALLEL calls (Claude Code's normal mode). Both
/// `tool_use` blocks land before either result, so `tool_use + 1` named the
/// SECOND call's `tool_use` — live, t2's tool row was overwritten by t1's
/// result. Each completion event now names the result id its own block took.
#[tokio::test]
async fn tool_call_events_carry_real_result_block_ids_for_parallel_completions() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let mut transcript = super::Transcript::new("m1".to_string());
    services.set_live_turn(&agent_id, "m1", Vec::new());

    for note in [
        message_note("Running both. "),
        tool_call_note("t1"),
        tool_call_note("t2"),
        tool_done_note("t1"),
        tool_done_note("t2"),
    ] {
        services
            .route_notification(&note, &agent_id, &workspace_id, &mut transcript)
            .await;
    }

    let blocks = transcript.into_blocks();
    let shape: Vec<(&str, &str)> = blocks
        .iter()
        .map(|b| (b["type"].as_str().unwrap(), b["id"].as_str().unwrap()))
        .collect();
    assert_eq!(
        shape,
        vec![
            ("text", "m1:0"),
            ("tool_use", "m1:1"),
            ("tool_use", "m1:2"),
            ("tool_result", "m1:3"),
            ("tool_result", "m1:4"),
        ]
    );

    let events = drain_tool_call_events(&mut sub).await;
    assert_result_ids_match_transcript(&events, &blocks);
    let result_id_for = |tool_call_id: &str| -> Value {
        events
            .iter()
            .find(|e| {
                e.data["toolCallId"] == json!(tool_call_id)
                    && e.data["status"] == json!("completed")
            })
            .expect("completion event")
            .data["resultBlockId"]
            .clone()
    };
    assert_eq!(
        result_id_for("t1"),
        json!("m1:3"),
        "t1's result is m1:3 — m1:2 belongs to t2's tool_use"
    );
    assert_eq!(result_id_for("t2"), json!("m1:4"));
}

fn tool_call_note(id: &str) -> IncomingNotification {
    IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call", "toolCallId": id,
                "title": "bash: x", "kind": "execute", "status": "in_progress",
                "rawInput": { "cmd": "x" } }
        }),
    }
}

fn tool_done_note(id: &str) -> IncomingNotification {
    IncomingNotification {
        method: "session/update".to_string(),
        params: json!({
            "sessionId": ACP_SID,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": id,
                "status": "completed", "rawOutput": { "summary": "ok" } }
        }),
    }
}

async fn drain_tool_call_events(sub: &mut crate::Subscription) -> Vec<Event> {
    let mut events: Vec<Event> = Vec::new();
    while let Ok(Some(batch)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        sub.recv(),
    )
    .await
    {
        events.extend(batch);
    }
    events.retain(|e| e.event_type == "agent:tool:call");
    assert!(!events.is_empty(), "the turn published tool call events");
    events
}

/// Every id an `agent:tool:call` event carries resolves to the block of the
/// matching type in the DURABLE transcript — the live/persisted parity the
/// `chat.subscribe` mapper relies on now that it stamps these ids verbatim.
fn assert_result_ids_match_transcript(events: &[Event], blocks: &[Value]) {
    for e in events {
        let block_id = e.data["blockId"].as_str().expect("blockId");
        let use_block = blocks
            .iter()
            .find(|b| b["id"] == json!(block_id))
            .unwrap_or_else(|| panic!("blockId {block_id} exists in the transcript"));
        assert_eq!(use_block["type"], json!("tool_use"));
        assert_eq!(use_block["toolCallId"], e.data["toolCallId"]);
        let Some(result_id) = e.data.get("resultBlockId").and_then(Value::as_str) else {
            continue;
        };
        let result_block = blocks
            .iter()
            .find(|b| b["id"] == json!(result_id))
            .unwrap_or_else(|| panic!("resultBlockId {result_id} exists in the transcript"));
        assert_eq!(
            result_block["type"],
            json!("tool_result"),
            "resultBlockId {result_id} names a tool_result, not {:?}",
            result_block["type"]
        );
        assert_eq!(
            result_block["tool_use_id"], e.data["toolCallId"],
            "resultBlockId {result_id} names THIS call's result"
        );
    }
}

/// The session-open orchestrator resolution is gated on the provider: only
/// the claude-code `_meta` branch consumes the decision, so every other
/// provider short-circuits to `false` — even for a specialist whose role
/// resolves (or snapshots) as orchestrator.
#[tokio::test]
async fn resolve_session_is_orchestrator_gated_on_provider() {
    let (_tmp, services, _bus, agent_id, _ws) = setup().await;
    let mut stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("session");
    // A historical bundle without a snapshot still restricts Coordinator.
    stored.harness_version = "3.5".to_string();
    stored.specialist = Some("spec-writer".to_string());
    assert!(
        services
            .resolve_session_is_orchestrator("claude-code", &stored)
            .await
    );
    for provider in ["auggie", "droid", "grok", "codex", "mock"] {
        assert!(
            !services
                .resolve_session_is_orchestrator(provider, &stored)
                .await,
            "{provider} must skip orchestrator resolution"
        );
    }
    stored.harness_version = intent_core::CURRENT_HARNESS_VERSION.to_string();
    stored.specialist = Some("developer".to_string());
    assert!(
        !services
            .resolve_session_is_orchestrator("claude-code", &stored)
            .await,
        "Developer retains editing tools"
    );
    // Plain agents resolve false even on claude-code.
    stored.specialist = None;
    assert!(
        !services
            .resolve_session_is_orchestrator("claude-code", &stored)
            .await
    );
}

/// The frozen creation-time snapshot (`metadata.specialistIsOrchestrator`)
/// decides the session-open resolution without live specialist resolution:
/// a `false` snapshot overrides the historical-name fallback and a `true`
/// snapshot holds without any resolvable specialist file.
#[tokio::test]
async fn resolve_session_is_orchestrator_prefers_frozen_snapshot() {
    let (_tmp, services, _bus, agent_id, _ws) = setup().await;
    let mut stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("session");
    stored.specialist = Some("spec-writer".to_string());
    stored.metadata = Some(json!({ "specialistIsOrchestrator": false }));
    assert!(
        !services
            .resolve_session_is_orchestrator("claude-code", &stored)
            .await,
        "a false snapshot beats the historical-name fallback"
    );
    stored.specialist = Some("custom-orch".to_string());
    stored.metadata = Some(json!({ "specialistIsOrchestrator": true }));
    assert!(
        services
            .resolve_session_is_orchestrator("claude-code", &stored)
            .await,
        "a true snapshot holds without a resolvable specialist file"
    );
}

/// Legacy live resolution (no frozen snapshot) resolves the project tier via
/// the workspace's `repositoryPath` fallback (monorepo#3778): a
/// direct-checkout workspace persisting only `repositoryPath` still finds an
/// orchestrator-role specialist under `<repo>/.intent/specialists/`.
#[tokio::test]
async fn resolve_session_is_orchestrator_project_tier_via_repository_path() {
    let (_tmp, services, _bus, agent_id, _ws) = setup().await;

    let repo = crate::tests::test_tempdir("intentd-orch-repo-");
    let project_dir = repo.path().join(".intent").join("specialists");
    std::fs::create_dir_all(&project_dir).expect("project specialists dir");
    std::fs::write(
        project_dir.join("custom-orch.md"),
        "---\nname: \"Custom Orch\"\ndescription: \"d\"\nrole: \"orchestrator\"\n---\n\nbody",
    )
    .expect("write specialist");

    let ws2 = WorkspaceId::from("ws-repo-only-orch");
    let mut row = workspace(&ws2);
    row.repository_path = Some(repo.path().to_string_lossy().into_owned());
    services
        .store
        .insert_workspace(&row)
        .await
        .expect("insert ws2");

    let mut stored = services
        .store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("session");
    stored.workspace_id = ws2;
    stored.specialist = Some("custom-orch".to_string());
    stored.metadata = None;
    assert!(
        services
            .resolve_session_is_orchestrator("claude-code", &stored)
            .await,
        "project-tier orchestrator must resolve via repositoryPath fallback"
    );
}

/// Classification pin for [`super::is_acp_auth_required`]: the dedicated
/// `Auth` variant and RPC errors matching the shared auth-required matcher
/// (401 code or auth-flavored message, e.g. claude-code's `-32000
/// "Authentication required"`, intent-hq/intent#3178) are auth-required;
/// other RPC errors and transport failures are not.
#[test]
fn is_acp_auth_required_classifies_variants() {
    use intent_acp::{AcpError, JsonRpcError};
    let rpc = |code: i64, message: &str| {
        AcpError::Rpc(JsonRpcError {
            code,
            message: message.to_string(),
            data: None,
        })
    };
    assert!(super::is_acp_auth_required(&AcpError::Auth(
        "login required".into()
    )));
    assert!(super::is_acp_auth_required(&rpc(
        -32000,
        "Authentication required"
    )));
    assert!(super::is_acp_auth_required(&rpc(401, "nope")));
    assert!(!super::is_acp_auth_required(&rpc(-32603, "internal error")));
    assert!(!super::is_acp_auth_required(&AcpError::Transport(
        "pipe closed".into()
    )));
}

#[test]
fn claude_expired_oauth_maps_startup_errors_to_login_remedy() {
    use intent_acp::{AcpError, JsonRpcError};

    struct ClearClaudeAuth;
    impl Drop for ClearClaudeAuth {
        fn drop(&mut self) {
            crate::provider_auth::seed_auth_verdict_for_tests("claude-code", None);
        }
    }
    let _cleanup = ClearClaudeAuth;
    for context in ["session/new", "session/load"] {
        crate::provider_auth::seed_auth_verdict_for_tests("claude-code", Some(true));
        let error = AcpError::Rpc(JsonRpcError {
            code: -32603,
            message: "Internal error: Failed to authenticate: OAuth session expired and could not be refreshed".into(),
            data: Some(json!({"errorKind": "authentication_failed"})),
        });
        let mapped = super::map_acp_session_error(context, &error, "claude-code");
        let expected = format!(
            "{context}: {}",
            crate::provider_auth::not_authenticated_message("claude-code")
        );
        assert!(
            expected.contains(&intent_providers::login_command("claude-code")),
            "{expected}"
        );
        assert!(
            matches!(mapped, intent_core::Error::InvalidParams(ref message) if message == &expected),
            "{mapped:?}"
        );
        assert_eq!(
            crate::provider_auth::cached_auth_verdict("claude-code"),
            Some(false)
        );
    }
}

#[test]
fn auth_looking_error_data_does_not_classify_unrelated_rpc_errors() {
    use intent_acp::{AcpError, JsonRpcError};

    for data in [
        json!({"errorKind": "authentication_failed"}),
        json!({"output": "Unauthorized 401: OAuth session expired and could not be refreshed"}),
        json!("Failed to authenticate: OAuth session expired and could not be refreshed"),
    ] {
        let error = AcpError::Rpc(JsonRpcError {
            code: -32603,
            message: "Internal error".into(),
            data: Some(data),
        });
        assert!(!super::is_acp_auth_required(&error), "{error:?}");
    }
}

/// [`super::map_acp_session_error`] (intent-hq/intent#3941): an
/// auth-required ACP failure maps to the same actionable
/// `Error::InvalidParams` login message the create/delegate gate emits AND
/// demotes the provider's cached auth verdict to a hard `false`; any other
/// failure keeps the opaque `Error::Internal("{context} failed: {e}")`
/// shape and leaves the cache alone.
#[test]
fn map_acp_session_error_maps_auth_and_demotes_verdict() {
    use intent_acp::{AcpError, JsonRpcError};
    use intent_core::Error;
    // "pi" is a probe provider no other test seeds, so the demotion is
    // observable without racing parallel gate tests (which use "mock").
    crate::provider_auth::seed_auth_verdict_for_tests("pi", None);

    let err = super::map_acp_session_error(
        "session/new",
        &AcpError::Rpc(JsonRpcError {
            code: -32000,
            message: "Authentication required".into(),
            data: None,
        }),
        "pi",
    );
    match err {
        Error::InvalidParams(msg) => {
            assert!(msg.starts_with("session/new: "), "{msg}");
            assert!(
                msg.contains(&crate::provider_auth::not_authenticated_message("pi")),
                "{msg}"
            );
        }
        other => panic!("expected InvalidParams, got {other:?}"),
    }
    assert_eq!(
        crate::provider_auth::cached_auth_verdict("pi"),
        Some(false),
        "auth-required failure must demote the cached verdict"
    );
    crate::provider_auth::seed_auth_verdict_for_tests("pi", None);

    let err = super::map_acp_session_error(
        "session/prompt",
        &AcpError::Transport("pipe closed".into()),
        "pi",
    );
    match err {
        Error::Internal(msg) => {
            assert!(msg.starts_with("session/prompt failed:"), "{msg}");
        }
        other => panic!("expected Internal, got {other:?}"),
    }
    assert_eq!(
        crate::provider_auth::cached_auth_verdict("pi"),
        None,
        "non-auth failure must not touch the cached verdict"
    );
}

/// The auth-mapped `session/prompt` failure is recognized by the turn
/// worker's dedupe classifier so the terminal `agent:failed` +
/// `agent:stream:end` pair is emitted exactly once (PR #1650 review): the
/// composed message (`"session/prompt: "` + the shared login message) must
/// start with `PROMPT_AUTH_REQUIRED_PREFIX` for every provider the runtime
/// can demote, and only that `InvalidParams` shape classifies.
#[test]
fn prompt_auth_required_turn_error_matches_mapped_shape() {
    use intent_core::Error;
    for id in [
        "auggie",
        "claude-code",
        "codex",
        "opencode",
        "droid",
        "pi",
        "cursor",
    ] {
        let msg = format!(
            "session/prompt: {}",
            crate::provider_auth::not_authenticated_message(id)
        );
        assert!(
            msg.starts_with(super::PROMPT_AUTH_REQUIRED_PREFIX),
            "{id}: {msg}"
        );
        assert!(
            msg.contains(super::PROMPT_AUTH_REQUIRED_MARKER),
            "{id}: {msg}"
        );
        assert!(
            super::prompt_auth_required_turn_error(&Error::InvalidParams(msg)),
            "{id}"
        );
    }
    // Other InvalidParams shapes, mid-string mentions, and Internal errors
    // never classify — they still need the worker-emitted event pair. In
    // particular the turn-start disabled-provider rejection
    // (intent-hq/intent#5737) shares the `session/prompt: provider "` prefix
    // but is raised BEFORE any spawn, with no pair emitted.
    let disabled = crate::agent_ops::ensure_provider_enabled(
        "session/prompt",
        "codex",
        crate::provider_enablement::ProviderEnablement::saved_for_test(
            &std::collections::BTreeMap::from([("codex".to_string(), false)]),
            None,
        ),
    )
    .expect_err("codex disabled");
    assert!(
        matches!(&disabled, Error::InvalidParams(m) if m.starts_with(super::PROMPT_AUTH_REQUIRED_PREFIX)),
        "the disabled rejection shares the prefix, which is why the marker exists: {disabled:?}"
    );
    for err in [
        disabled,
        Error::InvalidParams("agent.create: provider \"pi\" is not authenticated".into()),
        Error::InvalidParams(format!(
            "bad params: {}session/prompt: provider \"pi\"",
            "prefix "
        )),
        Error::Internal(format!(
            "session/prompt: {}",
            crate::provider_auth::not_authenticated_message("pi")
        )),
    ] {
        assert!(!super::prompt_auth_required_turn_error(&err), "{err:?}");
    }
}

/// The auth-required `session/load` mapping is recognized by
/// `load_auth_required_error` so `AgentManager::start_session` propagates the
/// actionable login error instead of falling through to recreate (PR #1650
/// review): the composed message (`"session/load: "` + the shared login
/// message) must start with `LOAD_AUTH_REQUIRED_PREFIX` for every demotable
/// provider, and only that `InvalidParams` shape classifies.
#[test]
fn load_auth_required_error_matches_mapped_shape() {
    use intent_core::Error;
    for id in [
        "auggie",
        "claude-code",
        "codex",
        "opencode",
        "droid",
        "pi",
        "cursor",
    ] {
        let msg = format!(
            "session/load: {}",
            crate::provider_auth::not_authenticated_message(id)
        );
        assert!(
            msg.starts_with(super::LOAD_AUTH_REQUIRED_PREFIX),
            "{id}: {msg}"
        );
        assert!(
            super::load_auth_required_error(&Error::InvalidParams(msg)),
            "{id}"
        );
    }
    // An agent reopened with `session/resume` (dsh) maps the same way.
    let msg = format!(
        "session/resume: {}",
        crate::provider_auth::not_authenticated_message("dsh")
    );
    assert!(msg.starts_with(super::RESUME_AUTH_REQUIRED_PREFIX), "{msg}");
    assert!(super::load_auth_required_error(&Error::InvalidParams(msg)));
    // Ordinary load failures (the Internal wrapper) and other InvalidParams
    // shapes never classify — start_session still falls through to recreate.
    for err in [
        Error::Internal("session/load failed: transport closed".into()),
        Error::InvalidParams(format!(
            "session/prompt: {}",
            crate::provider_auth::not_authenticated_message("pi")
        )),
    ] {
        assert!(!super::load_auth_required_error(&err), "{err:?}");
    }
}

// ---------------------------------------------------------------------------
// Text-block `media` sidecar (§7.1): header-only Markdown image dimension
// probe on the streaming write path.
// ---------------------------------------------------------------------------

/// A probe context rooted in a scratch dir: `<dir>/root` is the workspace
/// root, `<dir>/assets` the assets root, workspace `ws-1`.
fn probe_context(dir: &std::path::Path) -> super::ProbeContext {
    std::fs::create_dir_all(dir.join("root")).unwrap();
    super::ProbeContext {
        workspace_id: "ws-1".to_string(),
        workspace_root: dir.join("root").to_string_lossy().into_owned(),
        assets_root: Some(dir.join("assets")),
        ..Default::default()
    }
}

fn write_png(path: &std::path::Path, w: u32, h: u32) {
    crate::image_dimensions::tests::write_image(path, w, h, image::ImageFormat::Png);
}

/// A reference split across chunks resolves exactly once — on the chunk that
/// completes it — and the flushed block carries the union of every entry the
/// chunks resolved; a block that resolved nothing carries no `media` key.
#[tokio::test]
async fn media_sidecar_resolves_split_reference_once_and_persists_union() {
    let dir = crate::test_support::test_tempdir("media-split-");
    write_png(&dir.path().join("assets/ws-1/a.png"), 640, 480);
    write_png(&dir.path().join("root/docs/b.png"), 8, 9);
    let mut t =
        super::Transcript::new("m1".to_string()).with_probe_context(probe_context(dir.path()));

    t.push_chunk("See ![shot](workspace-asset://ws-1/a.p", false);
    assert_eq!(
        t.probe_new_images().await,
        None,
        "incomplete reference resolves nothing"
    );
    t.push_chunk("ng) and ![b](docs/b.png).", false);
    assert_eq!(
        t.probe_new_images().await.map(Value::Object),
        Some(json!({
            "workspace-asset://ws-1/a.png": { "width": 640, "height": 480 },
            "docs/b.png": { "width": 8, "height": 9 },
        })),
        "the completing chunk carries both entries"
    );
    t.push_chunk(
        " Again ![shot](workspace-asset://ws-1/a.png) and ![x](https://e.com/x.png).",
        false,
    );
    assert_eq!(
        t.probe_new_images().await,
        None,
        "a repeated src and an https source add no NEW entry"
    );
    assert_eq!(
        t.snapshot_blocks()[0]["media"],
        json!({
            "workspace-asset://ws-1/a.png": { "width": 640, "height": 480 },
            "docs/b.png": { "width": 8, "height": 9 },
        }),
        "the mid-turn snapshot carries the union so far"
    );

    // A tool block closes the text block; the next text block starts clean.
    t.push_block(json!({ "type": "tool_use", "name": "t", "input": {} }));
    t.push_chunk("no images here", false);
    assert_eq!(t.probe_new_images().await, None);

    let blocks = t.into_blocks();
    assert_eq!(
        blocks[0]["media"],
        json!({
            "workspace-asset://ws-1/a.png": { "width": 640, "height": 480 },
            "docs/b.png": { "width": 8, "height": 9 },
        }),
        "persisted media = union of what was sent live"
    );
    assert_eq!(blocks[0]["text"].as_str().unwrap().matches("![").count(), 4);
    assert!(
        blocks[2].get("media").is_none(),
        "no media key when nothing resolved"
    );
}

/// The per-turn probe cache serves a repeated `src` without touching the
/// filesystem again: the file is deleted after its first probe and a later
/// block still resolves it.
#[tokio::test]
async fn media_sidecar_probe_cache_serves_repeats_across_blocks() {
    let dir = crate::test_support::test_tempdir("media-cache-");
    let png = dir.path().join("root/shot.png");
    write_png(&png, 31, 17);
    let mut t =
        super::Transcript::new("m1".to_string()).with_probe_context(probe_context(dir.path()));

    t.push_chunk("![a](shot.png)", false);
    assert!(t.probe_new_images().await.is_some());
    std::fs::remove_file(&png).unwrap();
    t.push_block(json!({ "type": "tool_use", "name": "t", "input": {} }));
    t.push_chunk("![again](shot.png)", false);
    assert_eq!(
        t.probe_new_images().await.map(Value::Object),
        Some(json!({ "shot.png": { "width": 31, "height": 17 } })),
        "cache hit — the file is gone"
    );
    assert_eq!(
        t.into_blocks()[2]["media"],
        json!({ "shot.png": { "width": 31, "height": 17 } })
    );
}

/// At most [`super::MAX_IMAGE_REFS_PER_BLOCK`] references are examined per
/// text block; the cap resets on the next block.
#[tokio::test]
async fn media_sidecar_caps_references_per_block() {
    let dir = crate::test_support::test_tempdir("media-cap-");
    let cap = super::MAX_IMAGE_REFS_PER_BLOCK;
    for i in 0..=cap {
        write_png(&dir.path().join(format!("root/i{i}.png")), 4, 4);
    }
    let mut t =
        super::Transcript::new("m1".to_string()).with_probe_context(probe_context(dir.path()));
    let refs = (0..=cap).fold(String::new(), |mut acc, i| {
        acc.push_str("![i](i");
        acc.push_str(&i.to_string());
        acc.push_str(".png) ");
        acc
    });
    t.push_chunk(&refs, false);
    let media = t.probe_new_images().await.expect("entries resolved");
    assert_eq!(
        media.len(),
        cap,
        "the {}th reference is not examined",
        cap + 1
    );
    assert!(!media.contains_key(&format!("i{cap}.png")));
    t.push_chunk(&format!("![late](i{cap}.png)"), false);
    assert_eq!(
        t.probe_new_images().await,
        None,
        "past the cap nothing more is examined"
    );

    t.push_block(json!({ "type": "tool_use", "name": "t", "input": {} }));
    t.push_chunk(&format!("![late](i{cap}.png)"), false);
    assert!(t.probe_new_images().await.is_some(), "the cap is per block");
}

/// Reasoning never resolves entries, and a probe-less transcript (no
/// context) leaves every block untouched.
#[tokio::test]
async fn media_sidecar_skips_thinking_and_probeless_transcripts() {
    let dir = crate::test_support::test_tempdir("media-skip-");
    write_png(&dir.path().join("root/shot.png"), 3, 3);
    let mut t =
        super::Transcript::new("m1".to_string()).with_probe_context(probe_context(dir.path()));
    t.push_chunk("![a](shot.png)", true);
    assert_eq!(t.probe_new_images().await, None);
    let blocks = t.into_blocks();
    assert_eq!(blocks[0]["type"], "thinking");
    assert!(blocks[0].get("media").is_none());

    let mut t = super::Transcript::new("m1".to_string());
    t.push_chunk("![a](shot.png)", false);
    assert_eq!(t.probe_new_images().await, None);
    assert!(t.into_blocks()[0].get("media").is_none());
}

/// End to end through `route_notification`: the `chat:stream:delta` event of
/// the chunk that completes a reference carries `media`; earlier chunks do
/// not.
#[tokio::test]
async fn chunk_delta_event_carries_media_for_the_completing_chunk() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let dir = crate::test_support::test_tempdir("media-event-");
    write_png(&dir.path().join("assets/ws-1/a.png"), 20, 10);
    let mut transcript =
        super::Transcript::new("m1".to_string()).with_probe_context(probe_context(dir.path()));
    services.set_live_turn(&agent_id, "m1", Vec::new());
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    for note in [
        message_note("Here: ![a](workspace-asset://ws-1/"),
        message_note("a.png) done"),
    ] {
        services
            .route_notification(&note, &agent_id, &workspace_id, &mut transcript)
            .await;
    }
    let mut deltas: Vec<Event> = Vec::new();
    while deltas.len() < 2 {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription open");
        deltas.extend(
            batch
                .into_iter()
                .filter(|e| e.event_type == "chat:stream:delta"),
        );
    }
    assert!(deltas[0].data.get("media").is_none());
    assert_eq!(
        deltas[1].data["media"],
        json!({ "workspace-asset://ws-1/a.png": { "width": 20, "height": 10 } })
    );
    assert_eq!(deltas[1].data["blockType"], "text");
    assert_eq!(
        transcript.into_blocks()[0]["media"],
        json!({ "workspace-asset://ws-1/a.png": { "width": 20, "height": 10 } })
    );
}

#[path = "review_startup_tests.rs"]
mod review_startup_tests;

/// A runtime auth-required failure on a named-profile session (PROTOCOL
/// §5.54) demotes only that profile's saved-settings verdict: the base
/// provider's Default verdict and every other profile stay untouched, on
/// `session/new`, `session/load` and `session/prompt` alike.
mod profile_auth_failure_tests {
    use super::*;

    fn auth_required() -> Value {
        json!({ "code": -32000, "message": "Authentication required" })
    }

    /// Mock adapter: `initialize` advertises `loadSession`; `failing` answers
    /// with an auth-required RPC error, every other method succeeds.
    fn connect_failing(
        failing: &'static str,
    ) -> (
        Connection,
        mpsc::UnboundedReceiver<IncomingNotification>,
        JoinHandle<()>,
    ) {
        let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
        let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
        let agent = tokio::spawn(async move {
            let mut lines = BufReader::new(c2a_agent).lines();
            let mut write = a2c_agent;
            while let Ok(Some(line)) = lines.next_line().await {
                let Ok(value) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                let (Some(id), Some(method)) =
                    (value.get("id"), value.get("method").and_then(Value::as_str))
                else {
                    continue;
                };
                let resp = if method == failing {
                    json!({ "jsonrpc": "2.0", "id": id, "error": auth_required() })
                } else {
                    let result = match method {
                        "initialize" => json!({ "protocolVersion": 1,
                            "agentCapabilities": { "loadSession": true } }),
                        "session/new" => json!({ "sessionId": ACP_SID }),
                        "session/prompt" => json!({ "stopReason": "end_turn" }),
                        _ => json!({}),
                    };
                    json!({ "jsonrpc": "2.0", "id": id, "result": result })
                };
                write
                    .write_all(format!("{resp}\n").as_bytes())
                    .await
                    .unwrap();
                write.flush().await.unwrap();
            }
        });
        let (note_tx, note_rx) = mpsc::unbounded_channel();
        let hooks = ConnectionHooks {
            notifications: Some(note_tx),
            ..ConnectionHooks::default()
        };
        (
            Connection::new(c2a_client, a2c_client, None, hooks),
            note_rx,
            agent,
        )
    }

    struct Profiled {
        _tmp: TempDb,
        services: Services,
        agent_id: AgentId,
        workspace_id: WorkspaceId,
        work: intent_acp::ProfileEnv,
        personal: intent_acp::ProfileEnv,
    }

    async fn profiled() -> Profiled {
        let (tmp, services, _bus, agent_id, workspace_id) = setup().await;
        let services =
            services.with_secret_store(Arc::new(crate::settings::InMemorySecretStore::default()));
        let mut refs = Vec::new();
        for name in ["Work", "Personal"] {
            let created = services
                .provider_profiles_create_impl(
                    json!({ "baseProviderId": "claude-code", "name": name }),
                )
                .await
                .unwrap();
            refs.push(
                created["profile"]["providerRef"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }
        services
            .store
            .set_agent_session_model(&workspace_id, &agent_id, "m", Some(&refs[0]), &now_iso())
            .await
            .unwrap();
        let work = services
            .resolve_profile_env(&refs[0])
            .await
            .unwrap()
            .unwrap();
        let personal = services
            .resolve_profile_env(&refs[1])
            .await
            .unwrap()
            .unwrap();
        crate::provider_auth::seed_auth_verdict_for_tests("claude-code", Some(true));
        crate::provider_auth::promote_profile_auth_verdict(&work);
        crate::provider_auth::promote_profile_auth_verdict(&personal);
        Profiled {
            _tmp: tmp,
            services,
            agent_id,
            workspace_id,
            work,
            personal,
        }
    }

    fn assert_only_work_demoted(p: &Profiled, path: &str, err: &intent_core::Error) {
        assert!(
            matches!(err, intent_core::Error::InvalidParams(m) if m.contains("not authenticated")),
            "{path}: {err:?}"
        );
        assert_eq!(
            crate::provider_auth::cached_auth_verdict("claude-code"),
            Some(true),
            "{path}: the Default verdict is untouched"
        );
        assert_eq!(
            crate::provider_auth::cached_profile_auth_verdict(&p.work),
            Some(false),
            "{path}: the failing profile is demoted"
        );
        assert_eq!(
            crate::provider_auth::cached_profile_auth_verdict(&p.personal),
            Some(true),
            "{path}: another profile is untouched"
        );
    }

    #[intent_test_macros::daemon_test]
    async fn session_new_auth_failure_demotes_only_the_profile() {
        let p = profiled().await;
        let (conn, _rx, _agent) = connect_failing("session/new");
        let err = p
            .services
            .open_acp_session(&conn, &p.agent_id, "/tmp/ws", Vec::new())
            .await
            .unwrap_err();
        assert_only_work_demoted(&p, "session/new", &err);
    }

    #[intent_test_macros::daemon_test]
    async fn session_load_auth_failure_demotes_only_the_profile() {
        let p = profiled().await;
        p.services
            .store
            .set_acp_session_id(&p.workspace_id, &p.agent_id, ACP_SID)
            .await
            .unwrap();
        // Opened under Work's current settings (a session open records it).
        p.services
            .bind_native_session_settings(&p.workspace_id, &p.agent_id, p.work.fingerprint())
            .await;
        let (conn, _rx, _agent) = connect_failing("session/load");
        let err = p
            .services
            .resume_acp_session(&conn, &init_caps(true), &p.agent_id, "/tmp/ws", Vec::new())
            .await
            .unwrap_err();
        assert_only_work_demoted(&p, "session/load", &err);
    }

    #[intent_test_macros::daemon_test]
    async fn session_prompt_auth_failure_demotes_only_the_profile() {
        let p = profiled().await;
        let (conn, mut rx, _agent) = connect_failing("session/prompt");
        let err = p
            .services
            .run_connection_prompt_turn(
                &conn,
                &mut rx,
                &p.agent_id,
                &p.workspace_id,
                ACP_SID,
                vec![text_block("hi")],
                None,
            )
            .await
            .unwrap_err();
        assert_only_work_demoted(&p, "session/prompt", &err);
    }

    /// The `session/load` owner guard treats a profile reference as its own
    /// owner: a native session committed under Default (or another profile)
    /// is never offered to a profile, and vice versa.
    #[intent_test_macros::daemon_test]
    async fn session_load_never_offers_another_selections_native_session() {
        let p = profiled().await;
        p.services
            .store
            .set_acp_session_id(&p.workspace_id, &p.agent_id, ACP_SID)
            .await
            .unwrap();
        // Opened under Work's current settings (a session open records it).
        p.services
            .bind_native_session_settings(&p.workspace_id, &p.agent_id, p.work.fingerprint())
            .await;
        let work = p.work.provider_ref().to_string();
        for owner in ["claude-code", p.personal.provider_ref(), work.as_str()] {
            p.services
                .store
                .set_agent_session_last_turn_model(&p.workspace_id, &p.agent_id, Some("m"), owner)
                .await
                .unwrap();
            let (conn, _rx, _agent) = connect();
            let resumed = p
                .services
                .resume_acp_session(&conn, &init_caps(true), &p.agent_id, "/tmp/ws", Vec::new())
                .await
                .unwrap();
            assert_eq!(resumed.is_some(), owner == work, "owner {owner}");
        }
    }
}

/// Native-session ownership across profile switches and saved edits
/// (PROTOCOL §5.54): a native session belongs to the profile reference AND
/// the settings it was opened under, for both Codex and Claude Code.
mod profile_native_session_tests {
    use super::*;

    const BASES: [&str; 2] = ["codex", "claude-code"];

    /// The account-selecting variable of each base.
    fn account_key(base: &str) -> &'static str {
        if base == "codex" {
            "CODEX_HOME"
        } else {
            "CLAUDE_CONFIG_DIR"
        }
    }

    struct Profiled {
        _tmp: TempDb,
        services: Services,
        agent_id: AgentId,
        workspace_id: WorkspaceId,
        base: &'static str,
        work: String,
        personal: String,
    }

    async fn profiled(base: &'static str) -> Profiled {
        let (tmp, services, _bus, agent_id, workspace_id) = setup().await;
        let services =
            services.with_secret_store(Arc::new(crate::settings::InMemorySecretStore::default()));
        let mut refs = Vec::new();
        for name in ["Work", "Personal"] {
            let created = services
                .provider_profiles_create_impl(json!({
                    "baseProviderId": base,
                    "name": name,
                    "env": [{ "key": account_key(base), "kind": "set",
                              "value": format!("/accounts/{name}") }],
                }))
                .await
                .unwrap();
            refs.push(
                created["profile"]["providerRef"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }
        let personal = refs.pop().unwrap();
        let work = refs.pop().unwrap();
        let p = Profiled {
            _tmp: tmp,
            services,
            agent_id,
            workspace_id,
            base,
            work,
            personal,
        };
        p.select(&p.work.clone()).await;
        p
    }

    impl Profiled {
        /// `agent.setModel` to `reference`, keeping the same model.
        async fn select(&self, reference: &str) {
            self.services
                .store
                .set_agent_session_model(
                    &self.workspace_id,
                    &self.agent_id,
                    "same-model",
                    Some(reference),
                    &now_iso(),
                )
                .await
                .unwrap();
        }

        /// Commit `reference` as the owner of the stored native session
        /// (the turn-start identity commit).
        async fn commit_owner(&self, reference: &str) {
            self.services
                .store
                .set_agent_session_last_turn_model(
                    &self.workspace_id,
                    &self.agent_id,
                    Some("same-model"),
                    reference,
                )
                .await
                .unwrap();
        }

        async fn resumes(&self) -> bool {
            let (conn, _rx, _agent, _seen) = connect_recording();
            self.services
                .resume_acp_session(
                    &conn,
                    &init_caps(true),
                    &self.agent_id,
                    "/tmp/ws",
                    Vec::new(),
                )
                .await
                .unwrap()
                .is_some()
        }

        async fn open_new(&self) {
            let (conn, _rx, _agent, _seen) = connect_recording();
            let stored = self
                .services
                .store
                .get_agent_session_with_transcript(&self.agent_id)
                .await
                .unwrap();
            match stored.acp_session_id {
                None => {
                    self.services
                        .open_acp_session(&conn, &self.agent_id, "/tmp/ws", Vec::new())
                        .await
                        .unwrap();
                }
                Some(old) => {
                    self.services
                        .recreate_acp_session(&conn, &self.agent_id, &old, "/tmp/ws", Vec::new())
                        .await
                        .unwrap();
                }
            }
        }

        async fn saved_fingerprint(&self, reference: &str) -> String {
            self.services
                .resolve_profile_env(reference)
                .await
                .unwrap()
                .unwrap()
                .fingerprint()
                .to_owned()
        }

        async fn bound_fingerprint(&self) -> Option<String> {
            let stored = self
                .services
                .store
                .get_agent_session_with_transcript(&self.agent_id)
                .await
                .unwrap();
            stored
                .metadata
                .as_ref()
                .and_then(|m| m.get(crate::provider_profiles::NATIVE_SESSION_SETTINGS_KEY))
                .and_then(Value::as_str)
                .map(str::to_owned)
        }

        async fn edit_account(&self, reference: &str, value: &str) {
            let profile_id = reference.split('@').nth(1).unwrap();
            let updated = self
                .services
                .provider_profiles_update_impl(
                    profile_id.to_string(),
                    json!({ "env": [{ "key": account_key(self.base), "kind": "set",
                                      "value": value }] }),
                )
                .await
                .unwrap();
            assert_eq!(updated["activation"]["envChanged"], true);
        }
    }

    #[intent_test_macros::daemon_test]
    async fn a_new_native_session_is_bound_to_the_profile_settings_it_opened_under() {
        for base in BASES {
            let p = profiled(base).await;
            p.open_new().await;
            let work_fp = p.saved_fingerprint(&p.work).await;
            assert_eq!(p.bound_fingerprint().await, Some(work_fp), "{base}");
            p.commit_owner(&p.work).await;
            assert!(
                p.resumes().await,
                "{base}: unchanged settings resume natively"
            );
            // The binding is internal: it never reaches the agent projection.
            let lite = p
                .services
                .agent_get_op(p.agent_id.clone(), None)
                .await
                .unwrap();
            let wire = serde_json::to_value(&lite).unwrap();
            assert!(
                !wire.to_string().contains("nativeSessionSettings"),
                "{base}: {wire}"
            );
        }
    }

    #[intent_test_macros::daemon_test]
    async fn an_account_change_never_loads_the_earlier_native_session() {
        for base in BASES {
            let p = profiled(base).await;
            p.open_new().await;
            p.commit_owner(&p.work).await;
            let earlier = p.saved_fingerprint(&p.work).await;

            p.edit_account(&p.work, "/accounts/Other").await;
            // A process started now reads the saved (new) account: it must
            // not load the session owned by the earlier account/home.
            assert!(!p.resumes().await, "{base}: recreate with Intent history");

            // A process still running the earlier settings may keep its own
            // native session (running processes keep their settings).
            let lease = p
                .services
                .register_profile_process(
                    &p.workspace_id,
                    &p.agent_id,
                    &intent_acp::ProfileEnv::new(p.work.as_str(), earlier.as_str(), Vec::new()),
                )
                .await
                .unwrap();
            assert!(p.resumes().await, "{base}: the live earlier process");
            drop(lease);

            // The recreate binds the new session to the saved settings.
            p.open_new().await;
            let now = p.saved_fingerprint(&p.work).await;
            assert_ne!(now, earlier);
            assert_eq!(p.bound_fingerprint().await, Some(now), "{base}");
            assert!(p.resumes().await, "{base}: resumes under the new settings");
        }
    }

    #[intent_test_macros::daemon_test]
    async fn a_same_model_profile_switch_uses_a_native_session_owned_by_the_new_profile() {
        for base in BASES {
            let p = profiled(base).await;
            p.open_new().await;
            p.commit_owner(&p.work).await;

            // Work → Personal, same model: Work's native session is never
            // offered to Personal.
            p.select(&p.personal).await;
            assert!(
                !p.resumes().await,
                "{base}: Work's session is not Personal's"
            );
            p.open_new().await;
            let personal_fp = p.saved_fingerprint(&p.personal).await;
            assert_eq!(p.bound_fingerprint().await, Some(personal_fp), "{base}");
            p.commit_owner(&p.personal).await;
            assert!(
                p.resumes().await,
                "{base}: Personal resumes its own session"
            );

            // And back: Personal's session never returns to Work.
            p.select(&p.work).await;
            assert!(
                !p.resumes().await,
                "{base}: Personal's session is not Work's"
            );
        }
    }

    #[intent_test_macros::daemon_test]
    async fn an_unbound_profile_session_is_recreated_not_loaded() {
        for base in BASES {
            let p = profiled(base).await;
            p.services
                .store
                .set_acp_session_id(&p.workspace_id, &p.agent_id, ACP_SID)
                .await
                .unwrap();
            p.commit_owner(&p.work).await;
            assert!(!p.resumes().await, "{base}: no recorded settings, no load");
        }
    }
}

/// Usage stats (§5.36): a tool call counts once, at its first terminal
/// status. Repeated terminal updates, `error` then `completed`, and calls
/// still open at turn end never add to the tally.
#[tokio::test]
async fn tool_call_tally_counts_each_call_once_at_first_terminal_status() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m1".to_string());
    let updates = [
        json!({ "sessionUpdate": "tool_call", "toolCallId": "ok", "title": "Read",
                "kind": "read", "status": "in_progress" }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "ok", "status": "completed" }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "ok", "status": "completed" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "bad", "title": "Bash",
                "kind": "execute", "status": "in_progress" }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "bad", "status": "failed" }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "bad", "status": "completed" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "instant", "title": "Glob",
                "kind": "search", "status": "completed" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "open", "title": "Bash",
                "kind": "execute", "status": "in_progress" }),
    ];
    for update in &updates {
        services
            .route_notification(
                &tool_call_notification(update),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
    }
    assert_eq!(
        transcript.tool_tally.peek(),
        super::ToolCallTally {
            total: 3,
            failed: 1,
            ..Default::default()
        }
    );
}

/// Usage stats (§5.36, Code written card): the lines an agent's own edit
/// tools change are read from the tool call's `diff` content, as
/// claude-agent-acp sends it — a snippet diff at `tool_call`, then the
/// post-tool hunks (with context) that replace it, possibly after the
/// `completed` status. Each succeeded call counts its latest diff once; a
/// text-only replacement (a Write over a file too large to diff) clears the
/// optimistic creation diff; a failed call and a call still open at turn
/// end count nothing.
#[tokio::test]
async fn tool_call_tally_counts_lines_from_edit_diffs() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m1".to_string());
    let diff = |old: Option<&str>, new: &str| json!([{ "type": "diff", "path": "/w/a.rs", "oldText": old, "newText": new }]);
    let updates = [
        json!({ "sessionUpdate": "tool_call", "toolCallId": "edit", "title": "Edit a.rs",
                "kind": "edit", "status": "pending", "content": diff(Some("a\nb"), "A\nB") }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "edit", "status": "completed" }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "edit",
                "content": diff(Some("ctx\na\nb\nctx\na\nb"), "ctx\nA\nB\nctx\nA\nB") }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "edit", "status": "completed",
                "content": diff(Some("ctx\na\nb\nctx\na\nb"), "ctx\nA\nB\nctx\nA\nB") }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "write", "title": "Write b.rs",
                "kind": "edit", "status": "pending", "content": diff(None, "1\n2\n3") }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "write", "status": "completed" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "big", "title": "Write big.rs",
                "kind": "edit", "status": "pending", "content": diff(None, "1\n2\n3\n4\n5") }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "big", "status": "completed",
                "content": [{ "type": "content", "content": { "type": "text",
                              "text": "Updated big.rs (previous content too large to diff)" } }] }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "denied", "title": "Edit c.rs",
                "kind": "edit", "status": "pending", "content": diff(Some("x"), "y\nz") }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "denied", "status": "failed" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "open", "title": "Edit d.rs",
                "kind": "edit", "status": "pending", "content": diff(None, "q") }),
    ];
    for update in &updates {
        services
            .route_notification(
                &tool_call_notification(update),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
    }
    assert_eq!(
        transcript.tool_tally.peek(),
        super::ToolCallTally {
            total: 4,
            failed: 1,
            lines_added: 4 + 3,
            lines_deleted: 4,
        }
    );
}

/// Usage stats (§5.36): an agent stopped (or preempted) while its prompt is
/// still pending loses its worker — and with it the turn `Transcript` — so
/// the terminal tool-call tally rides the live-turn slot and is recorded by
/// the interrupt flush that persists the interrupted row. It counts exactly
/// once: a second flush of the same turn (the suspend enrollment racing a
/// teardown) adds nothing, and a cancelled turn adds no run or run time.
#[tokio::test]
async fn interrupted_turn_records_its_tool_tally_exactly_once() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m-stop".to_string());
    for update in [
        json!({ "sessionUpdate": "tool_call", "toolCallId": "ok", "title": "Read",
                "kind": "read", "status": "completed" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "bad", "title": "Bash",
                "kind": "execute", "status": "failed" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "open", "title": "Bash",
                "kind": "execute", "status": "in_progress" }),
    ] {
        services
            .route_notification(
                &tool_call_notification(&update),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
    }
    services.set_live_turn(&agent_id, "m-stop", Vec::new());
    services.update_live_turn(&agent_id, &mut transcript);
    services.pin_live_turn(&agent_id);
    // The worker is gone; only the pinned slot remains.
    drop(transcript);

    // A suspend enrollment flushing the same turn first, then the teardown.
    let enrolled = services
        .flush_partial_turn_on_interruption(
            &agent_id,
            services.live_turn(&agent_id).expect("pinned slot"),
            super::InterruptReason::SystemSuspend,
            None,
            false,
        )
        .await;
    assert_eq!(
        enrolled,
        super::InterruptFlushOutcome::Appended("m-stop".to_string())
    );
    services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("pinned slot flushed");
    services.store_tasks.drain_finite().await;

    let rows = services
        .store()
        .list_usage_stats_hourly()
        .await
        .expect("rows");
    let sum = |f: fn(&intent_store::UsageStatsRow) -> u64| rows.iter().map(f).sum::<u64>();
    assert_eq!(sum(|r| r.tool_calls), 2, "counted once, open call excluded");
    assert_eq!(sum(|r| r.tool_calls_failed), 1);
    assert_eq!(sum(|r| r.runs), 0, "a cancelled turn is not a run");
    assert_eq!(sum(|r| r.total_run_ms), 0);
}

/// Usage stats (§5.36): a wake turn schedules its tools-only write before
/// it appends the envelope. A stop that aborts the worker in that gap must
/// not let the interrupt flush record the same tally again — scheduling
/// the write consumes the live slot's tally.
#[tokio::test]
async fn wake_writer_consumes_the_tally_before_an_interrupt_flush() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m-wake".to_string());
    for update in [
        json!({ "sessionUpdate": "tool_call", "toolCallId": "ok", "title": "Read",
                "kind": "read", "status": "completed" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "bad", "title": "Bash",
                "kind": "execute", "status": "failed" }),
    ] {
        services
            .route_notification(
                &tool_call_notification(&update),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
    }
    services.set_live_turn(&agent_id, "m-wake", Vec::new());
    services.update_live_turn(&agent_id, &mut transcript);
    // The wake worker schedules its write, then is aborted before it
    // appends the envelope; a stop flushes the pinned slot.
    services.flush_tool_tally_detached(&agent_id, &workspace_id, transcript.tool_tally.claim());
    drop(transcript);
    services.pin_live_turn(&agent_id);
    services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("pinned slot flushed");
    services.store_tasks.drain_finite().await;

    let rows = services
        .store()
        .list_usage_stats_hourly()
        .await
        .expect("rows");
    let sum = |f: fn(&intent_store::UsageStatsRow) -> u64| rows.iter().map(f).sum::<u64>();
    assert_eq!(sum(|r| r.tool_calls), 2, "one tally, not two");
    assert_eq!(sum(|r| r.tool_calls_failed), 1);
    assert_eq!(sum(|r| r.runs), 0);
    assert_eq!(sum(|r| r.total_run_ms), 0);
}

/// Usage stats (§5.36): the concurrent overlap — a stop snapshots the live
/// slot (nonzero tally) BEFORE a still-running wake schedules its writer,
/// then wins the envelope append. Both writers claim the one tally from the
/// slot atomically, so only the first claim records it.
#[tokio::test]
async fn interrupt_snapshot_before_wake_claim_records_one_tally() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m-race".to_string());
    for update in [
        json!({ "sessionUpdate": "tool_call", "toolCallId": "ok", "title": "Read",
                "kind": "read", "status": "completed" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "bad", "title": "Bash",
                "kind": "execute", "status": "failed" }),
    ] {
        services
            .route_notification(
                &tool_call_notification(&update),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
    }
    services.set_live_turn(&agent_id, "m-race", Vec::new());
    services.update_live_turn(&agent_id, &mut transcript);
    services.pin_live_turn(&agent_id);
    // The stop copies the slot (tally included) first…
    let snapshot = services.live_turn(&agent_id).expect("pinned slot");
    assert_eq!(snapshot.tool_tally.peek().total, 2);
    // …the aborted wake still finishes scheduling its writer…
    services.flush_tool_tally_detached(&agent_id, &workspace_id, transcript.tool_tally.claim());
    drop(transcript);
    // …then the stop appends the row with its earlier copy.
    let outcome = services
        .flush_partial_turn_on_interruption(
            &agent_id,
            snapshot,
            super::InterruptReason::UserStop,
            None,
            true,
        )
        .await;
    assert_eq!(
        outcome,
        super::InterruptFlushOutcome::Appended("m-race".to_string())
    );
    services.store_tasks.drain_finite().await;

    let rows = services
        .store()
        .list_usage_stats_hourly()
        .await
        .expect("rows");
    let sum = |f: fn(&intent_store::UsageStatsRow) -> u64| rows.iter().map(f).sum::<u64>();
    assert_eq!(sum(|r| r.tool_calls), 2, "one claim, not two writes");
    assert_eq!(sum(|r| r.tool_calls_failed), 1);
    assert_eq!(sum(|r| r.runs), 0);
}

/// Usage stats (§5.36): the reverse cleanup order — the stop appends the
/// interrupted row, claims the tally and removes the live slot BEFORE the
/// already-running wake reaches its writer. The claim lives in a per-turn
/// cell shared by the transcript and the slot, so it survives the slot's
/// removal and the wake's late claim takes nothing.
#[tokio::test]
async fn interrupt_claim_and_cleanup_before_wake_claim_records_one_tally() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m-rev".to_string());
    for update in [
        json!({ "sessionUpdate": "tool_call", "toolCallId": "ok", "title": "Read",
                "kind": "read", "status": "completed" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "bad", "title": "Bash",
                "kind": "execute", "status": "failed" }),
    ] {
        services
            .route_notification(
                &tool_call_notification(&update),
                &agent_id,
                &workspace_id,
                &mut transcript,
            )
            .await;
    }
    services.set_live_turn(&agent_id, "m-rev", Vec::new());
    services.update_live_turn(&agent_id, &mut transcript);
    services.pin_live_turn(&agent_id);
    // The stop flushes first: appends, claims, and removes the slot.
    services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("pinned slot flushed");
    assert!(services.live_turn(&agent_id).is_none(), "slot removed");
    // The aborted wake's final poll then reaches its writer.
    services.flush_tool_tally_detached(&agent_id, &workspace_id, transcript.tool_tally.claim());
    services.store_tasks.drain_finite().await;

    let rows = services
        .store()
        .list_usage_stats_hourly()
        .await
        .expect("rows");
    let sum = |f: fn(&intent_store::UsageStatsRow) -> u64| rows.iter().map(f).sum::<u64>();
    assert_eq!(
        sum(|r| r.tool_calls),
        2,
        "the late wake claim takes nothing"
    );
    assert_eq!(sum(|r| r.tool_calls_failed), 1);
    assert_eq!(sum(|r| r.runs), 0);
    assert_eq!(sum(|r| r.total_run_ms), 0);
}

/// Route `updates` into `transcript` as `session/update` notifications.
async fn route_updates(
    services: &Services,
    agent_id: &AgentId,
    workspace_id: &WorkspaceId,
    transcript: &mut super::Transcript,
    updates: &[Value],
) {
    for update in updates {
        services
            .route_notification(
                &tool_call_notification(update),
                agent_id,
                workspace_id,
                transcript,
            )
            .await;
    }
}

/// A steer closes the assistant row (PROTOCOL §5.5): finished output stays
/// in the old row, in order and under its ids. Still-running tool calls and
/// any open streaming text/thinking block move intact to the new row, so a
/// steer never splits an in-flight block mid-stream.
#[tokio::test]
async fn steer_split_moves_only_running_tool_calls_to_the_new_row() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("before".to_string());
    route_updates(&services, &agent_id, &workspace_id, &mut transcript, &[
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "Looking." } }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "done", "title": "Read a.rs", "kind": "read", "status": "in_progress" }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "done", "status": "completed", "rawOutput": "ok" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "running", "title": "Run tests", "kind": "execute", "status": "in_progress" }),
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "Still running." } }),
    ])
    .await;
    let (old_id, kept) = transcript.split_off("after".into()).expect("split");
    assert_eq!(old_id, "before");
    let kept_ids: Vec<&str> = kept.iter().map(|b| b["id"].as_str().unwrap()).collect();
    assert_eq!(kept_ids, ["before:0", "before:1", "before:2"], "{kept:?}");
    assert_eq!(kept[0]["text"], "Looking.");
    assert_eq!(transcript.message_id(), "after");
    assert_eq!(transcript.pending_text_str(), "Still running.");
    route_updates(&services, &agent_id, &workspace_id, &mut transcript, &[
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": " Almost there." } }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "running", "status": "completed", "rawOutput": "passed" }),
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "Done." } }),
    ])
    .await;
    let blocks = transcript.into_blocks();
    let ids: Vec<&str> = blocks.iter().map(|b| b["id"].as_str().unwrap()).collect();
    assert_eq!(
        ids,
        ["after:0", "after:1", "after:2", "after:3"],
        "{blocks:?}"
    );
    assert_eq!(blocks[0]["type"], "tool_use");
    assert_eq!(blocks[0]["metadata"]["status"], "completed", "{blocks:?}");
    assert_eq!(blocks[1]["type"], "text");
    assert_eq!(blocks[1]["text"], "Still running. Almost there.");
    assert_eq!(blocks[2]["type"], "tool_result");
    assert_eq!(blocks[2]["output"], "passed");
    assert_eq!(blocks[3]["text"], "Done.");
}

/// Regression: a tool call the provider abandoned (Claude drops a partial
/// tool call when a steer arrives and never finishes it) stays open for the
/// rest of the turn. The next steer must still close the row with the work
/// finished after it, so that work shows above the steered row; only the
/// abandoned call and any open trailing text move.
#[tokio::test]
async fn steer_split_keeps_finished_work_after_an_abandoned_tool_call() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("before".to_string());
    route_updates(&services, &agent_id, &workspace_id, &mut transcript, &[
        json!({ "sessionUpdate": "tool_call", "toolCallId": "abandoned", "title": "Terminal", "kind": "execute", "status": "pending" }),
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "Delegating the GitLab task." } }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "grep", "title": "grep -n token", "kind": "execute", "status": "in_progress" }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "grep", "status": "completed", "rawOutput": "3 matches" }),
    ])
    .await;
    let (_, kept) = transcript.split_off("after".into()).expect("split");
    let kept_ids: Vec<&str> = kept.iter().map(|b| b["id"].as_str().unwrap()).collect();
    assert_eq!(kept_ids, ["before:1", "before:2", "before:3"], "{kept:?}");
    assert_eq!(kept[0]["text"], "Delegating the GitLab task.");
    assert_eq!(kept[2]["output"], "3 matches");
    let blocks = transcript.into_blocks();
    assert_eq!(blocks.len(), 1, "{blocks:?}");
    assert_eq!(blocks[0]["id"], "after:0");
    assert_eq!(blocks[0]["metadata"]["status"], "started");
}

/// Regression: steering mid-text-block (e.g. in the middle of a Markdown span)
/// keeps finished prior blocks in the closed row and moves the open text block
/// intact into the continued row so later chunks join without tearing syntax.
#[tokio::test]
async fn steer_split_keeps_open_text_block_intact_in_continued_row() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("before".to_string());
    route_updates(&services, &agent_id, &workspace_id, &mut transcript, &[
        json!({ "sessionUpdate": "tool_call", "toolCallId": "check", "title": "Check PR", "kind": "read", "status": "in_progress" }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "check", "status": "completed", "rawOutput": "ready" }),
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "All three are underway:\n\n1. **PR #404 (`LUL" } }),
    ])
    .await;
    let (_, kept) = transcript.split_off("after".into()).expect("split");
    assert_eq!(
        kept.len(),
        2,
        "only the finished tool blocks stay before the steer: {kept:?}"
    );
    assert_eq!(kept[0]["id"], "before:0");
    assert_eq!(kept[1]["id"], "before:1");
    transcript.push_chunk("-111`):** merging now.", false);
    let blocks = transcript.into_blocks();
    assert_eq!(blocks.len(), 1, "{blocks:?}");
    assert_eq!(blocks[0]["id"], "after:0");
    assert_eq!(
        blocks[0]["text"],
        "All three are underway:\n\n1. **PR #404 (`LUL-111`):** merging now."
    );
}

/// Regression: steering mid-thinking-block moves the open thinking block intact
/// into the continued row instead of splitting reasoning across two rows.
#[test]
fn steer_split_keeps_open_thinking_block_intact_in_continued_row() {
    let mut transcript = super::Transcript::new("before".to_string());
    transcript.push_chunk("Checking step ", true);
    let (_, kept) = transcript.split_off("after".into()).expect("split");
    assert!(
        kept.is_empty(),
        "open thinking block moves to the continued row: {kept:?}"
    );
    assert!(transcript.is_pending_thought());
    transcript.push_chunk("two.", true);
    let blocks = transcript.into_blocks();
    assert_eq!(blocks.len(), 1, "{blocks:?}");
    assert_eq!(blocks[0]["type"], "thinking");
    assert_eq!(blocks[0]["id"], "after:0");
    assert_eq!(blocks[0]["text"], "Checking step two.");
}

/// Regression: when only an open text block has streamed so far,
/// `split_steered_segment` persists no empty closed row, moves the open block
/// to the continued row on `live_turn`, and emits a `chat:stream:delta` for
/// the moved prefix at `textOffset: 0` so live subscribers keep the full text.
#[tokio::test]
async fn steer_split_with_only_open_text_persists_no_empty_row_and_emits_moved_delta() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let mut transcript = super::Transcript::new("before".to_string());
    let live_guard = services.begin_live_turn(&agent_id, "before", "2026-01-01T00:00:00Z");
    transcript.attach_live_slot(live_guard.slot());
    route_updates(&services, &agent_id, &workspace_id, &mut transcript, &[
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "1. **PR #404 (`LUL" } }),
    ])
    .await;
    // Wait for the initial chunk event before splitting.
    loop {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("initial delta timed out")
        .expect("subscription open");
        if batch
            .iter()
            .any(|ev| ev.event_type == intent_core::events::CHAT_STREAM_DELTA)
        {
            break;
        }
    }

    let mut seg_started = now_iso();
    assert!(
        services
            .split_steered_segment(
                &agent_id,
                &workspace_id,
                None,
                &mut transcript,
                &mut seg_started,
            )
            .await
    );
    assert!(
        services
            .store
            .get_agent_message_by_id(&agent_id, "before")
            .await
            .expect("read")
            .is_none(),
        "no empty closed assistant row may be persisted"
    );
    let next_id = transcript.message_id().to_string();
    assert_ne!(next_id, "before");
    let live = services.live_turn(&agent_id).expect("live turn");
    assert_eq!(live.message_id, next_id);
    assert_eq!(live.blocks.len(), 1);
    assert_eq!(live.blocks[0]["id"], format!("{next_id}:0"));
    assert_eq!(live.blocks[0]["text"], "1. **PR #404 (`LUL");

    let moved_delta = loop {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("moved delta timed out")
        .expect("subscription open");
        if let Some(ev) = batch
            .into_iter()
            .find(|ev| ev.event_type == intent_core::events::CHAT_STREAM_DELTA)
        {
            break ev.data;
        }
    };
    assert_eq!(moved_delta["messageId"], next_id);
    assert_eq!(moved_delta["blockId"], format!("{next_id}:0"));
    assert_eq!(moved_delta["blockType"], "text");
    assert_eq!(moved_delta["content"], "1. **PR #404 (`LUL");
    assert_eq!(moved_delta["textOffset"], 0);

    // Subsequent chunk appends with textOffset equal to the moved prefix length.
    route_updates(&services, &agent_id, &workspace_id, &mut transcript, &[
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "-111`):** done" } }),
    ])
    .await;
    let next_delta = loop {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("tail delta timed out")
        .expect("subscription open");
        if let Some(ev) = batch
            .into_iter()
            .find(|ev| ev.event_type == intent_core::events::CHAT_STREAM_DELTA)
        {
            break ev.data;
        }
    };
    assert_eq!(next_delta["messageId"], next_id);
    assert_eq!(next_delta["blockId"], format!("{next_id}:0"));
    assert_eq!(next_delta["content"], "-111`):** done");
    assert_eq!(next_delta["textOffset"], "1. **PR #404 (`LUL".len());

    let blocks = transcript.into_blocks();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0]["text"], "1. **PR #404 (`LUL-111`):** done");
    drop(live_guard);
}

/// Regression: a steer split must not flush text held by the leading-directive
/// filter into the closed row; it stays held for the continued row so a
/// directive split across chunks still resolves cleanly on `next_id`.
#[tokio::test]
async fn steer_split_preserves_held_leading_directive_for_continued_row() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("before".to_string());
    let live_guard = services.begin_live_turn(&agent_id, "before", "2026-01-01T00:00:00Z");
    transcript.attach_live_slot(live_guard.slot());
    route_updates(&services, &agent_id, &workspace_id, &mut transcript, &[
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "::b" } }),
    ])
    .await;
    assert_eq!(transcript.held_text().as_deref(), Some("::b"));
    let mut seg_started = now_iso();
    assert!(
        services
            .split_steered_segment(
                &agent_id,
                &workspace_id,
                None,
                &mut transcript,
                &mut seg_started,
            )
            .await
    );
    assert!(services
        .store
        .get_agent_message_by_id(&agent_id, "before")
        .await
        .expect("read")
        .is_none());
    assert_eq!(transcript.held_text().as_deref(), Some("::b"));
    route_updates(&services, &agent_id, &workspace_id, &mut transcript, &[
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "ar\nhello" } }),
    ])
    .await;
    let blocks = transcript.into_blocks();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0]["text"], "::bar\nhello");
    drop(live_guard);
}

/// Finished blocks stay in the closed row and an open text block moves intact
/// to the new row when no tool call is running.
#[tokio::test]
async fn steer_split_without_running_tools_keeps_finished_blocks_and_moves_open_text() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("before".to_string());
    route_updates(&services, &agent_id, &workspace_id, &mut transcript, &[
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "Finished before tool." } }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "done", "title": "Read a.rs", "kind": "read", "status": "in_progress" }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "done", "status": "completed", "rawOutput": "ok" }),
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "Open " } }),
    ])
    .await;
    let (_, kept) = transcript.split_off("after".into()).expect("split");
    assert_eq!(kept.len(), 3, "{kept:?}");
    assert_eq!(kept[0]["text"], "Finished before tool.");
    transcript.push_chunk("text.", false);
    let blocks = transcript.into_blocks();
    assert_eq!(blocks.len(), 1, "{blocks:?}");
    assert_eq!(blocks[0]["id"], "after:0");
    assert_eq!(blocks[0]["text"], "Open text.");
}

/// A running call whose own block was staged mid-turn under the old id
/// cannot move: the split is refused and the transcript is unchanged.
#[test]
fn steer_split_refuses_to_move_a_staged_block() {
    let mut transcript = super::Transcript::new("before".to_string());
    transcript.push_block(
        json!({ "type": "tool_use", "name": "Bash", "metadata": { "status": "in_progress" } }),
    );
    transcript.seed_open_tool_call_for_test("running", 0, true);
    assert!(transcript.split_off("after".into()).is_none());
    assert_eq!(transcript.message_id(), "before");
    assert_eq!(transcript.block_count(), 1);
}

/// Regression: a heavy finished block after a running call keeps its stored
/// body when the split closes the row. The running call leaves the closed
/// row, so the staged body moves to the block's new position in the same
/// write that stores the row.
#[tokio::test]
async fn steer_split_keeps_a_staged_body_that_shifts_in_the_closed_row() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let big_out = "o".repeat(64 * 1024);
    let mut transcript = super::Transcript::new("before".to_string());
    route_updates(&services, &agent_id, &workspace_id, &mut transcript, &[
        json!({ "sessionUpdate": "tool_call", "toolCallId": "running", "title": "Terminal", "kind": "execute", "status": "pending" }),
        json!({ "sessionUpdate": "tool_call", "toolCallId": "read", "title": "Read big.log", "kind": "read", "status": "in_progress" }),
        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "read", "status": "completed", "rawOutput": big_out }),
    ])
    .await;
    assert_eq!(
        transcript.block_at(2).expect("tool_result block")["outputTruncated"],
        json!(true),
        "the heavy output is staged mid-turn: {:?}",
        transcript.snapshot_blocks()
    );
    let mut segment_started_at = now_iso();
    assert!(
        services
            .split_steered_segment(
                &agent_id,
                &workspace_id,
                None,
                &mut transcript,
                &mut segment_started_at,
            )
            .await,
        "the turn splits"
    );
    let closed = services
        .store
        .get_agent_message_by_id(&agent_id, "before")
        .await
        .expect("read")
        .expect("the closed row is stored");
    let blocks = closed.content.as_array().expect("blocks");
    assert_eq!(blocks.len(), 2, "{blocks:?}");
    assert_eq!(blocks[1]["type"], "tool_result");
    assert_eq!(blocks[1]["output"], json!(big_out), "full body hydrates");
    assert!(blocks[1].get("outputTruncated").is_none());
    assert_eq!(transcript.block_count(), 1, "only the running call moved");
}

/// The interrupt path stores a pending steer prefix with the same staged
/// body moves as the split's own write.
#[tokio::test]
async fn interrupt_flush_moves_staged_bodies_of_a_steer_prefix() {
    let (_tmp, services, _bus, agent_id, _ws) = setup().await;
    let heavy = json!({
        "type": "tool_result", "tool_use_id": "t1",
        "output": "z".repeat(32 * 1024), "is_error": false
    });
    let mut placeholder = services
        .store
        .prestage_agent_message_payload(&agent_id, "a", 2, &heavy)
        .await
        .expect("prestage")
        .expect("over-threshold body stages");
    placeholder["id"] = json!("a:2");
    let prefix = super::SplitPrefix {
        message_id: "a".to_string(),
        blocks: vec![
            json!({ "id": "a:0", "type": "text", "text": "before" }),
            placeholder,
        ],
        metadata: json!({}),
        created_at: "2026-01-01T00:00:01Z".to_string(),
        payload_moves: vec![(2, 1)],
    };
    assert!(services.store_split_prefix(&agent_id, prefix.clone()).await);
    assert!(
        services.store_split_prefix(&agent_id, prefix).await,
        "a second store of the same prefix is a no-op"
    );
    let read = services
        .store
        .get_agent_message_by_id(&agent_id, "a")
        .await
        .expect("read")
        .expect("stored");
    let mut expected = heavy.clone();
    expected["id"] = json!("a:2");
    assert_eq!(
        read.content[1], expected,
        "the staged body follows its block"
    );
}

/// Finding the split point changes nothing (not even pending text), so a row
/// that fails to store leaves the turn whole.
#[test]
fn steer_split_point_keeps_the_turn_whole_until_applied() {
    let mut transcript = super::Transcript::new("before".to_string());
    transcript.push_chunk("Output before the steer.", false);
    assert_eq!(
        transcript.split_point().map(|plan| plan.moved),
        Some(Vec::new())
    );
    assert_eq!(transcript.message_id(), "before");
    assert_eq!(transcript.pending_text_str(), "Output before the steer.");
    let blocks = transcript.into_blocks();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0]["id"], "before:0");
}

/// A Stop that lands while a steer split is storing its closed row: the
/// interrupt flush stores the closed row first, then the interrupted tail,
/// whether or not the split's own write already committed.
#[tokio::test]
async fn interrupt_flush_stores_a_pending_steer_prefix_first() {
    for prefix_committed in [false, true] {
        let (_tmp, services, _bus, agent_id, _ws) = setup().await;
        let prefix_blocks = vec![json!({ "id": "a:0", "type": "text", "text": "before" })];
        if prefix_committed {
            services
                .store
                .append_agent_message_prestaged(
                    &agent_id,
                    "a",
                    "assistant",
                    &Value::Array(prefix_blocks.clone()),
                    None,
                    "2026-01-01T00:00:01Z",
                )
                .await
                .unwrap();
        }
        let live = super::LiveTurnSnapshot {
            message_id: "b".to_string(),
            blocks: vec![json!({ "id": "b:0", "type": "tool_use", "name": "Bash" })],
            final_text_block_open: false,
            started_at: "2026-01-01T00:00:01Z".to_string(),
            last_activity_at: "2026-01-01T00:00:01Z".to_string(),
            flush_pending: true,
            flush_failed: false,
            pending_prefix: Some(super::SplitPrefix {
                message_id: "a".to_string(),
                blocks: prefix_blocks.clone(),
                metadata: json!({}),
                created_at: "2026-01-01T00:00:01Z".to_string(),
                payload_moves: Vec::new(),
            }),
            tool_tally: super::ToolTallyCell::default(),
            held_text: None,
        };
        let outcome = services
            .flush_partial_turn_on_interruption(
                &agent_id,
                live,
                super::InterruptReason::UserStop,
                None,
                true,
            )
            .await;
        assert_eq!(
            outcome,
            super::InterruptFlushOutcome::Appended("b".to_string())
        );
        let rows = services
            .store
            .get_agent_messages(&agent_id, None)
            .await
            .unwrap();
        let ids: Vec<&str> = rows.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, ["a", "b"], "committed={prefix_committed}");
    }
}

/// A split whose closed row cannot be stored is undone exactly.
#[test]
fn steer_split_restore_puts_the_turn_back() {
    let mut transcript = super::Transcript::new("before".to_string());
    transcript.push_chunk("Before.", false);
    transcript.push_block(
        json!({ "type": "tool_use", "name": "Bash", "metadata": { "status": "in_progress" } }),
    );
    transcript.seed_open_tool_call_for_test("running", 1, false);
    transcript.push_chunk("Looking.", false);
    let mut plan = transcript.split_point().expect("split point");
    let saved = transcript.split_state();
    let (old_id, prefix) = transcript.split_off_at(&mut plan, "after".into());
    assert_eq!(old_id, "before");
    assert_eq!(prefix.len(), 1);
    assert_eq!(prefix[0]["text"], "Before.");
    assert_eq!(transcript.tool_use_index_for_test("running"), Some(0));
    assert_eq!(transcript.pending_text_str(), "Looking.");
    transcript.restore_split(saved);
    assert_eq!(transcript.message_id(), "before");
    assert_eq!(transcript.tool_use_index_for_test("running"), Some(1));
    let blocks = transcript.into_blocks();
    let ids: Vec<&str> = blocks.iter().map(|b| b["id"].as_str().unwrap()).collect();
    assert_eq!(ids, ["before:0", "before:1", "before:2"]);
    assert_eq!(blocks[0]["text"], "Before.");
    assert_eq!(blocks[1]["type"], "tool_use");
    assert_eq!(blocks[2]["text"], "Looking.");
}

/// A pending steer prefix that cannot be stored stops the interrupt flush:
/// it reports `Failed` and the pinned slot keeps the prefix for a retry.
#[tokio::test]
async fn interrupt_flush_keeps_the_slot_when_the_steer_prefix_fails() {
    let (_tmp, services, _bus, _seeded, _ws) = setup().await;
    // No agent_session row: every append fails the foreign key, a genuine
    // store error.
    let agent_id = AgentId::from("agent-prefix-fails");
    let prefix = super::SplitPrefix {
        message_id: "a".to_string(),
        blocks: vec![json!({ "id": "a:0", "type": "text", "text": "before" })],
        metadata: json!({}),
        created_at: "2026-01-01T00:00:01Z".to_string(),
        payload_moves: Vec::new(),
    };
    assert!(!services.store_split_prefix(&agent_id, prefix.clone()).await);
    services.set_live_turn(&agent_id, "b", partial_blocks());
    services.pin_live_turn(&agent_id);
    if let Ok(slots) = services.live_turns.read() {
        if let Some(slot) = slots.get(&agent_id) {
            slot.lock().unwrap().pending_prefix = Some(prefix);
        }
    }
    let flushed = services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("the pinned slot was there to flush");
    assert_eq!(flushed.outcome, super::InterruptFlushOutcome::Failed);
    let slot = services.live_turn(&agent_id).expect("slot kept");
    assert!(slot.flush_pending && slot.flush_failed);
    assert_eq!(
        slot.pending_prefix.map(|p| p.message_id).as_deref(),
        Some("a"),
        "the prefix stays for the retry"
    );
}

/// intent-hq/intent#10267: a Codex `::browser-complete{…}` directive that
/// opens a text block is neither streamed nor stored, even when it arrives
/// split across chunks; a held block start that is not the directive is
/// streamed before the next block, and text after the start is untouched.
#[tokio::test]
async fn leading_browser_complete_directive_is_not_streamed_or_stored() {
    fn text_chunk(text: &str) -> IncomingNotification {
        tool_call_notification(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "type": "text", "text": text }
        }))
    }
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let mut transcript = super::Transcript::new("m1".into());
    let notes = [
        text_chunk("::browser-com"),
        text_chunk("plete{title=\"Played the recording\"}"),
        text_chunk("\nWatch the demo. "),
        text_chunk("Then ::browser-complete{} stays."),
        tool_call_notification(&json!({
            "sessionUpdate": "tool_call", "toolCallId": "t1", "title": "Read file",
            "kind": "read", "status": "in_progress", "rawInput": {}
        })),
        text_chunk("::browser-comp"),
        tool_call_notification(&json!({
            "sessionUpdate": "tool_call", "toolCallId": "t2", "title": "Read file",
            "kind": "read", "status": "in_progress", "rawInput": {}
        })),
        text_chunk("::browser-complete{title=\"only\"}"),
    ];
    for note in &notes {
        assert!(
            services
                .route_notification(note, &agent_id, &workspace_id, &mut transcript)
                .await
        );
    }
    let blocks = transcript.into_blocks();
    let mut streamed: Vec<(String, String)> = Vec::new();
    while let Ok(Some(events)) = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(200)),
        sub.recv(),
    )
    .await
    {
        for event in events {
            if event.event_type == super::CHAT_STREAM_DELTA && event.data["blockType"] == "text" {
                let id = event.data["blockId"].as_str().unwrap().to_string();
                let text = event.data["content"].as_str().unwrap_or("").to_string();
                match streamed.last_mut() {
                    Some((last, acc)) if *last == id => acc.push_str(&text),
                    _ => streamed.push((id, text)),
                }
            }
        }
    }
    let texts: Vec<(String, String)> = blocks
        .iter()
        .filter(|b| b["type"] == "text")
        .map(|b| {
            (
                b["id"].as_str().unwrap().into(),
                b["text"].as_str().unwrap().into(),
            )
        })
        .collect();
    assert_eq!(
        texts,
        vec![
            (
                "m1:0".into(),
                "Watch the demo. Then ::browser-complete{} stays.".into()
            ),
            ("m1:2".into(), "::browser-comp".into()),
        ]
    );
    assert_eq!(
        streamed, texts,
        "the stream carries exactly the stored text"
    );
    assert_eq!(
        blocks.len(),
        4,
        "directive-only block is dropped: {blocks:?}"
    );
}

/// intent-hq/intent#10267: an imported session drops the directive too.
#[test]
fn replayed_session_drops_leading_browser_complete_directive() {
    let notes = [tool_call_notification(&json!({
        "sessionUpdate": "agent_message_chunk",
        "content": { "type": "text", "text": "::browser-complete{title=\"x\"}Done." }
    }))];
    let messages = super::replay_to_messages(&notes);
    assert_eq!(messages.len(), 1);
    assert_eq!(
        messages[0].blocks,
        vec![json!({ "type": "text", "text": "Done." })]
    );
}

/// intent-hq/intent#10267 review: held text never reaches the
/// subscriber-facing live slot (a subscriber seeded with a held prefix would
/// mis-dedupe the stream once the directive completes), while the slot still
/// carries non-text blocks and the interrupt flush keeps held text.
#[tokio::test]
async fn live_turn_slot_hides_held_text_but_interrupt_keeps_it() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let chunk = |content: Value| {
        tool_call_notification(&json!({
            "sessionUpdate": "agent_message_chunk", "content": content
        }))
    };
    let text = |t: &str| chunk(json!({ "type": "text", "text": t }));
    let image =
        |data: &str| chunk(json!({ "type": "image", "data": data, "mimeType": "image/png" }));
    {
        let _guard = services.begin_live_turn(&agent_id, "m1", &now_iso());
        let mut transcript = super::Transcript::new("m1".into());
        for (note, expected) in [
            // Held: a subscriber arriving now sees no text.
            (text("::browser-complete{ti"), json!([])),
            (text("tle=\"x\"}Watch"), json!(["Watch"])),
            (image("AAAA"), json!(["Watch", "AAAA"])),
            // Not a directive: released unchanged before the next block.
            (text("::browser-comp"), json!(["Watch", "AAAA"])),
            (
                image("BBBB"),
                json!(["Watch", "AAAA", "::browser-comp", "BBBB"]),
            ),
            (
                text("::browser-comp"),
                json!(["Watch", "AAAA", "::browser-comp", "BBBB"]),
            ),
        ] {
            services
                .route_notification(&note, &agent_id, &workspace_id, &mut transcript)
                .await;
            let live = services.live_turn(&agent_id).unwrap();
            let seen: Vec<Value> = live
                .blocks
                .iter()
                .map(|b| b.get("text").or_else(|| b.get("data")).cloned().unwrap())
                .collect();
            assert_eq!(Value::Array(seen), expected);
        }
        assert_eq!(
            services.live_turn(&agent_id).unwrap().held_text.as_deref(),
            Some("::browser-comp")
        );
        services.pin_live_turn(&agent_id);
    }
    services
        .flush_pinned_turn_on_interruption(&agent_id, super::InterruptReason::UserStop, None)
        .await
        .expect("pinned slot flushes");
    let row = services
        .store
        .get_agent_message_by_id(&agent_id, "m1")
        .await
        .unwrap()
        .expect("interrupted row persisted");
    let last = row.content.as_array().unwrap().last().unwrap().clone();
    assert_eq!(last["type"], "text");
    assert_eq!(last["text"], "::browser-comp");
}

/// The model's `ws.app.question.dismiss()` reads set A, then pauses before its
/// dismissal write. Set B is shown and the user dismisses it in that window.
/// When the model's call resumes it must not write A over B's dismissal (B's
/// cards and `needs_attention` would come back) nor report withdrawing A.
#[tokio::test]
async fn model_dismiss_cannot_overwrite_newer_dismissal() {
    let (_tmp, services, bus, agent_id, workspace_id) = setup().await;
    services
        .agent_append_message_op(
            agent_id.clone(),
            "assistant".to_string(),
            question_blocks(),
            None,
        )
        .await
        .expect("append question A");
    let park = Arc::new(crate::PendingMarkerMutationPark::new("model-dismiss"));
    let services = services.with_pending_marker_mutation_park(Arc::clone(&park));
    let dismissing = {
        let services = services.clone();
        let (agent_id, workspace_id) = (agent_id.clone(), workspace_id.clone());
        tokio::spawn(async move {
            services
                .agent_question_dismiss_op(workspace_id, agent_id)
                .await
        })
    };
    park.point.wait_reached().await;

    let newer = services
        .agent_append_message_op(
            agent_id.clone(),
            "assistant".to_string(),
            question_blocks(),
            None,
        )
        .await
        .expect("append question B");
    let newer_id = newer["message"]["id"].as_str().unwrap().to_string();
    services
        .agent_dismiss_questions_op(workspace_id.clone(), agent_id.clone(), newer_id.clone())
        .await
        .expect("user dismisses B");
    park.point.release();
    let result = dismissing.await.unwrap().expect("model dismiss succeeds");

    assert_eq!(result["dismissed"], 0, "{result}");
    assert!(result.get("messageId").is_none(), "{result}");
    let session = bus
        .store()
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap();
    assert_eq!(
        session.dismissed_questions_message_id(),
        Some(newer_id.as_str()),
        "B's dismissal survives the stale model dismiss"
    );
}

#[tokio::test]
async fn incremental_live_turn_parity_across_chunks_thoughts_directives_media_prestage_and_steer_rollback(
) {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let media_dir = crate::test_support::test_tempdir("live-turn-parity-");
    write_png(&media_dir.path().join("root/sample.png"), 32, 16);

    let mut transcript = super::Transcript::new("m-parity".to_string())
        .with_probe_context(probe_context(media_dir.path()));
    let live_guard = services.begin_live_turn(&agent_id, "m-parity", "2026-01-01T00:00:00Z");
    transcript.attach_live_slot(live_guard.slot());

    let assert_parity = |step: &str, transcript: &super::Transcript| {
        let live = services.live_turn(&agent_id).expect("live turn open");
        assert_eq!(
            live.blocks,
            transcript.snapshot_blocks(),
            "{step}: live_turn blocks must match Transcript::snapshot_blocks() byte-for-byte"
        );
        assert_eq!(
            live.held_text,
            transcript.held_text(),
            "{step}: held_text must match"
        );
        assert_eq!(
            live.final_text_block_open,
            transcript.final_text_block_open(),
            "{step}: final_text_block_open must match"
        );
        assert_eq!(
            services.live_turn_has_unresolved_tool_flag(&agent_id),
            crate::agent_ops::has_unresolved_tool_use(&live.blocks),
            "{step}: cached has_unresolved_tool must match block scan"
        );
    };

    let msg_note = |t: &str| IncomingNotification {
        method: "session/update".into(),
        params: json!({
            "sessionId": "acp-test-sid",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": t }
            }
        }),
    };
    let thought_note = |t: &str| IncomingNotification {
        method: "session/update".into(),
        params: json!({
            "sessionId": "acp-test-sid",
            "update": {
                "sessionUpdate": "agent_thought_chunk",
                "content": { "type": "text", "text": t }
            }
        }),
    };

    // 1. Held leading-directive prefix, then released as normal text + image media probe.
    services
        .route_notification(
            &msg_note("::bro"),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    assert_parity("held directive prefix", &transcript);
    assert_eq!(
        services.live_turn(&agent_id).unwrap().held_text.as_deref(),
        Some("::bro")
    );
    assert!(
        services.live_turn(&agent_id).unwrap().blocks.is_empty(),
        "held text stays out of blocks until released"
    );

    services
        .route_notification(
            &msg_note("wn fox ![pic](sample.png) tail"),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    assert_parity("released text with media probe", &transcript);
    let snap = services.live_turn(&agent_id).unwrap();
    assert_eq!(
        snap.blocks[0]["media"]["sample.png"],
        json!({ "width": 32, "height": 16 })
    );

    // 2. Append more text to the same open block (O(chunk_len) hot path).
    services
        .route_notification(
            &msg_note(" more"),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    assert_parity("second text chunk", &transcript);

    // 3. Switch to thought chunks (closes text block, opens thinking block).
    services
        .route_notification(
            &thought_note("pondering "),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    services
        .route_notification(
            &thought_note("deeply"),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    assert_parity("thought chunks", &transcript);

    // 4. Tool call + oversized completed output (triggers mid-turn prestage in-place).
    let tool_start = IncomingNotification {
        method: "session/update".into(),
        params: json!({
            "sessionId": "acp-test-sid",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc-big",
                "title": "bash: dump",
                "kind": "execute",
                "rawInput": { "cmd": "cat big" },
                "status": "in_progress"
            }
        }),
    };
    services
        .route_notification(&tool_start, &agent_id, &workspace_id, &mut transcript)
        .await;
    assert_parity("tool started", &transcript);

    let big_output = "x".repeat(8 * 1024);
    let tool_done = IncomingNotification {
        method: "session/update".into(),
        params: json!({
            "sessionId": "acp-test-sid",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc-big",
                "status": "completed",
                "rawOutput": { "text": big_output }
            }
        }),
    };
    services
        .route_notification(&tool_done, &agent_id, &workspace_id, &mut transcript)
        .await;
    assert_parity("tool completed + prestaged", &transcript);

    // 5. Steer split rollback: force append failure by deleting the agent row so
    // `split_steered_segment` hits a FK error and rolls back `Transcript` + `LiveTurn`.
    let before_rollback = services.live_turn(&agent_id).unwrap().blocks;
    services
        .store
        .delete_agent_session(&workspace_id, &agent_id)
        .await
        .unwrap();
    let mut seg_started = "2026-01-01T00:00:00Z".to_string();
    let did_split = services
        .split_steered_segment(
            &agent_id,
            &workspace_id,
            None,
            &mut transcript,
            &mut seg_started,
        )
        .await;
    assert!(!did_split, "deleted agent triggers split rollback");
    assert_parity("after steer split rollback", &transcript);
    let after_rollback = services.live_turn(&agent_id).unwrap();
    assert_eq!(after_rollback.message_id, "m-parity");
    assert_eq!(after_rollback.blocks, before_rollback);
    assert!(after_rollback.pending_prefix.is_none());

    drop(live_guard);
    assert!(!services.has_live_turn(&agent_id));
}

#[tokio::test]
async fn has_unresolved_tool_preserves_output_none_edge_case() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    let mut transcript = super::Transcript::new("m-tool-edge".to_string());
    let live_guard = services.begin_live_turn(&agent_id, "m-tool-edge", "2026-01-01T00:00:00Z");
    transcript.attach_live_slot(live_guard.slot());

    let start = IncomingNotification {
        method: "session/update".into(),
        params: json!({
            "sessionId": "acp-test-sid",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc-no-out",
                "title": "bash: silent",
                "kind": "execute",
                "rawInput": { "cmd": "true" },
                "status": "in_progress"
            }
        }),
    };
    services
        .route_notification(&start, &agent_id, &workspace_id, &mut transcript)
        .await;
    assert_eq!(transcript.open_tool_call_count(), 1);
    assert!(services.live_turn_has_unresolved_tool_flag(&agent_id));

    // Terminal update with `output: None` closes `open_tool_calls` without
    // pushing a `tool_result` block. `has_unresolved_tool` must remain `true`
    // to match `has_unresolved_tool_use(&blocks)`.
    let completed_no_output = IncomingNotification {
        method: "session/update".into(),
        params: json!({
            "sessionId": "acp-test-sid",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc-no-out",
                "status": "completed"
            }
        }),
    };
    services
        .route_notification(
            &completed_no_output,
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    assert_eq!(
        transcript.open_tool_call_count(),
        0,
        "open_tool_calls cleared on terminal status"
    );
    let snap = services.live_turn(&agent_id).unwrap();
    assert!(
        crate::agent_ops::has_unresolved_tool_use(&snap.blocks),
        "oracle sees tool_use with no tool_result"
    );
    assert!(
        services.live_turn_has_unresolved_tool_flag(&agent_id),
        "cached flag must not conflate with open_tool_calls when output is None"
    );

    // Once output arrives and appends `tool_result`, unresolved flips to false.
    let completed_with_output = IncomingNotification {
        method: "session/update".into(),
        params: json!({
            "sessionId": "acp-test-sid",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc-no-out",
                "status": "completed",
                "rawOutput": { "ok": true }
            }
        }),
    };
    services
        .route_notification(
            &completed_with_output,
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    let snap = services.live_turn(&agent_id).unwrap();
    assert!(!crate::agent_ops::has_unresolved_tool_use(&snap.blocks));
    assert!(!services.live_turn_has_unresolved_tool_flag(&agent_id));
}

#[tokio::test]
async fn live_turn_pin_vs_clear_and_guard_ptr_eq_concurrent_safety() {
    let (_tmp, services, _bus, agent_id, _workspace_id) = setup().await;

    // 1. Old LiveTurnGuard dropping after a newer turn replaced the slot must
    // leave the newer turn's slot intact (Arc::ptr_eq check).
    let old_guard = services.begin_live_turn(&agent_id, "m-old", "2026-01-01T00:00:00Z");
    let new_guard = services.begin_live_turn(&agent_id, "m-new", "2026-01-01T00:00:01Z");
    drop(old_guard);
    assert_eq!(
        services.live_turn(&agent_id).unwrap().message_id,
        "m-new",
        "stale guard drop must not evict newer turn's slot"
    );
    drop(new_guard);
    assert!(!services.has_live_turn(&agent_id));

    // 2. Concurrent pin_live_turn vs clear_unpinned_live_turn / LiveTurnGuard::drop:
    // whenever pin_live_turn returns true, the slot MUST still be present in
    // live_turns with flush_pending == true (never pinned on an evicted slot).
    for iter in 0..200 {
        let mid = format!("m-race-{iter}");
        let guard = services.begin_live_turn(&agent_id, &mid, "2026-01-01T00:00:00Z");
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let pin_services = services.clone();
        let pin_agent = agent_id.clone();
        let pin_barrier = Arc::clone(&barrier);
        let pin_thread = std::thread::spawn(move || {
            pin_barrier.wait();
            pin_services.pin_live_turn(&pin_agent)
        });
        let clear_services = services.clone();
        let clear_agent = agent_id.clone();
        let clear_barrier = Arc::clone(&barrier);
        let clear_thread = std::thread::spawn(move || {
            clear_barrier.wait();
            if iter % 2 == 0 {
                clear_services.clear_unpinned_live_turn(&clear_agent);
            }
        });
        let pinned = pin_thread.join().unwrap();
        clear_thread.join().unwrap();
        drop(guard);

        if pinned {
            let live = services
                .live_turn(&agent_id)
                .expect("pinned slot must survive clear_unpinned_live_turn and guard drop");
            assert_eq!(live.message_id, mid);
            assert!(live.flush_pending);
            services.clear_live_turn(&agent_id);
        } else {
            assert!(!services.has_live_turn(&agent_id));
        }
    }
}

#[tokio::test]
async fn live_turn_predicate_readers_and_single_block_lookup() {
    let (_tmp, services, _bus, agent_id, workspace_id) = setup().await;
    assert!(!services.has_live_turn(&agent_id));
    assert_eq!(services.live_turn_has_output(&agent_id), None);

    let mut transcript = super::Transcript::new("m-readers".to_string());
    let live_guard = services.begin_live_turn(&agent_id, "m-readers", "2026-01-01T00:00:00Z");
    transcript.attach_live_slot(live_guard.slot());
    assert!(services.has_live_turn(&agent_id));
    assert_eq!(services.live_turn_has_output(&agent_id), Some(false));

    let msg_note = |t: &str| IncomingNotification {
        method: "session/update".into(),
        params: json!({
            "sessionId": "acp-test-sid",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": t }
            }
        }),
    };
    services
        .route_notification(
            &msg_note("Line one\nLine two"),
            &agent_id,
            &workspace_id,
            &mut transcript,
        )
        .await;
    assert_eq!(services.live_turn_has_output(&agent_id), Some(true));

    // Coalesced lite projection returns text, open flag, activity stamp, unresolved tool.
    let proj = services
        .live_turn_lite_projection(&agent_id)
        .expect("projection present");
    assert!(!proj.has_unresolved_tool);
    assert!(proj.final_text_block_open);
    assert_eq!(proj.text_blocks, vec!["Line one\nLine two".to_string()]);

    // Single-block lookup resolves the open pending text block without materializing siblings.
    let pending_block = services
        .agent_get_message_block_op(
            agent_id.clone(),
            "m-readers".to_string(),
            "m-readers:0".to_string(),
            Some(workspace_id.clone()),
        )
        .await
        .expect("open pending block resolves");
    assert_eq!(pending_block["block"]["type"], "text");
    assert_eq!(pending_block["block"]["id"], "m-readers:0");
    assert_eq!(pending_block["block"]["text"], "Line one\nLine two");

    // Unknown block id returns InvalidParams (not unknown message id).
    let err = services
        .agent_get_message_block_op(
            agent_id.clone(),
            "m-readers".to_string(),
            "m-readers:99".to_string(),
            Some(workspace_id.clone()),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unknown block id"), "{err}");

    // Test synthetic id + anonymous tool stripping on set_live_turn blocks.
    drop(live_guard);
    services.set_live_turn(
        &agent_id,
        "m-synth",
        vec![
            json!({ "type": "tool_use", "name": "", "toolCallId": "anon-1" }),
            json!({ "type": "tool_result", "tool_use_id": "anon-1", "output": "x" }),
            json!({ "type": "text", "text": "visible after strip" }),
        ],
    );
    let block = services
        .agent_get_message_block_op(
            agent_id.clone(),
            "m-synth".to_string(),
            "m-synth:0".to_string(),
            Some(workspace_id),
        )
        .await
        .expect("synthetic block 0 resolves after stripping anonymous tool pair");
    assert_eq!(block["block"]["id"], "m-synth:0");
    assert_eq!(block["block"]["text"], "visible after strip");
}
