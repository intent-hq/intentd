//! Session lifecycle (new/load/prompt/cancel) and `session/update` → event
//! mapping (§6.5/§6.6).
//!
//! The lifecycle helpers drive an ACP turn over a [`Connection`]; the pure
//! mapping turns each provider `session/update` into a [`MappedUpdate`] the
//! service layer publishes onto the M2 event bus and accumulates into the
//! append-only transcript (publish/accumulate live in `intent-services`, which
//! owns the store + bus; the mapping stays side-effect free here). Variants
//! without a canonical `WorkspaceEvent` in `events/types.ts`
//! (plan/mode/commands/…) map to `None`: emitting invented event
//! strings would break wire parity with the live iOS client. `usage_update`
//! emits no event either, but it maps: `used`/`size` carry the live session's
//! context-window occupancy (a latest-wins signal, never a token-tally input)
//! and the cumulative `cost`, when reported, is folded into the workspace
//! `TokenUsage` tally by the service layer (§5.23).
//!
//! ## Session lifetime semantics
//!
//! ACP session ids are **process-local** — they exist only for the lifetime of
//! the provider child process. When the daemon restarts (or the provider crashes),
//! stored session ids become stale. For providers that do not persist session state
//! across restarts, post-restart `session/load` will fail (typically `-32602`
//! invalid params) because the provider has no record of the stale id. This is a
//! limitation of process-local session state in such providers, not a bug.
//! Providers that persist sessions reopen them with `session/load` or, when they
//! advertise only `sessionCapabilities.resume`, with `session/resume` (no
//! history replay); see [`session_reopen`]. The
//! daemon implements a recreate+resend fallback (see `AgentManager::start_session`):
//! when reopening fails (or the agent advertises neither capability), the
//! daemon creates a fresh session via `session/new` (CAS-replacing the stale id)
//! and prepends the prior conversation history as `<supervisor>` XML on the next
//! prompt turn so the fresh session has context.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use agent_client_protocol::schema::v1::{
    CancelNotification, EmbeddedResourceResource, LoadSessionRequest, NewSessionRequest,
    PromptRequest, PromptResponse, ResumeSessionRequest, ResumeSessionResponse, SessionId,
    SessionNotification, ToolCall, ToolCallContent, ToolCallStatus, ToolCallUpdate, ToolKind,
};
use serde_json::Value;

use crate::error::{AcpError, AcpResult};
use crate::transport::Connection;
use crate::IncomingNotification;

// Re-export the schema types used in this module's public signatures so the
// service layer can consume them without depending on `agent-client-protocol`
// directly (§3.2 keeps that crate an `intent-acp` implementation detail).
pub use agent_client_protocol::schema::v1::{
    ContentBlock, InitializeResponse, LoadSessionResponse, McpServer, Meta, NewSessionResponse,
    Notice, NoticeSeverity, SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory,
    SessionConfigSelect, SessionConfigSelectOption, SessionConfigSelectOptions, SessionMode,
    SessionModeState, SessionUpdate, StopReason, Usage,
};

/// Timeout for session setup requests (`session/new`, `session/load`, `session/resume`). Generous
/// relative to `initialize` because the agent may connect MCP servers here.
/// Overridable via `INTENTD_SESSION_SETUP_TIMEOUT_MS` (primarily for tests/CI).
fn session_setup_timeout() -> Duration {
    if let Ok(val) = std::env::var("INTENTD_SESSION_SETUP_TIMEOUT_MS") {
        if let Ok(ms) = val.parse::<u64>() {
            return Duration::from_millis(ms);
        }
    }
    Duration::from_secs(60)
}

/// Idle timeout for a prompt turn: the turn times out only after this period
/// of silence (no `session/update` traffic). Actively-streaming turns reset
/// the timer on every update and never time out. Overridable via
/// `INTENTD_PROMPT_IDLE_TIMEOUT_MS`.
///
/// The 30-minute default aligns with the FE contract: cloudlands-fe's
/// `SESSION_TIMEOUT`, `abandonedStreamTimeout`, and `inactiveThreshold` are
/// all 30 minutes, so the daemon must not cut idle turns earlier than the FE
/// stops waiting (STAB-49; the previous 15-minute default killed healthy
/// long-running implementor turns).
///
/// Do NOT raise this timeout (or advise bumping
/// `INTENTD_PROMPT_IDLE_TIMEOUT_MS`) to accommodate one long-running silent
/// turn. It applies to EVERY agent harness/provider driving a
/// `session/prompt` turn through intentd — it is not per-agent or
/// per-workload — so widening it affects all harnesses and breaks the FE
/// 30-minute contract above. The remedy for long silent operations (e.g. an
/// agent blocking on `sleep` / `gh pr checks --watch` loops for >30 min) is
/// agent-side: emit periodic activity by polling in shorter intervals.
/// Context: intent-hq/monorepo#1106 diagnosis (2026-07-29), where a
/// 30-minute silent watch loop tripped this timeout.
///
/// Public so the service layer's warn-and-continue path can render the
/// actual configured window in the timeout-warning message instead of a
/// hardcoded literal.
#[must_use]
pub fn prompt_idle_timeout() -> Duration {
    if let Ok(val) = std::env::var("INTENTD_PROMPT_IDLE_TIMEOUT_MS") {
        if let Ok(ms) = val.parse::<u64>() {
            return Duration::from_millis(ms);
        }
    }
    Duration::from_secs(30 * 60)
}

/// Shared last-activity timestamp for idle-timeout tracking. The caller updates
/// this on every `session/update` notification; the prompt logic polls it to
/// enforce the idle window.
#[derive(Clone)]
pub struct ActivityTracker {
    /// Elapsed milliseconds since an arbitrary epoch (e.g. `Instant::now()`),
    /// atomically updated on each activity.
    last_active_ms: Arc<AtomicU64>,
}

impl ActivityTracker {
    /// Create a new tracker initialized to "now".
    #[must_use]
    pub fn new() -> Self {
        Self {
            last_active_ms: Arc::new(AtomicU64::new(elapsed_ms())),
        }
    }

    /// Record activity now.
    pub fn touch(&self) {
        self.last_active_ms.store(elapsed_ms(), Ordering::SeqCst);
    }

    /// Milliseconds since the last activity.
    #[must_use]
    pub fn idle_ms(&self) -> u64 {
        elapsed_ms().saturating_sub(self.last_active_ms.load(Ordering::SeqCst))
    }
}

impl Default for ActivityTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// Milliseconds elapsed since an arbitrary epoch (monotonic).
fn elapsed_ms() -> u64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let start = START.get_or_init(Instant::now);
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// `session/new` with `{ cwd, mcpServers, _meta? }` → the agent's session id and initial
/// state. The caller persists `response.session_id` as `AgentSession.acpSessionId`
/// (write-once) for later resume (§6.5). `meta` (if present) is provider-specific
/// metadata for system-prompt injection or other extensions.
///
/// # Errors
///
/// Returns [`AcpError::Protocol`] if the response does not deserialize; otherwise propagates the transport/RPC error from the request.
pub async fn new_session(
    conn: &Connection,
    cwd: impl Into<PathBuf>,
    mcp_servers: Vec<McpServer>,
    meta: Option<Meta>,
) -> AcpResult<NewSessionResponse> {
    let mut request = NewSessionRequest::new(cwd).mcp_servers(mcp_servers);
    request.meta = meta;
    let params = serde_json::to_value(&request)?;
    let result = conn
        .request_timeout("session/new", params, session_setup_timeout())
        .await?;
    serde_json::from_value(result)
        .map_err(|e| AcpError::Protocol(format!("invalid session/new response: {e}")))
}

/// `session/load` to resume an existing `acpSessionId` after a restart. Only
/// valid when the agent advertised the `loadSession` capability — check with
/// [`supports_load_session`] first (§6.5). `meta` (if present) is provider-specific
/// metadata for system-prompt injection or other extensions.
///
/// # Errors
///
/// Returns [`AcpError::Protocol`] if the response does not deserialize; otherwise propagates the transport/RPC error from the request.
pub async fn load_session(
    conn: &Connection,
    session_id: &str,
    cwd: impl Into<PathBuf>,
    mcp_servers: Vec<McpServer>,
    meta: Option<Meta>,
) -> AcpResult<LoadSessionResponse> {
    let mut request =
        LoadSessionRequest::new(SessionId::new(session_id), cwd).mcp_servers(mcp_servers);
    request.meta = meta;
    let params = serde_json::to_value(&request)?;
    let result = conn
        .request_timeout("session/load", params, session_setup_timeout())
        .await?;
    serde_json::from_value(result)
        .map_err(|e| AcpError::Protocol(format!("invalid session/load response: {e}")))
}

/// `session/resume` to reopen an existing `acpSessionId` without a history
/// replay. Only valid when the agent advertised `sessionCapabilities.resume`.
///
/// # Errors
///
/// Returns [`AcpError::Protocol`] if the response does not deserialize; otherwise propagates the transport/RPC error from the request.
pub async fn resume_session(
    conn: &Connection,
    session_id: &str,
    cwd: impl Into<PathBuf>,
    mcp_servers: Vec<McpServer>,
    meta: Option<Meta>,
) -> AcpResult<ResumeSessionResponse> {
    let mut request =
        ResumeSessionRequest::new(SessionId::new(session_id), cwd).mcp_servers(mcp_servers);
    request.meta = meta;
    let params = serde_json::to_value(&request)?;
    let result = conn
        .request_timeout("session/resume", params, session_setup_timeout())
        .await?;
    serde_json::from_value(result)
        .map_err(|e| AcpError::Protocol(format!("invalid session/resume response: {e}")))
}

/// How an agent can reopen a stored session after a restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionReopen {
    /// `session/load`: the agent replays the history as `session/update`s.
    Load,
    /// `session/resume`: the agent restores the session without a replay.
    Resume,
}

impl SessionReopen {
    /// The ACP method this reopen sends.
    #[must_use]
    pub const fn method(self) -> &'static str {
        match self {
            Self::Load => "session/load",
            Self::Resume => "session/resume",
        }
    }
}

/// The reopen the agent advertised: `loadSession` first, then
/// `sessionCapabilities.resume`; `None` when it offers neither.
#[must_use]
pub fn session_reopen(init: &InitializeResponse) -> Option<SessionReopen> {
    if supports_load_session(init) {
        Some(SessionReopen::Load)
    } else if init
        .agent_capabilities
        .session_capabilities
        .resume
        .is_some()
    {
        Some(SessionReopen::Resume)
    } else {
        None
    }
}

/// Reopen `session_id` with `how`. A `session/resume` reply carries the same
/// modes, config options and `_meta` as a `session/load` reply, so both
/// return the load shape.
///
/// # Errors
///
/// Propagates the error of [`load_session`] or [`resume_session`].
pub async fn reopen_session(
    conn: &Connection,
    how: SessionReopen,
    session_id: &str,
    cwd: impl Into<PathBuf>,
    mcp_servers: Vec<McpServer>,
    meta: Option<Meta>,
) -> AcpResult<LoadSessionResponse> {
    match how {
        SessionReopen::Load => load_session(conn, session_id, cwd, mcp_servers, meta).await,
        SessionReopen::Resume => {
            let resumed = resume_session(conn, session_id, cwd, mcp_servers, meta).await?;
            Ok(LoadSessionResponse::new()
                .modes(resumed.modes)
                .config_options(resumed.config_options)
                .meta(resumed.meta))
        }
    }
}

/// Outcome of a completed `session/prompt` turn: why the agent stopped plus
/// the end-of-turn token-usage snapshot when the agent reports one (the
/// `unstable_end_turn_token_usage` extension; counts are cumulative per ACP
/// session). `usage` is `None` when the agent omits the field or sends a
/// malformed payload (the schema deserializes it best-effort to `None`).
#[derive(Debug, Clone)]
pub struct PromptOutcome {
    /// Why the agent stopped processing the turn (§6.5).
    pub stop_reason: StopReason,
    /// Cumulative-per-session token usage reported at end of turn, if any.
    pub usage: Option<Usage>,
    /// The response's raw `_meta` extension payload, if any. Some providers
    /// report usage only here instead of the standard `usage` field (grok's
    /// `_meta.usage` whole-prompt bill, intent-hq/intent#3803); the service
    /// layer owns interpreting it. Best-effort like `usage`: a malformed
    /// `_meta` deserializes to `None`.
    pub meta: Option<Meta>,
}

/// Bound on optional inert prompt text. This does not grant repository access.
pub const MAX_PROMPT_GUIDANCE_BYTES: usize = 8 * 1024;

/// Owned original admission and bounded inert text. There is no default runtime
/// producer and no native system/developer-role claim attached to this carrier.
pub struct PromptGuidance {
    text: String,
    admission: Box<dyn crate::transport::AcpPromptAdmission>,
}

impl PromptGuidance {
    /// Empty or oversized optional text falls back to the exact ordinary path.
    #[must_use]
    pub fn new(
        text: String,
        admission: Box<dyn crate::transport::AcpPromptAdmission>,
    ) -> Option<Self> {
        if text.trim().is_empty() || text.len() > MAX_PROMPT_GUIDANCE_BYTES {
            return None;
        }
        Some(Self { text, admission })
    }
}

/// Add optional text to the SAME original prompt through one owned admission.
/// The producer must capture its actual prompt authority before queue/await;
/// this API only preserves the original transport transfer. `None` delegates
/// directly to [`prompt`], including its lazy timing and ordinary wire bytes.
///
/// # Errors
///
/// Preserves [`prompt`]'s response, idle, transport and RPC error behavior.
pub async fn prompt_with_guidance(
    conn: &Connection,
    session_id: &str,
    prompt: Vec<ContentBlock>,
    activity: &ActivityTracker,
    guidance: Option<PromptGuidance>,
) -> AcpResult<PromptOutcome> {
    let Some(guidance) = guidance else {
        return self::prompt(conn, session_id, prompt, activity).await;
    };
    let request = PromptRequest::new(SessionId::new(session_id), prompt);
    let base = serde_json::to_value(&request)?;
    let mut enriched_request = request;
    enriched_request.prompt.push(ContentBlock::Text(
        agent_client_protocol::schema::v1::TextContent::new(guidance.text),
    ));
    let enriched = serde_json::to_value(&enriched_request)?;
    let idle_window = prompt_idle_timeout();
    let fallback_timeout = Duration::from_secs(24 * 60 * 60);
    let req_fut =
        conn.request_prompt_with_admission(base, enriched, guidance.admission, fallback_timeout);
    tokio::pin!(req_fut);
    let poll_interval = Duration::from_secs(1);
    loop {
        tokio::select! {
            res = &mut req_fut => {
                let result = res?;
                let response: PromptResponse = serde_json::from_value(result)
                    .map_err(|e| AcpError::Protocol(format!("invalid session/prompt response: {e}")))?;
                return Ok(PromptOutcome {
                    stop_reason: response.stop_reason,
                    usage: response.usage,
                    meta: response.meta,
                });
            }
            () = tokio::time::sleep(poll_interval) => {
                let idle = Duration::from_millis(activity.idle_ms());
                if idle >= idle_window {
                    return Err(AcpError::PromptIdleTimeout(idle_window));
                }
            }
        }
    }
}

/// Send a whole prompt only through its retained original admission. Unlike
/// optional guidance, refusal sends no base prompt. The caller must bind the
/// admission to the actual destination connection and session before calling.
///
/// # Errors
/// Preserves ordinary prompt response/idle errors and refuses an unadmitted
/// whole prompt without sending any replacement content.
pub async fn prompt_with_required_admission(
    conn: &Connection,
    session_id: &str,
    prompt: Vec<ContentBlock>,
    activity: &ActivityTracker,
    admission: Box<dyn crate::transport::AcpPromptAdmission>,
) -> AcpResult<PromptOutcome> {
    let request = PromptRequest::new(SessionId::new(session_id), prompt);
    let params = admission.required_params(serde_json::to_value(&request)?)?;
    let idle_window = prompt_idle_timeout();
    let req_fut =
        conn.request_required_prompt(params, admission, Duration::from_secs(24 * 60 * 60));
    tokio::pin!(req_fut);
    loop {
        tokio::select! {
            res = &mut req_fut => {
                let response: PromptResponse = serde_json::from_value(res?)
                    .map_err(|e| AcpError::Protocol(format!("invalid session/prompt response: {e}")))?;
                return Ok(PromptOutcome {
                    stop_reason: response.stop_reason,
                    usage: response.usage,
                    meta: response.meta,
                });
            }
            () = tokio::time::sleep(Duration::from_secs(1)) => {
                if Duration::from_millis(activity.idle_ms()) >= idle_window {
                    return Err(AcpError::PromptIdleTimeout(idle_window));
                }
            }
        }
    }
}

/// `session/prompt` with the user content blocks → drives a turn; the agent
/// streams `session/update`s then returns a [`PromptOutcome`] carrying the
/// [`StopReason`] and optional end-of-turn usage snapshot (§6.5).
///
/// Uses an activity-based idle timeout: the turn times out only after a
/// sustained period of silence (no `session/update` traffic). The caller must
/// update `activity` on every incoming notification; the prompt loop polls it
/// to enforce the idle window. Actively-streaming turns never time out.
///
/// # Errors
///
/// Returns [`AcpError::PromptIdleTimeout`] after a sustained period with no `session/update` traffic; [`AcpError::Protocol`] if the response does not deserialize; otherwise propagates the transport/RPC error.
pub async fn prompt(
    conn: &Connection,
    session_id: &str,
    prompt: Vec<ContentBlock>,
    activity: &ActivityTracker,
) -> AcpResult<PromptOutcome> {
    prompt_inner(conn, session_id, prompt, activity, None).await
}

/// Like [`prompt`], bound to a revocable write `fence`: if `fence` is set
/// before `session/prompt` is written to the provider's stdin, nothing is
/// written and the call returns `Ok` with [`StopReason::Cancelled`].
///
/// # Errors
///
/// Same as [`prompt`].
pub async fn prompt_fenced(
    conn: &Connection,
    session_id: &str,
    prompt: Vec<ContentBlock>,
    activity: &ActivityTracker,
    fence: Arc<std::sync::atomic::AtomicBool>,
) -> AcpResult<PromptOutcome> {
    match prompt_inner(conn, session_id, prompt, activity, Some(fence)).await {
        Err(err) if crate::transport::is_fenced_write_revoked(&err) => Ok(PromptOutcome {
            stop_reason: StopReason::Cancelled,
            usage: None,
            meta: None,
        }),
        other => other,
    }
}

async fn prompt_inner(
    conn: &Connection,
    session_id: &str,
    prompt: Vec<ContentBlock>,
    activity: &ActivityTracker,
    fence: Option<Arc<std::sync::atomic::AtomicBool>>,
) -> AcpResult<PromptOutcome> {
    let request = PromptRequest::new(SessionId::new(session_id), prompt);
    let params = serde_json::to_value(&request)?;
    let idle_window = prompt_idle_timeout();

    // Use a very large fallback timeout (24h) to catch agent-died-without-
    // closing-stdout edge cases, but the idle timeout below provides the real
    // bound. Returning early on idle timeout (below) drops req_fut, whose
    // pending-map entry is removed by the transport's drop guard (see
    // `Connection::request_timeout`); a late response from the agent is then
    // dispatched into the void harmlessly.
    let fallback_timeout = Duration::from_secs(24 * 60 * 60);
    let req_fut = async {
        match fence {
            Some(fence) => {
                conn.request_fenced("session/prompt", params, fallback_timeout, fence)
                    .await
            }
            None => {
                conn.request_timeout("session/prompt", params, fallback_timeout)
                    .await
            }
        }
    };
    tokio::pin!(req_fut);
    let poll_interval = Duration::from_secs(1);
    loop {
        tokio::select! {
            res = &mut req_fut => {
                let result = res?;
                let response: PromptResponse = serde_json::from_value(result)
                    .map_err(|e| AcpError::Protocol(format!("invalid session/prompt response: {e}")))?;
                return Ok(PromptOutcome {
                    stop_reason: response.stop_reason,
                    usage: response.usage,
                    meta: response.meta,
                });
            }
            () = tokio::time::sleep(poll_interval) => {
                let idle = Duration::from_millis(activity.idle_ms());
                if idle >= idle_window {
                    // Early return drops req_fut; its pending-map entry is
                    // cleaned by the transport's drop guard (comment above).
                    return Err(AcpError::PromptIdleTimeout(idle_window));
                }
            }
        }
    }
}

/// `session/set_model` to select the session's model after creation. Used for
/// providers whose ACP subcommand has no CLI model flag
/// ([`ProviderConfig::supports_set_model`](intent_providers::ProviderConfig),
/// grok today; parity with the reference acp-provider's post-session
/// `session/set_model`). The request shape is `{ sessionId, modelId }` — the
/// pinned `agent-client-protocol` schema has no typed request for it yet.
///
/// # Errors
///
/// Propagates the transport/RPC error if the request fails.
pub async fn set_session_model(
    conn: &Connection,
    session_id: &str,
    model_id: &str,
) -> AcpResult<()> {
    let params = serde_json::json!({ "sessionId": session_id, "modelId": model_id });
    conn.request("session/set_model", params).await?;
    Ok(())
}

/// `session/set_config_option` to change a session config option after
/// establishment. Used for providers that expose the model as a
/// `configOptions[id="model"]` select in the `session/new` result
/// ([`ProviderConfig::supports_config_option_model`](intent_providers::ProviderConfig),
/// claude-code, pi, and codex today). The request shape is
/// `{ sessionId, configId, value }` —
/// verified live against claude-agent-acp@0.60.0 (2026-07-22), whose response
/// echoes the updated `configOptions` list; the pinned `agent-client-protocol`
/// schema has no typed request for it yet.
///
/// # Errors
///
/// Propagates the transport/RPC error if the request fails.
pub async fn set_session_config_option(
    conn: &Connection,
    session_id: &str,
    config_id: &str,
    value: &str,
) -> AcpResult<()> {
    set_session_config_option_response(conn, session_id, config_id, value).await?;
    Ok(())
}

/// Apply a config option and retain the response for providers that require
/// confirmation of the exact selected value before a prompt may run.
///
/// # Errors
///
/// Propagates the transport/RPC error if the request fails.
pub async fn set_session_config_option_response(
    conn: &Connection,
    session_id: &str,
    config_id: &str,
    value: &str,
) -> AcpResult<Value> {
    let params =
        serde_json::json!({ "sessionId": session_id, "configId": config_id, "value": value });
    conn.request("session/set_config_option", params).await
}

/// `session/cancel` to interrupt the current turn (fire-and-forget notification;
/// the agent then resolves the in-flight `session/prompt` with
/// `StopReason::Cancelled`). Hard-cancel/reap process-tree kill is
/// `SpawnedAgent::kill` (orchestrated by the `AgentManager`, M3.6) (§6.5).
///
/// # Errors
///
/// Returns [`AcpError::Transport`] if sending the notification fails.
pub async fn cancel(conn: &Connection, session_id: &str) -> AcpResult<()> {
    let notification = CancelNotification::new(SessionId::new(session_id));
    let params = serde_json::to_value(&notification)?;
    conn.notify("session/cancel", params).await
}

/// Non-blocking variant of [`cancel`]: returns `Ok(true)` if `session/cancel`
/// was queued on the connection's writer channel immediately, `Ok(false)` if
/// the bounded writer queue is full, or `Err` if encoding fails or the writer
/// task has closed.
///
/// # Errors
///
/// Returns [`AcpError::Json`] if serialization fails or
/// [`AcpError::Transport`] if the connection is closed.
pub fn try_cancel(conn: &Connection, session_id: &str) -> AcpResult<bool> {
    let notification = CancelNotification::new(SessionId::new(session_id));
    let params = serde_json::to_value(&notification)?;
    conn.try_notify_if_room("session/cancel", &params)
}

/// Whether the agent advertised the `loadSession` capability in its handshake.
#[must_use]
pub fn supports_load_session(init: &InitializeResponse) -> bool {
    init.agent_capabilities.load_session
}

/// A `session/update` mapped to the data the service layer needs to publish a
/// canonical `WorkspaceEvent` and accumulate the assistant transcript (§6.6).
#[derive(Debug, Clone, PartialEq)]
pub enum MappedUpdate {
    /// `agent_message_chunk` / `agent_thought_chunk` → `chat:stream:delta` (+
    /// the throttled `agent:stream:activity` signal) + transcript
    /// accumulation. `content` is the event payload (`content: any`); `text` is
    /// the extracted text for text blocks (used to coalesce the accumulated
    /// transcript).
    Chunk {
        /// The `data.content` carried on the `chat:stream:delta` event.
        content: Value,
        /// Extracted text for text blocks; `None` for non-text content.
        text: Option<String>,
        /// `true` for `agent_thought_chunk` (streamed reasoning), `false` for
        /// `agent_message_chunk`. Thought chunks travel the same path as
        /// message chunks with this marker set, mirroring Zed's `is_thought`.
        thought: bool,
    },
    /// `tool_call` / `tool_call_update` → `agent:tool:call`.
    ToolCall(Box<MappedToolCall>),
    /// `usage_update` → no canonical `WorkspaceEvent`. The context-window
    /// occupancy (`used`/`size`) is recorded latest-wins per live session
    /// (never folded into token tallies), and the cumulative per-ACP-session
    /// `cost`, when reported, feeds the workspace `TokenUsage` tally (§5.23).
    Usage(MappedUsage),
    /// Live advisory diagnostic only: no transcript content or chat event.
    Notice(Notice),
}

/// The context-window occupancy and optional cumulative cost carried by an
/// ACP `usage_update` (§5.23). `used`/`size` are point-in-time context
/// occupancy (input + cache vs. the model's window) — a signal, not a
/// billing counter; only `cost` ever contributes to the token tally.
#[derive(Debug, Clone, PartialEq)]
pub struct MappedUsage {
    /// Tokens currently in the session's context window.
    pub used: u64,
    /// Total context window size in tokens.
    pub size: u64,
    /// Cumulative session cost, when the provider reports one — absence is
    /// never coerced to a zero figure.
    pub cost: Option<MappedUsageCost>,
}

/// The cumulative session cost carried by an ACP `usage_update` (§5.23).
#[derive(Debug, Clone, PartialEq)]
pub struct MappedUsageCost {
    /// Cumulative spend for the ACP session so far.
    pub amount: f64,
    /// ISO 4217 currency code (e.g. `"USD"`).
    pub currency: String,
}

/// The MCP server and tool a tool call invoked, as the adapter reports them
/// (§7.1 `mcp`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct McpIdentity {
    pub server: String,
    pub tool: String,
}

impl McpIdentity {
    fn new(server: &str, tool: &str) -> Option<Self> {
        (!server.is_empty() && !tool.is_empty()).then(|| Self {
            server: server.to_string(),
            tool: tool.to_string(),
        })
    }

    /// Claude Code's SDK tool name `mcp__<server>__<tool>`, split the way
    /// claude-agent-acp's `mcpToolName` splits it (server runs to the first `__`).
    fn from_claude_tool_name(name: &str) -> Option<Self> {
        let (server, tool) = name.strip_prefix("mcp__")?.split_once("__")?;
        Self::new(server, tool)
    }

    /// The identity carried in adapter metadata: Claude Code's
    /// `_meta.claudeCode.toolName` or Antigravity's `_meta.mcp`.
    fn from_meta(meta: Option<&serde_json::Map<String, Value>>) -> Option<Self> {
        let meta = meta?;
        if let Some(name) = meta
            .get("claudeCode")
            .and_then(|c| c.get("toolName"))
            .and_then(Value::as_str)
        {
            return Self::from_claude_tool_name(name);
        }
        if meta.get("is_mcp_tool_call") != Some(&Value::Bool(true)) {
            return None;
        }
        let mcp = meta.get("mcp")?;
        Self::new(
            mcp.get("server").and_then(Value::as_str)?,
            mcp.get("tool").and_then(Value::as_str)?,
        )
    }

    /// The `{server}_{tool}` tool name, with the `workspace-mcp` affix
    /// stripped (`workspace_api`, `github_list_issues`).
    #[must_use]
    pub fn tool_name(&self) -> String {
        strip_workspace_mcp_affix(&format!("{}_{}", self.server, self.tool))
    }
}

/// A tool call mapped to the `agent:tool:call` event payload taxonomy (§6.6).
#[derive(Debug, Clone, PartialEq)]
pub struct MappedToolCall {
    /// The agent-assigned tool call id.
    pub tool_call_id: String,
    /// The real tool name (`data.toolName`), derived from the ACP title via
    /// [`derive_tool_name`].
    pub tool_name: String,
    /// Whether [`tool_name`](Self::tool_name) came from an authoritative
    /// identifier — MCP `server`/`tool` metadata (Antigravity meta, the codex
    /// nested-MCP wrapper) or a namespaced title (`mcp.<server>.<tool>`,
    /// `mcp__<server>__<tool>`) — rather than from a prose title or an input
    /// shape. Consumers that infer identity from the input shape (the §7.1
    /// registry's `workspace_api` claim gate) must not do so for an
    /// authoritatively named call: the unwrapped input no longer carries the
    /// identifier, and a foreign tool's `{ code, summary }` arguments must
    /// keep its own name (intent-hq/intent#4491).
    pub name_authoritative: bool,
    /// The MCP server and tool the call invoked (`data.mcp`, §7.1), taken
    /// only from adapter metadata, never from the display title. `None` for
    /// a built-in tool or when the adapter sends no such metadata.
    pub mcp: Option<McpIdentity>,
    /// The raw human-readable ACP title (`data.title`), verbatim.
    pub title: String,
    /// `data.toolKind`: one of file|terminal|search|note|git|other.
    pub tool_kind: &'static str,
    /// Raw tool input (`data.input`); `Null` when absent.
    pub input: Value,
    /// Raw tool output (`data.output`); omitted when `None`.
    pub output: Option<Value>,
    /// Text extracted from ACP `content` items (`ToolCallContent::Content`
    /// text and text-resource blocks) on this update; `None` when the update
    /// carried no `content`. ACP content replaces earlier content, so a
    /// `content` array with no text items (e.g. a diff-only update) yields
    /// `Some("")`. Providers such as opencode Code Mode (`execute`) deliver
    /// script output here while placing only call metadata in `rawOutput`.
    pub content_text: Option<String>,
    /// `data.status`: one of started|completed|error.
    pub status: &'static str,
    /// PROTOCOL §5.5b: a backgrounded-marker update that supplied no explicit
    /// `status`. Its genuine fields keep their ordinary processing, but the
    /// tool keeps the status it already has: the marker must never reopen a
    /// completed or failed tool as `started`.
    pub keeps_status: bool,
    /// Lines changed by the `diff` items in this update's `content`; `None`
    /// when the update carried no `content`. ACP content replaces the call's
    /// earlier content, so a later value — zero for content without a diff —
    /// replaces an earlier one (§5.36 `linesAdded` / `linesDeleted`).
    pub edit_lines: Option<EditLines>,
}

/// Lines added and deleted across one tool call's ACP `diff` content.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EditLines {
    pub added: u64,
    pub deleted: u64,
}

/// Bounds the line diffs of one update; past it the counts may be a
/// little high but stay bounded by the old and new line totals.
const EDIT_LINES_DIFF_BUDGET: Duration = Duration::from_millis(50);

/// Count the lines the `diff` items of a tool call's `content` change.
/// Lines shared by the old and new text (hunk context) do not count; a
/// missing `oldText` is a created file.
fn edit_lines(content: &[ToolCallContent]) -> EditLines {
    let mut sum = EditLines::default();
    let deadline = Instant::now().checked_add(EDIT_LINES_DIFF_BUDGET);
    for item in content {
        let ToolCallContent::Diff(diff) = item else {
            continue;
        };
        let old: Vec<&str> = diff
            .old_text
            .as_deref()
            .map_or_else(Vec::new, |t| t.lines().collect());
        let new: Vec<&str> = diff.new_text.lines().collect();
        for op in
            similar::capture_diff_slices_deadline(similar::Algorithm::Myers, &old, &new, deadline)
        {
            match op {
                similar::DiffOp::Equal { .. } => {}
                similar::DiffOp::Delete { old_len, .. } => sum.deleted += old_len as u64,
                similar::DiffOp::Insert { new_len, .. } => sum.added += new_len as u64,
                similar::DiffOp::Replace {
                    old_len, new_len, ..
                } => {
                    sum.deleted += old_len as u64;
                    sum.added += new_len as u64;
                }
            }
        }
    }
    sum
}

/// Extract text payloads from `ToolCallContent::Content` items (text blocks
/// and embedded text resources), joined with `\n`. Diff and terminal items
/// contribute nothing.
fn content_text(content: &[ToolCallContent]) -> String {
    let mut out = String::new();
    for item in content {
        let ToolCallContent::Content(wrapped) = item else {
            continue;
        };
        let piece = match &wrapped.content {
            ContentBlock::Text(text) => text.text.as_str(),
            ContentBlock::Resource(embedded) => match &embedded.resource {
                EmbeddedResourceResource::TextResourceContents(text) => text.text.as_str(),
                _ => continue,
            },
            _ => continue,
        };
        if piece.is_empty() {
            continue;
        }
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(piece);
    }
    out
}

/// Map a `session/update` to a [`MappedUpdate`], or `None` when the variant has
/// no canonical `WorkspaceEvent` and nothing else to accumulate
/// (plan/mode/commands/…) (§6.6). `usage_update` always maps: `used`/`size`
/// are required schema fields (the context-occupancy signal), and `cost`
/// rides along when reported (§5.23).
pub(crate) fn map_session_update(update: &SessionUpdate) -> Option<MappedUpdate> {
    match update {
        SessionUpdate::AgentMessageChunk(chunk) => {
            let (content, text) = map_content(&chunk.content);
            Some(MappedUpdate::Chunk {
                content,
                text,
                thought: false,
            })
        }
        SessionUpdate::AgentThoughtChunk(chunk) => {
            let (content, text) = map_content(&chunk.content);
            Some(MappedUpdate::Chunk {
                content,
                text,
                thought: true,
            })
        }
        SessionUpdate::ToolCall(tool_call) => {
            Some(MappedUpdate::ToolCall(Box::new(map_tool_call(tool_call))))
        }
        SessionUpdate::ToolCallUpdate(update) => Some(MappedUpdate::ToolCall(Box::new(
            map_tool_call_update(update),
        ))),
        SessionUpdate::Notice(notice) => Some(MappedUpdate::Notice(notice.clone())),
        SessionUpdate::UsageUpdate(usage) => Some(MappedUpdate::Usage(MappedUsage {
            used: usage.used,
            size: usage.size,
            cost: usage.cost.as_ref().map(|cost| MappedUsageCost {
                amount: cost.amount,
                currency: cost.currency.clone(),
            }),
        })),
        _ => None,
    }
}

/// Parse a `session/update` notification and map it. Returns `None` when the
/// method is not `session/update`, the params fail to parse, or the variant has
/// no consumer. Notices map to diagnostics, never assistant text.
/// Keeps schema parsing inside `intent-acp`.
#[must_use]
pub fn map_notification(note: &IncomingNotification) -> Option<MappedUpdate> {
    if note.method != "session/update" {
        return None;
    }
    let parsed: SessionNotification = serde_json::from_value(note.params.clone()).ok()?;
    map_session_update(&parsed.update)
}

/// For an ACP `available_commands_update` notification, whether the adapter
/// advertised a `compact` command (intent-hq/intent#10787); `None` for any
/// other notification. Read on every path that consumes notifications, since
/// adapters send the list after `session/new` / `session/load` and when it
/// changes.
#[must_use]
pub fn advertised_compact_command(note: &IncomingNotification) -> Option<bool> {
    if note.method != "session/update"
        || note.params["update"]["sessionUpdate"] != "available_commands_update"
    {
        return None;
    }
    let commands = note.params["update"]["availableCommands"].as_array()?;
    Some(
        commands
            .iter()
            .any(|c| c["name"].as_str().map(|n| n.trim_start_matches('/')) == Some("compact")),
    )
}

/// Map with exact historical callback names from this original connection.
/// Only tool attribution changes; titles, authority markers and results remain intact.
#[must_use]
pub fn map_notification_with_callback_routes(
    note: &IncomingNotification,
    routes: &crate::callback_registration::CallbackToolRoutes,
) -> Option<MappedUpdate> {
    let mut mapped = map_notification(note)?;
    if let (Some(session_id), MappedUpdate::ToolCall(call)) = (
        note.params.get("sessionId").and_then(Value::as_str),
        &mut mapped,
    ) {
        if routes.matches_workspace_api(session_id, &call.title, &call.tool_name) {
            call.tool_name = "workspace_api".into();
        }
    }
    Some(mapped)
}

/// Extract `(event content, accumulated text)` from a streamed content block.
/// Text blocks carry their string both as the event payload and the transcript
/// text; other blocks pass through as the full JSON block with no text.
fn map_content(block: &ContentBlock) -> (Value, Option<String>) {
    match block {
        ContentBlock::Text(text) => (Value::String(text.text.clone()), Some(text.text.clone())),
        other => (serde_json::to_value(other).unwrap_or(Value::Null), None),
    }
}

/// Codex delivers MCP tool calls with the model's parameters nested one level
/// down (reference `acp-provider-streaming.ts` ~L1580–1606):
///
/// ```json
/// { "arguments": { "noteId": "spec" }, "server": "workspace-mcp", "tool": "read_note" }
/// ```
///
/// Detect that shape — `arguments` an object (not an array) plus string
/// `tool` and `server` — and return the unwrapped top-level input together
/// with the rewritten `{server}_{tool}` tool name (e.g.
/// `workspace-mcp_read_note`). A non-null `_acpTitle` on the outer object is
/// preserved onto the unwrapped input, as in the reference. Returns `None`
/// for any other shape (input passes through verbatim).
fn unwrap_codex_mcp_input(
    raw_input: Option<&Value>,
) -> Option<(Value, String, Option<McpIdentity>)> {
    let obj = raw_input?.as_object()?;
    let args = obj.get("arguments")?.as_object()?;
    let tool = obj.get("tool")?.as_str()?;
    let server = obj.get("server")?.as_str()?;
    let mut unwrapped = args.clone();
    if let Some(title) = obj.get("_acpTitle") {
        if !title.is_null() {
            unwrapped.insert("_acpTitle".to_string(), title.clone());
        }
    }
    Some((
        Value::Object(unwrapped),
        format!("{server}_{tool}"),
        McpIdentity::new(server, tool),
    ))
}

/// Cursor delivers MCP tool calls as
/// `{ "providerIdentifier": "<server>", "toolName": "<tool>", "args": {…} }`
/// (captured from cursor-agent 2026.11.05-86047df; the tool-call title is
/// `"<server>: <tool>"`, which the `<name>: …` split would mis-read as the
/// server name). Hoist `args` and name the call `{server}_{tool}`, like
/// [`unwrap_codex_mcp_input`]. Requires exactly these keys (`args` optional).
fn unwrap_cursor_mcp_input(
    raw_input: Option<&Value>,
) -> Option<(Value, String, Option<McpIdentity>)> {
    let obj = raw_input?.as_object()?;
    if obj
        .keys()
        .any(|k| !matches!(k.as_str(), "providerIdentifier" | "toolName" | "args"))
    {
        return None;
    }
    let server = obj.get("providerIdentifier")?.as_str()?;
    let tool = obj.get("toolName")?.as_str()?;
    if server.is_empty() || tool.is_empty() {
        return None;
    }
    let args = match obj.get("args") {
        None | Some(Value::Null) => Value::Object(serde_json::Map::new()),
        Some(Value::Object(args)) => Value::Object(args.clone()),
        Some(_) => return None,
    };
    Some((
        args,
        format!("{server}_{tool}"),
        McpIdentity::new(server, tool),
    ))
}

/// Cursor's native tool shapes (cursor-agent 2026.11.05-86047df,
/// `tool-call-presentation.ts` `summarizeToolCall` / `extractToolCallInput`;
/// shell and task frames also captured live). Each rule requires the exact
/// `raw_input` key set Cursor emits plus its title form, so other
/// providers' shapes never match.
fn derive_cursor_tool_name(title: &str, obj: &serde_json::Map<String, Value>) -> Option<String> {
    let keys = |expected: &[&str]| {
        obj.len() == expected.len() && expected.iter().all(|k| obj.contains_key(*k))
    };
    // `_toolName`-tagged tools (`task`, `updateTodos`, `askQuestion`,
    // `createPlan`, `generateImage`, `generateVideo`).
    if let Some(name) = obj.get("_toolName").and_then(Value::as_str) {
        // The native subagent tool renders as "Subagent" in the timeline.
        if name == "task" {
            return Some("Subagent".to_string());
        }
        if !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Some(name.to_string());
        }
    }
    if keys(&["command"]) {
        let command = obj.get("command")?.as_str()?;
        let quoted = format!("`{}`", command.replace('`', "\\`"));
        return (title == quoted || title == "Terminal").then(|| "bash".to_string());
    }
    if keys(&["path"]) {
        let path = obj.get("path")?.as_str()?;
        // Cursor backticks the path in edit/delete/list titles; a read title
        // shows the (cwd-relative) path plus an optional line range.
        let shown_path = |shown: &str| {
            !shown.is_empty() && (path == shown || path.ends_with(&format!("/{shown}")))
        };
        let backticked = |verb: &str| {
            title
                .strip_prefix(verb)
                .and_then(|rest| rest.strip_prefix('`'))
                .and_then(|rest| rest.split_once('`'))
                .is_some_and(|(shown, _)| shown_path(shown))
        };
        let name = if title == "Edit File" || backticked("Edit ") {
            "edit"
        } else if title == "Delete File" || backticked("Delete ") {
            "delete"
        } else if backticked("List the ") {
            "ls"
        } else if title.strip_prefix("Read ").is_some_and(|rest| {
            rest.ends_with(')') && shown_path(rest.split(" (").next().unwrap_or(rest))
        }) {
            "read"
        } else {
            return None;
        };
        return Some(name.to_string());
    }
    if keys(&["pattern", "path"]) && title.starts_with("grep") {
        return Some("grep".to_string());
    }
    if keys(&["pattern"]) && title.starts_with("Find") {
        return Some("glob".to_string());
    }
    if keys(&["query"]) && (title.starts_with("Search: ") || title == "Codebase Search") {
        return Some("codebase-search".to_string());
    }
    if keys(&["searchTerm"]) && title.starts_with("Web Search") {
        return Some("web-search".to_string());
    }
    if keys(&["paths"]) && title.starts_with("Read Lints") {
        return Some("read-lints".to_string());
    }
    None
}

/// Cursor-only naming pass, applied by the service layer after the generic
/// mapping for sessions whose provider is Cursor (the generic rules never
/// see these shapes, so other providers map exactly as before). Unwraps
/// Cursor's MCP input (`{ providerIdentifier, toolName, args }`) and names
/// its native tools ([`derive_cursor_tool_name`]). A name the callback
/// routes already resolved to `workspace_api` is kept.
pub fn apply_cursor_tool_names(call: &mut MappedToolCall) {
    if call.tool_name == "workspace_api" && call.name_authoritative {
        return;
    }
    if let Some((input, rewritten, mcp)) = unwrap_cursor_mcp_input(Some(&call.input)) {
        let (name, _) = derive_tool_name_inner(&rewritten, Some(&input), false);
        call.input = input;
        call.mcp = mcp;
        call.tool_kind = refine_tool_kind(call.tool_kind, &name);
        call.tool_name = name;
        call.name_authoritative = true;
        return;
    }
    if let Some(name) = call
        .input
        .as_object()
        .and_then(|obj| derive_cursor_tool_name(&call.title, obj))
    {
        call.tool_kind = refine_tool_kind(call.tool_kind, &name);
        call.tool_name = name;
    }
}

/// Re-apply [`tool_kind_word`]'s name-based overrides (git / note /
/// retrieval) after a rename, keeping the ACP-kind-derived word otherwise.
fn refine_tool_kind(current: &'static str, name: &str) -> &'static str {
    match tool_kind_word(ToolKind::Other, name) {
        "other" => current,
        word => word,
    }
}

/// Resolve the mapped `input` and tool name for a tool call. When the codex
/// nested-MCP shape is detected ([`unwrap_codex_mcp_input`]) the arguments
/// are hoisted to the top level and the rewritten `{server}_{tool}` name is
/// fed through [`derive_tool_name`]'s title path — the title-prefix rule and
/// `workspace-mcp` affix strip still apply, so `workspace-mcp_read_note`
/// yields `read_note` while other servers keep the `{server}_{tool}` name.
/// Otherwise the input passes through verbatim and the name derives from the
/// ACP `title`.
fn resolve_input_and_name(
    title: &str,
    raw_input: Option<&Value>,
    meta: Option<&serde_json::Map<String, Value>>,
) -> (Value, String, bool, Option<McpIdentity>) {
    // Adapter metadata names the server and tool (Claude Code
    // `_meta.claudeCode.toolName`, Antigravity `_meta.mcp`): it wins over any
    // title, so a title format change cannot rename the call.
    if let Some(mcp) = McpIdentity::from_meta(meta) {
        let name = mcp.tool_name();
        let is_antigravity = meta.is_some_and(|m| m.contains_key("is_mcp_tool_call"));
        // Older Antigravity versions wrap the arguments under `arguments`
        // and title the call `{server}_{tool}`. Unwrap only that captured
        // shape, so a flat input with an `arguments` parameter stays whole.
        if is_antigravity && title == format!("{}_{}", mcp.server, mcp.tool) {
            if let Some(obj) = raw_input.and_then(Value::as_object) {
                if let Some(arguments) = obj.get("arguments").and_then(Value::as_object) {
                    if obj
                        .keys()
                        .all(|k| matches!(k.as_str(), "arguments" | "_acpTitle"))
                    {
                        let mut input = arguments.clone();
                        if let Some(acp_title) = obj.get("_acpTitle") {
                            input.insert("_acpTitle".into(), acp_title.clone());
                        }
                        return (Value::Object(input), name, true, Some(mcp));
                    }
                }
            }
        }
        return (
            raw_input.cloned().unwrap_or(Value::Null),
            name,
            true,
            Some(mcp),
        );
    }
    if let Some((input, rewritten, mcp)) = unwrap_codex_mcp_input(raw_input) {
        // `server`/`tool` are authoritative: a foreign tool whose arguments
        // happen to be `{ code, summary }` must keep its own name.
        let (name, _) = derive_tool_name_inner(&rewritten, Some(&input), false);
        return (input, name, true, mcp);
    }
    let (name, authoritative) = derive_tool_name_inner(title, raw_input, true);
    (
        raw_input.cloned().unwrap_or(Value::Null),
        name,
        authoritative,
        None,
    )
}

/// Map a fresh `tool_call` (status defaults to "started").
fn map_tool_call(tool_call: &ToolCall) -> MappedToolCall {
    let title = tool_call.title.clone();
    let (input, tool_name, name_authoritative, mcp) = resolve_input_and_name(
        &title,
        tool_call.raw_input.as_ref(),
        tool_call.meta.as_ref(),
    );
    MappedToolCall {
        tool_call_id: tool_call.tool_call_id.0.to_string(),
        tool_kind: tool_kind_word(tool_call.kind, &tool_name),
        input,
        output: tool_call.raw_output.clone(),
        content_text: (!tool_call.content.is_empty()).then(|| content_text(&tool_call.content)),
        status: tool_status_word(tool_call.status),
        keeps_status: false,
        edit_lines: (!tool_call.content.is_empty()).then(|| edit_lines(&tool_call.content)),
        tool_name,
        name_authoritative,
        mcp,
        title,
    }
}

/// Map a `tool_call_update` (only changed fields are present).
fn map_tool_call_update(update: &ToolCallUpdate) -> MappedToolCall {
    let fields = &update.fields;
    let title = fields.title.clone().unwrap_or_default();
    let (input, tool_name, name_authoritative, mcp) =
        resolve_input_and_name(&title, fields.raw_input.as_ref(), update.meta.as_ref());
    MappedToolCall {
        tool_kind: tool_kind_word(fields.kind.unwrap_or_default(), &tool_name),
        // A bare progress update (no status) is still mid-flight → "started".
        status: fields.status.map_or("started", tool_status_word),
        keeps_status: fields.status.is_none()
            && update
                .meta
                .as_ref()
                .is_some_and(crate::workers::meta_is_backgrounded),
        tool_call_id: update.tool_call_id.0.to_string(),
        input,
        output: fields.raw_output.clone(),
        content_text: fields.content.as_deref().map(content_text),
        edit_lines: fields.content.as_deref().map(edit_lines),
        tool_name,
        name_authoritative,
        mcp,
        title,
    }
}

/// Derive the "real" tool name from a human-readable ACP `title` and, when the
/// title carries no identifier, the shape of the `raw_input` parameters (§6.6).
///
/// ACP providers (auggie, codex, opencode, …) deliver a prose `title` (e.g.
/// `"sub-agent-explore: Explore the AI agent system…"`) rather than the raw
/// tool name the model invoked. Rules, in order:
///  1. Codex titles MCP tools `mcp.<server>.<tool>` (dot-separated, no
///     whitespace — prose titles containing dots never match); the title is
///     rewritten to `{server}_{tool}` and fed through the affix strip below,
///     the same downstream treatment as [`unwrap_codex_mcp_input`]'s
///     rewritten name (`mcp.workspace-mcp.workspace_api` → `workspace_api`,
///     `mcp.other-server.some_tool` → `other-server_some_tool`).
///  2. Claude Code titles MCP tools `mcp__<server>__<tool>`
///     (double-underscore-separated, no whitespace — prose titles containing
///     `mcp__` never match); the title is rewritten to `{server}_{tool}` and
///     fed through the affix strip below, the same downstream treatment as
///     the codex dot rule (`mcp__workspace-mcp__workspace_api` →
///     `workspace_api`, `mcp__github__list_issues` → `github_list_issues`).
///     Rules 1–2 name the server explicitly and therefore run before the
///     input-shape inference in rule 3: a foreign MCP tool whose arguments
///     happen to be `{ code, summary }` keeps its own name.
///  3. A `raw_input` carrying the daemon's own `workspace_api` schema — an
///     object holding exactly a non-empty string `code` plus a string
///     `summary` (an `_acpTitle` echo is tolerated;
///     [`intent_core::is_workspace_api_input`], shared with the §7.1
///     registry's claim gate) — is `workspace_api`
///     regardless of the title. Auggie titles an MCP call with the
///     model-authored `summary` (plain prose, no `name`, `kind: other`), so
///     the input shape is the only identifier; it is checked before the
///     `<name>: <description>` split below because a prose summary can
///     accidentally match it (intent-hq/intent#4491). Providers that title
///     the call with the tool name resolve to `workspace_api` through rules
///     1–2 and 4–5 anyway. Skipped on the [`unwrap_codex_mcp_input`] path,
///     where `server`/`tool` are authoritative.
///  4. A title of the form `<name>: <description>` (`<name>` a bare identifier
///     of `[A-Za-z0-9_-]+`, followed by `": "` or `":\t"`) is split; the prefix
///     becomes the name.
///  5. `workspace-mcp` server affixes are stripped — auggie names an MCP tool
///     `<tool>_<server>` (trailing `_workspace-mcp` suffix), opencode names it
///     `<server>_<tool>` (leading `workspace-mcp_` prefix); stripping either
///     (repeatedly) recovers the registry name (§18.4).
///  6. A bare `webfetch` title (opencode's fetch tool) is normalized to the
///     canonical `web-fetch` builtin name.
///  7. When none of the above yielded an identifier (the title is prose
///     like `"Read"` or `"Edit foo.rs"`), inspect `raw_input` for unambiguous
///     shapes. Evaluated in the same order as the reference
///     (`acp-provider-streaming.ts` ~L1635–1666), first match wins:
///       - `command ∈ {str_replace, insert, create}` → `str-replace-editor`
///       - `file_content` + `path` + `instructions_reminder` → `save-file`
///       - `path` + `view_range` → `view`
///       - `information_request` → `codebase-retrieval`
///         (or `conversation-retrieval` when the title mentions `conversation`)
///       - `file_paths` array → `remove-files`
///       - `input` string containing `*** Begin Patch` → `apply_patch`
///
///     Then opencode's camelCase shapes (captured from opencode 1.18.3,
///     which titles its calls with raw prose — the command line, a file
///     path, a regex — once arguments stream in):
///       - `filePath` + `oldString`/`newString` → `edit`
///       - `filePath` + `content` → `write`
///       - `filePath` alone → `read`
///       - string `command` + string `cwd` (no `wait`/`max_wait_seconds`,
///         which would mean auggie's `launch-process`) → `bash`
///       - `url` → `web-fetch`
///  8. Otherwise the title passes through as-is.
///
/// The `conversation`-vs-`codebase` split keys off the passed-in ACP `title`.
/// The reference keys off its local `toolName` variable, which may have been
/// reassigned by an upstream codex-input unwrap (reference ~L1580–1606). That
/// unwrap now exists upstream here too: [`unwrap_codex_mcp_input`] (via the
/// tool-call mappers' [`resolve_input_and_name`]) feeds the rewritten
/// `{server}_{tool}` string in as `title`, keeping the two equivalent on
/// every path.
#[must_use]
pub fn derive_tool_name(title: &str, raw_input: Option<&Value>) -> String {
    derive_tool_name_inner(title, raw_input, true).0
}

/// [`derive_tool_name`] with the `workspace_api` input-shape rule (rule 3)
/// switchable off for callers that already hold an authoritative tool name.
/// The second element is `true` when the name came from a namespaced MCP
/// title (rules 1–2), i.e. an authoritative identifier
/// ([`MappedToolCall::name_authoritative`]).
fn derive_tool_name_inner(
    title: &str,
    raw_input: Option<&Value>,
    infer_workspace_api: bool,
) -> (String, bool) {
    if let Some(rewritten) = split_codex_mcp_title(title) {
        return (strip_workspace_mcp_affix(&rewritten), true);
    }
    if let Some(rewritten) = split_claude_mcp_title(title) {
        return (strip_workspace_mcp_affix(&rewritten), true);
    }
    if let Some(rewritten) = split_antigravity_mcp_title(title) {
        return (strip_workspace_mcp_affix(&rewritten), true);
    }
    if infer_workspace_api && raw_input.is_some_and(intent_core::is_workspace_api_input) {
        return ("workspace_api".to_string(), false);
    }
    if let Some(name) = split_name_prefix(title) {
        return (strip_workspace_mcp_affix(name), false);
    }
    let stripped = strip_workspace_mcp_affix(title);
    if stripped != title {
        return (stripped, false);
    }
    // Opencode's fetch tool is titled `webfetch`; normalize to the canonical
    // builtin name so downstream consumers match on one spelling.
    if title == "webfetch" {
        return ("web-fetch".to_string(), false);
    }
    if let Some(input) = raw_input {
        if let Some(from_input) = derive_tool_name_from_input(title, input) {
            return (from_input, false);
        }
    }
    (stripped, false)
}

/// Inspect an ACP `raw_input` object for shapes that unambiguously identify a
/// well-known tool. Mirrors the reference in
/// `acp-provider-streaming.ts` ~L1635–1666. Returns `None` when no pattern
/// matches; the caller falls back to the title. Order matches the reference —
/// first match wins.
fn derive_tool_name_from_input(title: &str, input: &Value) -> Option<String> {
    let obj = input.as_object()?;
    // Official Antigravity ACP frames. Require the captured input shapes;
    // do not infer tool identity from arbitrary prose titles.
    if is_non_empty_string(obj.get("CommandLine")) && is_non_empty_string(obj.get("Cwd")) {
        return Some("run_command".to_string());
    }
    if title == "Running client_view_file" && is_non_empty_string(obj.get("absolute_path")) {
        return Some("client_view_file".to_string());
    }
    if matches!(
        title,
        "Run client_create_file?" | "Running client_create_file"
    ) && is_non_empty_string(obj.get("target_file"))
        && obj.get("code_content").and_then(Value::as_str).is_some()
    {
        return Some("client_create_file".to_string());
    }
    // command ∈ {str_replace, insert, create} → str-replace-editor
    if let Some(cmd) = obj.get("command").and_then(Value::as_str) {
        if matches!(cmd, "str_replace" | "insert" | "create") {
            return Some("str-replace-editor".to_string());
        }
    }
    // file_content + path + instructions_reminder → save-file. The reference
    // uses JS truthy on `path` (rejects null / empty); we match by requiring
    // a non-empty string, so `{ path: null }` falls through as it does in JS.
    if obj.contains_key("file_content")
        && is_non_empty_string(obj.get("path"))
        && obj.contains_key("instructions_reminder")
    {
        return Some("save-file".to_string());
    }
    // path + view_range → view. Same JS-truthy semantics on `path` as above.
    if is_non_empty_string(obj.get("path")) && obj.contains_key("view_range") {
        return Some("view".to_string());
    }
    // information_request → codebase-retrieval / conversation-retrieval
    if obj.contains_key("information_request") {
        if title.to_lowercase().contains("conversation") {
            return Some("conversation-retrieval".to_string());
        }
        return Some("codebase-retrieval".to_string());
    }
    // file_paths array → remove-files
    if obj.get("file_paths").and_then(Value::as_array).is_some() {
        return Some("remove-files".to_string());
    }
    // input: string containing "*** Begin Patch" → apply_patch
    if let Some(s) = obj.get("input").and_then(Value::as_str) {
        if s.contains("*** Begin Patch") {
            return Some("apply_patch".to_string());
        }
    }
    // Opencode camelCase shapes (captured from opencode 1.18.3). These keys
    // don't collide with the snake_case auggie/codex shapes above, so they
    // are checked last. filePath + oldString/newString → edit; filePath +
    // content → write; filePath alone → read.
    if is_non_empty_string(obj.get("filePath")) {
        if obj.contains_key("oldString") || obj.contains_key("newString") {
            return Some("edit".to_string());
        }
        if obj.contains_key("content") {
            return Some("write".to_string());
        }
        return Some("read".to_string());
    }
    // command (string) + cwd (string) → bash. Auggie's launch-process also
    // carries a string `command` + `cwd` but always with
    // `wait`/`max_wait_seconds`; codex sends `command` as an array — both
    // are excluded here.
    if is_non_empty_string(obj.get("command"))
        && is_non_empty_string(obj.get("cwd"))
        && !obj.contains_key("wait")
        && !obj.contains_key("max_wait_seconds")
    {
        return Some("bash".to_string());
    }
    // url → web-fetch (opencode's webfetch and auggie's web-fetch both carry
    // a bare url input).
    if is_non_empty_string(obj.get("url")) {
        return Some("web-fetch".to_string());
    }
    None
}

/// JS-truthy on a `path`-style field: present, a string, and non-empty.
/// Rejects `null`, `""`, missing keys, and non-string types so
/// `{ path: null, view_range: [] }` does not misclassify as `view`.
fn is_non_empty_string(v: Option<&Value>) -> bool {
    v.and_then(Value::as_str).is_some_and(|s| !s.is_empty())
}

fn split_name_prefix(title: &str) -> Option<&str> {
    let colon = title.find(':')?;
    let name = &title[..colon];
    if name.is_empty() {
        return None;
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return None;
    }
    let after = title[colon + 1..].chars().next()?;
    if after != ' ' && after != '\t' {
        return None;
    }
    Some(name)
}

fn strip_run_mcp_title_wrapper(title: &str) -> &str {
    if let Some(rest) = title
        .strip_prefix("Run ")
        .or_else(|| title.strip_prefix("Running "))
    {
        return rest.strip_suffix('?').unwrap_or(rest);
    }
    title
}

/// Recognize codex's dot-separated ACP title form for MCP tools —
/// `mcp.<server>.<tool>`, where the server segment contains no dots and the
/// title carries no whitespace (so prose titles containing dots never match)
/// — and rewrite it to the `{server}_{tool}` name shared with
/// [`unwrap_codex_mcp_input`]. Returns `None` for any other title.
fn split_codex_mcp_title(title: &str) -> Option<String> {
    let candidate = strip_run_mcp_title_wrapper(title);
    if candidate.contains(char::is_whitespace) {
        return None;
    }
    let rest = candidate.strip_prefix("mcp.")?;
    let (server, tool) = rest.split_once('.')?;
    if server.is_empty() || tool.is_empty() {
        return None;
    }
    Some(format!("{server}_{tool}"))
}

/// Recognize Claude Code's double-underscore-separated ACP title form for MCP
/// tools — `mcp__<server>__<tool>`, where the server segment runs to the
/// first `__` and the title carries no whitespace (so prose titles containing
/// `mcp__` never match) — and rewrite it to the `{server}_{tool}` name shared
/// with [`split_codex_mcp_title`]. Returns `None` for any other title.
fn split_claude_mcp_title(title: &str) -> Option<String> {
    let candidate = strip_run_mcp_title_wrapper(title);
    if candidate.contains(char::is_whitespace) {
        return None;
    }
    let rest = candidate.strip_prefix("mcp__")?;
    let (server, tool) = rest.split_once("__")?;
    if server.is_empty() || tool.is_empty() {
        return None;
    }
    Some(format!("{server}_{tool}"))
}

/// Recognize Antigravity's single-underscore MCP title form —
/// `mcp_<server>_<tool>` (or `Run mcp_<server>_<tool>` / `Running mcp_...` /
/// `Run mcp_...?`), with no whitespace in the identifier — and return
/// `{server}_{tool}`.
fn split_antigravity_mcp_title(title: &str) -> Option<String> {
    let candidate = strip_run_mcp_title_wrapper(title);
    if candidate.contains(char::is_whitespace) {
        return None;
    }
    let rest = candidate.strip_prefix("mcp_")?;
    if rest.starts_with('_') {
        return None;
    }
    let (server, tool) = rest.split_once('_')?;
    if server.is_empty() || tool.is_empty() {
        return None;
    }
    Some(rest.to_string())
}

/// Strip `workspace-mcp` server affixes from an MCP tool name: auggie appends
/// a trailing `_workspace-mcp` suffix (`add_to_note_workspace-mcp`), opencode
/// prepends a leading `workspace-mcp_` prefix (`workspace-mcp_add_to_note`).
/// Either is stripped repeatedly until the bare registry name remains.
fn strip_workspace_mcp_affix(name: &str) -> String {
    const SUFFIX: &str = "_workspace-mcp";
    const PREFIX: &str = "workspace-mcp_";
    let mut cur = name;
    loop {
        if let Some(stripped) = cur.strip_suffix(SUFFIX) {
            if !stripped.is_empty() {
                cur = stripped;
                continue;
            }
        }
        if let Some(stripped) = cur.strip_prefix(PREFIX) {
            if !stripped.is_empty() {
                cur = stripped;
                continue;
            }
        }
        break;
    }
    cur.to_string()
}

/// Map ACP's `ToolKind` (+ tool name) to the intentd taxonomy
/// (file|terminal|search|note|git|other). `note`/`git` and the context-engine
/// retrievals are not expressible via `ToolKind` alone, so they are inferred
/// from the tool name (§6.6).
fn tool_kind_word(kind: ToolKind, name: &str) -> &'static str {
    let lower = name.to_lowercase();
    if lower.starts_with("git") || lower.contains(" git ") {
        return "git";
    }
    if lower.contains("note") {
        return "note";
    }
    if lower == "codebase-retrieval" || lower == "conversation-retrieval" {
        return "search";
    }
    match kind {
        ToolKind::Read | ToolKind::Edit | ToolKind::Delete | ToolKind::Move => "file",
        ToolKind::Search => "search",
        ToolKind::Execute => "terminal",
        _ => "other",
    }
}

/// Map ACP's `ToolCallStatus` to the intentd status (started|completed|error).
fn tool_status_word(status: ToolCallStatus) -> &'static str {
    match status {
        ToolCallStatus::Completed => "completed",
        ToolCallStatus::Failed => "error",
        _ => "started",
    }
}

#[cfg(test)]
mod prompt_guidance_tests {
    use super::*;
    use crate::transport::{
        AcpPromptAdmission, AcpPromptAdmissionOutcome, AcpPromptBoundary, ConnectionHooks,
        PreparedAcpPromptTransfer, PromptVariant,
    };
    use serde_json::json;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    // Complete 1x1 RGB PNG, kept small enough to pass provider image preparation unchanged.
    const PNG_1X1_BASE64: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNQTp8IAAHMARwXor27AAAAAElFTkSuQmCC";

    struct Accept(Arc<AtomicUsize>);
    impl AcpPromptAdmission for Accept {
        fn admit<'a>(
            &'a self,
            original: &'a AcpPromptBoundary,
            packet: PreparedAcpPromptTransfer<'a>,
        ) -> intent_core::BoxFuture<'a, AcpPromptAdmissionOutcome> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { packet.transfer(original, PromptVariant::WithGuidance) })
        }
    }

    async fn exchange(
        guidance: Option<PromptGuidance>,
        ordinary: bool,
        response: Value,
    ) -> (String, PromptOutcome) {
        let (input, output) = tokio::io::duplex(16 * 1024);
        let (mut replies, read) = tokio::io::duplex(4096);
        let conn = Connection::new(input, read, None, ConnectionHooks::default());
        let blocks: Vec<ContentBlock> = serde_json::from_value(json!([
            {"type":"text","text":"original user block","_meta":{"fixture":"original text metadata"}},
            {"type":"image","data":PNG_1X1_BASE64,"mimeType":"image/png","_meta":{"fixture":"original attachment metadata"}}
        ]))
        .unwrap();
        let activity = ActivityTracker::new();
        let call = async {
            if ordinary {
                prompt(&conn, "original-session", blocks, &activity).await
            } else {
                prompt_with_guidance(&conn, "original-session", blocks, &activity, guidance).await
            }
        };
        let peer = async {
            let mut reader = BufReader::new(output);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let frame: Value = serde_json::from_str(&line).unwrap();
            replies
                .write_all(
                    format!(
                        "{}\n",
                        json!({"jsonrpc":"2.0","id":frame["id"],"result":response})
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            line
        };
        let (outcome, line) = tokio::join!(call, peer);
        assert_eq!(conn.pending_len(), 0);
        (line, outcome.unwrap())
    }

    #[tokio::test]
    async fn prompt_guidance_none_empty_and_oversized_preserve_ordinary_bytes_and_lazy_path() {
        let calls = Arc::new(AtomicUsize::new(0));
        let response = json!({"stopReason":"end_turn"});
        let (ordinary, _) = exchange(None, true, response.clone()).await;
        for text in [
            None,
            Some(String::new()),
            Some(" \n\t".to_string()),
            Some("x".repeat(MAX_PROMPT_GUIDANCE_BYTES + 1)),
        ] {
            let guidance = text
                .and_then(|text| PromptGuidance::new(text, Box::new(Accept(Arc::clone(&calls)))));
            assert!(guidance.is_none());
            let (line, outcome) = exchange(guidance, false, response.clone()).await;
            assert_eq!(line, ordinary);
            assert_eq!(
                serde_json::to_value(outcome.stop_reason).unwrap(),
                "end_turn"
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let (input, _output) = tokio::io::duplex(4096);
        let (_reply, read) = tokio::io::duplex(4096);
        let conn = Connection::new(input, read, None, ConnectionHooks::default());
        let activity = ActivityTracker::new();
        let guidance = PromptGuidance::new("optional".into(), Box::new(Accept(Arc::clone(&calls))));
        let future =
            prompt_with_guidance(&conn, "original-session", Vec::new(), &activity, guidance);
        assert_eq!(conn.pending_len(), 0);
        drop(future);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn prompt_guidance_preserves_content_response_usage_meta_and_stop_reason() {
        let calls = Arc::new(AtomicUsize::new(0));
        let guidance = PromptGuidance::new(
            "optional inert text".into(),
            Box::new(Accept(Arc::clone(&calls))),
        );
        let (line,outcome)=exchange(guidance,false,json!({
            "stopReason":"end_turn", "usage":{"totalTokens":120,"inputTokens":70,"outputTokens":50},
            "_meta":{"modelId":"test-model"}
        })).await;
        let frame: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(frame["method"], "session/prompt");
        assert_eq!(frame["params"]["sessionId"], "original-session");
        assert_eq!(
            frame["params"]["prompt"],
            json!([
                {"type":"text","text":"original user block","_meta":{"fixture":"original text metadata"}},
                {"type":"image","data":PNG_1X1_BASE64,"mimeType":"image/png","_meta":{"fixture":"original attachment metadata"}},
                {"type":"text","text":"optional inert text"}
            ])
        );
        assert_eq!(
            serde_json::to_value(outcome.stop_reason).unwrap(),
            "end_turn"
        );
        assert_eq!(outcome.usage.unwrap().total_tokens, 120);
        assert_eq!(outcome.meta.unwrap()["modelId"], "test-model");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let guidance = PromptGuidance::new(
            "x".repeat(MAX_PROMPT_GUIDANCE_BYTES),
            Box::new(Accept(calls)),
        );
        assert!(guidance.is_some());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_reopen_prefers_load_then_resume() {
        let init = |caps: Value| -> InitializeResponse {
            serde_json::from_value(serde_json::json!({
                "protocolVersion": 1,
                "agentCapabilities": caps,
            }))
            .unwrap()
        };
        let resume = serde_json::json!({ "resume": {} });
        assert_eq!(
            session_reopen(&init(
                serde_json::json!({ "loadSession": true, "sessionCapabilities": resume })
            )),
            Some(SessionReopen::Load)
        );
        assert_eq!(
            session_reopen(&init(serde_json::json!({ "sessionCapabilities": resume }))),
            Some(SessionReopen::Resume)
        );
        assert_eq!(
            session_reopen(&init(
                serde_json::json!({ "sessionCapabilities": { "resume": null } })
            )),
            None
        );
        assert_eq!(session_reopen(&init(serde_json::json!({}))), None);
    }

    /// Restores an env var to its prior state on drop so tests stay hermetic.
    struct EnvGuard {
        key: &'static str,
        prev: Option<String>,
    }

    impl EnvGuard {
        fn new(key: &'static str) -> Self {
            Self {
                key,
                prev: std::env::var(key).ok(),
            }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            match &self.prev {
                Some(v) => std::env::set_var(self.key, v),
                None => std::env::remove_var(self.key),
            }
        }
    }

    #[tokio::test]
    async fn prompt_guidance_idle_timeout_cleans_original_pending() {
        struct Refuse;
        impl crate::transport::AcpPromptAdmission for Refuse {
            fn admit<'a>(
                &'a self,
                _: &'a crate::transport::AcpPromptBoundary,
                _: crate::transport::PreparedAcpPromptTransfer<'a>,
            ) -> intent_core::BoxFuture<'a, crate::transport::AcpPromptAdmissionOutcome>
            {
                Box::pin(async { crate::transport::AcpPromptAdmissionOutcome::OmitOptional })
            }
        }
        let _guard = EnvGuard::new("INTENTD_PROMPT_IDLE_TIMEOUT_MS");
        std::env::set_var("INTENTD_PROMPT_IDLE_TIMEOUT_MS", "0");
        let (input, _output) = tokio::io::duplex(4096);
        let (_reply, read) = tokio::io::duplex(4096);
        let conn = Connection::new(input, read, None, crate::ConnectionHooks::default());
        let guidance = PromptGuidance::new("optional".into(), Box::new(Refuse));
        let error = prompt_with_guidance(
            &conn,
            "same-session",
            Vec::new(),
            &ActivityTracker::new(),
            guidance,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, AcpError::PromptIdleTimeout(_)));
        assert_eq!(conn.pending_len(), 0);
    }

    /// Default idle window is 30 minutes, matching the FE contract
    /// (`SESSION_TIMEOUT` / `abandonedStreamTimeout` / `inactiveThreshold` are
    /// all 30 min), and the `INTENTD_PROMPT_IDLE_TIMEOUT_MS` override still
    /// applies (STAB-49). Default, override, and the structured idle-timeout
    /// return of `prompt()` are checked in one test because the env var is
    /// process-global and tests run in parallel.
    #[tokio::test]
    async fn prompt_idle_timeout_default_and_env_override() {
        let _guard = EnvGuard::new("INTENTD_PROMPT_IDLE_TIMEOUT_MS");

        std::env::remove_var("INTENTD_PROMPT_IDLE_TIMEOUT_MS");
        assert_eq!(prompt_idle_timeout(), Duration::from_secs(30 * 60));

        std::env::set_var("INTENTD_PROMPT_IDLE_TIMEOUT_MS", "100");
        assert_eq!(prompt_idle_timeout(), Duration::from_millis(100));

        // A silent agent (remote duplex ends held open, never responding):
        // `prompt()` must resolve with the structured `PromptIdleTimeout`
        // variant and leave no leaked pending-map entry behind (the
        // transport's drop guard cleans the abandoned correlation entry).
        let (c2a_client, _c2a_agent) = tokio::io::duplex(4096);
        let (_a2c_agent, a2c_client) = tokio::io::duplex(4096);
        let conn = Connection::new(
            c2a_client,
            a2c_client,
            None,
            crate::ConnectionHooks::default(),
        );
        let activity = ActivityTracker::new();
        let err = prompt(&conn, "sess-1", Vec::new(), &activity)
            .await
            .expect_err("silent agent must idle-time-out");
        assert!(
            matches!(err, AcpError::PromptIdleTimeout(w) if w == Duration::from_millis(100)),
            "unexpected error: {err:?}"
        );
        assert_eq!(conn.pending_len(), 0, "abandoned prompt entry cleaned up");

        std::env::remove_var("INTENTD_PROMPT_IDLE_TIMEOUT_MS");
        assert_eq!(prompt_idle_timeout(), Duration::from_secs(30 * 60));
    }
}
