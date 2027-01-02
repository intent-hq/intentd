//! Agent session driver: drive an ACP turn and route streaming updates onto the
//! M2 event bus (§6.5/§6.6).
//!
//! `intent-acp` owns the wire (session lifecycle + pure `session/update` →
//! [`MappedUpdate`] mapping); this module owns the side effects it cannot: it
//! publishes the mapped updates onto the [`EventBus`] (append-then-broadcast, so
//! subscribed clients receive `events.event`) and accumulates the assistant
//! transcript into the append-only `agent_message` log. Exactly one terminal
//! `agent:stream:end` is emitted per turn — `complete` and `error` both map to it
//! (PROTOCOL §7).

use std::borrow::{Borrow, Cow};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use intent_acp::callback_registration::{CallbackClient, CallbackQuery, CallbackToolRoutes};
use intent_acp::control_marker::LeadingDirectiveFilter;
use intent_acp::session::{
    self, ContentBlock, InitializeResponse, MappedToolCall, MappedUpdate, McpServer, Meta,
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory,
    SessionConfigSelectOptions, SessionModeState, StopReason,
};
use intent_acp::{AcpError, Connection, IncomingNotification};
use intent_core::events::{
    AGENT_FAILED, AGENT_IDLE, AGENT_STREAM_ACTIVITY, AGENT_STREAM_END, AGENT_STREAM_START,
    AGENT_STREAM_STATUS, AGENT_TOOL_CALL, AGENT_UPDATED, CHAT_STREAM_DELTA,
};
use intent_core::{
    now_epoch_ms, now_iso, ActorType, AgentId, AgentSession, ContextUsage, Error, EventActor,
    MessageOrigin, Result, UsageCost, WorkspaceId, WorkspaceStatus,
};
use intent_store::{NewEvent, RepositoryAcpCompatibilityResult};
use serde_json::{json, Map, Value};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::agent_ops::{
    last_response_and_digest_from_blocks, live_response_and_digest_from_blocks,
};
use crate::image_dimensions::{self, ProbeContext};
use crate::repository_admission::lifecycle::physical_owner::{
    RepositoryCreationOwner, RepositoryPhysicalOwner,
};
use crate::stack_frame::boxed_await;
use crate::{file_ops, token_usage, usage_stats, Services};

/// Preserve live provider diagnostics without adding assistant content or
/// changing turn/failure state. Also used when a notice arrives while idle.
pub(crate) fn log_provider_notice(
    notice: &session::Notice,
    acp_session_id: Option<&str>,
    agent_id: &AgentId,
    workspace_id: Option<&WorkspaceId>,
) {
    use session::NoticeSeverity;
    let severity = match &notice.severity {
        NoticeSeverity::Info => "info",
        NoticeSeverity::Warning => "warning",
        NoticeSeverity::Error => "error",
        NoticeSeverity::Other(value) => value.as_str(),
        _ => "unknown",
    };
    macro_rules! log_notice {
        ($level:expr) => {
            tracing::event!(
                $level,
                agent = %agent_id,
                workspace = workspace_id.map(WorkspaceId::as_str),
                acp_session_id,
                severity,
                title = %notice.title,
                description = notice.description.as_deref(),
                "ACP provider notice"
            )
        };
    }
    match notice.severity {
        NoticeSeverity::Info => log_notice!(tracing::Level::INFO),
        NoticeSeverity::Error => log_notice!(tracing::Level::ERROR),
        _ => log_notice!(tracing::Level::WARN),
    }
}

/// Derive the cross-layer, content-free stream correlation value used only in
/// diagnostics. The input is an existing wire `turnId` (or the assistant
/// `messageId` on interruption paths that have no turn id); the raw id is never
/// logged. FNV-1a is fixed here so non-Rust clients can derive the same 16-hex
/// value without a dependency or protocol field.
pub(crate) fn opaque_stream_ref(id: &str) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{hash:016x}")
}

/// Emit one bounded, content-free lifecycle diagnostic. Callers pass only a
/// fixed stage/outcome vocabulary and counts; no transcript, identifiers,
/// provider payloads, request ids, or errors enter this record. At most one
/// record is emitted for each stage a turn reaches.
pub(crate) fn trace_stream_lifecycle(
    correlation_id: Option<&str>,
    correlation_basis: &'static str,
    stage: &'static str,
    elapsed: Option<Duration>,
    block_count: usize,
    outcome: &'static str,
) {
    let Some(correlation_id) = correlation_id else {
        return;
    };
    let elapsed_ms = elapsed.map_or(0, |value| {
        u64::try_from(value.as_millis()).unwrap_or(u64::MAX)
    });
    tracing::info!(
        target: "intent_services::stream_lifecycle",
        turnCorrelation = %opaque_stream_ref(correlation_id),
        correlationBasis = correlation_basis,
        stage,
        elapsed_ms,
        elapsed_known = elapsed.is_some(),
        block_count,
        outcome,
        "stream lifecycle"
    );
}

/// Content-free correlation carried from a completed harness-wake turn to its
/// separately published idle stage.
pub(crate) struct HarnessWakeLifecycle {
    pub(crate) correlation_id: String,
    pub(crate) block_count: usize,
}

/// Join the assistant-message correlation used by content stages to the
/// turn-only correlation available to worker fallback paths. Both values are
/// fixed-size opaque hashes; neither raw id enters the diagnostic bundle.
pub(crate) fn trace_stream_correlation_mapping(message_id: &str, turn_id: Option<&str>) {
    let Some(turn_id) = turn_id else {
        return;
    };
    tracing::info!(
        target: "intent_services::stream_lifecycle",
        turnCorrelation = %opaque_stream_ref(message_id),
        turnOnlyCorrelation = %opaque_stream_ref(turn_id),
        correlationBasis = "mapping",
        stage = "correlation_mapping",
        "stream lifecycle correlation mapping"
    );
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod tests_meta;

/// Prefix marking a `session/prompt` failure that is a silent-redrive
/// candidate (monorepo#764): the transport to the child closed BEFORE the
/// turn streamed any output, so the prompt provably produced nothing and the
/// worker may redrive it once on a fresh child. [`Services::run_prompt_turn`]
/// suppresses the terminal `agent:failed` + `agent:stream:end` pair for these
/// errors — the worker either redrives silently (its retried attempt emits
/// the turn's terminal events) or, once the one-retry budget is spent, routes
/// the error through the terminal-failure path, which emits the pair itself.
pub(crate) const PROMPT_PRE_OUTPUT_TRANSPORT_PREFIX: &str =
    "session/prompt transport closed before output:";

/// Prefix marking a prompt ended by a stale daemon cancel: it resolved
/// `stopReason: "cancelled"` before any `session/update` or client request,
/// on a turn-worker attempt that started shortly after the daemon wrote
/// `session/cancel` for this agent (`AgentManager::stale_cancels`). Every daemon-initiated cancel aborts the
/// turn worker (`interrupt_inner`) or drops the prompt future first
/// (idle-timeout settle), so the worker never sees the cancel it asked for —
/// but ACP cancels are notifications, and an adapter that applies one late
/// (the Claude adapter processes cancels asynchronously) ends the NEXT
/// prompt instead. [`Services::run_prompt_turn`] returns this for
/// turn-worker turns, without the empty marker row or any terminal event, so
/// the worker redrives the prompt once instead of leaving a silent idle
/// agent.
pub(crate) const PROMPT_SPURIOUS_CANCEL_PREFIX: &str =
    "session/prompt cancelled before output without a daemon cancel:";

/// Suffix appended to the wrapped idle-timeout error when the timed-out turn
/// DID receive `session/update` traffic before going silent (`session/prompt
/// failed: session/prompt idle timeout (…) [turn streamed output]`). ANY
/// received update counts — including variants that don't map to turn updates
/// (plan/thought/mode/usage) — because each one reset the idle timer. The
/// turn worker's warn-and-continue path resets its consecutive-timeout
/// counter on this marker: intervening activity means the back-to-back
/// timeout accounting starts over.
pub(crate) const PROMPT_IDLE_TIMEOUT_STREAMED_SUFFIX: &str = "[turn streamed output]";

/// Prefix marking a `session/prompt` failure that was recognized as
/// sleep-induced: the turn died with a transient upstream disconnect or provider
/// fetch failure (per [`intent_acp::is_transient_upstream_disconnect`] /
/// [`intent_acp::is_transient_provider_fetch_failure`]) whose active window
/// overlapped a detected host suspend (per the injected [`SuspendOverlapQuery`]).
/// [`Services::run_prompt_turn`] enrolls such a turn as interrupted (persisting
/// the partial with [`InterruptReason::SystemSuspend`] + an `interrupted_agent`
/// row) and emits the interrupted terminal `agent:stream:end` instead of
/// `agent:failed`, so the turn worker suppresses the terminal-failure path (no
/// hard error, no manual-retry surface) and the wake orchestrator (Task D) can
/// resume it.
pub(crate) const PROMPT_SUSPEND_INTERRUPT_PREFIX: &str =
    "session/prompt interrupted by system suspend:";

/// `interrupted_agent.reason` tag for turns interrupted by a remote execution
/// node shutting down or restarting (for example during a node `intentd`
/// update). Resumed automatically when that node binds a new link.
pub const NODE_RESTART_INTERRUPTED_REASON: &str = "node_restart";

/// Prefix marking a `session/prompt` failure caused by a remote node shutting
/// down or restarting: [`Services::run_prompt_turn`] already enrolled the turn
/// as interrupted (partial persisted with [`InterruptReason::DaemonShutdown`] +
/// `interrupted_agent` row tagged [`NODE_RESTART_INTERRUPTED_REASON`]) and
/// emitted the interrupted terminal `agent:stream:end` instead of
/// `agent:failed`, so the turn worker suppresses the terminal-failure path.
pub(crate) const PROMPT_NODE_RESTART_INTERRUPT_PREFIX: &str =
    "session/prompt interrupted by node shutdown:";

/// Whether an ACP prompt error indicates that the remote execution node shut
/// down or restarted (prefix-anchored so provider output quoting the code
/// cannot false-trigger it).
fn is_node_shutdown_transport_error(err: &AcpError) -> bool {
    matches!(
        err,
        AcpError::Transport(msg)
            if msg
                .strip_prefix("node-agent-not-running: ")
                .unwrap_or(msg)
                .starts_with(intent_core::node_link::NODE_SHUTTING_DOWN_CODE)
    )
}

/// Prefix of the auth-required `session/prompt` failure mapping
/// (intent-hq/intent#3941): [`Services::run_prompt_turn`] surfaces such a
/// failure as `Error::InvalidParams("session/prompt: provider \"…\" … is not
/// authenticated …")` and has ALREADY emitted the terminal `agent:failed` +
/// `agent:stream:end` pair (and persisted + stashed the Error status), so the
/// turn worker's terminal-failure path must not re-emit the pair
/// ([`prompt_auth_required_turn_error`]). The mapped message is composed as
/// `session/prompt: ` + [`crate::provider_auth::not_authenticated_message`]
/// (which starts with `provider "…"`); a unit test pins that composition
/// against this prefix so the contract cannot drift.
pub(crate) const PROMPT_AUTH_REQUIRED_PREFIX: &str = "session/prompt: provider \"";

/// The auth-specific marker of [`crate::provider_auth::not_authenticated_message`].
/// The turn-start disabled-provider rejection
/// ([`crate::agent_ops::ensure_provider_enabled`] labelled `session/prompt`,
/// intent-hq/intent#5737) shares [`PROMPT_AUTH_REQUIRED_PREFIX`] but reads
/// `… is not enabled …` and has NOT emitted the terminal pair, so the
/// classifier requires this marker too.
pub(crate) const PROMPT_AUTH_REQUIRED_MARKER: &str = ") is not authenticated";

/// Whether a turn error is the auth-required `session/prompt` mapping from
/// [`Services::run_prompt_turn`] (see [`PROMPT_AUTH_REQUIRED_PREFIX`] and
/// [`PROMPT_AUTH_REQUIRED_MARKER`]). Prefix-anchored on the `InvalidParams`
/// payload — mid-string mentions, the disabled-provider rejection, and other
/// `InvalidParams` shapes never classify.
pub(crate) fn prompt_auth_required_turn_error(err: &Error) -> bool {
    if let Error::ExecutionAuthorization { source, .. } = err {
        return prompt_auth_required_turn_error(source);
    }
    matches!(
        err,
        Error::InvalidParams(msg)
            if msg.starts_with(PROMPT_AUTH_REQUIRED_PREFIX)
                && msg.contains(PROMPT_AUTH_REQUIRED_MARKER)
    )
}

/// Prefix of the auth-required `session/load` mapping
/// ([`map_acp_session_error`] with context `session/load`); same composition
/// contract as [`PROMPT_AUTH_REQUIRED_PREFIX`].
pub(crate) const LOAD_AUTH_REQUIRED_PREFIX: &str = "session/load: provider \"";

/// [`LOAD_AUTH_REQUIRED_PREFIX`] for an agent reopened with `session/resume`.
pub(crate) const RESUME_AUTH_REQUIRED_PREFIX: &str = "session/resume: provider \"";

/// Whether a resume failure is the auth-required `session/load` or
/// `session/resume` mapping.
/// `AgentManager::start_session` propagates such a failure instead of
/// falling through to recreate (PR #1650 review): the provider just said it
/// is not logged in, and for claude-code the recreate's `session/new` can
/// succeed while logged out — deferring the actionable login error to a
/// later opaque prompt failure.
pub(crate) fn load_auth_required_error(err: &Error) -> bool {
    if let Error::ExecutionAuthorization { source, .. } = err {
        return load_auth_required_error(source);
    }
    matches!(err, Error::InvalidParams(msg)
        if msg.starts_with(LOAD_AUTH_REQUIRED_PREFIX) || msg.starts_with(RESUME_AUTH_REQUIRED_PREFIX))
}

/// Debounce before the self-healing resume that [`enroll_suspend_interrupted_turn`]
/// fires directly (independent of the host-wake broadcast). It must outlast the
/// turn worker's post-enrollment teardown (`kill_child_only` + `end_turn`) so the
/// resume spawns a fresh child and reloads via `session/load` rather than racing
/// the still-live handle, and it coalesces a burst of concurrent enrollments
/// (the resume itself is idempotent via the row's atomic claim). Overridable for
/// tests via `INTENTD_WAKE_RESUME_SELF_HEAL_MS`.
const WAKE_RESUME_SELF_HEAL_DEBOUNCE: Duration = Duration::from_secs(2);

/// Resolve the self-heal debounce, honoring the `INTENTD_WAKE_RESUME_SELF_HEAL_MS`
/// test seam (milliseconds) so e2e/unit coverage need not wait the production
/// window.
fn wake_resume_self_heal_debounce() -> Duration {
    std::env::var("INTENTD_WAKE_RESUME_SELF_HEAL_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(WAKE_RESUME_SELF_HEAL_DEBOUNCE, Duration::from_millis)
}

/// Query surface the turn driver uses to decide whether a failed turn's active
/// window overlapped a host suspend. Implemented by the daemon's
/// `SuspendTracker` (in the `intentd` binary crate, which depends on this one)
/// and injected via [`Services::with_suspend_tracker`]: the service layer only
/// needs the overlap query, so the concrete clock-skew detector/tracker stays
/// in the binary crate. Absent (read-only / unit-test wiring, or `wakeResume`
/// disabled), sleep-induced enrollment never triggers and turn failures keep
/// today's terminal behavior.
pub trait SuspendOverlapQuery: Send + Sync {
    /// Total suspend duration whose recorded monotonic bracket overlaps the
    /// window `[start, end]`, or `None` when no retained suspend overlaps it.
    fn did_suspend_overlap(&self, start: Instant, end: Instant) -> Option<Duration>;
}

/// Whether a `session/prompt` failure is transport-shaped: the writer task
/// observed a closed pipe (`transport closed: …`, e.g. "writer task closed")
/// or the child's stdout closed with the request still pending (the transport
/// synthesizes a code-0 "agent stdout closed" JSON-RPC error for that —
/// see `provider_models::probe::map_acp_error` for the same special case).
/// Provider JSON-RPC errors (including `-32800` cancels), timeouts, and
/// everything else are NOT transport-shaped.
fn transport_closed_error(err: &AcpError) -> bool {
    match err {
        AcpError::Transport(_) => true,
        AcpError::Rpc(e) => e.code == 0 && e.message == "agent stdout closed",
        _ => false,
    }
}

/// Max in-place `session/prompt` retries after a transient provider-fetch
/// failure (intent-hq/monorepo#3007) — 3 attempts total before the error
/// surfaces through the existing terminal-failure path. Only output-free
/// attempts are retried (nothing streamed, nothing persisted), so the retried
/// unit is provably idempotent.
const MAX_TRANSIENT_PROMPT_FETCH_RETRIES: u32 = 2;

/// Base delay for the exponential backoff between transient-fetch retries
/// (doubling per attempt: 1s, 2s). Overridable via
/// `INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS` (test seam).
fn transient_prompt_retry_base_ms() -> u64 {
    if let Ok(val) = std::env::var("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS") {
        if let Ok(ms) = val.parse::<u64>() {
            return ms;
        }
    }
    1000
}

/// A candidate session that has not changed the canonical stored ACP identity.
pub(crate) struct PreparedAcpSession {
    pub response: session::NewSessionResponse,
    pub query: Option<CallbackQuery>,
    stored: AgentSession,
}

/// Ordinary session response and independently confirmed original ownership.
/// A failed ownership check must not replace a completed session response.
pub(crate) struct RepositorySessionOutcome<T> {
    pub response: T,
    pub owner: Result<RepositoryPhysicalOwner>,
    pub query: Option<CallbackQuery>,
}

struct PreparedAcpLoad {
    response: session::LoadSessionResponse,
    query: Option<CallbackQuery>,
    stored: AgentSession,
    session_id: String,
}

enum RepositoryLoadAttempt {
    Skipped,
    Failed(Error),
}

/// Preserve the legacy returned ID, including a descriptive submitted fallback.
/// This value is never used as proof of physical ownership.
pub(crate) fn compatibility_session_id(result: RepositoryAcpCompatibilityResult) -> String {
    match result {
        RepositoryAcpCompatibilityResult::Observed { session_id }
        | RepositoryAcpCompatibilityResult::SubmittedFallback { session_id }
        | RepositoryAcpCompatibilityResult::Committed { session_id, .. } => session_id,
    }
}

/// Result of opening or resuming an ACP session: the canonical `acpSessionId`
/// (persisted on `AgentSession`) plus the modes the provider advertised in the
/// same response, so the caller can pick a permissive `session/set_mode` target
/// only from `availableModes` rather than blindly asking for a mode the agent
/// never offered.
#[derive(Debug, Clone)]
pub(crate) struct AcpSessionOpened {
    /// The canonical `acpSessionId` to drive future turns.
    pub session_id: String,
    /// The modes the provider advertised in `session/new` / `session/load`, if
    /// any. `None` when the provider omitted the field or when a concurrent
    /// recreate won the CAS (the modes we captured belong to the wrong
    /// session).
    pub modes: Option<SessionModeState>,
    /// The provider's reasoning-effort selector discovered in the same
    /// response's `configOptions` (PROTOCOL §5.5), if it advertised one. The
    /// manager applies the session's `reasoningEffort` through it and keeps it
    /// on the live handle so a mid-session change can be re-applied before the
    /// next prompt. `None` when the provider advertises no such option or when
    /// a concurrent recreate won the CAS (see `modes`).
    pub thought_level: Option<ThoughtLevelOption>,
    pub config_options: Option<Value>,
    /// The model id the session-open fill persisted onto a session spawned
    /// without one (`fill_identity_from_session_open`) — exactly what the
    /// child runs. The manager records it as the handle's spawned model.
    /// `None` when nothing was filled (or the fill lost to a concurrent
    /// write).
    pub filled_model: Option<String>,
}

/// A provider's reasoning-effort selector: the `thought_level`-category select
/// of a `session/new` / `session/load` response's `configOptions` (PROTOCOL
/// §5.5). Adapters name it differently (`effort` for claude-agent-acp,
/// `reasoning_effort` for codex-acp), so discovery keys on the CATEGORY and
/// carries the adapter's own id for the `session/set_config_option` call.
#[derive(Debug, Clone)]
pub(crate) struct ThoughtLevelOption {
    /// The adapter's config id, sent as `configId`.
    pub config_id: String,
    /// The provider default to restore when `reasoningEffort` is cleared.
    /// Discovered at fresh session open; on resume the manager restores the
    /// saved default (or the adapter's default sentinel), since the loaded
    /// current value may be an explicit override. Empty when unknown.
    pub initial_value: String,
    /// The value the adapter is currently on (tracked across applications so
    /// an unchanged effort is never re-sent).
    pub current_value: String,
    /// The values the select accepts (flattened across groups). Used to skip
    /// an effort the adapter would reject.
    pub values: Vec<String>,
}

impl ThoughtLevelOption {
    /// The levels worth surfacing to clients (PROTOCOL §5.5, Option C): the
    /// advertised values minus the adapter's case-insensitive `"default"`
    /// sentinel (claude-agent-acp lists it alongside the real levels; it is a
    /// clear-selection affordance, not a level). `None` when nothing remains —
    /// the persisted column stays NULL rather than `Some(empty)`.
    pub(crate) fn surfaced_levels(&self) -> Option<Vec<String>> {
        let levels: Vec<String> = self
            .values
            .iter()
            .filter(|v| !v.eq_ignore_ascii_case("default"))
            .cloned()
            .collect();
        (!levels.is_empty()).then_some(levels)
    }
}

/// Tool calls that reached a terminal status in one turn (§5.36): `total`
/// counts each call id once, at its first `completed` or `error`; `failed`
/// is the subset whose first terminal status was `error`. `lines_added` /
/// `lines_deleted` sum the latest `diff` content of the calls that
/// completed: agents edit files with their own tools, so these diffs are
/// the record of the code they wrote.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ToolCallTally {
    pub(crate) total: u64,
    pub(crate) failed: u64,
    pub(crate) lines_added: u64,
    pub(crate) lines_deleted: u64,
}

impl ToolCallTally {
    pub(crate) fn is_zero(self) -> bool {
        self.total == 0 && self.lines_added == 0 && self.lines_deleted == 0
    }
}

/// One turn's tool-call tally plus whether a writer already claimed it
/// (§5.36). The turn's `Transcript` and its live-turn slot hold clones of
/// the same cell, so the claim outlives either one: whichever writer claims
/// first (turn end, wake, append failure, interrupt flush) records the
/// tally, and every later claim — even after the slot is removed — gets
/// zero.
#[derive(Debug, Clone, Default)]
pub(crate) struct ToolTallyCell(Arc<std::sync::Mutex<(ToolCallTally, bool)>>);

impl ToolTallyCell {
    /// Count one call's first terminal status; ignored once claimed.
    fn add(&self, failed: bool) {
        if let Ok(mut state) = self.0.lock() {
            if !state.1 {
                state.0.total += 1;
                if failed {
                    state.0.failed += 1;
                }
            }
        }
    }

    /// Replace the turn's edit line totals; ignored once claimed.
    fn set_lines(&self, lines: session::EditLines) {
        if let Ok(mut state) = self.0.lock() {
            if !state.1 {
                state.0.lines_added = lines.added;
                state.0.lines_deleted = lines.deleted;
            }
        }
    }

    /// Whether two cells share the same underlying counter allocation.
    fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// The tally so far, without claiming it.
    #[cfg(test)]
    pub(crate) fn peek(&self) -> ToolCallTally {
        self.0.lock().map(|state| state.0).unwrap_or_default()
    }

    /// Take the tally for the one writer that records it: the first call
    /// returns it, every later call returns zero.
    pub(crate) fn claim(&self) -> ToolCallTally {
        match self.0.lock() {
            Ok(mut state) if !state.1 => {
                state.1 = true;
                state.0
            }
            _ => ToolCallTally::default(),
        }
    }
}

/// Cap on Markdown image references examined per text block — bounds both
/// the header probes and the `media` sidecar size of one block.
const MAX_IMAGE_REFS_PER_BLOCK: usize = 32;

/// Encapsulates [`Transcript`] and raw block extraction so live turns outside
/// this module cannot consume a transcript without going through
/// [`Services::finalize_turn_transcript`] (which always flushes held text and
/// drains `AtTurnEnd` attachments). Historical `session/load` replays go
/// through [`replay_to_messages`] (which strips block IDs), and raw
/// [`Transcript::into_blocks`] exists only under `#[cfg(test)]`.
mod transcript {
    use super::{
        build_pending_block, image_dimensions, json, session, text_block_strings, AgentId, Arc,
        BTreeMap, BTreeSet, CallbackToolRoutes, Cow, HashMap, HashSet, IncomingNotification,
        LeadingDirectiveFilter, LiveTurnSlot, Map, MappedToolCall, MappedUpdate, ProbeContext,
        ReplayedMessage, Services, SplitPlan, SplitState, ToolTallyCell, UsageCost, Value,
        WorkspaceId, MAX_IMAGE_REFS_PER_BLOCK,
    };

    /// Accumulates streamed assistant content into one transcript message per turn,
    /// coalescing consecutive text chunks into a single text block and pushing
    /// `tool_use`/`tool_result` blocks for tool calls (CS-0 D6). Every block is
    /// stamped with a stable id `{messageId}:{blockIndex}` (CS-0 D1), where
    /// `messageId` is the assistant `AgentMessage` id minted at turn start; blocks
    /// are append-only so a block's index (and thus id) is fixed once assigned.
    ///
    /// Streamed reasoning (`agent_thought_chunk`) shares the same coalescing
    /// buffer but flushes as a `thinking` block: consecutive thoughts merge into
    /// one block and a thought↔text switch closes the open block and starts a new
    /// one (Zed's model), so thoughts interleave with text/tool blocks in stream
    /// order.
    pub(super) struct Transcript {
        callback_routes: Arc<CallbackToolRoutes>,
        /// Apply Cursor's tool-naming pass ([`intent_acp::session::apply_cursor_tool_names`])
        /// to this turn's tool calls; set only for Cursor sessions.
        cursor_tool_names: bool,
        /// Assistant `AgentMessage` id minted at turn start (the block-id prefix).
        message_id: String,
        blocks: Vec<Arc<Value>>,
        text: String,
        /// Whether the pending [`text`](Self::text) buffer holds reasoning (flushes
        /// as a `thinking` block) rather than assistant text.
        pending_thought: bool,
        /// `toolCallId` → index of its `tool_use` block (for status patching).
        tool_use_index: HashMap<String, usize>,
        /// `toolCallId` → index of its `tool_result` block (append-once, then patch).
        tool_result_index: HashMap<String, usize>,
        /// `toolCallId` → index of its standalone proposal-resource block (§7.1;
        /// append-once, then patch — mirrors `tool_result_index`).
        proposal_index: HashMap<String, usize>,
        /// Latest cumulative session cost seen in an ACP `usage_update` during
        /// this turn (§5.23). Cumulative per ACP session, so the last one wins;
        /// `None` when the provider reported no cost.
        usage_cost: Option<UsageCost>,
        /// `toolCallId`s recorded by [`record_tool`](Self::record_tool) whose
        /// latest status is non-terminal (neither `completed` nor `error`).
        /// Drives tool-call-aware stall suppression (intent-hq/monorepo#3466):
        /// while non-empty, the mid-turn `stalled` advisory is suppressed —
        /// long tool runs are legitimately silent. Anonymous updates dropped by
        /// `record_tool` (STAB-124) never enter this set.
        open_tool_calls: HashSet<String>,
        /// `toolCallId`s whose recorded name came from an authoritative
        /// identifier (`MappedToolCall::name_authoritative`: MCP `server`/`tool`
        /// metadata or a namespaced title) on any frame so far. The §7.1 registry
        /// claim's input-shape gate is withheld for these ids: a foreign tool
        /// whose arguments happen to be `{ code, summary }` keeps its own name
        /// and must never claim a `workspace_api` batch (intent-hq/intent#4491).
        identified_tool_calls: HashSet<String>,
        /// Resolution context for the Markdown image dimension probe (§7.1 text
        /// block `media` sidecar); `None` disables probing (unit drivers).
        probe: Option<ProbeContext>,
        /// Per-turn probe cache: Markdown `src` → header-only dimensions (`None`
        /// = unresolvable), so a source repeated across blocks is probed once.
        probe_cache: HashMap<String, Option<(u32, u32)>>,
        /// `media` entries resolved for the PENDING text buffer so far (the union
        /// [`flush_text`](Self::flush_text) stamps onto the block).
        pending_media: BTreeMap<String, (u32, u32)>,
        /// Cached JSON object form of [`pending_media`](Self::pending_media) shared
        /// with the live-turn slot so chunk updates never rebuild it.
        pending_media_arc: Option<Arc<Value>>,
        /// Monotonic revision bumped whenever [`pending_media_arc`](Self::pending_media_arc)
        /// changes (starts at 1 so a fresh slot at 0 always syncs).
        pending_media_rev: u64,
        /// Monotonic epoch bumped whenever [`blocks`](Self::blocks) is replaced wholesale
        /// (steer split / rollback; starts at 1 so a fresh slot at 0 always syncs).
        blocks_epoch: u64,
        /// Monotonic epoch bumped whenever the open [`text`](Self::text) buffer resets
        /// (flush / split / rollback; starts at 1 so a fresh slot at 0 always syncs).
        text_epoch: u64,
        /// Closed block indices modified in-place (`record_tool` / `mark_prestaged`)
        /// since the last live-turn sync.
        dirty_blocks: Vec<usize>,
        /// Direct handle to this turn's per-agent live-turn slot (from `LiveTurnGuard`)
        /// so hot-path chunk updates never touch the outer `live_turns` map lock.
        live_slot: Option<LiveTurnSlot>,
        /// Byte offset into [`text`](Self::text) up to which completed image
        /// references were already consumed (see `scan_image_refs`).
        media_scan_pos: usize,
        /// Image references examined for the pending buffer (cap, see
        /// [`MAX_IMAGE_REFS_PER_BLOCK`]).
        media_refs_seen: usize,
        /// Whether this turn's first provider output was already reported to
        /// the shared quota cache (once per turn, off the per-chunk path).
        provider_output_seen: bool,
        /// `toolCallId`s that already reached a terminal status this turn, so
        /// the usage-stats tally (§5.36 `toolCalls`) counts each call once.
        terminal_tool_calls: HashSet<String>,
        /// Latest `diff` line counts per `toolCallId` (§5.36 `linesAdded`).
        edit_lines: HashMap<String, session::EditLines>,
        /// Latest ACP `content` text per `toolCallId` for nonce claim matching.
        tool_content_text: HashMap<String, String>,
        /// `toolCallId`s whose first terminal status was `completed`: only
        /// their edits count as lines written.
        succeeded_tool_calls: HashSet<String>,
        /// This turn's terminal tool-call tally, shared with the live-turn slot
        /// and claimed once into the usage-stats bucket (§5.36).
        pub(super) tool_tally: ToolTallyCell,
        /// Block indices whose heavy body was staged mid-turn under
        /// [`message_id`](Self::message_id) (0109): such a block cannot move to
        /// another row at a steer split.
        prestaged: BTreeSet<usize>,
        /// Holds the start of each assistant text block until it is known not
        /// to be a Codex `::browser-complete{…}` directive (intent#10267).
        leading_directive: LeadingDirectiveFilter,
    }

    /// The block indices one [`Transcript::record_tool`] call materialized. The
    /// `agent:tool:call` event carries the ids derived from them (§7.1
    /// `resultBlockId` / `proposalBlockIds`) so the live `chat.subscribe` delta
    /// path stamps the REAL persisted ids on its synthesized `tool_result` /
    /// proposal-resource blocks instead of predicting `tool_use index + 1` —
    /// a prediction that collides with an interleaved text block or a parallel
    /// call's `tool_use` (monorepo#2029).
    pub(super) struct RecordedToolBlocks {
        /// Index of the `tool_use` block (the block the event is enriched against).
        pub(super) use_index: usize,
        /// Index of the `tool_result` block, once the call completed WITH output.
        pub(super) result_index: Option<usize>,
        /// Indices of the standalone proposal-resource blocks, in attach order.
        pub(super) proposal_indices: Vec<usize>,
    }

    /// Post-persist marker scans derived from a finalized block slice in one place.
    pub(super) struct PersistedTurnMarkers {
        pub(super) questions_persisted: bool,
        pub(super) secret_request_ids: Vec<String>,
        pub(super) proposal_ids: Vec<String>,
    }

    impl PersistedTurnMarkers {
        pub(super) fn scan(blocks: &[Value]) -> Self {
            Self {
                questions_persisted: crate::agent_ops::question_block_count_in(blocks) > 0,
                secret_request_ids: crate::secret_requests::secret_request_ids_in(blocks),
                proposal_ids: crate::tool_block::proposal_ids_in(blocks),
            }
        }
    }

    /// Finalized output of one live turn's [`Transcript`], produced exclusively
    /// by [`Services::finalize_turn_transcript`].
    pub(super) struct FinalizedTurn {
        pub(super) message_id: String,
        pub(super) usage_cost: Option<UsageCost>,
        pub(super) tool_tally: ToolTallyCell,
        pub(super) blocks: Vec<Value>,
        pub(super) block_count: usize,
        /// Drained §7.1 `AtTurnEnd` blocks as persisted (post id-stamping, in
        /// registration order) for the terminal `agent:stream:end` payload.
        pub(super) trailing_blocks: Vec<Value>,
        /// Full turn text blocks for the terminal `agent:stream:end` preview.
        pub(super) preview_text_blocks: Vec<String>,
        pub(super) markers: PersistedTurnMarkers,
    }

    impl Transcript {
        pub(super) fn new(message_id: String) -> Self {
            Self {
                callback_routes: Arc::default(),
                cursor_tool_names: false,
                message_id,
                blocks: Vec::new(),
                text: String::new(),
                pending_thought: false,
                tool_use_index: HashMap::new(),
                tool_result_index: HashMap::new(),
                proposal_index: HashMap::new(),
                usage_cost: None,
                open_tool_calls: HashSet::new(),
                identified_tool_calls: HashSet::new(),
                probe: None,
                probe_cache: HashMap::new(),
                pending_media: BTreeMap::new(),
                pending_media_arc: None,
                pending_media_rev: 1,
                blocks_epoch: 1,
                text_epoch: 1,
                dirty_blocks: Vec::new(),
                live_slot: None,
                media_scan_pos: 0,
                media_refs_seen: 0,
                provider_output_seen: false,
                terminal_tool_calls: HashSet::new(),
                edit_lines: HashMap::new(),
                tool_content_text: HashMap::new(),
                succeeded_tool_calls: HashSet::new(),
                tool_tally: ToolTallyCell::default(),
                prestaged: BTreeSet::new(),
                leading_directive: LeadingDirectiveFilter::default(),
            }
        }

        pub(super) fn with_callback_routes(mut self, routes: Arc<CallbackToolRoutes>) -> Self {
            self.callback_routes = routes;
            self
        }

        pub(super) fn with_cursor_tool_names(mut self, enabled: bool) -> Self {
            self.cursor_tool_names = enabled;
            self
        }

        /// Enable the Markdown image dimension probe for this turn's text blocks.
        #[must_use]
        pub(super) fn with_probe_context(mut self, probe: ProbeContext) -> Self {
            self.probe = Some(probe);
            self
        }

        pub(super) fn message_id(&self) -> &str {
            &self.message_id
        }

        pub(super) fn block_count(&self) -> usize {
            self.blocks.len()
        }

        pub(super) fn attach_live_slot(&mut self, slot: LiveTurnSlot) {
            self.live_slot = Some(slot);
        }

        pub(super) fn live_slot(&self) -> Option<&LiveTurnSlot> {
            self.live_slot.as_ref()
        }

        pub(super) fn block_at(&self, index: usize) -> Option<&Value> {
            self.blocks.get(index).map(Arc::as_ref)
        }

        pub(super) fn block_arc_at(&self, index: usize) -> Arc<Value> {
            Arc::clone(&self.blocks[index])
        }

        pub(super) fn blocks_arc_clone(&self) -> Vec<Arc<Value>> {
            self.blocks.clone()
        }

        pub(super) fn blocks_epoch(&self) -> u64 {
            self.blocks_epoch
        }

        pub(super) fn text_epoch(&self) -> u64 {
            self.text_epoch
        }

        pub(super) fn pending_text_str(&self) -> &str {
            &self.text
        }

        pub(super) fn is_pending_thought(&self) -> bool {
            self.pending_thought
        }

        pub(super) fn pending_media_arc(&self) -> Option<Arc<Value>> {
            self.pending_media_arc.clone()
        }

        pub(super) fn pending_media_rev(&self) -> u64 {
            self.pending_media_rev
        }

        pub(super) fn drain_dirty_blocks_with(
            &mut self,
            mut visit: impl FnMut(usize, &Arc<Value>),
        ) {
            let blocks = &self.blocks;
            for idx in self.dirty_blocks.drain(..) {
                if let Some(block) = blocks.get(idx) {
                    visit(idx, block);
                }
            }
        }

        pub(super) fn clear_dirty_blocks(&mut self) {
            self.dirty_blocks.clear();
        }

        /// Whether any recorded `tool_use` block lacks a matching `tool_result`
        /// block (exact `tool_use_index` vs `tool_result_index` difference;
        /// distinct from `open_tool_calls`, which removes `output: None`
        /// terminal calls that produce no `tool_result` block).
        pub(super) fn has_unresolved_tool(&self) -> bool {
            let unresolved = self.tool_use_index.len() > self.tool_result_index.len();
            debug_assert_eq!(
                unresolved,
                self.tool_use_index
                    .keys()
                    .any(|id| !self.tool_result_index.contains_key(id)),
                "tool_result_index must stay a subset of tool_use_index"
            );
            unresolved
        }

        pub(super) fn mark_prestaged(&mut self, ordinal: usize, placeholder: Value) {
            self.blocks[ordinal] = Arc::new(placeholder);
            self.prestaged.insert(ordinal);
            self.dirty_blocks.push(ordinal);
        }

        pub(super) fn pending_text_len(&self) -> usize {
            self.text.len()
        }

        pub(super) fn callback_routes(&self) -> &Arc<CallbackToolRoutes> {
            &self.callback_routes
        }

        pub(super) fn cursor_tool_names(&self) -> bool {
            self.cursor_tool_names
        }

        pub(super) fn mark_provider_output_seen(&mut self) -> bool {
            let first = !self.provider_output_seen;
            self.provider_output_seen = true;
            first
        }

        pub(super) fn set_usage_cost(&mut self, cost: UsageCost) {
            self.usage_cost = Some(cost);
        }

        #[cfg(test)]
        pub(super) fn seed_open_tool_call_for_test(
            &mut self,
            tool_call_id: impl Into<String>,
            index: usize,
            prestaged: bool,
        ) {
            let id = tool_call_id.into();
            self.tool_use_index.insert(id.clone(), index);
            self.open_tool_calls.insert(id);
            if prestaged {
                self.prestaged.insert(index);
            }
        }

        #[cfg(test)]
        pub(super) fn tool_use_index_for_test(&self, tool_call_id: &str) -> Option<usize> {
            self.tool_use_index.get(tool_call_id).copied()
        }

        /// Detect the image references the last chunk COMPLETED in the pending
        /// assistant-text buffer, probe each (once per turn per `src`, cached),
        /// and return the `media` entries newly resolved for the block — the
        /// live delta's `media` field (§7.1) — or `None` when nothing new
        /// resolved. The entries also join [`pending_media`](Self::pending_media),
        /// the union [`flush_text`](Self::flush_text) persists, so live and
        /// persisted `media` agree by construction. Reasoning (`thinking`)
        /// buffers and probe-less transcripts never resolve anything.
        pub(super) async fn probe_new_images(&mut self) -> Option<Map<String, Value>> {
            let probe = self.probe.clone()?;
            if self.pending_thought || self.media_refs_seen >= MAX_IMAGE_REFS_PER_BLOCK {
                return None;
            }
            let refs = image_dimensions::scan_image_refs(&self.text, &mut self.media_scan_pos);
            let mut new_entries = Map::new();
            for src in refs {
                if self.media_refs_seen >= MAX_IMAGE_REFS_PER_BLOCK {
                    break;
                }
                self.media_refs_seen += 1;
                if self.pending_media.contains_key(&src) {
                    continue;
                }
                let dims = if let Some(cached) = self.probe_cache.get(&src) {
                    *cached
                } else {
                    let probed = probe.probe_async(&src).await;
                    self.probe_cache.insert(src.clone(), probed);
                    probed
                };
                let Some((width, height)) = dims else {
                    continue;
                };
                self.pending_media.insert(src.clone(), (width, height));
                new_entries.insert(src, json!({ "width": width, "height": height }));
            }
            if new_entries.is_empty() {
                None
            } else {
                self.pending_media_arc = self.pending_media_json().map(Arc::new);
                self.pending_media_rev = self.pending_media_rev.wrapping_add(1);
                Some(new_entries)
            }
        }

        /// The `media` sidecar of the pending text buffer as a JSON object, or
        /// `None` when nothing resolved (the key is then omitted).
        fn pending_media_json(&self) -> Option<Value> {
            if self.pending_media.is_empty() {
                return None;
            }
            Some(Value::Object(
                self.pending_media
                    .iter()
                    .map(|(src, (w, h))| (src.clone(), json!({ "width": w, "height": h })))
                    .collect(),
            ))
        }

        /// Number of recorded tool calls still awaiting a terminal
        /// `tool_call_update` (see [`open_tool_calls`](Self::open_tool_calls)).
        pub(super) fn open_tool_call_count(&self) -> usize {
            self.open_tool_calls.len()
        }

        /// Human-readable label of one open tool call — `"{id} ({name}: {title})"`
        /// (title omitted when absent) — for the open-tool terminal provider-stall
        /// error and attention reason (intent-hq/intent#5395). Deterministic
        /// under several open calls (smallest id), `None` when none is open.
        pub(super) fn open_tool_call_label(&self) -> Option<String> {
            let id = self.open_tool_calls.iter().min()?;
            let block = self
                .tool_use_index
                .get(id)
                .and_then(|&index| self.blocks.get(index));
            let name = block
                .and_then(|b| b.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("unknown tool");
            let title = block
                .and_then(|b| b.get("input"))
                .and_then(|input| input.get("_acpTitle"))
                .and_then(Value::as_str)
                .filter(|title| !title.is_empty());
            Some(match title {
                Some(title) => format!("{id} ({name}: {title})"),
                None => format!("{id} ({name})"),
            })
        }

        /// The stable block id for a 0-based block index (`{messageId}:{index}`).
        pub(super) fn block_id(&self, index: usize) -> String {
            format!("{}:{index}", self.message_id)
        }

        /// Append a streamed chunk to the coalescing buffer and return the index
        /// the block it lands in will occupy once flushed — the same value for
        /// every consecutive chunk of the same kind, so they share one block id. A
        /// thought↔text switch (either direction) flushes the open block first, so
        /// the returned index names the freshly opened one.
        ///
        /// Assistant text first passes the leading-directive filter: the returned
        /// text is what was appended (and must be streamed), `None` while the
        /// block start is held back.
        pub(super) fn push_chunk<'a>(
            &mut self,
            t: &'a str,
            thought: bool,
        ) -> (usize, Option<Cow<'a, str>>) {
            if thought != self.pending_thought {
                self.flush_text();
                self.pending_thought = thought;
            }
            let visible = if thought {
                Some(Cow::Borrowed(t))
            } else {
                self.leading_directive.push(t)
            };
            if let Some(visible) = &visible {
                self.text.push_str(visible);
            }
            (self.blocks.len(), visible)
        }

        /// Release text the leading-directive filter still holds (a block
        /// boundary or the turn end is next) into the pending buffer. Returns the
        /// released text so the caller can stream it.
        /// Text the leading-directive filter holds that an interrupt now would
        /// keep. Never part of [`snapshot_blocks`](Self::snapshot_blocks): a
        /// subscriber seeded with it would de-duplicate the later stream wrongly.
        pub(super) fn held_text_ref(&self) -> Option<&str> {
            if self.pending_thought {
                return None;
            }
            self.leading_directive.held_text()
        }

        #[cfg(test)]
        pub(super) fn held_text(&self) -> Option<String> {
            self.held_text_ref().map(str::to_owned)
        }

        pub(super) fn release_held_text(&mut self) -> Option<String> {
            if self.pending_thought || !self.leading_directive.is_holding() {
                return None;
            }
            let released = self.leading_directive.finish()?;
            self.text.push_str(&released);
            Some(released)
        }

        /// Push a non-text passthrough content block, stamping its id; returns its
        /// index.
        pub(super) fn push_block(&mut self, mut block: Value) -> usize {
            self.flush_text();
            let index = self.blocks.len();
            if let Some(obj) = block.as_object_mut() {
                obj.insert("id".to_string(), Value::String(self.block_id(index)));
            }
            self.blocks.push(Arc::new(block));
            index
        }

        /// The block type the pending buffer flushes as: `thinking` for streamed
        /// reasoning, `text` for assistant text.
        fn pending_block_type(&self) -> &'static str {
            if self.pending_thought {
                "thinking"
            } else {
                "text"
            }
        }

        /// Close the pending chunk buffer into a `text`/`thinking` block. A text
        /// block carries the `media` sidecar — the union of every entry
        /// [`probe_new_images`](Self::probe_new_images) resolved for it (§7.1),
        /// omitted when nothing resolved — and the per-block scan state resets.
        fn flush_text(&mut self) {
            self.release_held_text();
            self.leading_directive.reset();
            let had_pending = !self.text.is_empty();
            if had_pending {
                let index = self.blocks.len();
                let id = self.block_id(index);
                let block_type = self.pending_block_type();
                let mut block =
                    json!({ "type": block_type, "id": id, "text": std::mem::take(&mut self.text) });
                if let Some(media) = self.pending_media_arc.take() {
                    block["media"] = Arc::unwrap_or_clone(media);
                    self.pending_media_rev = self.pending_media_rev.wrapping_add(1);
                } else if let Some(media) = self.pending_media_json() {
                    block["media"] = media;
                }
                self.blocks.push(Arc::new(block));
            } else if self.pending_media_arc.take().is_some() {
                self.pending_media_rev = self.pending_media_rev.wrapping_add(1);
            }
            if had_pending || self.pending_thought {
                self.text_epoch = self.text_epoch.wrapping_add(1);
            }
            self.pending_thought = false;
            self.pending_media.clear();
            self.media_scan_pos = 0;
            self.media_refs_seen = 0;
        }

        /// Record a tool call into the transcript (CS-0 D6). On first sight of a
        /// `toolCallId`, flush any open text and push a `tool_use` block; on repeats,
        /// merge the NON-EMPTY update fields into the existing block —
        /// `tool_call_update`s are sparse (absent fields map to `""`/`Null`), so a
        /// status-only update must not wipe the recorded name/title/input, while a
        /// richer title/input arriving mid-flight must be persisted. Status always
        /// patches. When the tool reaches `completed`/`error`
        /// WITH output, append (then patch) a matching `tool_result` block; when a
        /// `completed` (not `error`) output carries a proposal-MIME resource item
        /// (§7.1), a standalone proposal-resource block is additionally appended
        /// right after the `tool_result` (the resource stays in
        /// `tool_result.output` too). Returns
        /// `Some(`[`RecordedToolBlocks`]`)` naming every block index this update
        /// materialized — the `tool_use` block the `agent:tool:call` event is
        /// enriched against plus the real `tool_result` / proposal-resource
        /// indices the event carries so the live delta path never has to guess
        /// them — or `None` when the update was dropped; callers must skip event
        /// publishing for dropped updates.
        ///
        /// STAB-124: a first-sight update whose derived name is empty is DROPPED
        /// (returns `None`, nothing recorded). This is the stale shape a cancelled
        /// child echoes after an interrupt — a title-less `tool_call_update` for a
        /// toolCallId the (fresh) transcript never saw. Fabricating a `tool_use`
        /// block from it persists an anonymous block (`name: ""`) that breaks FE
        /// conversation loading. Known-id patching is unaffected.
        ///
        /// `registered` is the canonical resource-item batch claimed from the
        /// turn-attachment registry (§7.1 deterministic attach) for this
        /// terminal call, if any. On a registry hit the batch is attached even
        /// after a later JS error or a status-only update, and echo parsing is
        /// skipped; otherwise only a successful call's legacy lift/wrap-repair
        /// inspects the echoed output.
        pub(super) fn record_tool(
            &mut self,
            tc: &MappedToolCall,
            registered: Vec<Value>,
        ) -> Option<RecordedToolBlocks> {
            let use_index = match self.tool_use_index.get(&tc.tool_call_id) {
                Some(&i) => {
                    let block = Arc::make_mut(&mut self.blocks[i]);
                    // The MCP identity (§7.1 `mcp`) names the call: this update's,
                    // else the one already on the block. Without one, a non-empty
                    // title refreshes the derived name when non-empty. A non-null
                    // input replaces the block input, re-attaching the freshest title.
                    let mcp = tc.mcp.clone().or_else(|| {
                        block["metadata"]
                            .get("mcp")
                            .and_then(|m| serde_json::from_value(m.clone()).ok())
                    });
                    let name = match &mcp {
                        Some(mcp) => Some(mcp.tool_name()),
                        None => (!tc.title.is_empty() && !tc.tool_name.trim().is_empty())
                            .then(|| tc.tool_name.clone()),
                    };
                    if let Some(name) = name {
                        if let Some(obj) = block.as_object_mut() {
                            obj.insert("name".to_string(), Value::String(name));
                        }
                    }
                    if !tc.input.is_null() {
                        let title = if tc.title.is_empty() {
                            block["input"]
                                .get("_acpTitle")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_string()
                        } else {
                            tc.title.clone()
                        };
                        if let Some(obj) = block.as_object_mut() {
                            obj.insert(
                                "input".to_string(),
                                crate::tool_block::attach_acp_title(tc.input.clone(), &title),
                            );
                            // 0109 (intent-hq/intent#3884 part 2): a replaced
                            // input invalidates any mid-turn prestage placeholder
                            // — strip the slim flags so the block re-extracts on
                            // its next terminal update (or the final append), and
                            // the prestaged append's reconcile drops the stale
                            // staged row if the new body stays inline.
                            obj.remove("inputTruncated");
                            obj.remove("inputBytes");
                        }
                    } else if !tc.title.is_empty() {
                        // 0109: skip the title-only patch when the block carries a
                        // prestage placeholder (`inputTruncated`) — the full input
                        // lives ONLY in the staged row (old title), so patching the
                        // preview would make it disagree with what hydration
                        // splices back. Keeping the preview untouched keeps slim
                        // and hydrated reads consistent; the rare post-terminal
                        // title-only update is carried by the live event, and any
                        // later input replace above re-attaches the fresh title
                        // and re-stages.
                        if block.get("inputTruncated").and_then(Value::as_bool) != Some(true) {
                            if let Some(obj) = block.get_mut("input").and_then(Value::as_object_mut)
                            {
                                obj.insert(
                                    "_acpTitle".to_string(),
                                    Value::String(tc.title.clone()),
                                );
                            }
                        }
                    }
                    if let Some(meta) = block.get_mut("metadata").and_then(Value::as_object_mut) {
                        meta.insert("status".to_string(), Value::String(tc.status.to_string()));
                        // A later update that names the MCP identity sets it;
                        // one without keeps the earlier value (§7.1 `mcp`).
                        if let Some(mcp) = &tc.mcp {
                            meta.insert(
                                "mcp".to_string(),
                                crate::tool_block::mcp_identity_json(mcp),
                            );
                        }
                    }
                    self.dirty_blocks.push(i);
                    i
                }
                None if tc.tool_name.trim().is_empty() => return None,
                None => {
                    self.flush_text();
                    let index = self.blocks.len();
                    let id = self.block_id(index);
                    // Shared factory (§7.1): keeps the persisted block
                    // byte-identical to the live `chat.subscribe` delta.
                    self.blocks
                        .push(Arc::new(crate::tool_block::build_tool_use_block(
                            &id,
                            &tc.tool_name,
                            &tc.title,
                            tc.input.clone(),
                            &tc.tool_call_id,
                            tc.tool_kind,
                            tc.status,
                            tc.mcp
                                .as_ref()
                                .map(crate::tool_block::mcp_identity_json)
                                .as_ref(),
                        )));
                    self.tool_use_index.insert(tc.tool_call_id.clone(), index);
                    index
                }
            };
            if tc.name_authoritative {
                self.identified_tool_calls.insert(tc.tool_call_id.clone());
            }
            let mut result_index = None;
            let mut proposal_indices = Vec::new();
            let completed = tc.status == "completed" || tc.status == "error";
            // Stall suppression bookkeeping (intent-hq/monorepo#3466): every
            // recorded (non-dropped) update flips the id's membership on its
            // latest status — open on a non-terminal status, closed on a
            // terminal one. Reaching here means the update was NOT dropped
            // (anonymous first sights returned above), so STAB-124 stale ids
            // can never leak into the set.
            if completed {
                self.open_tool_calls.remove(&tc.tool_call_id);
                // Usage stats (§5.36): count the call at its FIRST terminal
                // status only — a repeated `completed`, or `error` then
                // `completed`, never counts again.
                if self.terminal_tool_calls.insert(tc.tool_call_id.clone()) {
                    self.tool_tally.add(tc.status == "error");
                    if tc.status == "completed" {
                        self.succeeded_tool_calls.insert(tc.tool_call_id.clone());
                    }
                }
            } else {
                self.open_tool_calls.insert(tc.tool_call_id.clone());
            }
            if let Some(lines) = tc.edit_lines {
                self.edit_lines.insert(tc.tool_call_id.clone(), lines);
            }
            if completed {
                self.tool_content_text.remove(&tc.tool_call_id);
            } else if let Some(text) = &tc.content_text {
                if text.is_empty() {
                    self.tool_content_text.remove(&tc.tool_call_id);
                } else {
                    self.tool_content_text
                        .insert(tc.tool_call_id.clone(), text.clone());
                }
            }
            if (completed || tc.edit_lines.is_some())
                && self.succeeded_tool_calls.contains(&tc.tool_call_id)
            {
                self.tool_tally.set_lines(self.succeeded_edit_lines());
            }
            if completed {
                if let Some(output) = &tc.output {
                    let is_error = tc.status == "error";
                    if let Some(&ri) = self.tool_result_index.get(&tc.tool_call_id) {
                        result_index = Some(ri);
                        if let Some(obj) = Arc::make_mut(&mut self.blocks[ri]).as_object_mut() {
                            obj.insert("output".to_string(), output.clone());
                            obj.insert("is_error".to_string(), Value::Bool(is_error));
                            // 0109: same placeholder invalidation as the input
                            // replace above — a re-patched output supersedes any
                            // prestage placeholder for this block.
                            obj.remove("outputTruncated");
                            obj.remove("outputBytes");
                        }
                        self.dirty_blocks.push(ri);
                    } else {
                        self.flush_text();
                        let rindex = self.blocks.len();
                        let rid = self.block_id(rindex);
                        self.blocks.push(Arc::new(json!({
                            "type": "tool_result",
                            "id": rid,
                            "tool_use_id": tc.tool_call_id,
                            "output": output,
                            "is_error": is_error,
                        })));
                        self.tool_result_index
                            .insert(tc.tool_call_id.clone(), rindex);
                        result_index = Some(rindex);
                    }
                }
                // §7.1: attach the standalone resource block(s) so the FE can
                // render them directly (the items also stay in
                // `tool_result.output` when the provider echoed them). The
                // registry-claimed canonical batch wins (deterministic attach —
                // no echo parsing); otherwise fall back to lifting a
                // proposal-MIME resource item out of the echoed output.
                // An errored tool may attach an already-created, registered
                // proposal (the JS can throw after the binding succeeds), but
                // must never lift an actionable card from an error's echo.
                // Asymmetry: a re-completion whose
                // output DROPS the item leaves a previously appended block in
                // place (the transcript is append-only; index-derived ids
                // preclude removal).
                if tc.status == "completed" || !registered.is_empty() {
                    let items = if registered.is_empty() {
                        tc.output
                            .as_ref()
                            .and_then(crate::tool_block::lift_proposal_resource)
                            .into_iter()
                            .collect()
                    } else {
                        registered
                    };
                    for (i, item) in items.into_iter().enumerate() {
                        // The first item upserts via `proposal_index` (patch
                        // on re-completion); batch extras append. A claim
                        // consumes its registry batch, so extras cannot
                        // re-attach on a re-completion echo.
                        if let Some(&pi) = (i == 0)
                            .then(|| self.proposal_index.get(&tc.tool_call_id))
                            .flatten()
                        {
                            let id = self.block_id(pi);
                            self.blocks[pi] = Arc::new(
                                crate::tool_block::build_proposal_resource_block(&id, &item),
                            );
                            self.dirty_blocks.push(pi);
                            proposal_indices.push(pi);
                        } else {
                            self.flush_text();
                            let pindex = self.blocks.len();
                            let pid = self.block_id(pindex);
                            self.blocks.push(Arc::new(
                                crate::tool_block::build_proposal_resource_block(&pid, &item),
                            ));
                            if i == 0 {
                                self.proposal_index.insert(tc.tool_call_id.clone(), pindex);
                            }
                            proposal_indices.push(pindex);
                        }
                    }
                }
            }
            Some(RecordedToolBlocks {
                use_index,
                result_index,
                proposal_indices,
            })
        }

        /// The recorded tool name for a known `toolCallId` (from its `tool_use`
        /// block), or `None` when the id was never seen. ACP `tool_call_update`s
        /// are name-less — the name only arrives on the first `tool_call` — so
        /// the completion-side registry claim resolves the name here.
        /// The status recorded for a known tool call.
        pub(super) fn tool_status_for(&self, tool_call_id: &str) -> Option<&'static str> {
            let &i = self.tool_use_index.get(tool_call_id)?;
            match self.blocks[i]["metadata"]["status"].as_str()? {
                "completed" => Some("completed"),
                "error" => Some("error"),
                "started" => Some("started"),
                _ => None,
            }
        }

        pub(super) fn tool_name_for(&self, tool_call_id: &str) -> Option<&str> {
            let &i = self.tool_use_index.get(tool_call_id)?;
            self.blocks[i].get("name").and_then(Value::as_str)
        }

        /// Sum of the latest edit line counts of the calls that completed.
        fn succeeded_edit_lines(&self) -> session::EditLines {
            let mut sum = session::EditLines::default();
            for id in &self.succeeded_tool_calls {
                if let Some(lines) = self.edit_lines.get(id) {
                    sum.added += lines.added;
                    sum.deleted += lines.deleted;
                }
            }
            sum
        }

        /// The input the §7.1 registry claim's input-shape gate may inspect for
        /// `tc` (intent-hq/intent#4491): the update's own input when it carries
        /// one (the freshest — `record_tool` is about to replace the block input
        /// with it, and a first sight with `rawInput: null` persisted only an
        /// `_acpTitle` placeholder), otherwise the input recorded at first sight
        /// (`tool_call_update`s are usually input-less). `None` when the call was
        /// authoritatively identified on this or any earlier frame
        /// ([`identified_tool_calls`](Self::identified_tool_calls)) — the gate
        /// is for identifier-less frames only — or when no input exists.
        pub(super) fn unidentified_input_for<'a>(
            &'a self,
            tc: &'a MappedToolCall,
        ) -> Option<&'a Value> {
            if tc.name_authoritative || self.identified_tool_calls.contains(&tc.tool_call_id) {
                return None;
            }
            if !tc.input.is_null() {
                return Some(&tc.input);
            }
            let &i = self.tool_use_index.get(&tc.tool_call_id)?;
            self.blocks[i].get("input").filter(|v| !v.is_null())
        }

        /// Effective ACP `content` text for `tc`: this update's own text when
        /// it carried a `content` array (ACP content replaces earlier content),
        /// otherwise the latest text recorded on an earlier update for this
        /// `toolCallId`. Returns `None` when absent or empty.
        pub(super) fn content_text_for<'a>(&'a self, tc: &'a MappedToolCall) -> Option<&'a str> {
            match tc.content_text.as_deref() {
                Some(text) => (!text.is_empty()).then_some(text),
                None => self
                    .tool_content_text
                    .get(&tc.tool_call_id)
                    .map(String::as_str)
                    .filter(|s| !s.is_empty()),
            }
        }

        /// Raw block extraction — private to `mod transcript` so live turns must
        /// go through [`Services::finalize_turn_transcript`] and cannot bypass
        /// `AtTurnEnd` attachment draining.
        fn into_blocks_raw(mut self) -> Vec<Value> {
            self.flush_text();
            self.blocks.into_iter().map(Arc::unwrap_or_clone).collect()
        }

        #[cfg(test)]
        pub(super) fn into_blocks(self) -> Vec<Value> {
            self.into_blocks_raw()
        }

        /// Where a steer may close the assistant row (PROTOCOL §5.5 "Steering a
        /// running turn"): every finished block stays in the current row, in
        /// order. Still-running tool calls (with their result and proposal
        /// blocks) and any open streaming `text`/`thinking` block move intact to
        /// the next row, so a steer never slices an in-flight block mid-stream.
        /// A call the provider abandoned stays open for the rest of the turn, so
        /// moving every block after it would move the work done since then too.
        /// `None` when a block that would move was staged mid-turn (its body is
        /// stored under the current id).
        pub(super) fn split_point(&self) -> Option<SplitPlan> {
            let mut moved: Vec<usize> = self
                .open_tool_calls
                .iter()
                .flat_map(|id| {
                    [
                        self.tool_use_index.get(id),
                        self.tool_result_index.get(id),
                        self.proposal_index.get(id),
                    ]
                })
                .flatten()
                .copied()
                .collect();
            moved.sort_unstable();
            moved.dedup();
            if moved.iter().any(|i| self.prestaged.contains(i)) {
                return None;
            }
            Some(SplitPlan {
                moved,
                payload_moves: Vec::new(),
            })
        }

        /// Continue the turn under `next_id` with the blocks `plan` moves,
        /// re-stamped `{next_id}:{index}`. Returns the old id and the finished
        /// blocks, which keep their ids (the caller persists them under the old
        /// id). Clears [`prestaged`](Self::prestaged) and records in `plan` where
        /// each staged block now sits in the closed row.
        pub(super) fn split_off_at(
            &mut self,
            plan: &mut SplitPlan,
            next_id: String,
        ) -> (String, Vec<Value>) {
            let moved_at: HashMap<usize, usize> = plan
                .moved
                .iter()
                .enumerate()
                .map(|(new, &old)| (old, new))
                .collect();
            let blocks = std::mem::take(&mut self.blocks);
            let mut kept = Vec::with_capacity(blocks.len() - moved_at.len());
            let mut moved = Vec::with_capacity(moved_at.len());
            for (index, block) in blocks.into_iter().enumerate() {
                if moved_at.contains_key(&index) {
                    moved.push(block);
                } else {
                    if self.prestaged.contains(&index) && index != kept.len() {
                        plan.payload_moves.push((index, kept.len()));
                    }
                    kept.push(Arc::unwrap_or_clone(block));
                }
            }
            self.prestaged.clear();
            let old_id = std::mem::replace(&mut self.message_id, next_id);
            for index in [
                &mut self.tool_use_index,
                &mut self.tool_result_index,
                &mut self.proposal_index,
            ] {
                index.retain(|_, i| match moved_at.get(i) {
                    Some(&new) => {
                        *i = new;
                        true
                    }
                    None => false,
                });
            }
            for mut block in moved {
                let id = self.block_id(self.blocks.len());
                if let Some(obj) = Arc::make_mut(&mut block).as_object_mut() {
                    obj.insert("id".to_string(), Value::String(id));
                }
                self.blocks.push(block);
            }
            self.blocks_epoch = self.blocks_epoch.wrapping_add(1);
            self.text_epoch = self.text_epoch.wrapping_add(1);
            self.dirty_blocks.clear();
            (old_id, kept)
        }

        /// The state [`split_off_at`](Self::split_off_at) rewrites, so
        /// [`restore_split`](Self::restore_split) can undo it exactly.
        pub(super) fn split_state(&self) -> SplitState {
            SplitState {
                message_id: self.message_id.clone(),
                blocks: self.blocks.clone(),
                tool_use_index: self.tool_use_index.clone(),
                tool_result_index: self.tool_result_index.clone(),
                proposal_index: self.proposal_index.clone(),
                prestaged: self.prestaged.clone(),
            }
        }

        /// Undo [`split_off_at`](Self::split_off_at) when the closed row could not
        /// be stored. Nothing routes into the transcript in between.
        pub(super) fn restore_split(&mut self, saved: SplitState) {
            self.message_id = saved.message_id;
            self.blocks = saved.blocks;
            self.tool_use_index = saved.tool_use_index;
            self.tool_result_index = saved.tool_result_index;
            self.proposal_index = saved.proposal_index;
            self.prestaged = saved.prestaged;
            self.blocks_epoch = self.blocks_epoch.wrapping_add(1);
            self.text_epoch = self.text_epoch.wrapping_add(1);
            self.dirty_blocks.clear();
        }

        /// [`split_point`](Self::split_point) then [`split_off_at`](Self::split_off_at).
        #[cfg(test)]
        pub(super) fn split_off(&mut self, next_id: String) -> Option<(String, Vec<Value>)> {
            let mut plan = self.split_point()?;
            Some(self.split_off_at(&mut plan, next_id))
        }

        /// A non-consuming snapshot of the coalesced blocks AS THEY STAND mid-turn
        /// (CS-0 D5): the pushed blocks plus, when a chunk buffer is pending, the
        /// synthetic `text`/`thinking` block it will flush into (same index/id it
        /// would ultimately take).
        /// Used to publish the in-flight partial into the per-agent live-turn slot so
        /// a `chat.subscribe` arriving mid-turn can reconstruct it.
        #[cfg_attr(
            not(test),
            expect(dead_code, reason = "materialization parity oracle verified in tests")
        )]
        pub(super) fn snapshot_blocks(&self) -> Vec<Value> {
            let mut blocks: Vec<Value> = self.blocks.iter().map(|b| (**b).clone()).collect();
            if !self.text.is_empty() {
                let index = blocks.len();
                blocks.push(build_pending_block(
                    &self.message_id,
                    index,
                    self.pending_thought,
                    self.text.clone(),
                    self.pending_media_arc.as_deref(),
                ));
            }
            blocks
        }

        /// The text of the coalesced `type: "text"` blocks AS THEY STAND mid-turn
        /// (the pushed text blocks plus, when assistant text is pending, the
        /// unflushed buffer) — the input to the `agent:stream:activity` live-preview
        /// derivation. Cheaper than [`snapshot_blocks`](Self::snapshot_blocks):
        /// tool payloads (which can be large mid-turn) are never cloned. Reasoning
        /// never contributes: `thinking` blocks are skipped by the block filter and
        /// a pending THOUGHT buffer is not appended.
        pub(super) fn text_block_strings(&self) -> Vec<String> {
            let mut out = text_block_strings(&self.blocks);
            if !self.text.is_empty() && !self.pending_thought {
                out.push(self.text.clone());
            }
            out
        }

        /// Whether the FINAL text block is still open (assistant text pending in
        /// the coalescing buffer, not yet flushed by a block boundary). The
        /// live preview derivation only clips the trailing partial line of an
        /// OPEN final block — a text block closed by e.g. a tool call is complete
        /// even without a trailing newline. A pending THOUGHT buffer feeds no
        /// preview, so it leaves the final text block closed.
        pub(super) fn final_text_block_open(&self) -> bool {
            !self.text.is_empty() && !self.pending_thought
        }
    }

    impl Services {
        /// Finalize a live turn's [`Transcript`] in one shared place for both
        /// prompt turns and harness-wake turns:
        /// 1. Flush any held leading-directive text (`intent#10267`).
        /// 2. Drain §7.1 `AtTurnEnd` attachments (e.g. `ws.app.question.ask`,
        ///    `ws.secret.request`) as trailing resource blocks and drop
        ///    unclaimed `AtToolResult` leftovers (`intent-hq/intent#11011`).
        /// 3. Build the finalized block list, the post-id-stamped
        ///    `trailing_blocks` slice, the final preview text blocks, and the
        ///    question / secret-request / proposal marker scans.
        pub(super) async fn finalize_turn_transcript(
            &self,
            workspace_id: &WorkspaceId,
            agent_id: &AgentId,
            mut transcript: Transcript,
        ) -> FinalizedTurn {
            self.publish_held_text(workspace_id, agent_id, &mut transcript)
                .await;
            let drained_attachments = self.turn_attachments.finish_turn(agent_id);
            let trailing_count = drained_attachments.len();
            for attachment in drained_attachments {
                transcript.push_block(attachment.resource_item());
            }
            let message_id = transcript.message_id.clone();
            let usage_cost = transcript.usage_cost.clone();
            let tool_tally = transcript.tool_tally.clone();
            let blocks = transcript.into_blocks_raw();
            let block_count = blocks.len();
            let preview_text_blocks = text_block_strings(&blocks);
            let trailing_blocks = blocks[blocks.len() - trailing_count..].to_vec();
            let markers = PersistedTurnMarkers::scan(&blocks);
            FinalizedTurn {
                message_id,
                usage_cost,
                tool_tally,
                blocks,
                block_count,
                trailing_blocks,
                preview_text_blocks,
                markers,
            }
        }
    }

    /// Rebuild the visible conversation from the notifications a `session/load`
    /// replayed, in order. `user_message_chunk` text opens (or extends) a user
    /// message; agent text, thoughts and tool calls accumulate into one
    /// assistant message per run, through the same [`Transcript`] a live turn
    /// uses, so imported blocks have the shape of native ones. Non-text user
    /// content, plans, modes, usage and notices are skipped.
    pub(crate) fn replay_to_messages(notes: &[IncomingNotification]) -> Vec<ReplayedMessage> {
        fn strip_ids(mut blocks: Vec<Value>) -> Vec<Value> {
            for block in &mut blocks {
                if let Some(obj) = block.as_object_mut() {
                    obj.remove("id");
                }
            }
            blocks
        }
        let mut out: Vec<ReplayedMessage> = Vec::new();
        let mut user_text = String::new();
        let mut assistant: Option<Transcript> = None;
        let flush_user = |text: &mut String, out: &mut Vec<ReplayedMessage>| {
            if !text.trim().is_empty() {
                out.push(ReplayedMessage {
                    role: "user",
                    blocks: vec![json!({ "type": "text", "text": std::mem::take(text) })],
                });
            }
            text.clear();
        };
        let flush_assistant = |t: &mut Option<Transcript>, out: &mut Vec<ReplayedMessage>| {
            if let Some(t) = t.take() {
                let blocks = strip_ids(t.into_blocks_raw());
                if !blocks.is_empty() {
                    out.push(ReplayedMessage {
                        role: "assistant",
                        blocks,
                    });
                }
            }
        };
        for note in notes {
            if note.method != "session/update" {
                continue;
            }
            let update = &note.params["update"];
            if update["sessionUpdate"] == "user_message_chunk" {
                flush_assistant(&mut assistant, &mut out);
                if let Some(text) = update["content"]["text"].as_str() {
                    user_text.push_str(text);
                }
                continue;
            }
            let Some(mapped) = session::map_notification(note) else {
                continue;
            };
            match mapped {
                MappedUpdate::Chunk {
                    content,
                    text,
                    thought,
                } => {
                    flush_user(&mut user_text, &mut out);
                    let t = assistant.get_or_insert_with(|| Transcript::new(String::new()));
                    match text {
                        Some(text) => {
                            t.push_chunk(&text, thought);
                        }
                        None => {
                            t.push_block(content);
                        }
                    }
                }
                MappedUpdate::ToolCall(mut call) => {
                    flush_user(&mut user_text, &mut out);
                    // A replay often carries the result only as `content`
                    // (no `rawOutput`): keep it as the tool's output.
                    if call.output.is_none() {
                        call.output = update
                            .get("content")
                            .filter(|c| c.as_array().is_some_and(|a| !a.is_empty()))
                            .cloned();
                    }
                    let t = assistant.get_or_insert_with(|| Transcript::new(String::new()));
                    t.record_tool(&call, Vec::new());
                }
                MappedUpdate::Usage(_) | MappedUpdate::Notice(_) => {}
            }
        }
        flush_user(&mut user_text, &mut out);
        flush_assistant(&mut assistant, &mut out);
        out
    }
}

pub(crate) use transcript::replay_to_messages;
use transcript::{FinalizedTurn, PersistedTurnMarkers, Transcript};

/// One Intent chat message rebuilt from a provider's `session/load` replay
/// (`agent.importSession`): `role` is `user` or `assistant`, `blocks` the
/// content blocks, without ids (the read path stamps `{messageId}:{index}`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ReplayedMessage {
    pub(crate) role: &'static str,
    pub(crate) blocks: Vec<Value>,
}

/// The per-agent in-flight ("live") turn slot (CS-0 D5): the assistant message
/// id minted at turn start plus a non-consuming [`Transcript::snapshot_blocks`]
/// of the partial assistant content AS IT STANDS. Published while a
/// `session/prompt` turn streams so a `chat.subscribe` arriving mid-turn can
/// reconstruct the in-flight message; cleared (by [`LiveTurnGuard`] and on the
/// happy path before `stream:end`) once the turn's message is persisted.
/// One streamed chunk as [`Services::publish_chunk_events`] publishes it.
struct ChunkEvent<'a> {
    content: Value,
    /// The accumulated text, for `textOffset`; `None` for non-text blocks.
    text: Option<&'a str>,
    block_index: usize,
    block_type: &'a str,
    media: Option<Map<String, Value>>,
}

/// Which blocks a steer split moves to the next row (indices, ascending),
/// and how the closed row's staged bodies shift: `(old, new)` block ordinals,
/// filled by [`Transcript::split_off_at`].
#[derive(Debug, Default)]
struct SplitPlan {
    moved: Vec<usize>,
    payload_moves: Vec<(usize, usize)>,
}

/// [`Transcript`] state saved across a steer split's write.
struct SplitState {
    message_id: String,
    blocks: Vec<Arc<Value>>,
    tool_use_index: HashMap<String, usize>,
    tool_result_index: HashMap<String, usize>,
    proposal_index: HashMap<String, usize>,
    prestaged: BTreeSet<usize>,
}

/// The closed row of a steer split, kept on the live slot until it is stored.
#[derive(Clone, Debug)]
pub(crate) struct SplitPrefix {
    pub(crate) message_id: String,
    pub(crate) blocks: Vec<Value>,
    pub(crate) metadata: Value,
    pub(crate) created_at: String,
    /// Staged bodies to move with their blocks: `(old, new)` ordinals.
    pub(crate) payload_moves: Vec<(usize, usize)>,
}

/// Build the synthetic in-flight `text`/`thinking` block for an open streaming
/// buffer — shared by [`Transcript::snapshot_blocks`], [`LiveTurn::materialize`],
/// and [`Services::live_turn_message_block`] so their output is byte-identical.
fn build_pending_block(
    message_id: &str,
    index: usize,
    pending_thought: bool,
    text: String,
    media: Option<&Value>,
) -> Value {
    let block_type = if pending_thought { "thinking" } else { "text" };
    let mut map = serde_json::Map::with_capacity(if media.is_some() { 4 } else { 3 });
    map.insert("type".to_owned(), Value::String(block_type.to_owned()));
    map.insert(
        "id".to_owned(),
        Value::String(format!("{message_id}:{index}")),
    );
    map.insert("text".to_owned(), Value::String(text));
    if let Some(media) = media {
        map.insert("media".to_owned(), media.clone());
    }
    Value::Object(map)
}

/// Values displaced from [`LiveTurn`] while holding the per-agent slot lock,
/// returned so the caller drops them **outside** the lock.
struct DroppedLiveTurnData {
    _old_closed: Option<Vec<Arc<Value>>>,
    _replaced_blocks: Vec<Arc<Value>>,
    _old_media: Option<Arc<Value>>,
    _old_held_text: Option<String>,
    _old_activity_at: String,
}

/// Materialized snapshot of an agent's live-turn slot, built lazily **outside**
/// the per-agent lock for full-block readers (`chat.subscribe`,
/// `agent.getConversation`, `condensed_timeline_ops`, interrupt flush).
#[derive(Clone)]
pub(crate) struct LiveTurnSnapshot {
    pub(crate) message_id: String,
    pub(crate) blocks: Vec<Value>,
    /// Whether the snapshot's FINAL text block was still open (mid-stream) at
    /// capture time — see [`Transcript::final_text_block_open`].
    pub(crate) final_text_block_open: bool,
    /// RFC-3339 wall-clock start of the turn, stamped as `turnStartedAt` on
    /// the row an interrupt flush persists (PROTOCOL §7.4).
    pub(crate) started_at: String,
    /// RFC-3339 timestamp of the most recent stream event observed for this turn.
    pub(crate) last_activity_at: String,
    pub(crate) flush_pending: bool,
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "inspected by flush-failure lifecycle tests")
    )]
    pub(crate) flush_failed: bool,
    pub(crate) pending_prefix: Option<SplitPrefix>,
    pub(crate) tool_tally: ToolTallyCell,
    pub(crate) held_text: Option<String>,
}

impl LiveTurnSnapshot {
    /// Append [`held_text`](Self::held_text) as the next text block. Held
    /// text always starts a block, so it never extends an earlier one.
    fn append_held_text(&mut self) {
        if let Some(text) = self.held_text.take() {
            let id = format!("{}:{}", self.message_id, self.blocks.len());
            self.blocks
                .push(json!({ "type": "text", "id": id, "text": text }));
            self.final_text_block_open = true;
        }
    }
}

/// Combined single-lock read of a live turn for `project_lite_with_flags_inner`.
pub(crate) struct LiveTurnLiteProjection {
    pub(crate) has_unresolved_tool: bool,
    pub(crate) last_activity_at: String,
    pub(crate) text_blocks: Vec<String>,
    pub(crate) final_text_block_open: bool,
}

/// Single-block lookup outcome from an in-flight live turn without cloning
/// sibling blocks.
pub(crate) enum LiveTurnBlockLookup {
    /// No live turn exists for `agent_id`, or its `message_id` differs.
    NoMatchingTurn,
    /// The live turn's `message_id` matches, but no served block has `block_id`.
    BlockNotFound { is_qualified_monitor: bool },
    /// The single requested block (stamped with its served synthetic id if it
    /// lacked one) plus its turn activity stamp.
    Found {
        block: Value,
        last_activity_at: String,
        is_qualified_monitor: bool,
    },
}

/// Raw handles copied under the per-agent [`LiveTurn`] mutex so full `Value`
/// cloning happens lazily outside the lock.
#[expect(
    clippy::struct_excessive_bools,
    reason = "raw snapshot mirrors LiveTurn boolean state flags"
)]
struct RawLiveTurnSnapshot {
    message_id: String,
    closed_blocks: Vec<Arc<Value>>,
    pending_text: String,
    pending_thought: bool,
    pending_media: Option<Arc<Value>>,
    final_text_block_open: bool,
    started_at: String,
    last_activity_at: String,
    flush_pending: bool,
    flush_failed: bool,
    pending_prefix: Option<SplitPrefix>,
    tool_tally: ToolTallyCell,
    held_text: Option<String>,
}

impl RawLiveTurnSnapshot {
    fn materialize(self) -> LiveTurnSnapshot {
        let extra = usize::from(!self.pending_text.is_empty());
        let mut blocks = Vec::with_capacity(self.closed_blocks.len() + extra);
        for block in &self.closed_blocks {
            blocks.push((**block).clone());
        }
        if !self.pending_text.is_empty() {
            let index = blocks.len();
            blocks.push(build_pending_block(
                &self.message_id,
                index,
                self.pending_thought,
                self.pending_text,
                self.pending_media.as_deref(),
            ));
        }
        LiveTurnSnapshot {
            message_id: self.message_id,
            blocks,
            final_text_block_open: self.final_text_block_open,
            started_at: self.started_at,
            last_activity_at: self.last_activity_at,
            flush_pending: self.flush_pending,
            flush_failed: self.flush_failed,
            pending_prefix: self.pending_prefix,
            tool_tally: self.tool_tally,
            held_text: self.held_text,
        }
    }
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "live turn tracks independent streaming and flush lifecycle flags"
)]
pub(crate) struct LiveTurn {
    pub(crate) message_id: String,
    /// Closed content blocks shared via `Arc<Value>` with [`Transcript`].
    pub(crate) closed_blocks: Vec<Arc<Value>>,
    /// Open streaming `text`/`thinking` buffer updated incrementally via `push_str`.
    pub(crate) pending_text: String,
    /// Whether [`pending_text`](Self::pending_text) is reasoning (`thinking`).
    pub(crate) pending_thought: bool,
    /// Resolved `media` sidecar JSON object for [`pending_text`](Self::pending_text).
    pub(crate) pending_media: Option<Arc<Value>>,
    /// Exact `tool_use` vs `tool_result` unresolved state (cached O(1) on tool updates).
    pub(crate) has_unresolved_tool: bool,
    /// Sync watermarks matched against [`Transcript`] so hot-path chunk updates
    /// only append the new text tail without touching `closed_blocks`.
    blocks_epoch: u64,
    text_epoch: u64,
    pending_media_rev: u64,
    /// Whether the snapshot's FINAL text block was still open (mid-stream) at
    /// capture time — see [`Transcript::final_text_block_open`]. Drives
    /// whether the `AgentLite` live-preview derivation clips the trailing
    /// partial line.
    pub(crate) final_text_block_open: bool,
    /// RFC-3339 wall-clock start of the turn, stamped as `turnStartedAt` on
    /// the row an interrupt flush persists (PROTOCOL §7.4).
    pub(crate) started_at: String,
    /// RFC-3339 timestamp of the most recent stream event observed for this
    /// turn (STAB-125): set when the slot opens and refreshed on every
    /// [`update_live_turn`](Services::update_live_turn), so pollers can tell a
    /// long-but-alive turn from a wedged agent even before anything persists.
    pub(crate) last_activity_at: String,
    /// Leading-edge throttle state for the external `agent:stream:activity`
    /// broadcast: the instant of the last emission, `None` until the turn's
    /// first activity (which therefore emits immediately). Lives in the
    /// live-turn slot so the throttle resets with the slot on stream
    /// end/failure/abort — the next turn's first activity is immediate again.
    pub(crate) last_activity_emit: Option<std::time::Instant>,
    /// Pinned by [`pin_live_turn`](Services::pin_live_turn) on the teardown
    /// paths (monorepo#2056): the slot stays published across the
    /// `worker.abort()` → [`flush_partial_turn_on_interruption`] gap instead of
    /// vanishing with the [`LiveTurnGuard`] drop, so a `chat.subscribe`
    /// snapshot landing in that gap — busy still `true`, the interrupted row
    /// not yet durable — can still reconstruct the partial turn. Cleared with
    /// the slot itself by the flush.
    pub(crate) flush_pending: bool,
    /// Set when the owning flush RAN and could not persist (a genuine store
    /// error), so it deliberately kept the slot as the only copy of the content
    /// (monorepo#2104). The pin stays set — [`LiveTurnGuard::drop`] and
    /// [`clear_unpinned_live_turn`](Services::clear_unpinned_live_turn) must
    /// still leave that content alone, and a later teardown re-pins and gets a
    /// second chance at persisting it. What this flag adds is the distinction
    /// those two consumers do not need but
    /// [`AgentManager::try_begin`](crate::agent_manager::AgentManager) does:
    /// "a flush is IN FLIGHT and will settle this slot" (pinned, not abandoned)
    /// versus "no one is coming for it" (abandoned). A new turn's claim clears
    /// the latter, because an abandoned slot outliving its turn into the next
    /// one is exactly the stale content monorepo#2138 gets gilded as streaming.
    /// Reset by [`pin_live_turn`](Services::pin_live_turn): a fresh pin means a
    /// fresh flush attempt is in flight.
    pub(crate) flush_failed: bool,
    /// A steer split's closed row while it is being stored (PROTOCOL §5.5):
    /// the slot already carries the continued row, so an interrupt flush in
    /// that window stores this prefix first and nothing is lost.
    pub(crate) pending_prefix: Option<SplitPrefix>,
    /// The turn's terminal tool-call tally (§5.36) as of the last
    /// [`update_live_turn`](Services::update_live_turn). Survives the
    /// `worker.abort()` that drops the `Transcript`, so the interrupt flush
    /// that persists the interrupted row can record it — once, only when
    /// that flush is the one that appended the row.
    pub(crate) tool_tally: ToolTallyCell,
    /// Assistant text the leading-directive filter still holds
    /// (intent#10267). Kept out of [`closed_blocks`](Self::closed_blocks) and
    /// [`pending_text`](Self::pending_text), which subscribers read; only the
    /// interrupt flush appends it.
    pub(crate) held_text: Option<String>,
}

impl LiveTurn {
    fn has_output(&self) -> bool {
        !self.closed_blocks.is_empty() || !self.pending_text.is_empty()
    }

    fn text_blocks(&self) -> Vec<String> {
        let mut out = text_block_strings(&self.closed_blocks);
        if !self.pending_text.is_empty() && !self.pending_thought {
            out.push(self.pending_text.clone());
        }
        out
    }

    fn check_and_stamp_activity(&mut self) -> bool {
        let now = std::time::Instant::now();
        match self.last_activity_emit {
            Some(last) if now.duration_since(last) < ACTIVITY_THROTTLE => false,
            _ => {
                self.last_activity_emit = Some(now);
                true
            }
        }
    }

    fn capture_raw(&self) -> RawLiveTurnSnapshot {
        RawLiveTurnSnapshot {
            message_id: self.message_id.clone(),
            closed_blocks: self.closed_blocks.clone(),
            pending_text: self.pending_text.clone(),
            pending_thought: self.pending_thought,
            pending_media: self.pending_media.clone(),
            final_text_block_open: self.final_text_block_open,
            started_at: self.started_at.clone(),
            last_activity_at: self.last_activity_at.clone(),
            flush_pending: self.flush_pending,
            flush_failed: self.flush_failed,
            pending_prefix: self.pending_prefix.clone(),
            tool_tally: self.tool_tally.clone(),
            held_text: self.held_text.clone(),
        }
    }

    /// Incrementally sync `self` from `transcript`, returning whether an
    /// `agent:stream:activity` emission is due (when `check_activity` is true)
    /// plus any displaced allocations to drop outside the mutex.
    fn sync_from_transcript(
        &mut self,
        transcript: &mut Transcript,
        now_stamp: String,
        check_activity: bool,
    ) -> (bool, DroppedLiveTurnData) {
        let mut old_closed = None;
        let mut replaced_blocks = Vec::new();
        let mut old_media = None;
        let mut old_held_text = None;

        if self.blocks_epoch == transcript.blocks_epoch() {
            let block_count = transcript.block_count();
            let closed_len = self.closed_blocks.len();
            transcript.drain_dirty_blocks_with(|idx, next| {
                if idx < closed_len && !Arc::ptr_eq(&self.closed_blocks[idx], next) {
                    replaced_blocks.push(std::mem::replace(
                        &mut self.closed_blocks[idx],
                        Arc::clone(next),
                    ));
                }
            });
            if closed_len < block_count {
                self.closed_blocks.reserve(block_count - closed_len);
                for idx in closed_len..block_count {
                    self.closed_blocks.push(transcript.block_arc_at(idx));
                }
            }

            if self.text_epoch == transcript.text_epoch()
                && self.pending_thought == transcript.is_pending_thought()
                && self.pending_text.len() <= transcript.pending_text_len()
            {
                let tail = &transcript.pending_text_str()[self.pending_text.len()..];
                if !tail.is_empty() {
                    self.pending_text.push_str(tail);
                }
            } else {
                self.pending_text.clear();
                self.pending_text.push_str(transcript.pending_text_str());
                self.pending_thought = transcript.is_pending_thought();
                self.text_epoch = transcript.text_epoch();
            }

            if self.pending_media_rev != transcript.pending_media_rev() {
                old_media =
                    std::mem::replace(&mut self.pending_media, transcript.pending_media_arc());
                self.pending_media_rev = transcript.pending_media_rev();
            }
        } else {
            old_closed = Some(std::mem::replace(
                &mut self.closed_blocks,
                transcript.blocks_arc_clone(),
            ));
            self.blocks_epoch = transcript.blocks_epoch();
            transcript.clear_dirty_blocks();

            self.pending_text.clear();
            self.pending_text.push_str(transcript.pending_text_str());
            self.pending_thought = transcript.is_pending_thought();
            self.text_epoch = transcript.text_epoch();

            old_media = std::mem::replace(&mut self.pending_media, transcript.pending_media_arc());
            self.pending_media_rev = transcript.pending_media_rev();
        }

        if !self.tool_tally.ptr_eq(&transcript.tool_tally) {
            self.tool_tally = transcript.tool_tally.clone();
        }
        self.has_unresolved_tool = transcript.has_unresolved_tool();
        self.final_text_block_open = transcript.final_text_block_open();
        let held = transcript.held_text_ref();
        if self.held_text.as_deref() != held {
            old_held_text = std::mem::replace(&mut self.held_text, held.map(str::to_owned));
        }
        let old_activity_at = std::mem::replace(&mut self.last_activity_at, now_stamp);
        let emit_activity = if check_activity {
            self.check_and_stamp_activity()
        } else {
            false
        };
        (
            emit_activity,
            DroppedLiveTurnData {
                _old_closed: old_closed,
                _replaced_blocks: replaced_blocks,
                _old_media: old_media,
                _old_held_text: old_held_text,
                _old_activity_at: old_activity_at,
            },
        )
    }
}

/// What [`flush_pinned_turn_on_interruption`](Services::flush_pinned_turn_on_interruption)
/// persisted, derived from the slot AS OF FLUSH TIME (monorepo#2110) so the
/// interrupt path's downstream decisions agree with the durable row instead of
/// with a pre-abort clone.
pub(crate) struct FlushedTurn {
    /// What became of the slot's content — see [`InterruptFlushOutcome`].
    pub(crate) outcome: InterruptFlushOutcome,
    /// Whether the flushed slot carried any blocks — the zero-output test the
    /// stop-redelivery arm (intent-hq/monorepo#1757) keys off.
    pub(crate) had_output: bool,
    /// Total persisted block count, including tool/thought/resource blocks.
    pub(crate) block_count: usize,
    /// The flushed content's `type: "text"` block strings, for the terminal
    /// `agent:stream:end` live-preview fields.
    pub(crate) text_blocks: Vec<String>,
}

/// Outcome of one
/// [`flush_partial_turn_on_interruption`](Services::flush_partial_turn_on_interruption)
/// attempt. The arms are deliberately kept apart: only `Appended` is an
/// interruption THIS flush recorded; the two `Already*` arms are the
/// `agent_message.id` UNIQUE collision, split by what the durable row says
/// (`AlreadyPersisted` — the worker's full row won, the turn was NOT
/// interrupted at all; `AlreadyInterrupted` — another interrupt flush's row
/// won); and `Failed` leaves the slot as the only copy of the content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InterruptFlushOutcome {
    /// This flush appended the interrupted assistant row under the turn's
    /// minted id (carried here).
    Appended(String),
    /// The append hit the `agent_message.id` UNIQUE collision and the durable
    /// row is NOT tagged `metadata.interrupted`: the worker had already
    /// persisted the turn's FULL row under this id — the interrupt landed in
    /// the persist→worker-exit gap of a turn that completed normally. Carries
    /// that completed row's id so the interrupt path can close the stream as
    /// the completion it really was, rather than stamp
    /// `stopReason: "interrupted"` on a turn that was never cut short.
    AlreadyPersisted(String),
    /// The append hit the `agent_message.id` UNIQUE collision and the durable
    /// row IS an interrupted row — a concurrent interrupt flush (the suspend
    /// enrollment, `owns_slot: false`) persisted it first. Carries that row's
    /// id and its metadata (`Null` when the row could not be re-read) so the
    /// interrupt path's terminal emit mirrors the row's `interruptReason` /
    /// `interruptedBy` rather than misreporting the turn as completed.
    AlreadyInterrupted { message_id: String, metadata: Value },
    /// A genuine store error: nothing was persisted; the slot is kept.
    Failed,
}

impl InterruptFlushOutcome {
    /// Id of the interrupted row this flush appended — `None` for the
    /// collision and error arms.
    pub(crate) fn appended_message_id(&self) -> Option<&str> {
        match self {
            Self::Appended(id) => Some(id.as_str()),
            Self::AlreadyPersisted(_) | Self::AlreadyInterrupted { .. } | Self::Failed => None,
        }
    }
}

/// Machine-readable cause of a turn interruption, stamped as
/// `metadata.interruptReason` on the persisted interrupted assistant row and
/// carried on the terminal `agent:stream:end` (PROTOCOL §7) so clients can
/// render a reason-specific Stopped indicator live AND after reload. Rows
/// without the field are legacy and render the generic "Stopped".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InterruptReason {
    /// Plain `agent.stop` keep-alive interrupt (user clicked Stop).
    ///
    /// NOT exhaustive per-trigger: a user stop that lands with no live
    /// connection or no `acpSessionId` falls back to the hard kill path and
    /// surfaces as [`AgentStopped`](InterruptReason::AgentStopped) — clients
    /// must not assume every user-initiated stop carries `user_stop`.
    UserStop,
    /// Preempted by an interrupt-priority message (user or agent sender —
    /// see [`InterruptedBy`]).
    PreemptedByMessage,
    /// Graceful daemon shutdown captured the in-flight turn.
    DaemonShutdown,
    /// Hard stop/kill teardown (agent delete, kill-path fallback, …).
    AgentStopped,
    /// The turn's upstream stream dropped because the host suspended (laptop
    /// sleep) mid-turn (Task C): recognized as a transient upstream disconnect
    /// whose active window overlapped a detected suspend. Enrolled as
    /// interrupted for wake-triggered resume instead of surfacing terminally.
    SystemSuspend,
}

impl InterruptReason {
    /// The wire string persisted in metadata and emitted on `stream:end`.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            InterruptReason::UserStop => "user_stop",
            InterruptReason::PreemptedByMessage => "preempted_by_message",
            InterruptReason::DaemonShutdown => "daemon_shutdown",
            InterruptReason::AgentStopped => "agent_stopped",
            InterruptReason::SystemSuspend => "system_suspend",
        }
    }
}

/// Sender attribution for [`InterruptReason::PreemptedByMessage`]: who sent
/// the interrupt-priority message that preempted the turn. Serialized as
/// `{ "kind": "user" }` or `{ "kind": "agent", "agentId": "…", "name": "…" }`
/// under `metadata.interruptedBy` / the `stream:end` `interruptedBy` field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InterruptedBy {
    /// FE-originated send (`MessageOrigin::User`).
    User,
    /// Agent-to-agent send, attributed via the `messageMetadata`
    /// `fromAgentId`/`fromAgentName` sender-attribution payload (PROTOCOL §5.5).
    Agent {
        agent_id: String,
        name: Option<String>,
    },
}

impl InterruptedBy {
    /// The wire JSON shape (see the enum docs).
    pub(crate) fn to_json(&self) -> Value {
        match self {
            InterruptedBy::User => json!({ "kind": "user" }),
            InterruptedBy::Agent { agent_id, name } => {
                let mut v = json!({ "kind": "agent", "agentId": agent_id });
                if let Some(name) = name {
                    v["name"] = json!(name);
                }
                v
            }
        }
    }
}

/// Minimum spacing between `agent:stream:activity` emissions per agent
/// (leading-edge throttle, PROTOCOL §7): the first activity of a turn emits
/// immediately, then at most one per window.
pub(crate) const ACTIVITY_THROTTLE: std::time::Duration = std::time::Duration::from_secs(1);

/// Per-agent slot handle so a running turn worker updates its own slot without
/// acquiring the outer `live_turns` map lock.
pub(crate) type LiveTurnSlot = Arc<Mutex<LiveTurn>>;

/// Per-agent map of live turn slots, shared across [`Services`] clones so the
/// `chat.subscribe` read door and the [`run_prompt_turn`](Services::run_prompt_turn)
/// writer observe the same state. Lock hierarchy:
/// `TurnSlots::held -> outer_map -> inner_slot -> workers`.
pub(crate) type LiveTurns = Arc<RwLock<HashMap<AgentId, LiveTurnSlot>>>;

/// One agent's context state: the latest ACP `usage_update` occupancy
/// (intent-hq/intent#3797) and whether its adapter advertised a `compact`
/// command (intent-hq/intent#10787).
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct AgentContextState {
    pub(crate) usage: Option<ContextUsage>,
    pub(crate) compactable: bool,
    /// The agent's latest compaction (in memory only).
    pub(crate) compaction: Option<crate::agent_manager::compaction::CompactionTracker>,
    /// The agent asked to be compacted when its current turn ends
    /// (`ws.agent.compact`), with its instructions (in memory only).
    pub(crate) self_compaction: Option<crate::agent_manager::compaction::SelfCompaction>,
    /// `agent:updated` rate state (§6.5): a prompt turn is running, the last
    /// context emit, and a change held back by the in-turn rate.
    pub(crate) turn_open: bool,
    pub(crate) last_emit: Option<std::time::Instant>,
    pub(crate) emit_pending: bool,
}

/// While a turn runs, at most one context `agent:updated` per agent in this
/// window; the value current at turn end is always emitted (§6.5).
pub(crate) const CONTEXT_EMIT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);

impl AgentContextState {
    /// Whether a context change may be emitted at `now`: always outside a
    /// turn; inside one, once per [`CONTEXT_EMIT_INTERVAL`] (a held-back
    /// change is marked pending). Records the emit.
    pub(crate) fn take_emit(&mut self, now: std::time::Instant) -> bool {
        if self.turn_open
            && self
                .last_emit
                .is_some_and(|at| now.duration_since(at) < CONTEXT_EMIT_INTERVAL)
        {
            self.emit_pending = true;
            return false;
        }
        self.emit_pending = false;
        self.last_emit = Some(now);
        true
    }

    /// Close the turn window at `now`. Returns whether a held-back change
    /// must be emitted now (and records that emit).
    pub(crate) fn end_turn(&mut self, now: std::time::Instant) -> bool {
        self.turn_open = false;
        if !self.emit_pending {
            return false;
        }
        self.emit_pending = false;
        self.last_emit = Some(now);
        true
    }
}

/// Closes the context-emit turn window on any exit of the prompt turn
/// (including an aborted worker) and flushes a held-back change.
pub(crate) struct ContextTurnGuard {
    services: Services,
    agent_id: AgentId,
}

impl Drop for ContextTurnGuard {
    fn drop(&mut self) {
        if !self.services.end_context_turn(&self.agent_id) {
            return;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let services = self.services.clone();
        let agent_id = self.agent_id.clone();
        drop(intent_core::spawn_daemon(async move {
            services.emit_context_state(&agent_id).await;
        }));
    }
}

/// Per-agent context state, latest-wins — never a token-tally input. A
/// write-through cache of the `agent_context_usage` table (hydrated at
/// startup), so it survives a daemon restart. Shared across [`Services`]
/// clones so the notification writer and the `agent.get`/`agent.list`
/// projection overlay observe the same state.
pub(crate) type ContextUsages = Arc<Mutex<HashMap<AgentId, AgentContextState>>>;

/// `usage` with `cacheExpiresAt` / `cacheLifetimeMs` for the agent's provider
/// and model (intent-hq/intent#10787).
pub(crate) fn with_cache_expiry(
    mut usage: ContextUsage,
    provider: Option<&str>,
    model: Option<&str>,
) -> ContextUsage {
    if let Some(lifetime) = intent_providers::cache_lifetime(provider.unwrap_or_default(), model) {
        let lifetime_ms = u64::try_from(lifetime.as_millis()).unwrap_or(u64::MAX);
        usage.cache_expires_at = intent_core::iso_plus_ms(&usage.updated_at, lifetime_ms);
        usage.cache_lifetime_ms = Some(lifetime_ms);
    } else {
        usage.cache_expires_at = None;
        usage.cache_lifetime_ms = None;
    }
    usage
}

fn context_state_row(
    agent_id: &AgentId,
    state: &AgentContextState,
) -> intent_store::AgentContextUsageRow {
    intent_store::AgentContextUsageRow {
        agent_id: agent_id.clone(),
        usage: state
            .usage
            .as_ref()
            .map(|u| intent_store::StoredContextUsage {
                used: u.used,
                size: u.size,
                updated_at: u.updated_at.clone(),
            }),
        compactable: state.compactable,
    }
}

/// Per-agent silent tail (ms of `session/update` silence before the prompt
/// resolved) of the most recently ended turn (intent-hq/monorepo#2669):
/// recorded at turn end by [`run_prompt_turn`](Services::run_prompt_turn) and
/// served by `agent.diagnostics` as `lastTurnSilentTailMs`. In-memory only —
/// the signal is a live-session health indicator, so losing it on restart is
/// fine. Shared across [`Services`] clones.
pub(crate) type LastTurnSilentTails = Arc<Mutex<HashMap<AgentId, u64>>>;

/// Silent-tail threshold past which a bare `end_turn` is suspected to be a
/// silently-truncated turn (intent-hq/monorepo#2669): in that incident,
/// bloated sessions resolved `session/prompt` with a clean `end_turn` after
/// 11–13 minutes of total silence. 8 minutes sits comfortably past normal
/// tool-free inference tails (and above the 5-minute [`stream_stall_ms`]
/// advisory, preserving the stall < silent-tail-suspect < 30-minute prompt
/// idle timeout ordering) while catching the incident signature well
/// before the 30-minute prompt idle timeout. Advisory only — the annotation
/// never interrupts or fails the turn, because healthy long silent tails
/// exist. Overridable via `INTENTD_SILENT_TAIL_SUSPECT_MS` (test seam).
pub(crate) fn silent_tail_suspect_ms() -> u64 {
    if let Ok(val) = std::env::var("INTENTD_SILENT_TAIL_SUSPECT_MS") {
        if let Ok(ms) = val.parse::<u64>() {
            return ms;
        }
    }
    8 * 60 * 1000
}

/// Mid-turn stream-stall threshold (intent-hq/monorepo#3402): after this many
/// ms of zero `session/update` traffic while `session/prompt` is still in
/// flight, [`run_prompt_turn`](Services::run_prompt_turn) emits ONE advisory
/// `agent:stream:status` with `phase: "stalled"` so subscribers can surface
/// the silence live instead of an indefinite spinner. 5 minutes clears the
/// silent thinking phases some models run well past 90s while staying below
/// the 8-minute #2669 silent-tail suspicion window
/// ([`silent_tail_suspect_ms`]) and far below the 30-minute prompt idle
/// timeout. The stall event itself never cancels or fails the turn; the
/// terminal mechanisms are [`provider_stall_terminal_ms`] (tool-free silence),
/// [`open_tool_call_terminal_ms`] (silence under an open tool call) and the
/// 30-minute prompt idle timeout. Tool-call-aware
/// (intent-hq/monorepo#3466): while ≥1 recorded tool call is still open the
/// advisory is suppressed — long tool runs are expected silence — but only up
/// to [`open_tool_call_stall_ms`] (intent-hq/intent#5395), past which it fires
/// regardless. Overridable via `INTENTD_STREAM_STALL_MS` (test seam).
pub(crate) fn stream_stall_ms() -> u64 {
    if let Ok(val) = std::env::var("INTENTD_STREAM_STALL_MS") {
        if let Ok(ms) = val.parse::<u64>() {
            return ms;
        }
    }
    5 * 60 * 1000
}

/// Silence ceiling for the tool-call-aware stall suppression
/// (intent-hq/intent#5395): while ≥1 recorded tool call is open, the
/// `stalled` advisory is suppressed only until the silence reaches this many
/// ms — then it fires exactly as the tool-free [`stream_stall_ms`] advisory
/// does. Before this ceiling existed, a `tool_call` that never received its
/// terminal `tool_call_update` (the opencode/grok signature: the adapter
/// loses the tool's completion and the prompt hangs) suppressed the advisory
/// for the whole 30-minute idle window, so the FE showed a bare "Thinking"
/// for the entire hang. 15 minutes sits well above legitimate long tool runs
/// (the daemon's own `host.exec` cap is 10 minutes; agent harness shell
/// tools cap at or below that) while still surfacing the hang midway through
/// the idle window, and keeps the ordering stall < silent-tail-suspect <
/// open-tool ceiling < terminal stall < open-tool terminal < 30-minute idle
/// timeout. Advisory only — the open-tool terminal decision is
/// [`open_tool_call_terminal_ms`]. Overridable via
/// `INTENTD_OPEN_TOOL_CALL_STALL_MS` (test seam).
pub(crate) fn open_tool_call_stall_ms() -> u64 {
    if let Ok(val) = std::env::var("INTENTD_OPEN_TOOL_CALL_STALL_MS") {
        if let Ok(ms) = val.parse::<u64>() {
            return ms;
        }
    }
    15 * 60 * 1000
}

/// Reason prefix of the daemon's terminal provider-stall blocker
/// (intent-hq/intent#5395). Shared by the raise and by
/// [`is_daemon_stall_blocker_reason`] so the two cannot drift; reserved —
/// the agent-facing `reportBlocker` / `requestDiscussion` reject it.
pub(crate) const PROVIDER_STALL_BLOCKER_PREFIX: &str = "Turn ended after a provider stall: ";

/// Reason prefix of the daemon's blocker for a failed unsolicited (harness
/// wake) provider turn. Shared and reserved like
/// [`PROVIDER_STALL_BLOCKER_PREFIX`].
pub(crate) const UNSOLICITED_STALL_BLOCKER_PREFIX: &str = "Unsolicited provider activity stopped: ";

/// Whether a persisted blocker reason is a daemon-raised provider-stall
/// blocker (intent-hq/intent#7182): prefix-anchored on the reserved daemon
/// prefixes — the remainder carries per-stall details (durations, tool
/// label, provider error) so a whole-string match is not possible.
pub(crate) fn is_daemon_stall_blocker_reason(reason: &str) -> bool {
    reason.starts_with(PROVIDER_STALL_BLOCKER_PREFIX)
        || reason.starts_with(UNSOLICITED_STALL_BLOCKER_PREFIX)
}

/// Terminal provider-stall threshold (intent-hq/intent#5395): once a turn has
/// gone this many ms with zero `session/update` traffic AND no recorded tool
/// call open, [`run_prompt_turn`](Services::run_prompt_turn) ends the turn
/// with [`AcpError::ProviderStall`] — a distinct terminal error naming the
/// stall — and raises a blocker-style attention request on the agent (the
/// intent-hq/intent#5419 shape), instead of leaving the silence to the
/// 30-minute idle timeout's warn-and-continue redrive. A provider that is
/// neither streaming nor running a tool for this long is hung; silence under
/// an open tool call gets the longer [`open_tool_call_terminal_ms`] budget
/// instead. 20 minutes is 4× the advisory threshold and 2.5× the #2669
/// silent-tail suspicion window — past any observed healthy tool-free
/// inference tail — and below the 30-minute idle timeout so it is reachable.
/// Overridable via `INTENTD_PROVIDER_STALL_TERMINAL_MS` (test seam).
pub(crate) fn provider_stall_terminal_ms() -> u64 {
    if let Ok(val) = std::env::var("INTENTD_PROVIDER_STALL_TERMINAL_MS") {
        if let Ok(ms) = val.parse::<u64>() {
            return ms;
        }
    }
    20 * 60 * 1000
}

/// Terminal provider-stall threshold for silence UNDER an open tool call
/// (intent-hq/intent#5395): once a turn has gone this many ms with zero
/// `session/update` traffic of any kind while ≥1 recorded tool call is still
/// open, [`run_prompt_turn`](Services::run_prompt_turn) ends the turn with
/// [`AcpError::ProviderStall`] naming the hung call and raises the same
/// blocker-style attention request as the tool-free case. This is the exact
/// reported signature: the adapter loses the terminal `tool_call_update`
/// across an event-stream reconnect and the prompt hangs on an open call
/// forever. Silence means NO update at all — any `tool_call_update` chunk or
/// content resets the clock, so a legitimately long tool that emits anything
/// is never killed; a tool call that is completely silent for 25 minutes is
/// treated as hung (the daemon's own `host.exec` caps at 10 minutes, agent
/// harness shell tools at or below that). 25 minutes sits above the 15-minute
/// open-tool advisory and the 20-minute tool-free terminal threshold, and
/// below the 30-minute idle timeout so it is reachable. Overridable via
/// `INTENTD_OPEN_TOOL_CALL_TERMINAL_MS` (test seam).
pub(crate) fn open_tool_call_terminal_ms() -> u64 {
    if let Ok(val) = std::env::var("INTENTD_OPEN_TOOL_CALL_TERMINAL_MS") {
        if let Ok(ms) = val.parse::<u64>() {
            return ms;
        }
    }
    25 * 60 * 1000
}

/// Per-agent consecutive suspected-truncation auto-redrive counter
/// (intent-hq/monorepo#2863): incremented each time `run_prompt_turn` arms an
/// auto-redrive for a suspected-truncated turn, cleared on any turn that
/// resolves without the truncation suspicion (real progress ends the stall
/// episode). In-memory only, like [`LastTurnSilentTails`] — a restart resets
/// the episode, which is safe (the next truncated turn simply starts a fresh
/// bounded episode). Shared across [`Services`] clones.
pub(crate) type TruncationRedrives = Arc<Mutex<HashMap<AgentId, u32>>>;

/// One-shot per-agent truncation auto-redrive handoff flags
/// (intent-hq/monorepo#2863): armed by `run_prompt_turn` when it suppresses
/// the terminal `agent:idle` for a redrive-eligible truncated turn, taken by
/// the turn worker to inject the system nudge turn. Same single-shot
/// stash/take contract as the pending-terminal-error registry
/// (monorepo#2050); worker-abort paths discard stale flags. Shared across
/// [`Services`] clones.
pub(crate) type PendingTruncationRedrives = Arc<Mutex<std::collections::HashSet<AgentId>>>;

/// One agent's unwatched background job reminders: the jobs
/// (`{generation}/{asyncTaskId}`) it was already reminded about, the
/// reminder the turn worker injects next, and whether the turn now ending is
/// a reminder turn (it never arms another, so reminders cannot loop).
#[derive(Debug, Default)]
pub(crate) struct BackgroundJobReminderState {
    reminded: HashSet<String>,
    armed: Option<String>,
    reminder_turn: bool,
}

/// Per-agent [`BackgroundJobReminderState`]. In-memory only: after a restart
/// the provider and its jobs are gone. Shared across [`Services`] clones.
pub(crate) type BackgroundJobReminders = Arc<Mutex<HashMap<AgentId, BackgroundJobReminderState>>>;

/// Max consecutive suspected-truncation auto-redrives per stall episode
/// (intent-hq/monorepo#2863): the 1st–3rd back-to-back truncated turns each
/// get a system nudge; past the cap the turn falls through to today's
/// behavior (terminal `agent:idle` with the #2669 advisory fields, which the
/// #1016 stall-annotation path then surfaces to the parent).
pub(crate) const MAX_CONSECUTIVE_TRUNCATION_REDRIVES: u32 = 3;

/// Per-agent chain of detached turn-end usage-bookkeeping tasks
/// (monorepo#738): the `JoinHandle` of the most recently spawned bookkeeping
/// task per agent. Each new turn's task awaits its predecessor before
/// running, so per-agent bookkeeping stays ordered across turns even though
/// it is detached from the stream path — a delayed task from turn N could
/// otherwise let turn N+1's stats delta be computed against a stale snapshot
/// (durable double-count in `usage_stats_hourly`) or overwrite turn N+1's
/// newer cumulative snapshot (a regression the watermark scan cannot see).
/// One entry per agent, replaced each turn; shared across [`Services`] clones.
pub(crate) type TurnBookkeeping = Arc<Mutex<HashMap<AgentId, tokio::task::JoinHandle<()>>>>;

/// RAII guard that clears an agent's live-turn slot when a turn ends — including
/// the interrupt/abort path, where the worker future is dropped before
/// `stream:end` is reached. Without it an aborted turn would leave a stale
/// in-flight message in the snapshot forever.
///
/// One exception (monorepo#2056): a slot pinned by
/// [`pin_live_turn`](Services::pin_live_turn) survives the drop, because the
/// teardown path that pinned it is about to persist the same content via
/// [`flush_partial_turn_on_interruption`](Services::flush_partial_turn_on_interruption)
/// — which clears the slot itself. That hands the slot's lifetime to the flush
/// and closes the window in which the content was neither published nor
/// durable.
pub(crate) struct LiveTurnGuard<'a> {
    live_turns: &'a LiveTurns,
    agent_id: AgentId,
    slot: LiveTurnSlot,
}

impl LiveTurnGuard<'_> {
    /// Direct handle to this turn's per-agent slot for hot-path updates.
    pub(crate) fn slot(&self) -> LiveTurnSlot {
        Arc::clone(&self.slot)
    }
}

impl Drop for LiveTurnGuard<'_> {
    fn drop(&mut self) {
        let removed = self.live_turns.write().ok().and_then(|mut slots| {
            let current = slots.get(&self.agent_id)?;
            // Only remove if the map still holds THIS turn's slot (a newer
            // turn's `begin_live_turn` may have replaced it).
            if !Arc::ptr_eq(current, &self.slot) {
                return None;
            }
            // A pinned slot is owned by the in-progress interrupt flush; the
            // orphan case the guard exists for (no flush coming — panic, plain
            // abort) is unpinned and still cleared here.
            if current.lock().is_ok_and(|s| s.flush_pending) {
                return None;
            }
            slots.remove(&self.agent_id)
        });
        drop(removed);
    }
}

/// The turn's wall-clock window, stamped on every assistant row a turn
/// persists (PROTOCOL §7.4). `ended_at` is also the row's own timestamp.
/// The `agent:idle` `unwatchedBackgroundJobs` stamp: `[{ asyncTaskId, name? }]`.
fn stamp_unwatched_background_jobs(data: &mut Value, jobs: &[crate::agent_workers::RunningWorker]) {
    data["unwatchedBackgroundJobs"] = jobs
        .iter()
        .map(|job| {
            let mut entry = json!({ "asyncTaskId": job.async_task_id });
            if let Some(name) = &job.name {
                entry["name"] = json!(name);
            }
            entry
        })
        .collect();
}

/// The `agent:idle` fields that describe the turn that just ended. Nothing
/// can recompute them later, so the interim-skip marker stores a copy and
/// the queue-retraction rebuild stamps it back. One serde shape writes and
/// reads them: a field added here reaches both the live idle and its rebuild.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct IdleTurnFields {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) finish_reason: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_response_summary: Option<String>,
    /// Advisory truncation signal (intent-hq/monorepo#2669); present only on
    /// a suspected-truncated turn, with `suspectedTruncated: true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) silent_tail_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) suspected_truncated: Option<bool>,
    /// A no-op harness wake (intent-hq/monorepo#3262); omitted when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) empty_wake_response: bool,
}

impl IdleTurnFields {
    /// Read the turn fields back out of a payload built by
    /// [`Services::idle_payload`] (it carries `reason`). `None` for an idle
    /// rebuilt from the session row at boot or watch registration: it knows
    /// no turn, so a stored copy must survive it. Malformed fields read as
    /// none.
    pub(crate) fn from_idle_payload(data: &Value) -> Option<Self> {
        data.get("reason")?.as_str()?;
        Some(<Self as serde::Deserialize>::deserialize(data).unwrap_or_default())
    }

    fn stamp(&self, data: &mut Value) {
        if let (Value::Object(target), Ok(Value::Object(fields))) =
            (data, serde_json::to_value(self))
        {
            target.extend(fields);
        }
    }
}

/// Inputs to [`Services::idle_payload`] that differ per emit site.
pub(crate) struct IdlePayloadInput<'a> {
    /// `stream_complete`, `harness_wake_complete` or `queue_retraction`.
    pub(crate) reason: &'a str,
    pub(crate) turn: &'a IdleTurnFields,
    /// The session row; `None` when the lookup failed (the identity and
    /// report fields are then omitted, never an error).
    pub(crate) session: Option<&'a intent_store::AgentSessionSummary>,
    /// `false` drops the completion report keys (a stale-report rebuild,
    /// monorepo#2532 Gap B).
    pub(crate) include_report: bool,
    /// Background jobs still unwatched after their reminder; omitted when
    /// `None` or empty.
    pub(crate) unwatched_jobs: Option<&'a [crate::agent_workers::RunningWorker]>,
}

fn turn_timing_metadata(started_at: &str, ended_at: &str) -> Value {
    json!({ "turnStartedAt": started_at, "turnEndedAt": ended_at })
}

/// Extract a `lastResponseSummary` for the `agent:idle` payload from the turn's
/// assistant text blocks (mirrors the TS `emitAgentIdleEvent` `finalMessage`
/// summary): join the text blocks and keep the trailing 500 characters — the
/// tail is the meaningful completion, not the "I'll start by…" preamble.
/// `None` when the turn produced no text.
fn last_response_summary(blocks: &[Value]) -> Option<String> {
    let text = blocks
        .iter()
        .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|b| b.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join(" ");
    if text.is_empty() {
        return None;
    }
    let chars: Vec<char> = text.chars().collect();
    if chars.len() > 500 {
        let tail: String = chars[chars.len() - 500..].iter().collect();
        Some(format!("...{tail}"))
    } else {
        Some(text)
    }
}

/// Whether a finalized harness-wake transcript carries no meaningful content
/// (intent-hq/monorepo#3262): every block is a `text`/`thinking` block whose
/// text is whitespace-only, or the transcript is empty. Tool blocks and
/// question/resource blocks always count as meaningful. Only wake turns that
/// actually OPENED consult this — status-only bursts never open a turn (the
/// wake tick drops unmappable variants), so they can never classify as an
/// empty response.
pub(crate) fn harness_wake_response_is_empty(blocks: &[Value]) -> bool {
    blocks.iter().all(|b| {
        matches!(
            b.get("type").and_then(Value::as_str),
            Some("text" | "thinking")
        ) && b
            .get("text")
            .and_then(Value::as_str)
            .is_none_or(|t| t.trim().is_empty())
    })
}

/// The outcome of a finished harness-wake turn (monorepo#855 /
/// intent-hq/monorepo#3262): the persisted assistant `message_id` (when the
/// burst persisted a row) plus the empty-response classification the caller
/// uses to decide whether the wake was a silent no-op needing recovery.
pub(crate) struct HarnessWakeOutcome {
    /// The persisted assistant row id, or `None` when the burst persisted
    /// nothing. The production drive task keys only off `empty_response`
    /// (the persisted-row event pair already carries the id); exercised by
    /// the wake-turn unit tests (hence the allow — the lib build has no
    /// reader).
    #[cfg_attr(not(test), expect(dead_code))]
    pub message_id: Option<String>,
    /// `true` when the turn's finalized transcript carried no meaningful
    /// content (see [`harness_wake_response_is_empty`]) — the incident
    /// signature of a failed post-interrupt recovery wake (a single bare
    /// newline accepted as `harness_wake_complete`).
    pub empty_response: bool,
    /// An unfinished native tool exceeded the ordinary open-tool silence
    /// budget. Error and failure events are already durable/published; the
    /// manager must dispose of the provider without emitting successful idle.
    pub failed: bool,
    /// Content-free correlation for the separately published idle stage.
    pub lifecycle: HarnessWakeLifecycle,
}

/// Extract the `type: "text"` block strings from content blocks — the input
/// shape [`last_response_and_digest_from_blocks`] expects.
pub(crate) fn text_block_strings<B: Borrow<Value>>(blocks: &[B]) -> Vec<String> {
    blocks
        .iter()
        .map(Borrow::borrow)
        .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|b| b.get("text").and_then(Value::as_str))
        .map(str::to_string)
        .collect()
}

/// Cap on the stamped `lastAgentResponse` preview (chars). The helper's
/// last-line extraction is unbounded for a response without newlines — that
/// is tolerable on the pull path (`agent.list`), but the event payload is
/// re-broadcast up to 1/s and persisted on `agent:stream:end`, so the stamp
/// keeps only the trailing slice (same tail-wins convention as
/// [`last_response_summary`]).
const PREVIEW_RESPONSE_CAP: usize = 500;

/// Stamp the server-derived preview onto a TERMINAL event payload
/// (`agent:stream:end`): derive `(lastAgentResponse, digest)` from the full
/// turn's `text_blocks` — complete by definition — and set only the fields
/// that derived to `Some`; a turn that produced no text (or no digest) omits
/// that field rather than sending an empty string.
pub(crate) fn stamp_preview_fields(data: &mut Value, text_blocks: &[String]) {
    stamp_preview(data, last_response_and_digest_from_blocks(text_blocks));
}

/// [`stamp_preview_fields`] for MID-TURN frames (`agent:stream:activity`):
/// derives via the live variant, which clips the still-streaming trailing
/// partial line when the final text block is open (`final_block_open`) — the
/// preview advances on newline boundaries, a turn that has not completed a
/// non-empty line yet omits `lastAgentResponse`, and a partially-streamed
/// `<agent_digest>` span (or split marker at a chunk boundary) never
/// surfaces. A final text block CLOSED by a non-text block boundary (e.g. a
/// tool call) is complete and serves its last line unclipped.
pub(crate) fn stamp_live_preview_fields(
    data: &mut Value,
    text_blocks: &[String],
    final_block_open: bool,
) {
    stamp_preview(
        data,
        live_response_and_digest_from_blocks(text_blocks, final_block_open),
    );
}

/// Shared stamping core for [`stamp_preview_fields`] /
/// [`stamp_live_preview_fields`].
fn stamp_preview(data: &mut Value, (last_response, digest): (Option<String>, Option<String>)) {
    if let Some(r) = last_response {
        let chars: Vec<char> = r.chars().collect();
        let capped = if chars.len() > PREVIEW_RESPONSE_CAP {
            let tail: String = chars[chars.len() - PREVIEW_RESPONSE_CAP..].iter().collect();
            format!("...{tail}")
        } else {
            r
        };
        data["lastAgentResponse"] = Value::String(capped);
    }
    if let Some(d) = digest {
        data["digest"] = Value::String(d);
    }
}

/// Inputs to [`stream_end_payload`] for a normal (non-interrupted) turn-end
/// `agent:stream:end` event, shared by prompt turns and harness-wake turns so
/// `messageId`, `trailingBlocks`, and preview fields stay in lockstep.
struct StreamEndPayloadInput<'a> {
    agent_id: &'a AgentId,
    /// Present iff the turn persisted an assistant message row; `trailingBlocks`
    /// is only attached when a row was persisted (PROTOCOL §7: `trailingBlocks`
    /// presence implies `messageId`).
    message_id: Option<&'a str>,
    trailing_blocks: Vec<Value>,
    turn_id: Option<&'a str>,
    finish_reason: Option<&'a Value>,
    preview_text_blocks: &'a [String],
}

/// Build the normal (non-interrupted) terminal `agent:stream:end` payload.
fn stream_end_payload(input: StreamEndPayloadInput<'_>) -> Value {
    let mut end_data = json!({ "agentId": input.agent_id.0 });
    if let Some(message_id) = input.message_id {
        end_data["messageId"] = json!(message_id);
        if !input.trailing_blocks.is_empty() {
            end_data["trailingBlocks"] = Value::Array(input.trailing_blocks);
        }
    }
    if let Some(tid) = input.turn_id {
        end_data["turnId"] = json!(tid);
    }
    if let Some(reason) = input.finish_reason {
        end_data["finishReason"] = reason.clone();
    }
    stamp_preview_fields(&mut end_data, input.preview_text_blocks);
    end_data
}

/// The `agent` actor stamped on streaming events (carries the agent id).
pub(crate) fn agent_actor(agent_id: &AgentId) -> EventActor {
    EventActor {
        actor_type: ActorType::Agent,
        id: Some(agent_id.0.clone()),
        ..Default::default()
    }
}

/// Derive the user-configured default provider from the effective settings:
/// `model.defaultProvider`, validated against the provider registry
/// ([`intent_providers::find_provider`]) so a stale, mistyped, or
/// foreign-build id reads as unset instead of being trusted. `None` when it
/// is unset or fails validation — no provider carries a hardcoded default
/// designation, and there is no positional last resort (monorepo#3044):
/// resolution that falls through entirely fails loudly at the caller.
/// The deprecated `providers.active` is deliberately NOT consulted — the
/// boot migration ([`crate::settings::migrate_active_provider_setting`])
/// carries a legacy value into `model.defaultProvider` once at startup.
#[expect(
    clippy::must_use_candidate,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn derived_default_provider(
    settings: &intent_core::settings_file::SettingsFile,
) -> Option<String> {
    settings.model.default_provider.as_deref().and_then(|id| {
        let id = id.trim();
        // A profile reference is kept verbatim, even when it is malformed or
        // its profile is gone: the selection gate then fails it with
        // `provider-profile-replacement-required` instead of reading it as
        // unset or running the base's Default account (PROTOCOL §5.54).
        if crate::provider_profiles::is_qualified_ref(id) {
            return Some(id.to_string());
        }
        // Accept the candidate only when it names a registered provider
        // (whitespace-trimmed, so padded settings values still resolve).
        intent_providers::find_provider(id).map(|p| p.id.to_string())
    })
}

/// Resolve the effective provider id for an agent session using the same
/// precedence as the spawn path (§6.9): explicit `provider` field →
/// `configured_default` (the settings-derived default — see
/// [`derived_default_provider`] — when the caller has one to offer). Session
/// `model` is always a bare id and never participates in provider resolution
/// (compound `provider:model` ids are rejected at the wire). This ensures
/// `_meta` injection, spawn args, and all provider-keyed logic use a
/// consistent provider id.
///
/// `None` when nothing resolves (monorepo#3044): the former positional last
/// resort (the first registered provider, auggie) silently spawned a binary
/// that may not be installed. Spawn-adjacent callers surface
/// [`no_default_provider_error`] instead; stats-attribution callers (which
/// pass `configured_default: None`) fall to their existing `"unknown"` tail.
pub fn resolve_provider_id(
    provider: Option<&str>,
    configured_default: Option<&str>,
) -> Option<String> {
    provider
        .filter(|p| !p.is_empty())
        .map(std::string::ToString::to_string)
        .or_else(|| {
            configured_default
                .filter(|p| !p.is_empty())
                .map(std::string::ToString::to_string)
        })
}

/// [`resolve_provider_id`] reduced to the base provider id: a named profile
/// reference (`<base>@<profileId>`, PROTOCOL §5.54) runs its base provider's
/// adapter, so provider-keyed protocol shaping (session `_meta`, usage
/// semantics, orchestrator tooling) keys on the base. Selection identity and
/// native-session ownership keep the full reference.
pub(crate) fn resolve_base_provider_id(
    provider: Option<&str>,
    configured_default: Option<&str>,
) -> Option<String> {
    resolve_provider_id(provider, configured_default)
        .map(|id| intent_providers::base_provider_id(&id).to_owned())
}

/// The provider a legacy session — one whose `provider` column is NULL —
/// is pinned onto. Every session pins its provider at create time, so a NULL
/// column only survives on rows written before that rule: they are repaired
/// once, never re-read from a later `model.defaultProvider` change.
///
/// Precedence: the provider the session's last committed turn actually ran
/// (`last_turn_provider`, normalized through the registry so legacy
/// default-provider aliases map to a canonical id; a profile reference is
/// kept as-is) → the settings-derived
/// default in effect now (a session that never ran a turn). `None` only when
/// neither resolves; callers surface [`no_default_provider_error`]. A store
/// read error is returned, never treated as "no last turn".
pub(crate) async fn legacy_session_provider(
    services: &Services,
    workspace_id: &WorkspaceId,
    agent_id: &AgentId,
) -> Result<Option<String>> {
    // A store error must not read as "never ran": falling through to the
    // current default would pin exactly the wrong provider permanently.
    let (_, last_turn) = services
        .store
        .get_agent_session_last_turn_model(workspace_id, agent_id)
        .await?;
    // A named profile reference (`<base>@<profileId>`, PROTOCOL §5.54) is
    // kept as-is: the session ran that profile, not its base's Default.
    let last_turn = last_turn.map(|raw| raw.trim().to_string()).and_then(|raw| {
        if crate::provider_profiles::is_qualified_ref(&raw) {
            Some(raw)
        } else {
            intent_providers::find_provider_or_legacy_alias(&raw).map(|p| p.id.to_string())
        }
    });
    Ok(last_turn.or_else(|| derived_default_provider(&services.effective_settings())))
}

/// Resolve the provider id the agent's failing TURN ran on, for event
/// annotation: `last_turn_provider` (the identity the turn committed) with
/// the session's persisted `provider` column — under the same precedence
/// [`resolve_provider_id`] applies at spawn time — as the fallback, so the
/// reported id matches the binary the failing turn used.
///
/// Only for a turn that actually ran. A failure during spawn / ACP session
/// setup happens BEFORE the new identity commits, so `last_turn_provider`
/// still names the previous provider there; that publisher reads the
/// attempt's resolved provider instead
/// (`agent_manager::FailedProviderSource::SpawnAttempt`).
///
/// Best-effort and non-fatal by construction: a store error or an
/// unresolvable provider yields `None` and the caller simply omits the field.
/// Nothing durable hangs off this — it exists so a terminal `agent:failed`
/// can name the provider that failed without the client having to correlate
/// a follow-up `agent.get` read against a session whose provider a concurrent
/// `agent.setModel` may already have changed.
pub(crate) async fn session_provider_id(
    services: &Services,
    workspace_id: &WorkspaceId,
    agent_id: &AgentId,
) -> Option<String> {
    // Prefer `last_turn_provider` — the identity the FAILING turn actually
    // committed — over the session's current `provider`. The session row is
    // mutable: a concurrent `agent.setModel` landing between the running
    // provider's quota rejection and this read would otherwise name the newly
    // selected provider as the exhausted one, steering the client's retry away
    // from the only provider that still works. NULL until the agent's first
    // turn commits, so the session row remains the fallback.
    if let Ok((_, Some(turn_provider))) = services
        .store
        .get_agent_session_last_turn_model(workspace_id, agent_id)
        .await
    {
        if let Some(resolved) = resolve_provider_id(
            Some(turn_provider.as_str()),
            derived_default_provider(&services.effective_settings()).as_deref(),
        ) {
            return Some(resolved);
        }
    }
    match services
        .store
        .get_agent_session_token_usage(workspace_id, agent_id)
        .await
    {
        Ok((_, _, provider, _)) => resolve_provider_id(
            provider.as_deref(),
            derived_default_provider(&services.effective_settings()).as_deref(),
        ),
        Err(e) => {
            tracing::warn!(agent = %agent_id, error = %e, "read provider for event annotation failed");
            None
        }
    }
}

/// The loud `-32602`-style error for provider resolution that falls through
/// entirely (monorepo#3044): no explicit provider/model, no session provider,
/// and no settings-derived default. Mirrors the resolved-but-unavailable
/// error style (`ensure_provider_available`) so clients can surface it
/// directly. `context` names the failing operation (e.g. `agent.delegate`).
pub(crate) fn no_default_provider_error(context: &str) -> Error {
    Error::InvalidParams(format!(
        "{context}: no default provider/model is configured — no explicit \
         provider or model was given and model.defaultProvider is not set. \
         Choose a provider in Settings > Agents, or pass an explicit \
         provider/model."
    ))
}

/// Whether an ACP failure from the adapter signals "authentication required"
/// for the provider (intent-hq/intent#3941). [`AcpError::Auth`] is the
/// structural signal (`session/new` answered with an auth-required error and
/// no usable auth method); adapters that reject later calls surface it as a
/// JSON-RPC error instead, classified by the same code/message heuristic as
/// the model-list auth probe ([`crate::provider_models::is_auth_required_error`]).
///
/// Deliberately classifies on `rpc.message` ONLY — not the rendered error
/// with its bounded `data` like the transient classifiers
/// (`is_transient_upstream_disconnect` / `is_transient_provider_fetch_failure`).
/// `data` carries arbitrary provider JSON that can mention "unauthorized" /
/// "401" in unrelated contexts (tool output, upstream body echoes), and a
/// false positive here is expensive: it demotes the cached auth verdict and
/// blocks create/delegate spawns for the cache TTL. A false negative (auth
/// text riding only in `data`, e.g. the monorepo#3007 bridge shape) degrades
/// gracefully to today's opaque `Internal` error — the transient classifiers
/// keep their broader match because their retry/fail-fast outcome is cheap
/// to get wrong in comparison.
pub(crate) fn is_acp_auth_required(e: &AcpError) -> bool {
    match e {
        AcpError::Auth(_) => true,
        AcpError::Rpc(rpc) => {
            crate::provider_models::is_auth_required_error(rpc.code, &rpc.message)
        }
        _ => false,
    }
}

/// Providers own the complete HTTP body, including retained image history.
/// New-image preparation cannot bound that history, so surface a recovery path
/// for upstream size failures without changing the terminal/requeue semantics.
fn prompt_size_error(e: &AcpError) -> Option<Error> {
    let AcpError::Rpc(rpc) = e else {
        return None;
    };
    let rendered = rpc.to_string();
    let lower = rendered.to_ascii_lowercase();
    let too_large = rpc.code == 413
        || crate::is_context_size_error(&rendered)
        || lower.contains("augmenttoolarge")
        || lower.contains("413 payload too large")
        || lower.contains("413 content too large");
    too_large.then(|| {
        Error::Internal(
            "session/prompt failed: HTTP 413 Request Entity Too Large. The provider rejected \
             the total request size, which can include images from earlier turns. \
             Send fewer images or crop them to the relevant detail. If the conversation \
             already contains large images, start a new agent conversation with only the \
             images it needs. Original attachments are unchanged."
                .to_string(),
        )
    })
}

/// Map an ACP session-setup/prompt failure to the surfaced [`Error`]. An
/// auth-required failure becomes the same actionable
/// [`Error::InvalidParams`] login message as the create/delegate gate
/// ([`crate::provider_auth::not_authenticated_message`]) — non-retryable at
/// spawn, with the catalog login command and the claude-code desktop-app
/// caveat — and demotes the provider's cached auth verdict to a hard `false`
/// so follow-up spawns fail fast at the gate instead of dying on their first
/// turn. Everything else keeps the existing opaque
/// `Error::Internal("{context} failed: {e}")` shape (`context` is the ACP
/// method name, e.g. `session/new`).
#[cfg(test)]
fn map_acp_session_error(context: &str, e: &AcpError, provider_id: &str) -> Error {
    map_acp_session_error_for(context, e, &AuthOwner::bare(provider_id))
}

/// Whose auth verdict a runtime failure belongs to (PROTOCOL §5.54): the
/// session's selection — a bare provider id, or a named profile reference
/// with the saved settings it runs under. A profile failure demotes only that
/// profile's verdict, never the base provider's Default verdict or another
/// profile's.
pub(crate) struct AuthOwner {
    selection: String,
    profile: Option<intent_acp::ProfileEnv>,
    /// The selection may run with an overlay that could not be read: its
    /// verdict is unknown, so nothing is demoted (never the bare Default).
    unresolved: bool,
}

impl AuthOwner {
    #[cfg(test)]
    fn bare(provider_id: &str) -> Self {
        Self {
            selection: provider_id.to_owned(),
            profile: None,
            unresolved: false,
        }
    }

    pub(crate) fn demote(&self) {
        if self.unresolved {
            return;
        }
        match &self.profile {
            Some(profile) => crate::provider_auth::demote_profile_auth_verdict(profile),
            None => crate::provider_auth::demote_auth_verdict(&self.selection),
        }
    }
}

impl Services {
    /// The [`AuthOwner`] of `agent_id`'s resolved selection. A profile (or
    /// overridden Default) whose saved settings cannot be read demotes
    /// nothing. Neither does a live process still running with earlier
    /// settings (PROTOCOL §5.54 activation): its failure says nothing about
    /// the saved account, which a newer process would use, nor about the
    /// bare installation once overrides are cleared.
    pub(crate) async fn auth_owner(&self, agent_id: &AgentId, selection: &str) -> AuthOwner {
        let (profile, mut unresolved) = if crate::provider_profiles::may_have_overlay(selection) {
            match Box::pin(self.resolve_profile_env(selection)).await {
                Ok(profile) => (profile, false),
                Err(_) => (None, true),
            }
        } else {
            (None, false)
        };
        if let Some(live) = self
            .profile_activation()
            .live_fingerprint(agent_id, selection)
        {
            let saved = profile
                .as_ref()
                .map_or("", |p: &intent_acp::ProfileEnv| p.fingerprint());
            unresolved |= live != saved;
        }
        AuthOwner {
            selection: selection.to_owned(),
            profile,
            unresolved,
        }
    }
}

fn map_acp_session_error_for(context: &str, e: &AcpError, owner: &AuthOwner) -> Error {
    let provider_id = owner.selection.as_str();
    if is_acp_auth_required(e) {
        owner.demote();
        return crate::execution_call::ai_authorization_error(
            Error::InvalidParams(format!(
                "{context}: {}",
                crate::provider_auth::not_authenticated_message(provider_id)
            )),
            provider_id,
            intent_core::execution::ExecutionAuthorizationReason::Rejected,
        );
    }
    Error::Internal(format!("{context} failed: {e}"))
}

/// Resolve the effective model a provider is actually running from the
/// `configOptions` of a `session/new` / `session/load` response (D13): the
/// select option with `id == "model"` (falling back to `category == "model"`)
/// carries `currentValue`; map it to its option entry and find a known model
/// family in the entry's name or description — the first version-bearing
/// match wins (e.g. currentValue `"default"` → name "Default (recommended)" /
/// description "Opus 4.8 with 1M context · …" → `"Opus 4.8"`), with the raw
/// `currentValue` id itself as the last candidate. `None` when the response
/// has no model select or nothing resolves to a known family with a version —
/// version-less matches (bare "Opus") are rejected because they would merge
/// sibling versions and, persisted, are indistinguishable from real option
/// ids in the post-session model-application gate.
fn resolve_effective_model(config_options: Option<&[SessionConfigOption]>) -> Option<String> {
    let select = model_select(config_options?)?;
    let current = select.current_value.0.as_ref();
    let mut candidates: Vec<&str> = Vec::new();
    if let Some(entry) = select_entry(select, current) {
        candidates.push(entry.name.as_str());
        if let Some(desc) = entry.description.as_deref() {
            candidates.push(desc);
        }
    }
    candidates.push(current);
    usage_stats::version_bearing_display(candidates)
}

/// Resolve the display identity of an EXPLICITLY selected model id against
/// the same `configOptions[id="model"]` option list the default path uses
/// (D14): match the stored bare id against an
/// option's `value` and derive a version-bearing family display from that
/// entry's name/description (e.g. `claude-fable-5[1m]` → name "Fable" is
/// version-less, description "Fable 5 with 1M context · …" → `"Fable 5"`).
/// The select's `currentValue` is deliberately ignored — at `session/new`
/// time it may still be the provider default; the post-session
/// `session/set_config_option` applies the stored id only afterwards. Unlike
/// D13 the raw id is NOT a candidate: `normalize_model_name` already covers
/// ids that carry their own family+version at stats time, so the persisted
/// resolution is reserved for identities only the option list knows. `None`
/// when no option matches or nothing version-bearing resolves.
fn resolve_explicit_display_model(
    bare_id: &str,
    config_options: Option<&[SessionConfigOption]>,
) -> Option<String> {
    let select = model_select(config_options?)?;
    let entry = select_entry(select, bare_id)?;
    let mut candidates: Vec<&str> = vec![entry.name.as_str()];
    if let Some(desc) = entry.description.as_deref() {
        candidates.push(desc);
    }
    usage_stats::version_bearing_display(candidates)
}

/// The model select of a `session/new` / `session/load` response's
/// `configOptions`: `id == "model"` wins, `category == "model"` is the
/// fallback (shared by the D13 default and D14 explicit resolutions).
fn model_select(options: &[SessionConfigOption]) -> Option<&session::SessionConfigSelect> {
    let select_by = |pred: &dyn Fn(&SessionConfigOption) -> bool| {
        options.iter().find_map(|o| match &o.kind {
            SessionConfigKind::Select(s) if pred(o) => Some(s),
            _ => None,
        })
    };
    select_by(&|o| o.id.0.as_ref() == "model")
        .or_else(|| select_by(&|o| matches!(o.category, Some(SessionConfigOptionCategory::Model))))
}

/// Discover the provider's reasoning-effort selector in a session-open or
/// model-change response's `configOptions` (PROTOCOL §5.5): the first
/// SELECT whose `category` is `thought_level`. Adapters pick their own ids
/// (`effort` for claude-agent-acp, `reasoning_effort` for codex-acp), so the
/// category is the only portable key; the discovered id is what the
/// subsequent `session/set_config_option` must carry. `None` when the
/// provider advertises no such option (every non-supporting provider, which
/// then silently ignores the session's `reasoningEffort`).
pub(crate) fn discover_thought_level(
    config_options: Option<&[SessionConfigOption]>,
) -> Option<ThoughtLevelOption> {
    let (option, select) = config_options?.iter().find_map(|o| match &o.kind {
        SessionConfigKind::Select(s)
            if matches!(o.category, Some(SessionConfigOptionCategory::ThoughtLevel)) =>
        {
            Some((o, s))
        }
        _ => None,
    })?;
    let values = match &select.options {
        SessionConfigSelectOptions::Ungrouped(opts) => {
            opts.iter().map(|e| e.value.0.to_string()).collect()
        }
        SessionConfigSelectOptions::Grouped(groups) => groups
            .iter()
            .flat_map(|g| g.options.iter())
            .map(|e| e.value.0.to_string())
            .collect(),
        _ => Vec::new(),
    };
    Some(ThoughtLevelOption {
        config_id: option.id.0.to_string(),
        initial_value: select.current_value.0.to_string(),
        current_value: select.current_value.0.to_string(),
        values,
    })
}

/// Find a select's option entry by `value`, looking through groups when the
/// options are grouped.
fn select_entry<'a>(
    select: &'a session::SessionConfigSelect,
    value: &str,
) -> Option<&'a session::SessionConfigSelectOption> {
    match &select.options {
        SessionConfigSelectOptions::Ungrouped(opts) => {
            opts.iter().find(|e| e.value.0.as_ref() == value)
        }
        SessionConfigSelectOptions::Grouped(groups) => groups
            .iter()
            .flat_map(|g| g.options.iter())
            .find(|e| e.value.0.as_ref() == value),
        _ => None,
    }
}

/// Build provider-specific `_meta` for `session/new` and `session/load` from the
/// assembled system prompt (§18.1), the agent's name (task-derived for
/// delegated agents; may be user-assigned or renamed), and the session
/// specialist's resolved orchestrator role (§18.4). Returns
/// `None` for providers that do not use `_meta` injection (auggie, droid,
/// opencode, cortex, pi, grok, mock use other mechanisms).
/// Provider-specific shapes:
/// - claude-code: `{ "claudeCode": { "options": { "disallowedTools": [...] } }, "systemPrompt": "<prompt>"? }`
///   (disallowedTools always present; systemPrompt present only when non-blank
///   prompt). `disallowedTools` carries `Task` for every agent (native-subagent
///   denial) plus, for orchestrator-role agents, the SDK's built-in file-write
///   tools ([`intent_acp::CLAUDE_CODE_ORCHESTRATOR_DISALLOWED_TOOLS`]) — bare
///   names remove the tool from the model's context entirely. Merge behavior
///   verified against the pinned adapter 0.66.0: `createSession` (shared by
///   `session/new` and `session/load`) spread-merges user-provided entries with
///   its own additions — `[...(userProvidedOptions?.disallowedTools || []),
///   ...internal]` — rather than overwriting them (the drop-user-entries
///   regression tracked upstream in claude-agent-acp #294/#334 is fixed there);
///   re-verify on adapter bumps.
///   A string `systemPrompt` fully REPLACES the `claude_code` preset
///   prompt (verified against adapter 0.66.0: a string `_meta.systemPrompt` is
///   passed to the SDK as-is, and SDK 0.3.220 treats a string as a custom
///   prompt) — the model sees only our assembled prompt, with none of the
///   preset's tool-usage/dynamic sections that previously diluted it via the
///   `{ append, excludeDynamicSections }` object shape.
/// - codex: `{ "sessionTitle": "<agent name>" }?` (present only when a non-blank
///   `session_title` is supplied — monorepo#3151; older adapters ignore the
///   unknown field). The system prompt stays on the first-turn prepend fallback
///   because the pinned codex-acp adapter (1.9.0) ignores
///   `_meta.developerInstructions` (#479) — it is never moved into `_meta`.
/// - antigravity: `{ "antigravity": { "eagerMcpServers": ["workspace-mcp"], "systemPrompt"?: { "append": "<prompt>" } } }`.
///   `eagerMcpServers` rides both `session/new` and `session/load` so `agy 1.5.26+`
///   loads `workspace-mcp` eagerly instead of deferring it behind `call_mcp_tool`
///   (older `agy` builds ignore unknown keys). `systemPrompt.append` rides
///   `session/new` only (non-blank prompt): agy 1.5.6+ advertises
///   `agentCapabilities._meta.antigravity.systemPrompt.append`, adds the text
///   to its own system prompt, and keeps it on `session/load`, so a resume
///   does not resend it.
///
/// `session_title` is `Some` exactly on `session/new`.
fn build_session_meta(
    provider_id: &str,
    system_prompt: Option<&str>,
    session_title: Option<&str>,
    is_orchestrator: bool,
) -> Option<Meta> {
    match provider_id {
        "claude-code" => {
            let mut meta = Meta::new();

            // Native tool denylist: `Task` always (agents must delegate via
            // the workspace `ws.agent.*` surface, not provider-native
            // subagents); orchestrators additionally lose the SDK's built-in
            // file-write tools — the same resolved role decision that gates
            // the spawn-time CLI-side denylist (`get_tools_to_remove`, §18.4).
            let mut disallowed = vec!["Task"];
            if is_orchestrator {
                disallowed.extend_from_slice(intent_acp::CLAUDE_CODE_ORCHESTRATOR_DISALLOWED_TOOLS);
            }
            meta.insert(
                "claudeCode".to_string(),
                serde_json::json!({
                    "options": {
                        "disallowedTools": disallowed
                    }
                }),
            );

            // Add systemPrompt as a plain string if a non-blank prompt exists:
            // the string shape fully replaces the claude_code preset prompt so
            // the model sees only our assembled instructions.
            if let Some(prompt) = system_prompt {
                let prompt = prompt.trim();
                if !prompt.is_empty() {
                    meta.insert(
                        "systemPrompt".to_string(),
                        Value::String(prompt.to_string()),
                    );
                }
            }

            Some(meta)
        }
        "codex" => {
            // Title the durable Codex thread out of band so it stops deriving
            // its title from the prepended system prompt (monorepo#3151).
            let title = session_title.map(str::trim).filter(|t| !t.is_empty())?;
            let mut meta = Meta::new();
            meta.insert("sessionTitle".to_string(), Value::String(title.to_string()));
            Some(meta)
        }
        "antigravity" => {
            let mut antigravity = serde_json::Map::new();
            antigravity.insert(
                "eagerMcpServers".to_string(),
                serde_json::json!([intent_acp::WORKSPACE_MCP_SERVER_NAME]),
            );
            if session_title.is_some() {
                if let Some(prompt) = system_prompt.map(str::trim).filter(|p| !p.is_empty()) {
                    antigravity.insert(
                        "systemPrompt".to_string(),
                        serde_json::json!({ "append": prompt }),
                    );
                }
            }
            let mut meta = Meta::new();
            meta.insert("antigravity".to_string(), Value::Object(antigravity));
            Some(meta)
        }
        _ => None,
    }
}

pub(crate) struct LocalPromptInput<'a> {
    pub(crate) connection: &'a Connection,
    pub(crate) captured: Option<crate::agent_manager::RepositoryPromptInput>,
    pub(crate) required: Option<Box<crate::repository_read_source::MonitorPromptAdmission>>,
}

impl Services {
    /// The turn's Markdown image dimension probe context (§7.1 text block
    /// `media`): the workspace root (or the agent's sandbox path, `CoW`
    /// containment) plus the assets root, resolved ONCE per turn so the
    /// per-chunk probe does no store reads.
    /// Whether the agent runs on the Cursor provider (one store read per
    /// turn); gates Cursor's tool-naming pass.
    async fn is_cursor_session(&self, agent_id: &AgentId) -> bool {
        self.store
            .get_agent_session_without_messages(agent_id)
            .await
            .ok()
            .and_then(|session| session.provider)
            .is_some_and(|p| intent_providers::base_provider_id(&p) == "cursor")
    }

    async fn image_probe_context(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
    ) -> ProbeContext {
        ProbeContext {
            workspace_id: workspace_id.0.clone(),
            workspace_root: file_ops::resolve_root(
                &self.store,
                workspace_id,
                Some(agent_id),
                self.chief_cwd_root.as_deref(),
            )
            .await,
            assets_root: self.assets_root.clone(),
            asset_blobs: Some(self.asset_blobs()),
            attachment_blobs: Some(self.attachment_blobs()),
            store: Some(self.store.clone()),
        }
    }

    /// Begin a live-turn slot for `agent_id` (CS-0 D5): seed it with the freshly
    /// minted assistant `message_id` and no blocks yet, returning a
    /// [`LiveTurnGuard`] that clears the slot on drop (abort-safe). The slot is
    /// refreshed by [`update_live_turn`](Self::update_live_turn) as content streams.
    pub(crate) fn begin_live_turn(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        started_at: &str,
    ) -> LiveTurnGuard<'_> {
        let slot = self.insert_live_turn(agent_id, message_id, Vec::new(), true, started_at);
        LiveTurnGuard {
            live_turns: &self.live_turns,
            agent_id: agent_id.clone(),
            slot,
        }
    }

    /// Set/replace an agent's live-turn slot. The streaming path drives this via
    /// [`update_live_turn`](Self::update_live_turn); it is also a test seam for
    /// simulating a mid-turn snapshot without spinning up a real ACP turn.
    /// Marks the final text block as OPEN (mid-stream) — the common case; use
    /// [`set_live_turn_closed_final_block`](Self::set_live_turn_closed_final_block)
    /// to simulate a snapshot whose final text block was closed by a non-text
    /// block boundary.
    pub fn set_live_turn(&self, agent_id: &AgentId, message_id: &str, blocks: Vec<Value>) {
        self.replace_or_insert_live_turn(agent_id, message_id, blocks, true, &now_iso());
    }

    /// Test seam: [`set_live_turn`](Self::set_live_turn) with the final text
    /// block marked CLOSED (e.g. flushed by a tool call, no new text since) —
    /// the live preview derivation must not clip it.
    #[cfg(test)]
    pub(crate) fn set_live_turn_closed_final_block(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        blocks: Vec<Value>,
    ) {
        self.replace_or_insert_live_turn(agent_id, message_id, blocks, false, &now_iso());
    }

    fn build_live_turn(
        message_id: &str,
        blocks: Vec<Value>,
        final_text_block_open: bool,
        started_at: &str,
    ) -> LiveTurn {
        let has_unresolved_tool = crate::agent_ops::has_unresolved_tool_use(&blocks);
        let closed_blocks: Vec<Arc<Value>> = blocks.into_iter().map(Arc::new).collect();
        LiveTurn {
            message_id: message_id.to_string(),
            closed_blocks,
            pending_text: String::new(),
            pending_thought: false,
            pending_media: None,
            has_unresolved_tool,
            blocks_epoch: 0,
            text_epoch: 0,
            pending_media_rev: 0,
            final_text_block_open,
            started_at: started_at.to_string(),
            last_activity_at: now_iso(),
            last_activity_emit: None,
            flush_pending: false,
            flush_failed: false,
            pending_prefix: None,
            tool_tally: ToolTallyCell::default(),
            held_text: None,
        }
    }

    fn insert_live_turn(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        blocks: Vec<Value>,
        final_text_block_open: bool,
        started_at: &str,
    ) -> LiveTurnSlot {
        let slot = Arc::new(Mutex::new(Self::build_live_turn(
            message_id,
            blocks,
            final_text_block_open,
            started_at,
        )));
        let prev = self
            .live_turns
            .write()
            .ok()
            .and_then(|mut slots| slots.insert(agent_id.clone(), Arc::clone(&slot)));
        drop(prev);
        slot
    }

    fn replace_or_insert_live_turn(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        blocks: Vec<Value>,
        final_text_block_open: bool,
        started_at: &str,
    ) {
        let next = Self::build_live_turn(message_id, blocks, final_text_block_open, started_at);
        let displaced = if let Ok(mut slots) = self.live_turns.write() {
            if let Some(existing) = slots.get(agent_id) {
                existing
                    .lock()
                    .ok()
                    .map(|mut live| std::mem::replace(&mut *live, next))
            } else {
                slots.insert(agent_id.clone(), Arc::new(Mutex::new(next)));
                None
            }
        } else {
            None
        };
        drop(displaced);
    }

    fn live_turn_slot(&self, agent_id: &AgentId) -> Option<LiveTurnSlot> {
        self.live_turns.read().ok()?.get(agent_id).cloned()
    }

    fn resolve_live_turn_slot(
        &self,
        agent_id: &AgentId,
        transcript: &Transcript,
    ) -> Option<LiveTurnSlot> {
        if let Some(slot) = transcript.live_slot() {
            return Some(Arc::clone(slot));
        }
        self.live_turn_slot(agent_id)
    }

    /// Incrementally refresh the agent's live-turn slot from `transcript`
    /// without touching the outer `live_turns` map lock when `transcript` holds
    /// its direct slot handle. Optionally evaluates the per-agent
    /// `agent:stream:activity` throttle under the same single lock acquisition.
    /// Drops all displaced allocations outside the mutex.
    fn sync_live_turn(
        &self,
        agent_id: &AgentId,
        transcript: &mut Transcript,
        check_activity: bool,
    ) -> bool {
        let Some(slot) = self.resolve_live_turn_slot(agent_id, transcript) else {
            transcript.clear_dirty_blocks();
            return false;
        };
        let now_stamp = now_iso();
        let (emit_activity, dropped) = {
            let Ok(mut live) = slot.lock() else {
                return false;
            };
            live.sync_from_transcript(transcript, now_stamp, check_activity)
        };
        drop(dropped);
        emit_activity
    }

    /// Refresh the agent's live-turn blocks from the current [`Transcript`] and
    /// stamp the slot's `last_activity_at` (STAB-125). No-op if no slot is open.
    fn update_live_turn(&self, agent_id: &AgentId, transcript: &mut Transcript) {
        let _ = self.sync_live_turn(agent_id, transcript, false);
    }

    /// Clear an agent's live-turn slot unconditionally — the interrupt flush's
    /// own release (it owns the pin it clears) and the test seam. The
    /// [`LiveTurnGuard`] also clears on drop for the interrupt/abort path.
    pub fn clear_live_turn(&self, agent_id: &AgentId) {
        let removed = self
            .live_turns
            .write()
            .ok()
            .and_then(|mut slots| slots.remove(agent_id));
        drop(removed);
    }

    /// Record the latest context-window occupancy reported by an ACP
    /// `usage_update` for `agent_id` (intent-hq/intent#3797): latest-wins,
    /// never folded into token tallies, and written through to the store so
    /// it survives a restart (intent-hq/intent#10787).
    pub(crate) async fn record_context_usage(&self, agent_id: &AgentId, used: u64, size: u64) {
        let row = {
            let Ok(mut states) = self.context_usages.lock() else {
                return;
            };
            let state = states.entry(agent_id.clone()).or_default();
            state.usage = Some(ContextUsage {
                used,
                size,
                updated_at: now_iso(),
                cache_expires_at: None,
                cache_lifetime_ms: None,
            });
            context_state_row(agent_id, state)
        };
        self.persist_context_state(row).await;
        self.note_compaction_usage(agent_id, used).await;
        self.publish_context_state(agent_id).await;
    }

    /// Record whether the agent's adapter advertised a `compact` command in
    /// its latest ACP `available_commands_update` (intent-hq/intent#10787).
    /// Writes only on a change.
    pub(crate) async fn record_compact_command(&self, agent_id: &AgentId, compactable: bool) {
        let row = {
            let Ok(mut states) = self.context_usages.lock() else {
                return;
            };
            let state = states.entry(agent_id.clone()).or_default();
            if state.compactable == compactable {
                return;
            }
            state.compactable = compactable;
            context_state_row(agent_id, state)
        };
        self.persist_context_state(row).await;
        self.publish_context_state(agent_id).await;
    }

    async fn persist_context_state(&self, row: intent_store::AgentContextUsageRow) {
        if let Err(e) = self.store.upsert_agent_context_usage(&row).await {
            tracing::debug!(agent = %row.agent_id, error = %e, "persist context usage failed");
        }
    }

    /// Load every persisted context state into the registry (daemon
    /// startup). Returns the number of agents loaded.
    ///
    /// # Errors
    ///
    /// Returns the store error when the read fails.
    pub async fn hydrate_context_usages(&self) -> Result<usize> {
        let rows = self.store.list_agent_context_usages().await?;
        let count = rows.len();
        if let Ok(mut states) = self.context_usages.lock() {
            for row in rows {
                states.insert(
                    row.agent_id,
                    AgentContextState {
                        usage: row.usage.map(|u| ContextUsage {
                            used: u.used,
                            size: u.size,
                            updated_at: u.updated_at,
                            cache_expires_at: None,
                            cache_lifetime_ms: None,
                        }),
                        compactable: row.compactable,
                        ..AgentContextState::default()
                    },
                );
            }
        }
        Ok(count)
    }

    /// The latest recorded context-window occupancy for `agent_id`, without
    /// the cache expiry (see [`with_cache_expiry`]), or `None` when no
    /// report exists. Read by the `AgentLite` service projection overlay.
    pub(crate) fn context_usage_for(&self, agent_id: &AgentId) -> Option<ContextUsage> {
        self.context_usages
            .lock()
            .ok()
            .and_then(|states| states.get(agent_id).and_then(|s| s.usage.clone()))
    }

    /// Whether the agent's adapter advertised a `compact` command.
    pub(crate) fn compactable_for(&self, agent_id: &AgentId) -> bool {
        self.context_usages
            .lock()
            .ok()
            .is_some_and(|states| states.get(agent_id).is_some_and(|s| s.compactable))
    }

    /// Drop an agent's in-memory context state (registry hygiene, mirrors
    /// the other per-agent in-memory maps): called on agent delete and the
    /// vanished-session cleanup sweep, whose session-row delete cascades the
    /// persisted row.
    pub(crate) fn clear_context_usage(&self, agent_id: &AgentId) {
        if let Ok(mut states) = self.context_usages.lock() {
            states.remove(agent_id);
        }
    }

    /// Drop an agent's context state, in memory and in the store: a session
    /// recreate that starts a fresh provider context (intent-hq/intent#10787).
    pub(crate) async fn reset_context_usage(&self, agent_id: &AgentId) {
        // A compaction tracked for this agent outlives the reset: its turn
        // still settles its notice row.
        let compaction = self
            .context_usages
            .lock()
            .ok()
            .and_then(|mut states| states.get_mut(agent_id).and_then(|s| s.compaction.take()));
        self.clear_context_usage(agent_id);
        if let Some(compaction) = compaction {
            if let Ok(mut states) = self.context_usages.lock() {
                states.entry(agent_id.clone()).or_default().compaction = Some(compaction);
            }
        }
        if let Err(e) = self.store.delete_agent_context_usage(agent_id).await {
            tracing::debug!(agent = %agent_id, error = %e, "clear persisted context usage failed");
        }
        self.publish_context_state(agent_id).await;
    }

    /// Open the agent's context-emit turn window (a prompt turn starts).
    pub(crate) fn begin_context_turn(&self, agent_id: &AgentId) -> ContextTurnGuard {
        if let Ok(mut states) = self.context_usages.lock() {
            states.entry(agent_id.clone()).or_default().turn_open = true;
        }
        ContextTurnGuard {
            services: self.clone(),
            agent_id: agent_id.clone(),
        }
    }

    /// Close the window. Returns whether a held-back change must be emitted
    /// now (and marks it emitted).
    pub(crate) fn end_context_turn(&self, agent_id: &AgentId) -> bool {
        let Ok(mut states) = self.context_usages.lock() else {
            return false;
        };
        states
            .get_mut(agent_id)
            .is_some_and(|state| state.end_turn(std::time::Instant::now()))
    }

    /// Whether a context change may be emitted now: always outside a turn;
    /// inside one, once per [`CONTEXT_EMIT_INTERVAL`] (a held-back change is
    /// emitted when the turn ends). Records the emit.
    pub(crate) fn context_emit_due(&self, agent_id: &AgentId) -> bool {
        let Ok(mut states) = self.context_usages.lock() else {
            return true;
        };
        states
            .entry(agent_id.clone())
            .or_default()
            .take_emit(std::time::Instant::now())
    }

    /// Record the just-ended turn's silent tail (intent-hq/monorepo#2669) —
    /// ms of `session/update` silence between the turn's last streamed
    /// activity and the prompt resolving. One slot per agent, latest turn
    /// wins; served by `agent.diagnostics` as `lastTurnSilentTailMs`.
    /// `pub(crate)` as a test seam so in-crate tests can seed the map
    /// without driving a real turn. The map is a plain `HashMap` with no
    /// invariant to tear, so a poisoned lock recovers via `into_inner()`
    /// (matching the workspace-delete sweep in `lib.rs`).
    pub(crate) fn record_turn_silent_tail(&self, agent_id: &AgentId, silent_tail_ms: u64) {
        self.last_turn_silent_tails
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(agent_id.clone(), silent_tail_ms);
    }

    /// The recorded silent tail of the agent's most recently ended turn, if
    /// any turn ended this daemon lifetime — see
    /// [`record_turn_silent_tail`](Self::record_turn_silent_tail).
    pub(crate) fn last_turn_silent_tail(&self, agent_id: &AgentId) -> Option<u64> {
        self.last_turn_silent_tails
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(agent_id)
            .copied()
    }

    /// Drop the agent's recorded silent tail (agent delete / workspace delete
    /// teardown) so the in-memory map never leaks entries for dead agents.
    pub(crate) fn clear_turn_silent_tail(&self, agent_id: &AgentId) {
        self.last_turn_silent_tails
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(agent_id);
    }

    /// Increment and return the agent's consecutive suspected-truncation
    /// auto-redrive count (intent-hq/monorepo#2863). Called when
    /// `run_prompt_turn` decides a truncated turn is redrive-eligible; the
    /// returned count (1-based) is compared against
    /// [`MAX_CONSECUTIVE_TRUNCATION_REDRIVES`] by the caller.
    pub(crate) fn bump_truncation_redrives(&self, agent_id: &AgentId) -> u32 {
        let mut map = self
            .truncation_redrives
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let count = map.entry(agent_id.clone()).or_insert(0);
        *count += 1;
        *count
    }

    /// Clear the agent's suspected-truncation redrive counter
    /// (intent-hq/monorepo#2863) — called on any turn resolution WITHOUT the
    /// truncation suspicion (the stall episode ended: the agent made real
    /// progress or failed through a different path) and on agent/workspace
    /// delete teardown so the map never leaks entries for dead agents.
    pub(crate) fn clear_truncation_redrives(&self, agent_id: &AgentId) {
        self.truncation_redrives
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(agent_id);
    }

    /// Arm the one-shot truncation auto-redrive handoff flag
    /// (intent-hq/monorepo#2863): set by `run_prompt_turn` when it suppresses
    /// the terminal `agent:idle` for a redrive-eligible truncated turn, taken
    /// by the turn worker right after `run_turn` returns to inject the nudge
    /// turn. Same stash/take shape as the pending-terminal-error handoff
    /// (monorepo#2050).
    pub(crate) fn arm_truncation_redrive(&self, agent_id: &AgentId) {
        self.pending_truncation_redrive
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(agent_id.clone());
    }

    /// Take (and clear) the truncation auto-redrive handoff flag for
    /// `agent_id` — see [`arm_truncation_redrive`](Self::arm_truncation_redrive).
    /// Worker-abort paths (stop/interrupt/retry/delete) also route here to
    /// discard a stale flag: an orphaned arm from an aborted turn must not
    /// redrive a later, unrelated turn.
    pub(crate) fn take_truncation_redrive(&self, agent_id: &AgentId) -> bool {
        self.pending_truncation_redrive
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(agent_id)
    }

    /// The provider background jobs `agent_id` leaves running at turn end
    /// with nothing set to wake it, with their worker generation. `None`
    /// unless the agent is delegated, has not reported, its task (if any) is
    /// still open, and it has no wait that wakes it
    /// ([`WaitPolicy::BackgroundJobReminder`](crate::waiting_reasons::WaitPolicy)).
    /// Store failures fail closed (`None`): a reminder is a turn the agent
    /// did not ask for.
    pub(crate) async fn unwatched_background_jobs(
        &self,
        agent_id: &AgentId,
    ) -> Option<(String, Vec<crate::agent_workers::RunningWorker>)> {
        use crate::waiting_reasons::{WaitPolicy, WaitingProbe};
        let (generation, jobs) = self.agent_workers().running_workers(agent_id)?;
        if jobs.is_empty() {
            return None;
        }
        let session = self.store.get_agent_session_summary(agent_id).await.ok()?;
        if session.parent_agent_id.is_none()
            || session
                .completion_report
                .as_deref()
                .is_some_and(|r| !r.is_empty())
        {
            return None;
        }
        if let Some(task_note_id) = session.task_note_id.as_ref() {
            let note = self
                .store
                .get_note(&session.workspace_id, task_note_id)
                .await
                .ok()?;
            if note.metadata.task.as_ref().is_some_and(|t| {
                matches!(
                    t.status,
                    intent_core::TaskStatus::Complete
                        | intent_core::TaskStatus::Cancelled
                        | intent_core::TaskStatus::ReviewRequired
                )
            }) {
                return None;
            }
        }
        if self
            .agent_waiting_reasons(
                WaitingProbe::session(&session),
                WaitPolicy::BackgroundJobReminder,
            )
            .await
            .is_waiting()
        {
            return None;
        }
        Some((generation, jobs))
    }

    /// Arm the reminder turn for `jobs` when any of them was not reminded
    /// before; `false` when every job already was (each job is reminded
    /// once) or `reminder_turn` (the turn ending is itself a reminder turn:
    /// an agent that answers a reminder by starting another job is not
    /// reminded again). Jobs that stopped running are forgotten.
    pub(crate) fn arm_background_job_reminder(
        &self,
        agent_id: &AgentId,
        generation: &str,
        jobs: &[crate::agent_workers::RunningWorker],
        reminder_turn: bool,
    ) -> bool {
        let keys: HashSet<String> = jobs
            .iter()
            .map(|j| format!("{generation}/{}", j.async_task_id))
            .collect();
        let mut map = self
            .background_job_reminders
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = map.entry(agent_id.clone()).or_default();
        state.reminded.retain(|k| keys.contains(k));
        if reminder_turn || keys.is_subset(&state.reminded) {
            state.reminded.extend(keys);
            return false;
        }
        let labels: Vec<(&str, Option<&str>)> = jobs
            .iter()
            .map(|j| (j.async_task_id.as_str(), j.name.as_deref()))
            .collect();
        let Some(reminder) = crate::harness::latest().background_job_reminder(&labels) else {
            return false;
        };
        state.reminded.extend(keys);
        state.armed = Some(reminder);
        true
    }

    /// Take the armed reminder turn for `agent_id`, if any, and clear the
    /// reminder-turn marker. Worker-abort paths also call this to discard
    /// stale reminder state.
    pub(crate) fn take_background_job_reminder(&self, agent_id: &AgentId) -> Option<String> {
        self.background_job_reminders
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(agent_id)
            .and_then(|state| {
                state.reminder_turn = false;
                state.armed.take()
            })
    }

    /// Whether the turn now ending is a reminder turn; clears the marker, so
    /// it never outlives that turn.
    pub(crate) fn take_background_job_reminder_turn(&self, agent_id: &AgentId) -> bool {
        self.background_job_reminders
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(agent_id)
            .is_some_and(|state| std::mem::take(&mut state.reminder_turn))
    }

    /// Record that the turn worker is injecting a reminder turn: that turn's
    /// end never arms another reminder.
    pub(crate) fn mark_background_job_reminder_turn(&self, agent_id: &AgentId) {
        self.background_job_reminders
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(agent_id.clone())
            .or_default()
            .reminder_turn = true;
    }

    /// Drop a deleted agent's reminder state.
    pub(crate) fn forget_background_job_reminders(&self, agent_id: &AgentId) {
        self.background_job_reminders
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(agent_id);
    }

    /// The intent-hq/monorepo#2863 auto-redrive eligibility predicate: the
    /// agent is DELEGATED (has a parent), has an assigned task note whose
    /// status is exactly `in_progress`, and has NOT persisted a completion
    /// report (a report means the child considers the work done — the parent
    /// must receive that wake, not a redrive). Root/user-facing agents and
    /// taskless agents keep today's WARN + advisory behavior. Every store
    /// failure fails CLOSED (returns `false`) — an auto-redrive is an
    /// automatic turn on the user's behalf, so uncertainty must fall through
    /// to the observable idle path, never spin a turn on stale state.
    pub(crate) async fn truncation_redrive_eligible(&self, agent_id: &AgentId) -> bool {
        let Ok(session) = self.store.get_agent_session_summary(agent_id).await else {
            return false;
        };
        if session.parent_agent_id.is_none() {
            return false;
        }
        if session
            .completion_report
            .as_deref()
            .is_some_and(|r| !r.is_empty())
        {
            return false;
        }
        let Some(task_note_id) = session.task_note_id.as_ref() else {
            return false;
        };
        let Ok(note) = self
            .store
            .get_note(&session.workspace_id, task_note_id)
            .await
        else {
            return false;
        };
        matches!(
            note.metadata.task.as_ref().map(|t| t.status),
            Some(intent_core::TaskStatus::InProgress)
        )
    }

    /// Clear an agent's live-turn slot at a NORMAL turn end, leaving a pinned
    /// slot alone — the same rule [`LiveTurnGuard::drop`] applies, for the same
    /// reason: a pinned slot belongs to the teardown flush that is about to
    /// persist it.
    ///
    /// Without this the pin's invariant had a hole (monorepo#2110 review): a
    /// turn completing normally in the pin→flush gap unpublished the slot, and
    /// because `run_prompt_turn` persists an assistant row only for a turn that
    /// produced blocks, a ZERO-OUTPUT completion left nothing at all behind —
    /// no durable row and no slot. The teardown flush then had no content to
    /// record, costing the interruption both its marker row and (via
    /// `had_output`) the zero-output stop-redelivery arm. Holding the pinned
    /// slot means the flush always sees the turn as it really ended: empty
    /// blocks flush as the marker row, and a completion that DID persist a full
    /// row is absorbed by the flush's `agent_message.id` UNIQUE collision path.
    pub(crate) fn clear_unpinned_live_turn(&self, agent_id: &AgentId) {
        let removed = self.live_turns.write().ok().and_then(|mut slots| {
            let pinned = slots
                .get(agent_id)
                .is_some_and(|slot| slot.lock().is_ok_and(|s| s.flush_pending));
            if pinned {
                return None;
            }
            slots.remove(agent_id)
        });
        drop(removed);
    }

    /// Clear an agent's live-turn slot at a new turn's CLAIM (monorepo#2138),
    /// leaving alone only a slot whose owning flush is still in flight.
    ///
    /// A slot can outlive its turn — a flush that hit a genuine store error
    /// keeps it as the only copy of the content — and if it survives into the
    /// next turn, the window between the claim and that turn's
    /// [`begin_live_turn`](Self::begin_live_turn) serves the PREVIOUS turn's
    /// content as `isStreaming: true`. Clearing it with the claim closes that.
    ///
    /// The exception is narrower than [`clear_unpinned_live_turn`]'s: an
    /// in-flight teardown flush owns its pinned slot and re-reads it at flush
    /// time (monorepo#2110), so clearing it under that flush would silently drop
    /// the content AND make the flush read the slot as vanished — which it
    /// interprets as "the worker already persisted the full row". `interrupt_inner`
    /// pins without a busy claim (a stop against an IDLE agent), so that
    /// interleaving is reachable. But a flush that already gave up is NOT
    /// coming back for the slot, so an abandoned slot is cleared like any other
    /// orphan — otherwise the deliberate flush-failure keep, the very case
    /// monorepo#2104 exists to make visible, would sail into the next turn and
    /// be gilded as streaming again.
    pub(crate) fn clear_live_turn_unless_flush_in_flight(&self, agent_id: &AgentId) {
        let removed = self.live_turns.write().ok().and_then(|mut slots| {
            let in_flight = slots.get(agent_id).is_some_and(|slot| {
                slot.lock()
                    .is_ok_and(|s| s.flush_pending && !s.flush_failed)
            });
            if in_flight {
                return None;
            }
            slots.remove(agent_id)
        });
        drop(removed);
    }

    /// Record that the owning flush ran and could not persist, so the slot it
    /// deliberately kept is no longer waiting on anything — see
    /// [`LiveTurn::flush_failed`] and
    /// [`clear_live_turn_unless_flush_in_flight`](Self::clear_live_turn_unless_flush_in_flight).
    /// Leaves the pin and the content untouched.
    fn mark_live_turn_flush_failed(&self, agent_id: &AgentId) {
        if let Ok(slots) = self.live_turns.read() {
            if let Some(slot) = slots.get(agent_id) {
                if let Ok(mut live) = slot.lock() {
                    live.flush_failed = true;
                }
            }
        }
    }

    /// Leading-edge throttle gate for the external `agent:stream:activity`
    /// broadcast (PROTOCOL §7): returns `true` (and stamps the slot) when the
    /// turn's live slot has never emitted or the last emission is at least
    /// [`ACTIVITY_THROTTLE`] ago — the first activity of a turn is therefore
    /// immediate, subsequent ones are at most one per window. The state lives
    /// in the live-turn slot, so it resets when the slot clears on stream
    /// end/failure/abort. `false` with no slot open (no turn to signal for).
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "hot path folds activity throttling into sync_live_turn; tested directly"
        )
    )]
    pub(crate) fn should_emit_activity(&self, agent_id: &AgentId) -> bool {
        let Some(slot) = self.live_turn_slot(agent_id) else {
            return false;
        };
        let Ok(mut live) = slot.lock() else {
            return false;
        };
        live.check_and_stamp_activity()
    }

    /// Read an agent's in-flight turn slot, materializing `blocks: Vec<Value>`
    /// lazily **outside** the per-agent mutex.
    pub(crate) fn live_turn(&self, agent_id: &AgentId) -> Option<LiveTurnSnapshot> {
        let slot = self.live_turn_slot(agent_id)?;
        let raw = {
            let live = slot.lock().ok()?;
            live.capture_raw()
        };
        Some(raw.materialize())
    }

    /// Whether an agent currently has an open live-turn slot (O(1), zero clones).
    pub(crate) fn has_live_turn(&self, agent_id: &AgentId) -> bool {
        self.live_turns
            .read()
            .ok()
            .is_some_and(|slots| slots.contains_key(agent_id))
    }

    /// Whether an agent has an open live-turn slot and whether that slot carries
    /// any output blocks or pending text (`None` if no slot is open). Zero clones.
    pub(crate) fn live_turn_has_output(&self, agent_id: &AgentId) -> Option<bool> {
        let slot = self.live_turn_slot(agent_id)?;
        let live = slot.lock().ok()?;
        Some(live.has_output())
    }

    /// Cached O(1) unresolved-tool check for an agent's live turn without cloning
    /// any blocks.
    pub(crate) fn live_turn_has_unresolved_tool_flag(&self, agent_id: &AgentId) -> bool {
        let Some(slot) = self.live_turn_slot(agent_id) else {
            return false;
        };
        slot.lock()
            .ok()
            .is_some_and(|live| live.has_unresolved_tool)
    }

    /// Pin an agent's in-flight turn slot (monorepo#2056): the
    /// [`LiveTurnGuard`] drop that follows `worker.abort()` leaves a pinned
    /// slot published, so the partial content stays visible to `chat.subscribe`
    /// until [`flush_pinned_turn_on_interruption`](Self::flush_pinned_turn_on_interruption)
    /// makes it durable (that flush clears the slot, releasing the pin).
    /// Without the pin the content is neither published nor persisted for the
    /// width of the interrupt flush's INSERT, and a snapshot taken there drops
    /// the whole partial turn — permanently, since nothing re-publishes it.
    ///
    /// Callers are exactly the three teardown paths (keep-alive interrupt,
    /// hard stop, graceful shutdown), which pin immediately BEFORE aborting
    /// the worker and flush AFTER it. Deliberately returns no slot CONTENT
    /// (monorepo#2110): the flush re-reads the slot — which the pin guarantees
    /// is still there, against both the [`LiveTurnGuard`] drop and a normal
    /// turn end (see [`clear_unpinned_live_turn`](Self::clear_unpinned_live_turn))
    /// — so a `session/update` processed in the pin→abort gap is persisted
    /// rather than trimmed off a stale pre-abort clone. Returns whether a slot
    /// was there to pin: `false` means no turn is in flight at this instant
    /// (the flush's `None` then agrees), which is the ONE read a caller may
    /// base an "is there a turn to cut short?" decision on — an unpinned
    /// `live_turn` snapshot taken before an await can be cleared by a normal
    /// turn end in that await (intent-hq/intent#5380). Pinning is idempotent
    /// and never outlives the turn: the next turn's
    /// [`begin_live_turn`](Self::begin_live_turn) replaces the slot wholesale.
    pub(crate) fn pin_live_turn(&self, agent_id: &AgentId) -> bool {
        // Hold `outer_map.read()` while locking `inner_slot` so pinning is
        // strictly atomic against `clear_unpinned_live_turn` / `LiveTurnGuard::drop`
        // (which acquire `outer_map.write()` -> `inner_slot.lock()`).
        let Ok(slots) = self.live_turns.read() else {
            return false;
        };
        let Some(slot) = slots.get(agent_id) else {
            return false;
        };
        let Ok(mut live) = slot.lock() else {
            return false;
        };
        live.flush_pending = true;
        // A fresh pin means a fresh flush attempt is in flight, so an
        // earlier give-up no longer describes this slot: re-pinning a
        // slot a previous flush abandoned (a later teardown, e.g.
        // shutdown, reaching the same stranded content) gives it a real
        // second chance at persisting, and must not leave it looking
        // abandoned to `try_begin` in the meantime.
        live.flush_failed = false;
        true
    }

    /// Single-lock read of all fields `project_lite_with_flags_inner` needs from
    /// an agent's live turn (replaces 3 separate lock acquisitions).
    pub(crate) fn live_turn_lite_projection(
        &self,
        agent_id: &AgentId,
    ) -> Option<LiveTurnLiteProjection> {
        let slot = self.live_turn_slot(agent_id)?;
        let live = slot.lock().ok()?;
        Some(LiveTurnLiteProjection {
            has_unresolved_tool: live.has_unresolved_tool,
            last_activity_at: live.last_activity_at.clone(),
            text_blocks: live.text_blocks(),
            final_text_block_open: live.final_text_block_open,
        })
    }

    /// Extract only the target `block_id` from an in-flight live turn matching
    /// `message_id`, without cloning sibling blocks. The single matching `Value`
    /// is materialized outside the per-agent mutex.
    pub(crate) fn live_turn_message_block(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        block_id: &str,
    ) -> LiveTurnBlockLookup {
        enum MatchHit {
            Closed {
                block: Arc<Value>,
                synthetic_id: Option<String>,
                last_activity_at: String,
                is_qualified_monitor: bool,
            },
            Pending {
                message_id: String,
                index: usize,
                pending_thought: bool,
                pending_text: String,
                pending_media: Option<Arc<Value>>,
                last_activity_at: String,
                is_qualified_monitor: bool,
            },
            NotFound {
                is_qualified_monitor: bool,
            },
        }

        let Some(slot) = self.live_turn_slot(agent_id) else {
            return LiveTurnBlockLookup::NoMatchingTurn;
        };
        let hit = {
            let Ok(live) = slot.lock() else {
                return LiveTurnBlockLookup::NoMatchingTurn;
            };
            if live.message_id != message_id {
                return LiveTurnBlockLookup::NoMatchingTurn;
            }
            let is_qualified_monitor = live
                .closed_blocks
                .iter()
                .any(|b| crate::agent_ops::is_qualified_monitor_metadata(b.get("messageMetadata")));
            let anonymous_ids: HashSet<&str> = live
                .closed_blocks
                .iter()
                .filter(|b| crate::agent_ops::is_anonymous_tool_use_block(b))
                .filter_map(|b| b.get("toolCallId").and_then(Value::as_str))
                .collect();
            let mut served_index = 0usize;
            let mut found = None;
            for block in &live.closed_blocks {
                let stripped = match block.get("type").and_then(Value::as_str) {
                    Some("tool_use") => crate::agent_ops::is_anonymous_tool_use_block(block),
                    Some("tool_result") => block
                        .get("tool_use_id")
                        .and_then(Value::as_str)
                        .is_some_and(|id| anonymous_ids.contains(id)),
                    _ => false,
                };
                if stripped {
                    continue;
                }
                let persisted_id = block
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty());
                let matches = match persisted_id {
                    Some(id) => id == block_id,
                    None => {
                        block_id
                            .strip_prefix(message_id)
                            .and_then(|rest| rest.strip_prefix(':'))
                            .and_then(|idx| idx.parse::<usize>().ok())
                            == Some(served_index)
                    }
                };
                if matches {
                    found = Some(MatchHit::Closed {
                        block: Arc::clone(block),
                        synthetic_id: persisted_id
                            .is_none()
                            .then(|| format!("{message_id}:{served_index}")),
                        last_activity_at: live.last_activity_at.clone(),
                        is_qualified_monitor,
                    });
                    break;
                }
                served_index += 1;
            }
            if let Some(hit) = found {
                hit
            } else if !live.pending_text.is_empty()
                && block_id
                    .strip_prefix(message_id)
                    .and_then(|rest| rest.strip_prefix(':'))
                    .and_then(|idx| idx.parse::<usize>().ok())
                    == Some(live.closed_blocks.len())
            {
                MatchHit::Pending {
                    message_id: live.message_id.clone(),
                    index: live.closed_blocks.len(),
                    pending_thought: live.pending_thought,
                    pending_text: live.pending_text.clone(),
                    pending_media: live.pending_media.clone(),
                    last_activity_at: live.last_activity_at.clone(),
                    is_qualified_monitor,
                }
            } else {
                MatchHit::NotFound {
                    is_qualified_monitor,
                }
            }
        };

        match hit {
            MatchHit::Closed {
                block,
                synthetic_id,
                last_activity_at,
                is_qualified_monitor,
            } => {
                let mut value = (*block).clone();
                if let Some(id) = synthetic_id {
                    if let Some(obj) = value.as_object_mut() {
                        obj.insert("id".to_string(), Value::String(id));
                    }
                }
                LiveTurnBlockLookup::Found {
                    block: value,
                    last_activity_at,
                    is_qualified_monitor,
                }
            }
            MatchHit::Pending {
                message_id,
                index,
                pending_thought,
                pending_text,
                pending_media,
                last_activity_at,
                is_qualified_monitor,
            } => LiveTurnBlockLookup::Found {
                block: build_pending_block(
                    &message_id,
                    index,
                    pending_thought,
                    pending_text,
                    pending_media.as_deref(),
                ),
                last_activity_at,
                is_qualified_monitor,
            },
            MatchHit::NotFound {
                is_qualified_monitor,
            } => LiveTurnBlockLookup::BlockNotFound {
                is_qualified_monitor,
            },
        }
    }

    /// Read just the live-turn slot's `last_activity_at` stamp (STAB-125)
    /// without cloning the streamed blocks — the liveness reads
    /// (`agent.get`/`agent.list`/`agent.getConversation`/snapshot overlay) poll
    /// this while a potentially large response is mid-stream.
    pub(crate) fn live_turn_activity_at(&self, agent_id: &AgentId) -> Option<String> {
        let slot = self.live_turn_slot(agent_id)?;
        let live = slot.lock().ok()?;
        Some(live.last_activity_at.clone())
    }

    /// Flush the CURRENT content of an agent's pinned live-turn slot — the
    /// teardown paths' entry point into
    /// [`flush_partial_turn_on_interruption`](Self::flush_partial_turn_on_interruption).
    ///
    /// The slot is re-read HERE, after `worker.abort()`, rather than taken from
    /// the clone [`pin_live_turn`](Self::pin_live_turn) used to hold
    /// (monorepo#2110). The abort does not stop the notification already being
    /// routed, so a `session/update` processed between the pin and the worker's
    /// cancellation used to be trimmed out of the durable row — after it had
    /// already been broadcast to every subscriber, leaving the transcript short
    /// of what clients saw stream. The pin is what makes re-reading safe: a
    /// pinned slot survives the [`LiveTurnGuard`] drop, so it is still there to
    /// read.
    ///
    /// `None` means nothing was pinned — no turn in flight. A pinned slot
    /// cannot vanish before this flush ([`LiveTurnGuard::drop`] and the normal
    /// turn-end clear both leave it to the flush that owns it), and the
    /// `flush_pending` filter below keeps this flush off a slot it does NOT
    /// own: the next turn's [`begin_live_turn`](Self::begin_live_turn) landing
    /// in the pin→flush window replaces the slot wholesale (unpinned), and
    /// persisting THAT content here would record a live turn as interrupted
    /// under its freshly minted id — poisoning the id the worker's own append
    /// still needs.
    pub(crate) async fn flush_pinned_turn_on_interruption(
        &self,
        agent_id: &AgentId,
        reason: InterruptReason,
        interrupted_by: Option<&InterruptedBy>,
    ) -> Option<FlushedTurn> {
        let mut live = self.live_turn(agent_id).filter(|live| live.flush_pending)?;
        live.append_held_text();
        // Derived before the flush consumes the blocks; `text_block_strings`
        // copies only the text, leaving mid-turn tool payloads uncloned.
        let had_output = !live.blocks.is_empty();
        let block_count = live.blocks.len();
        let text_blocks = text_block_strings(&live.blocks);
        let outcome = self
            .flush_partial_turn_on_interruption(agent_id, live, reason, interrupted_by, true)
            .await;
        Some(FlushedTurn {
            outcome,
            had_output,
            block_count,
            text_blocks,
        })
    }

    /// Best-effort flush of an agent's partial in-flight assistant content at
    /// interruption-capture time (graceful shutdown, INT-41 follow-up): persist
    /// the caller-captured live-turn snapshot as a normal `assistant` row tagged
    /// `metadata.interrupted = true` + `stopReason = "interrupted"` (the
    /// terminal-message convention the FE stopped-indicator keys off; `status`
    /// is kept as a redundant tag) so the transcript keeps the streamed-so-far
    /// output across the restart. Reuses the turn's minted `message_id` (CS-0
    /// D1) so persisted block ids `{messageId}:{index}` match what streamed.
    /// The teardown paths reach this through
    /// [`flush_pinned_turn_on_interruption`](Self::flush_pinned_turn_on_interruption),
    /// which supplies the pinned slot's content as of flush time; the suspend
    /// enrollment path (which owns the turn and has no worker to abort) passes
    /// its content directly. The teardown convention is pin BEFORE aborting the
    /// turn worker, flush AFTER the abort so the worker cannot race the append;
    /// the pin keeps the slot published across that gap (monorepo#2056) and this
    /// flush owns releasing it. If the worker already persisted the full turn,
    /// the append collides on the UNIQUE id and is logged at debug (benign —
    /// the full row won; the stale slot, if any, is cleared). Errors are logged
    /// and swallowed: this must never block shutdown or the `interrupted_agent`
    /// row insert. On a genuine store error the slot is deliberately KEPT (pin
    /// and all) as the only remaining copy of the content.
    ///
    /// The row also carries a machine-readable `interruptReason` (plus
    /// `interruptedBy` sender attribution for message preemption) so the FE
    /// can render a reason-specific Stopped indicator that survives reloads —
    /// see [`InterruptReason`] for the enum ↔ wire-string mapping.
    ///
    /// Empty-blocks slots (turn started, nothing streamed yet) persist too:
    /// EVERY interruption durably records an interrupted assistant row —
    /// empty blocks allowed — so the FE always has a row to anchor the
    /// indicator on, even when the turn produced zero output. (This
    /// supersedes the STAB-114 phantom-row-free zero-output preemption; the
    /// combined-delivery re-queue check in `preempt_busy_turn` excludes the
    /// row this flush appends.)
    ///
    /// Returns an [`InterruptFlushOutcome`]: `Appended` (this flush persisted
    /// the interrupted row) so the interrupt path can carry `messageId` on the
    /// terminal `agent:stream:end`; on the UNIQUE collision either
    /// `AlreadyPersisted` (the worker's full row won, so the turn actually
    /// completed — that path closes the stream as a normal completion) or
    /// `AlreadyInterrupted` (a concurrent interrupt flush's row won — that
    /// path mirrors the row's interrupted metadata); or `Failed`.
    /// `owns_slot` says whose slot this flush may release: the teardown flush
    /// owns the pin it is flushing and clears unconditionally; the suspend
    /// enrollment flushes caller-held content and must NOT release a pin a
    /// concurrent teardown holds on the agent's slot — clearing it would cost
    /// that teardown's flush the true `had_output` (the same monorepo#2110
    /// zero-output flip, resurfacing through this side door).
    pub(crate) async fn flush_partial_turn_on_interruption(
        &self,
        agent_id: &AgentId,
        live: LiveTurnSnapshot,
        reason: InterruptReason,
        interrupted_by: Option<&InterruptedBy>,
        owns_slot: bool,
    ) -> InterruptFlushOutcome {
        let mut live = live;
        // A steer split that was storing its closed row when the turn was
        // stopped: store that row first, so the interrupted row follows it.
        // If it cannot be stored, stop here and keep the slot (prefix and
        // all) as the only copy, like any failed flush.
        if let Some(prefix) = live.pending_prefix.take() {
            if !self.store_split_prefix(agent_id, prefix).await {
                if owns_slot {
                    self.mark_live_turn_flush_failed(agent_id);
                }
                return InterruptFlushOutcome::Failed;
            }
        }
        let block_count = live.blocks.len();
        let tool_tally = live.tool_tally.clone();
        // A partial tail can already carry proposal blocks (the interrupt
        // landed after the propose tool call): capture their ids BEFORE the
        // blocks move into the persisted row, so the flushed row feeds the
        // same stored-on-write pending-proposals recording as a normal turn
        // end (PROTOCOL §5.5).
        let proposal_ids = crate::tool_block::proposal_ids_in(&live.blocks);
        let ended_at = now_iso();
        let mut metadata = turn_timing_metadata(&live.started_at, &ended_at);
        metadata["interrupted"] = json!(true);
        metadata["stopReason"] = json!("interrupted");
        metadata["status"] = json!("interrupted");
        metadata["interruptReason"] = json!(reason.as_str());
        // `interruptedBy` is defined ONLY for message preemption (wire
        // contract): the reason gate keeps a misusing caller from leaking
        // attribution onto other interruption reasons.
        if reason == InterruptReason::PreemptedByMessage {
            if let Some(by) = interrupted_by {
                metadata["interruptedBy"] = by.to_json();
            }
        }
        if !live.blocks.is_empty() && reason != InterruptReason::DaemonShutdown {
            if let Ok(session) = self.store.get_agent_session_summary(agent_id).await {
                self.rewrite_remote_artifact_links_in_blocks(
                    &session.workspace_id,
                    agent_id,
                    &mut live.blocks,
                )
                .await;
            }
        }
        // Prestaged variant (0109, intent-hq/intent#3884 part 2): a flushed
        // partial turn can already carry mid-turn placeholder blocks whose
        // heavy bodies sit staged in `agent_message_payload` under this
        // message id — adopt those rows (and reconcile stale ones) instead of
        // treating the placeholders as the full content.
        match self
            .store
            .append_agent_message_prestaged(
                agent_id,
                &live.message_id,
                "assistant",
                &Value::Array(live.blocks),
                Some(&metadata),
                &ended_at,
            )
            .await
        {
            Ok(message) => {
                trace_stream_lifecycle(
                    Some(live.message_id.as_str()),
                    "message",
                    "assistant_persisted",
                    None,
                    block_count,
                    "interrupted",
                );
                // Best-effort: resolve workspace from the session so the
                // projection cache drops without requiring the caller to pass
                // workspace_id on this interrupt flush path. The same lookup
                // scopes the persisted-row event pair (§6.5) — the flushed
                // partial row is a transcript persist like any other, so
                // preview subscribers converge on its `lastToolUse` too.
                if let Ok(session) = self.store.get_agent_session_summary(agent_id).await {
                    // This flush appended the interrupted row, so the worker
                    // never reached its turn-end stats write: record the
                    // turn's terminal tool calls here (§5.36), once.
                    self.flush_tool_tally_detached(
                        agent_id,
                        &session.workspace_id,
                        tool_tally.claim(),
                    );
                    self.invalidate_agent_list_cache(&session.workspace_id);
                    self.publish_agent_message_events(
                        &session.workspace_id,
                        agent_id,
                        &message,
                        None,
                    )
                    .await;
                    // The flushed partial row is this turn's durable
                    // assistant message: record any proposal blocks it
                    // carries exactly as the normal turn-end persist would,
                    // so an interrupted turn's proposals stay discoverable.
                    if !proposal_ids.is_empty() {
                        self.record_pending_proposals(
                            &session.workspace_id,
                            agent_id,
                            &live.message_id,
                            &proposal_ids,
                        )
                        .await;
                    }
                }
                if owns_slot {
                    self.clear_live_turn(agent_id);
                } else {
                    self.clear_unpinned_live_turn(agent_id);
                }
                InterruptFlushOutcome::Appended(live.message_id)
            }
            // Only the `agent_message.id` violation means "the worker already
            // persisted the full turn under this minted id" — a `(agent_id,
            // seq)` collision is a different race and falls through to warn
            // (keeping the live-turn slot as the only copy of the content).
            Err(e)
                if e.to_string()
                    .contains("UNIQUE constraint failed: agent_message.id") =>
            {
                // The durable full row exists — drop the now-stale overlay too
                // (same ownership rule as the success arm).
                if owns_slot {
                    self.clear_live_turn(agent_id);
                } else {
                    self.clear_unpinned_live_turn(agent_id);
                }
                // The collision alone does not say WHO won: the worker's
                // normal turn-end append (a completed turn) or another
                // interrupt flush racing this one (the suspend enrollment
                // flushing caller-held content while a teardown holds the
                // pin). Only the durable row's own metadata tells them apart,
                // and the terminal emit must not call an interrupted row a
                // completion — re-read it. An unreadable row is reported as
                // interrupted (metadata `Null`): the conservative shape, and
                // the one this path always emitted before the split.
                let durable_metadata = match self
                    .store
                    .get_agent_message_by_id(agent_id, &live.message_id)
                    .await
                {
                    Ok(Some(row)) => Some(row.metadata.unwrap_or(Value::Null)),
                    Ok(None) => None,
                    Err(read_err) => {
                        tracing::warn!(
                            agent = %agent_id,
                            error = %read_err,
                            "interrupt flush collided with a durable row that could not be re-read"
                        );
                        None
                    }
                };
                let row_interrupted = durable_metadata
                    .as_ref()
                    .is_none_or(|m| m.get("interrupted").and_then(Value::as_bool) == Some(true));
                if row_interrupted {
                    tracing::debug!(
                        agent = %agent_id,
                        error = %e,
                        "partial flush skipped: a concurrent interrupt flush already persisted this turn's row"
                    );
                    InterruptFlushOutcome::AlreadyInterrupted {
                        message_id: live.message_id,
                        metadata: durable_metadata.unwrap_or(Value::Null),
                    }
                } else {
                    tracing::debug!(
                        agent = %agent_id,
                        error = %e,
                        "partial flush skipped: worker already persisted the full turn under this id"
                    );
                    InterruptFlushOutcome::AlreadyPersisted(live.message_id)
                }
            }
            Err(e) => {
                tracing::warn!(
                    agent = %agent_id,
                    error = %e,
                    "failed to flush partial in-flight assistant content at interruption capture"
                );
                // The slot is KEPT (pin and all) as the only copy of the
                // content, but this flush is over — nothing is coming to settle
                // it. Record that, so the one consumer that needs to tell
                // "a flush will settle this" from "no one is coming" — a new
                // turn's `try_begin` claim — can clear it rather than let it
                // outlive its turn and be gilded as streaming (monorepo#2138).
                // The pin itself stays set: `LiveTurnGuard::drop` and the normal
                // turn-end clear must still leave this content alone, and a
                // later teardown re-pins it for a second attempt. Only the
                // owning flush may say this; the suspend path (`owns_slot =
                // false`) is flushing caller-held content and must not
                // characterize a pin a concurrent teardown holds.
                if owns_slot {
                    self.mark_live_turn_flush_failed(agent_id);
                }
                InterruptFlushOutcome::Failed
            }
        }
    }

    /// Persist the effective model resolved from a session-open response's
    /// `configOptions` (D13): when the stored model is a placeholder (NULL /
    /// blank / `default` sentinel), the effective display identity (e.g.
    /// "Opus 4.8") is persisted to the separate `resolved_model` column —
    /// `agent_session.model` is NEVER rewritten (monorepo#1534: a display
    /// name is not a selectable option id, so persisting it on `model` made
    /// the FE flag it unavailable and fall back to the default, re-triggering
    /// the rewrite and a "model changed" notice on every session open). The
    /// outcome is persisted EITHER way — a `None` resolution overwrites
    /// (clears) any previously persisted display name, so a resolution from
    /// an older option list can never go stale and mis-attribute stats. The
    /// store write is guarded on `model` still equalling the pre-open stored
    /// value (`None` matches NULL), so it loses benignly to a concurrent
    /// `agent.setModel`.
    ///
    ///
    /// A NON-placeholder (explicitly selected) model takes the D14 branch
    /// instead: its display identity is resolved against the same option
    /// list via [`resolve_explicit_display_model`] and persisted to the same
    /// `resolved_model` column. In both branches the stored `model` keeps
    /// driving provider configuration (spawn flags /
    /// `session/set_config_option`) and the resolution is used ONLY for
    /// usage-stats attribution.
    ///
    /// Best-effort: failures are logged, never propagated — model resolution
    /// must not fail session open.
    async fn persist_effective_model(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        stored_model: Option<&str>,
        config_options: Option<&[SessionConfigOption]>,
    ) {
        if !usage_stats::is_placeholder_model(stored_model) {
            self.persist_resolved_display_model(
                workspace_id,
                agent_id,
                stored_model,
                config_options,
            )
            .await;
            return;
        }
        let effective = resolve_effective_model(config_options);
        match self
            .store
            .set_agent_session_resolved_model(
                workspace_id,
                agent_id,
                stored_model,
                effective.as_deref(),
            )
            .await
        {
            Ok(true) => {
                tracing::debug!(
                    agent = %agent_id,
                    resolved = %effective.as_deref().unwrap_or("<none>"),
                    "persisted effective session model from configOptions to resolved_model"
                );
            }
            Ok(false) => {} // lost to a concurrent explicit model change
            Err(e) => {
                tracing::warn!(agent = %agent_id, error = %e, "persist effective session model failed");
            }
        }
    }

    /// Fill a session's still-unset `model` from what the provider reports at
    /// session open — the model select's `currentValue`, a selectable option
    /// id (never the D13 display name, monorepo#1534, and never the adapter's
    /// floating `"default"` alias: no concrete model is known then and the
    /// column stays NULL) — so a session created without a resolvable model
    /// (cold catalog cache, legacy row) ends up pinned to what it runs.
    /// Fill-only through [`intent_store::Store::fill_agent_session_identity_if_null`]:
    /// a value already set (or set concurrently) is never overwritten.
    /// Returns the model that actually landed, which the manager records as
    /// the child's spawned model (no respawn, no `model_changed` row). A NULL
    /// `reasoning_effort` is filled at the turn boundary from the level the
    /// provider confirmed instead (`AgentManager::maybe_persist_effort_change_notice`).
    /// Best-effort: failures are logged, never propagated.
    async fn fill_identity_from_session_open(
        &self,
        stored: &AgentSession,
        config_options: Option<&[SessionConfigOption]>,
    ) -> Option<String> {
        let blank = |v: Option<&str>| v.is_none_or(|v| v.trim().is_empty());
        let model = blank(stored.model.as_deref())
            .then(|| config_options.and_then(model_select))
            .flatten()
            .map(|select| select.current_value.0.to_string())
            .filter(|m| {
                !m.trim().is_empty()
                    && !m.contains(char::is_whitespace)
                    && !m.eq_ignore_ascii_case("default")
            });
        let model = model?;
        match self
            .store
            .fill_agent_session_identity_if_null(
                &stored.workspace_id,
                &stored.id,
                Some(&model),
                None,
                &now_iso(),
            )
            .await
        {
            Ok(true) => {
                // Report what actually landed: a column a concurrent write
                // set first keeps that writer's value.
                let landed = match self.store.get_agent_session_summary(&stored.id).await {
                    Ok(row) => row,
                    Err(e) => {
                        tracing::warn!(agent = %stored.id, error = %e, "re-read filled session failed");
                        return None;
                    }
                };
                let filled_model =
                    (landed.model.as_deref() == Some(model.as_str())).then_some(model);
                tracing::info!(
                    agent_id = %stored.id,
                    model = ?landed.model,
                    field = "model",
                    "legacy session repaired"
                );
                self.invalidate_agent_list_cache(&stored.workspace_id);
                self.publish_agent_mutation_event(
                    &stored.workspace_id,
                    &stored.id,
                    intent_core::events::AGENT_UPDATED,
                    json!({ "agentId": stored.id.0, "modelId": landed.model }),
                )
                .await;
                filled_model
            }
            Ok(false) => None,
            Err(e) => {
                tracing::warn!(agent = %stored.id, error = %e, "fill session identity failed");
                None
            }
        }
    }

    /// D14 companion to [`persist_effective_model`](Self::persist_effective_model):
    /// resolve an EXPLICITLY selected model id's display identity against the
    /// session-open `configOptions` and persist it to `resolved_model`. The
    /// stored bare id is matched against the model select's option values.
    /// The outcome is persisted EITHER way — a
    /// `None` resolution overwrites (clears) any previously persisted
    /// display name, so a resolution from an older option list can never go
    /// stale and mis-attribute stats after the provider's catalog changes.
    /// The store write is guarded on `model` still equalling the pre-open
    /// stored value, so a resolution is never attached to a model a
    /// concurrent `agent.setModel` changed. Best-effort: failures are
    /// logged, never propagated.
    async fn persist_resolved_display_model(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        stored_model: Option<&str>,
        config_options: Option<&[SessionConfigOption]>,
    ) {
        let Some(stored) = stored_model else { return };
        let resolved = resolve_explicit_display_model(stored, config_options);
        match self
            .store
            .set_agent_session_resolved_model(
                workspace_id,
                agent_id,
                Some(stored),
                resolved.as_deref(),
            )
            .await
        {
            Ok(true) => {
                tracing::debug!(
                    agent = %agent_id,
                    model = %stored,
                    resolved = %resolved.as_deref().unwrap_or("<none>"),
                    "persisted resolved display model from configOptions"
                );
            }
            Ok(false) => {} // lost to a concurrent explicit model change
            Err(e) => {
                tracing::warn!(agent = %agent_id, error = %e, "persist resolved display model failed");
            }
        }
    }

    /// The provider session `_meta` remote agent `agent_id`'s machine sends
    /// on `session/new` and `session/load` (nodeProtocol 21): what a local
    /// session gets on each, from the stored system prompt. `None` for a
    /// provider with no `_meta` injection, or when the session cannot be
    /// read (the instructions then ride the first prompt).
    pub async fn remote_session_meta(
        &self,
        agent_id: &AgentId,
    ) -> Option<intent_core::node_link::LaunchSessionMeta> {
        let session = match self
            .store
            .get_agent_session_without_messages(agent_id)
            .await
        {
            Ok(session) => session,
            Err(error) => {
                tracing::warn!(agent = %agent_id, %error, "remote launch: no session meta: the session is unreadable");
                return None;
            }
        };
        let provider_id = intent_providers::base_provider_id(session.provider.as_deref()?);
        let is_orchestrator = self
            .resolve_session_is_orchestrator(provider_id, &session)
            .await;
        let prompt = session.system_prompt.as_deref();
        // As on a local session: only `session/new` names a Codex thread.
        let new = build_session_meta(provider_id, prompt, Some(&session.name), is_orchestrator);
        let load = build_session_meta(provider_id, prompt, None, is_orchestrator);
        (new.is_some() || load.is_some())
            .then_some(intent_core::node_link::LaunchSessionMeta { new, load })
    }

    /// Resolve whether the stored session's specialist carries the
    /// `orchestrator` role — the SAME decision that gates the spawn-time
    /// CLI-side denylist (`derive_is_orchestrator` in `agent_manager`, §18.4),
    /// re-resolved here for the session-open paths because they run after
    /// spawn with only the stored session at hand. Only the claude-code
    /// `_meta` branch of [`build_session_meta`] consumes the decision — the
    /// other providers apply their denylists at spawn time — so any other
    /// `provider_id` short-circuits to `false` without touching the store.
    /// The frozen creation-time snapshot
    /// (`metadata.specialistIsOrchestrator`) also skips the workspace read
    /// (the path only feeds the legacy live-resolution project tier). The
    /// workspace read is best-effort: a failure resolves embedded/user-tier
    /// specialists only (never fails the session open). Plain agents (no
    /// specialist) skip the read entirely.
    async fn resolve_session_is_orchestrator(
        &self,
        provider_id: &str,
        stored: &AgentSession,
    ) -> bool {
        if provider_id != "claude-code" {
            return false;
        }
        if stored.specialist.as_deref().is_none_or(str::is_empty) {
            return false;
        }
        let has_snapshot = stored
            .metadata
            .as_ref()
            .and_then(|m| m.get("specialistIsOrchestrator"))
            .and_then(serde_json::Value::as_bool)
            .is_some();
        let workspace_path = if has_snapshot {
            None
        } else {
            match self.store.get_workspace(&stored.workspace_id).await {
                Ok(ws) => ws.effective_path().map(PathBuf::from),
                Err(e) => {
                    tracing::debug!(
                        workspace = %stored.workspace_id,
                        error = %e,
                        "orchestrator role resolution: workspace read failed; resolving without project tier"
                    );
                    None
                }
            }
        };
        self.session_specialist_is_orchestrator(stored, workspace_path.as_deref())
    }

    pub(crate) async fn prepare_acp_session(
        &self,
        conn: &Connection,
        agent_id: &AgentId,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<McpServer>,
    ) -> Result<PreparedAcpSession> {
        self.prepare_acp_session_with_callbacks(conn, None, agent_id, cwd, mcp_servers)
            .await
    }

    pub(crate) async fn prepare_acp_session_with_callbacks(
        &self,
        conn: &Connection,
        callbacks: Option<&CallbackClient>,
        agent_id: &AgentId,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<McpServer>,
    ) -> Result<PreparedAcpSession> {
        self.prepare_acp_session_with_review_context(
            conn,
            callbacks,
            agent_id,
            cwd,
            mcp_servers,
            None,
        )
        .await
    }

    async fn prepare_acp_session_with_review_context(
        &self,
        conn: &Connection,
        callbacks: Option<&CallbackClient>,
        agent_id: &AgentId,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<McpServer>,
        native: Option<
            &crate::repository_admission::lifecycle::native_allocation::NativeAllocation,
        >,
    ) -> Result<PreparedAcpSession> {
        let context = native.map(
            crate::repository_admission::lifecycle::native_allocation::NativeAllocation::context,
        );
        // Load the session up front so the store write is scoped to the owning
        // workspace (the store's `set_acp_session_id` now requires it as a
        // defense-in-depth guard). This call is only reached after the caller
        // resolved this agent id inside a workspace-scoped path.
        let stored = self
            .store
            .get_agent_session_without_messages(agent_id)
            .await?;
        let workspace_id = stored.workspace_id.clone();
        // Resolve provider using the same precedence as spawn path (provider
        // field → configured default), then build provider-specific _meta.
        // Reached only after a successful spawn (which resolved the same
        // inputs), so a fall-through here is a settings race — fail loudly
        // rather than fabricating a positional default (monorepo#3044).
        let selection = resolve_provider_id(
            stored.provider.as_deref(),
            derived_default_provider(&self.effective_settings()).as_deref(),
        )
        .ok_or_else(|| no_default_provider_error("session/new"))?;
        // Protocol shaping keys on the base; auth failures belong to the
        // selection (a profile never demotes the Default verdict).
        let provider_id = intent_providers::base_provider_id(&selection).to_owned();
        let owner = self.auth_owner(agent_id, &selection).await;
        let is_orchestrator = self
            .resolve_session_is_orchestrator(&provider_id, &stored)
            .await;
        let mut meta = build_session_meta(
            &provider_id,
            stored.system_prompt.as_deref(),
            Some(&stored.name),
            is_orchestrator,
        );
        if let Some(context) = context {
            if !callbacks.is_some_and(CallbackClient::supports_review_monitoring) {
                return Err(Error::Unsupported(
                    "Private native startup unavailable".into(),
                ));
            }
            context.insert_into(meta.get_or_insert_with(Default::default));
        }
        self.publish_status_event(
            &workspace_id,
            agent_id,
            "session-create",
            "Creating session\u{2026}",
            "info",
        )
        .await;
        let opened = if let Some(callbacks) = callbacks {
            callbacks.new_session(cwd, mcp_servers, meta).await
        } else {
            session::new_session(conn, cwd, mcp_servers, meta)
                .await
                .map(
                    |response| intent_acp::callback_registration::CallbackSession {
                        response,
                        query: None,
                    },
                )
        }
        .map_err(|e| map_acp_session_error_for("session/new", &e, &owner))?;
        if let Some(native) = native {
            native
                .bind_response(&opened.response.session_id.0)
                .map_err(|_| Error::Forbidden("Private native startup unavailable".into()))?;
        }
        if let Some(context) = context {
            let exact = opened
                .query
                .as_ref()
                .and_then(
                    intent_acp::callback_registration::CallbackQuery::pending_review_monitoring,
                )
                .is_some_and(|pending| pending.matches_context(context));
            if !exact {
                // A response is not permission to persist or use a mismatched
                // allocation. Join only the original requested startup attempt.
                if let Some(callbacks) = callbacks {
                    callbacks
                        .retire_review_context(&opened.response.session_id.0, context)
                        .await
                        .map_err(|_| {
                            Error::Internal("Private native retirement unconfirmed".into())
                        })?;
                }
                return Err(if native.is_some_and(crate::repository_admission::lifecycle::native_allocation::NativeAllocation::is_retired) {
                    Error::Forbidden("Private native startup unavailable".into())
                } else {
                    Error::Unsupported("Private native startup unavailable".into())
                });
            }
        }
        if provider_id == "codex" {
            crate::codex_session_title::confirm(
                conn,
                opened.response.session_id.0.as_ref(),
                &stored.name,
                std::time::Duration::from_secs(20),
            )
            .await
            .map_err(|e| map_acp_session_error_for("Codex title setup", &e, &owner))?;
        }
        Ok(PreparedAcpSession {
            response: opened.response,
            query: opened.query,
            stored,
        })
    }

    /// Open the first session with the ordinary write-once behavior when no
    /// original repository creation context was available to the physical handle.
    pub(crate) async fn open_acp_session(
        &self,
        conn: &Connection,
        agent_id: &AgentId,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<McpServer>,
    ) -> Result<AcpSessionOpened> {
        let prepared = self
            .prepare_acp_session(conn, agent_id, cwd, mcp_servers)
            .await?;
        let session_id = prepared.response.session_id.0.to_string();
        self.store
            .set_acp_session_id(&prepared.stored.workspace_id, agent_id, &session_id)
            .await?;
        Ok(self
            .finish_created_acp_session(prepared, session_id, false)
            .await)
    }

    /// Preserve the original recreate/CAS result and accounting without an
    /// original repository context. A losing candidate never supplies modes.
    pub(crate) async fn recreate_acp_session(
        &self,
        conn: &Connection,
        agent_id: &AgentId,
        expected_old: &str,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<McpServer>,
    ) -> Result<AcpSessionOpened> {
        let prepared = self
            .prepare_acp_session(conn, agent_id, cwd, mcp_servers)
            .await?;
        let canonical = self
            .store
            .replace_acp_session_id(
                &prepared.stored.workspace_id,
                agent_id,
                expected_old,
                &prepared.response.session_id.0,
            )
            .await?;
        Ok(self
            .finish_created_acp_session(prepared, canonical, true)
            .await)
    }

    /// The original creator owns the actual ACP future and sole compatible
    /// Store transaction. Neither a second SQL call nor a canonical ID supplies
    /// ownership; its independently consumed owner stays with the caller.
    pub(crate) async fn create_repository_acp_session(
        &self,
        conn: (&Connection, Option<&CallbackClient>),
        agent_id: &AgentId,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<McpServer>,
        creation: RepositoryCreationOwner,
        replacing: bool,
    ) -> Result<RepositorySessionOutcome<AcpSessionOpened>> {
        let (conn, callbacks) = conn;
        if let Some(callbacks) =
            callbacks.filter(|callbacks| callbacks.supports_review_monitoring())
        {
            return self
                .create_owned_review_session(
                    callbacks.clone(),
                    agent_id.clone(),
                    cwd.into(),
                    mcp_servers,
                    creation,
                    replacing,
                )
                .await;
        }
        let outcome = creation
            .initialize_compatible(|| async {
                let prepared = self
                    .prepare_acp_session_with_callbacks(conn, callbacks, agent_id, cwd, mcp_servers)
                    .await?;
                Ok::<_, Error>((prepared.response.session_id.0.to_string(), prepared))
            })
            .await;
        let mut prepared = outcome.producer?;
        let query = prepared.query.take();
        let canonical = compatibility_session_id(outcome.result?);
        let response = self
            .finish_created_acp_session(prepared, canonical, replacing)
            .await;
        Ok(RepositorySessionOutcome {
            response,
            owner: outcome.owner,
            query,
        })
    }

    /// Record the profile settings a just-opened native session belongs to
    /// (no-op for a bare selection).
    async fn bind_profile_native_session(&self, stored: &AgentSession) {
        let Some(selection) = resolve_provider_id(
            stored.provider.as_deref(),
            derived_default_provider(&self.effective_settings()).as_deref(),
        ) else {
            return;
        };
        if let Some(fingerprint) = self
            .profile_process_fingerprint(&stored.id, &selection)
            .await
        {
            // An unbound session already reads as the empty Default
            // fingerprint, so a Default without overrides writes nothing.
            if Self::native_session_binding_differs(stored, &fingerprint) {
                self.bind_native_session_settings(&stored.workspace_id, &stored.id, &fingerprint)
                    .await;
            }
        }
    }

    async fn finish_created_acp_session(
        &self,
        prepared: PreparedAcpSession,
        canonical: String,
        replacing: bool,
    ) -> AcpSessionOpened {
        let PreparedAcpSession {
            response: resp,
            stored,
            query: _,
        } = prepared;
        // On CAS loss the provider metadata belongs to the losing candidate.
        // Preserve the winner's usage, effective model and effort metadata.
        let (modes, thought_level, filled_model) = if canonical == resp.session_id.0.as_ref() {
            if replacing {
                self.reset_context_usage(&stored.id).await;
            }
            Box::pin(self.bind_profile_native_session(&stored)).await;
            self.persist_effective_model(
                &stored.workspace_id,
                &stored.id,
                stored.model.as_deref(),
                resp.config_options.as_deref(),
            )
            .await;
            let thought_level = discover_thought_level(resp.config_options.as_deref());
            self.persist_session_effort_levels(
                &stored.workspace_id,
                &stored.id,
                thought_level.as_ref(),
            )
            .await;
            let filled_model = Box::pin(
                self.fill_identity_from_session_open(&stored, resp.config_options.as_deref()),
            )
            .await;
            (resp.modes, thought_level, filled_model)
        } else {
            (None, None, None)
        };
        AcpSessionOpened {
            config_options: (canonical == resp.session_id.0.as_ref())
                .then(|| json!(resp.config_options))
                .filter(|v| !v.is_null()),
            session_id: canonical,
            modes,
            thought_level,
            filled_model,
        }
    }

    /// Resume the agent's persisted `acpSessionId` via `session/load`, or via
    /// `session/resume` when the agent advertises only that, but only when an
    /// id was stored. Returns the resumed id plus the modes the provider
    /// advertised, or `None` when resume is not possible (§6.5).
    pub(crate) async fn resume_acp_session(
        &self,
        conn: &Connection,
        init: &InitializeResponse,
        agent_id: &AgentId,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<McpServer>,
    ) -> Result<Option<AcpSessionOpened>> {
        // `prepare_acp_load` boxes its body; its own future is pointer-sized.
        let Some(prepared) = self
            .prepare_acp_load(conn, None, init, agent_id, cwd, mcp_servers)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(boxed_await(|| self.finish_acp_load(prepared)).await))
    }

    pub(crate) async fn resume_repository_acp_session(
        &self,
        conn: (&Connection, Option<&CallbackClient>),
        init: &InitializeResponse,
        agent_id: &AgentId,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<McpServer>,
        creation: RepositoryCreationOwner,
    ) -> Result<Option<RepositorySessionOutcome<AcpSessionOpened>>> {
        let (conn, callbacks) = conn;
        let stored = self.store.get_agent_session_summary(agent_id).await?;
        if let Some(session_id) = &stored.acp_session_id {
            if self
                .store
                .get_review_context_enrollment(&stored.workspace_id, agent_id, session_id)
                .await?
                .is_some()
            {
                let callbacks = callbacks
                    .filter(|client| client.supports_review_monitoring())
                    .ok_or_else(|| {
                        Error::Unsupported(
                            "Private native history requires original admission".into(),
                        )
                    })?;
                return self
                    .load_owned_review_session(
                        callbacks.clone(),
                        init.clone(),
                        agent_id.clone(),
                        cwd.into(),
                        mcp_servers,
                        creation,
                    )
                    .await
                    .map(Some);
            }
        }
        let outcome = creation
            .initialize_compatible(|| async {
                let prepared = self
                    .prepare_acp_load(conn, callbacks, init, agent_id, cwd, mcp_servers)
                    .await
                    .map_err(RepositoryLoadAttempt::Failed)?
                    .ok_or(RepositoryLoadAttempt::Skipped)?;
                Ok((prepared.session_id.clone(), prepared))
            })
            .await;
        let mut prepared = match outcome.producer {
            Ok(prepared) => prepared,
            Err(RepositoryLoadAttempt::Skipped) => return Ok(None),
            Err(RepositoryLoadAttempt::Failed(error)) => return Err(error),
        };
        // session/load already returned its original response. The optional
        // ownership read does not replace it or write another ACP session ID.
        let query = prepared.query.take();
        let response = self.finish_acp_load(prepared).await;
        Ok(Some(RepositorySessionOutcome {
            response,
            owner: outcome.owner,
            query,
        }))
    }

    async fn prepare_acp_load(
        &self,
        conn: &Connection,
        callbacks: Option<&CallbackClient>,
        init: &InitializeResponse,
        agent_id: &AgentId,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<McpServer>,
    ) -> Result<Option<PreparedAcpLoad>> {
        boxed_await(|| {
            self.prepare_acp_load_with_review(
                conn,
                callbacks,
                init,
                agent_id,
                cwd.into(),
                mcp_servers,
                None,
            )
        })
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "original startup owners and admission inputs remain explicit"
    )]
    async fn prepare_acp_load_with_review(
        &self,
        conn: &Connection,
        callbacks: Option<&CallbackClient>,
        init: &InitializeResponse,
        agent_id: &AgentId,
        cwd: PathBuf,
        mcp_servers: Vec<McpServer>,
        review: Option<(
            &crate::repository_admission::lifecycle::physical_owner::RepositoryReviewBootstrap,
            &crate::repository_admission::lifecycle::native_allocation::NativeAllocation,
        )>,
    ) -> Result<Option<PreparedAcpLoad>> {
        let stored =
            boxed_await(|| self.store.get_agent_session_without_messages(agent_id)).await?;
        let workspace_id = stored.workspace_id.clone();
        let Some(acp_session_id) = stored.acp_session_id.clone() else {
            return Ok(None);
        };
        if review.is_none()
            && boxed_await(|| {
                self.store
                    .get_review_context_enrollment(&workspace_id, agent_id, &acp_session_id)
            })
            .await?
            .is_some()
        {
            return Err(Error::Unsupported(
                "Private native history requires original admission".into(),
            ));
        }
        // Private review history needs the `session/load` replay to verify.
        let Some(how) = session::session_reopen(init)
            .filter(|how| review.is_none() || *how == session::SessionReopen::Load)
        else {
            return Ok(None);
        };
        // Resolve provider using the same precedence as spawn path, then build
        // provider-specific _meta for system-prompt injection. Same loud
        // fall-through as [`open_acp_session`] (monorepo#3044).
        let provider_id = resolve_provider_id(
            stored.provider.as_deref(),
            derived_default_provider(&self.effective_settings()).as_deref(),
        )
        .ok_or_else(|| no_default_provider_error(how.method()))?;
        // A committed cross-provider `agent.setModel` deliberately leaves the
        // OLD provider's `acp_session_id` in place (deferred-commit: a switch
        // reverted before the next message must stay a no-op, and the original
        // id must remain usable for a same-provider resume). Never offer that
        // foreign id to the NEW provider's binary via `session/load`: a
        // provider that silently accepted it would skip the supervisor-XML
        // history replay entirely (monorepo#907). The stored id's owner is the
        // committed `last_turn_provider` (written at turn start once the spawn
        // identity is up); when it differs from the provider this turn
        // resolves to, skip resume so the caller falls into the recreate +
        // history-replay branch. `None` (no committed turn yet — legacy rows
        // or a crash before the identity commit) keeps today's behavior.
        // One crash window errs on the safe side: a cross-provider turn that
        // reached `recreate_acp_session` (stored id already the NEW
        // provider's) but died before the identity commit still carries the
        // OLD `last_turn_provider` on restart, so this guard skips a resume
        // that would have been legitimate — a redundant recreate + replay,
        // never a foreign load or context loss.
        // Both sides are canonicalized through the registry before comparing:
        // the commit stores the spawn-resolved `provider.id`, but the resolved
        // id here may be a legacy default alias (`acp`/`augment`/`default`)
        // from a persisted row — an alias spawns the same default binary, so
        // it must not read as a provider change.
        let (_, last_turn_provider) = boxed_await(|| {
            self.store
                .get_agent_session_last_turn_model(&workspace_id, agent_id)
        })
        .await?;
        if let Some(owner) = last_turn_provider {
            // A profile reference is its own owner: a native session never
            // crosses profiles or a profile and Default (PROTOCOL §5.54).
            let canonical = crate::provider_profiles::canonical_selection;
            if canonical(&owner) != canonical(&provider_id) {
                let same_base = intent_providers::base_provider_id(&owner)
                    == intent_providers::base_provider_id(&provider_id);
                tracing::info!(
                    agent = %agent_id,
                    from = %owner,
                    to = %provider_id,
                    "{}",
                    if same_base {
                        "provider profile switch: skipping session/load of the previous profile's session"
                    } else {
                        "cross-provider switch: skipping session/load of the old provider's session"
                    }
                );
                return Ok(None);
            }
        }
        // A profile's native session also belongs to the settings it was
        // opened under: after an edit takes effect (account or home may
        // differ) recreate with Intent history instead of loading it.
        if let Some(fingerprint) =
            boxed_await(|| self.profile_process_fingerprint(agent_id, &provider_id)).await
        {
            if !Self::native_session_bound_to(&stored, &fingerprint) {
                tracing::info!(
                    agent = %agent_id,
                    provider = %provider_id,
                    "profile settings changed: skipping session/load of the earlier settings' session"
                );
                return Ok(None);
            }
        }
        let owner = boxed_await(|| self.auth_owner(agent_id, &provider_id)).await;
        let provider_id = intent_providers::base_provider_id(&provider_id).to_owned();
        // Resume path: no `sessionTitle` — the durable thread already has its
        // title and `session/load` behavior must stay unchanged (monorepo#3151).
        let is_orchestrator =
            boxed_await(|| self.resolve_session_is_orchestrator(&provider_id, &stored)).await;
        let meta = build_session_meta(
            &provider_id,
            stored.system_prompt.as_deref(),
            None,
            is_orchestrator,
        );
        boxed_await(|| {
            self.publish_status_event(
                &workspace_id,
                agent_id,
                "session-load",
                "Resuming session\u{2026}",
                "info",
            )
        })
        .await;
        let opened = if let Some((bootstrap, native)) = review {
            let unavailable =
                || Error::Forbidden("Private native history requires original admission".into());
            let callbacks = callbacks.ok_or_else(unavailable)?;
            if bootstrap.loaded_session().map_err(|_| unavailable())? != acp_session_id
                || native.is_retired()
            {
                return Err(unavailable());
            }
            bootstrap
                .with_current(|| Ok(()))
                .map_err(|_| unavailable())?;
            let prepared = boxed_await(|| {
                callbacks.prepare_review_history(&acp_session_id, native.context().clone())
            })
            .await
            .map_err(|_| unavailable())?;
            let target = prepared
                .load_target(cwd.clone(), mcp_servers.clone(), meta.clone())
                .map_err(|_| unavailable())?;
            let verified = boxed_await(|| bootstrap.verify_history(prepared.messages()))
                .await
                .map_err(|_| unavailable())?;
            let admitted = boxed_await(|| verified.admit(Arc::new(self.clone())))
                .await
                .map_err(|_| unavailable())?;
            admitted
                .retain_native_context()
                .map_err(|_| unavailable())?;
            let opened = boxed_await(|| {
                prepared.load(callbacks, cwd, mcp_servers, meta, admitted.bind_load(target))
            })
            .await;
            if let Ok(opened) = &opened {
                if native.is_retired()
                    || !opened
                        .query
                        .as_ref()
                        .and_then(intent_acp::callback_registration::CallbackQuery::pending_review_monitoring)
                        .is_some_and(|receipt| receipt.matches_context(native.context()))
                {
                    boxed_await(|| native.join()).await.map_err(|_| {
                        Error::Internal("Private native retirement unconfirmed".into())
                    })?;
                    return Err(unavailable());
                }
            }
            opened
        } else if let Some(callbacks) = callbacks {
            boxed_await(|| callbacks.reopen_session(how, &acp_session_id, cwd, mcp_servers, meta))
                .await
        } else {
            boxed_await(|| {
                session::reopen_session(conn, how, &acp_session_id, cwd, mcp_servers, meta)
            })
            .await
            .map(
                    |response| intent_acp::callback_registration::CallbackSession {
                        response,
                        query: None,
                    },
                )
        }
        .map_err(|e| map_acp_session_error_for(how.method(), &e, &owner))?;
        if provider_id == "codex" {
            boxed_await(|| {
                crate::codex_session_title::confirm(
                    conn,
                    &acp_session_id,
                    &stored.name,
                    std::time::Duration::from_secs(20),
                )
            })
            .await
            .map_err(|e| map_acp_session_error_for("Codex title setup", &e, &owner))?;
        }
        Ok(Some(PreparedAcpLoad {
            response: opened.response,
            query: opened.query,
            stored,
            session_id: acp_session_id,
        }))
    }

    async fn finish_acp_load(&self, prepared: PreparedAcpLoad) -> AcpSessionOpened {
        let PreparedAcpLoad {
            response: resp,
            stored,
            session_id,
            query: _,
        } = prepared;
        self.persist_effective_model(
            &stored.workspace_id,
            &stored.id,
            stored.model.as_deref(),
            resp.config_options.as_deref(),
        )
        .await;
        let thought_level = discover_thought_level(resp.config_options.as_deref());
        self.persist_session_effort_levels(
            &stored.workspace_id,
            &stored.id,
            thought_level.as_ref(),
        )
        .await;
        let filled_model =
            Box::pin(self.fill_identity_from_session_open(&stored, resp.config_options.as_deref()))
                .await;
        AcpSessionOpened {
            session_id,
            modes: resp.modes,
            config_options: resp.config_options.map(|options| json!(options)),
            thought_level,
            filled_model,
        }
    }

    /// Discard the `session/update` burst that `session/load` replays after a
    /// successful resume: auggie re-streams the prior conversation as
    /// notifications written to the wire *before* `session/load` returns, so they
    /// buffer in the agent handle's unbounded channel. Left in place they would
    /// leak into the next [`run_prompt_turn`](Self::run_prompt_turn), re-emitting
    /// old messages as live `chat:stream:delta` events and re-accumulating them
    /// into the transcript. Draining them here mirrors TS's "drop `session/update`
    /// when there is no active streaming handler" gate (acp-provider.ts).
    ///
    /// Live notices are preserved in diagnostics; only replay/cancelled content
    /// is discarded. Neither kind opens a turn or changes failure state.
    ///
    /// Bounded so it cannot hang: empty whatever is already buffered with
    /// non-blocking `try_recv`, then wait out a short settle window for stragglers
    /// that may land just after `load_session` resolved (a per-message `recv`
    /// timeout; stop once the channel stays quiet), capping the total wait. The
    /// per-agent single-flight slot serialises this, so a brief block on the
    /// resume path is acceptable.
    pub(crate) async fn drain_replay_notifications(
        notifications: &mut mpsc::UnboundedReceiver<IncomingNotification>,
        agent_id: &AgentId,
        workspace_id: Option<&WorkspaceId>,
    ) -> Option<bool> {
        use tokio::time::{timeout, Duration, Instant};
        const SETTLE: Duration = Duration::from_millis(50);
        const CAP: Duration = Duration::from_millis(500);
        // The adapter's command list is live state, not replay: keep the
        // latest compact advertisement for the caller (intent-hq/intent#10787).
        let mut compact = None;
        let mut log_notice = |note: IncomingNotification| {
            if let Some(advertised) = session::advertised_compact_command(&note) {
                compact = Some(advertised);
                return;
            }
            // Notices are live diagnostics, never replayed conversation. Avoid
            // parsing/accumulating the discarded historical text and tool payloads.
            if note.params["update"]["sessionUpdate"] == "notice" {
                if let Some(MappedUpdate::Notice(notice)) = session::map_notification(&note) {
                    log_provider_notice(
                        &notice,
                        note.params["sessionId"].as_str(),
                        agent_id,
                        workspace_id,
                    );
                }
            }
        };
        let deadline = Instant::now() + CAP;
        loop {
            while let Ok(note) = notifications.try_recv() {
                log_notice(note);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match timeout(SETTLE.min(remaining), notifications.recv()).await {
                Ok(Some(note)) => log_notice(note), // a straggler arrived → keep draining
                Ok(None) | Err(_) => break,         // channel closed
                                                     // quiet for the settle window → done
            }
        }
        compact
    }

    /// Drive a `session/prompt` turn: stream `session/update`s onto the bus and
    /// accumulate the transcript while the turn runs, then append the assistant
    /// message and emit the single terminal `agent:stream:end`. Returns the
    /// agent's [`StopReason`] (§6.5/§6.6). `turn_id` is the turn correlation
    /// id (monorepo#1022), stamped on the failure-arm `agent:failed` when
    /// present; bare callers (tests, harness paths) may pass `None` and the
    /// field is omitted.
    #[expect(clippy::too_many_arguments)]
    /// # Errors
    ///
    /// Returns `Error::Internal` if the `session/prompt` request fails or the transport drops mid-turn.
    pub async fn run_prompt_turn(
        &self,
        conn: &crate::agent_manager::runtime::Runtime<'_>,
        notifications: &mut mpsc::UnboundedReceiver<IncomingNotification>,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        acp_session_id: &str,
        prompt: Vec<ContentBlock>,
        turn_id: Option<&str>,
    ) -> Result<StopReason> {
        let prompt = crate::provider_images::PreparedPrompt::new(prompt).await?;
        self.run_prompt_turn_captured(
            conn,
            notifications,
            agent_id,
            workspace_id,
            acp_session_id,
            prompt,
            turn_id,
            None,
            false,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Preserve the ordinary turn inputs with one owned original prompt capture"
    )]
    pub(crate) async fn run_prompt_turn_captured(
        &self,
        conn: &crate::agent_manager::runtime::Runtime<'_>,
        notifications: &mut mpsc::UnboundedReceiver<IncomingNotification>,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        acp_session_id: &str,
        prompt: crate::provider_images::PreparedPrompt,
        turn_id: Option<&str>,
        mut local: Option<LocalPromptInput<'_>>,
        redrive_spurious_cancel: bool,
    ) -> Result<StopReason> {
        // The worker prepares this outbound copy before committing its
        // first-turn context. Persisted originals and local capture are untouched.
        let prompt = prompt.into_blocks();
        let required = local.as_ref().is_some_and(|input| input.required.is_some());
        // An `agent.compact` turn (intent-hq/intent#10787) is not a
        // completion: it persists no assistant row, never parks the agent in
        // Error, and emits no `agent:idle` / `agent:failed`. Its notice row
        // is the transcript record; the worker settles it.
        let compaction = self.compaction_running(agent_id);
        // Context `agent:updated` emits are rate-limited while this turn
        // runs; the guard emits the value current at its end (§6.5).
        let _context_turn = self.begin_context_turn(agent_id);
        // Mint the assistant message id at turn START (CS-0 D1) so streaming
        // block ids `{messageId}:{index}` match the blocks ultimately persisted.
        let message_id = Uuid::now_v7().to_string();
        trace_stream_correlation_mapping(&message_id, turn_id);
        let mut transcript = Transcript::new(message_id.clone())
            .with_callback_routes(
                local
                    .as_ref()
                    .map(|input| input.connection.callback_tool_routes())
                    .unwrap_or_default(),
            )
            .with_probe_context(self.image_probe_context(agent_id, workspace_id).await)
            .with_cursor_tool_names(self.is_cursor_session(agent_id).await);
        // Turn wall-clock start, for the global usage-stats longest-run MAX.
        let turn_started = std::time::Instant::now();
        let turn_started_at = now_iso();
        // Publish the in-flight turn so a `chat.subscribe` arriving mid-turn can
        // reconstruct the partial message (CS-0 D5). The guard clears the slot on
        // ANY exit — including the interrupt/abort path that drops this worker
        // before `stream:end` — so subscribers never see a stale in-flight turn.
        let live_guard = self.begin_live_turn(agent_id, &message_id, &turn_started_at);
        transcript.attach_live_slot(live_guard.slot());
        // Activity tracker for idle-based timeout: reset on every notification,
        // and shared with any concurrent-prompt steer via `steer_turn`.
        let activity = session::ActivityTracker::new();
        let mut segment_started_at = turn_started_at.clone();
        // Pre-first-token turn-startup hint: the FE renders "Sent prompt…" next
        // to the spinner until the first `agent:stream:activity` clears it. Emitted
        // exactly once per turn immediately before dispatching `session/prompt`.
        self.publish_status_event(
            workspace_id,
            agent_id,
            "prompt",
            "Sent prompt\u{2026}",
            "info",
        )
        .await;
        let mut closed = false;
        // Whether ANY `session/update` for this turn was applied — an input to
        // the silent-redrive eligibility below (monorepo#764): once the
        // provider streamed anything, a transport failure is no longer
        // provably output-free.
        let mut updates_applied = false;
        // Whether ANY `session/update` arrived at all — a superset of
        // `updates_applied` (unmapped variants like plan/thought/mode/usage
        // return false from `route_notification` but still reset the idle
        // timer). Input to the idle-timeout streamed-activity marker below.
        let mut any_update_received = false;
        // Bounded in-place retry for transient provider-fetch failures
        // (intent-hq/monorepo#3007): a `-32603` wrapping a connect-level
        // fetch fault (EPIPE/ECONNRESET/ECONNREFUSED/timeout) or an explicit
        // provider `apiStatus: unavailable`/`overloaded` payload is routine
        // network weather, not a terminal turn failure. The prompt is
        // re-dispatched on the SAME live connection with exponential backoff,
        // but ONLY while the attempt is provably output-free (no
        // `session/update` received at all), side-effect-free (no
        // agent→client request — `fs/write_text_file`, `terminal/*`,
        // `session/request_permission` — forwarded since the turn started,
        // per the connection's client-request watermark) and the
        // notification channel is still open — nothing was streamed,
        // persisted, or emitted, so the retried unit is idempotent. Once
        // anything streamed or side-effected, or once the budget is spent,
        // the error falls through to the existing classification below
        // (terminal / silent redrive / sleep-resume) unchanged. Genuinely
        // terminal errors (auth, invalid request, model-not-found, 4xx)
        // never classify transient and fail fast.
        //
        // Two boundary notes:
        // - Bridge-side idempotency is assumed, not proven: the guard proves
        //   the DAEMON attempt was output-free, but whether the provider
        //   bridge (codex-acp / auggie) already appended the user prompt to
        //   its session history before the failed fetch is bridge-internal.
        //   Accepted risk: worst case the retried prompt duplicates the user
        //   message in provider-side context (never in daemon-persisted
        //   transcript), which is strictly better than killing the turn.
        // - No cancel race with the backoff sleep: a user stop is delivered
        //   by `AgentManager::interrupt`/`stop` aborting this turn worker
        //   (`worker.abort()`), which drops this whole future — sleep, loop,
        //   and all — so a retry can never re-dispatch after a stop.
        let mut fetch_retry_attempt: u32 = 0;
        // Agent→client request watermark at turn start: any bump means a
        // client-served handler may have side-effected on behalf of this
        // turn, so the attempt is no longer provably idempotent.
        let client_request_watermark = conn.client_request_seq();
        // Post-output transient fetch failure (intent-hq/intent#5419): the
        // attempt failed with a transient-shaped provider fetch error AFTER
        // it streamed output or side-effected, so the #3007 in-place retry is
        // off the table and the error falls through to terminal
        // classification. Recorded here so the terminal path below can raise
        // a blocker-style attention request on the dying agent — the death
        // is otherwise discovered only later by a delegation-group watch or a
        // coordinator reading the log. Deliberately NOT a redrive: whether a
        // redrive is safe after partial output is not yet known. Carries the
        // number of `session/prompt` dispatches actually made (the failing
        // attempt's ordinal), captured at each fall-through site because
        // `fetch_retry_attempt` is bumped BEFORE the backoff and so overcounts
        // on the abandon-during-backoff path — plus which guard tripped
        // (streamed output vs. a side-effecting client request), so the
        // user-visible reason names the actual cause.
        let mut post_output_transient_fetch_failure: Option<(u32, &'static str)> = None;
        let retry_guard_cause = |any_update_received: bool| -> &'static str {
            if any_update_received {
                "streamed output"
            } else {
                "a side-effecting client request"
            }
        };
        // Mid-turn stall detection (intent-hq/monorepo#3402): a timer arm in
        // the select loop below samples `activity.idle_ms()` on a fraction of
        // the smallest stall threshold (clamped to 15s at the defaults) and
        // emits ONE advisory `stalled` status event once the silence crosses
        // [`stream_stall_ms`].
        // The next received `session/update` emits `resumed` and re-arms the
        // detector, so a later second stall in the same turn reports again.
        // The advisory itself never resolves the turn.
        //
        // Tool-call-aware (intent-hq/monorepo#3466): while ≥1 recorded tool
        // call is still open (`transcript.open_tool_call_count() > 0`), the
        // advisory threshold is [`open_tool_call_stall_ms`] instead — long
        // tool runs (builds, test suites) are legitimately silent between
        // `tool_call` and the terminal `tool_call_update`, but not
        // indefinitely (intent-hq/intent#5395: a `tool_call` whose completion
        // the adapter lost used to suppress the advisory for the whole idle
        // window). Once the last open call resolves, the standard threshold
        // applies to subsequent silence (`activity` was touched by the
        // resolving update, so the window restarts from that point).
        //
        // Terminal provider stall (intent-hq/intent#5395): silence past
        // [`provider_stall_terminal_ms`] with NO tool call open — or past the
        // longer [`open_tool_call_terminal_ms`] WITH a tool call open (the
        // reported opencode/grok signature: the tool's completion was lost
        // and the call hangs open forever) — ends the attempt with
        // `AcpError::ProviderStall`. Silence is zero `session/update` traffic
        // of any kind, so a long tool that keeps emitting `tool_call_update`
        // chunks resets the clock and is never killed. Breaking out drops
        // `prompt_fut` (its pending-map entry is cleaned by the transport's
        // drop guard, exactly like the idle-timeout early return in
        // `session::prompt`); the error then takes the ordinary terminal
        // path below (Error status, `agent:failed`, blocker attention raise)
        // and the worker's `handle_terminal_turn_failure` tears the hung
        // child down so a retry spawns fresh.
        let stall_threshold_ms = stream_stall_ms();
        let open_tool_stall_ms = open_tool_call_stall_ms();
        let stall_terminal_ms = provider_stall_terminal_ms();
        let open_tool_terminal_ms = open_tool_call_terminal_ms();
        let stall_check = Duration::from_millis(
            (stall_threshold_ms
                .min(open_tool_stall_ms)
                .min(stall_terminal_ms)
                .min(open_tool_terminal_ms)
                / 6)
            .clamp(10, 15_000),
        );
        let mut stall_emitted = false;
        let result = loop {
            let attempt_result = {
                // Scoped to this attempt: dropping `steer_turn` when the
                // attempt exits (including `Err` / timeout / stall / retry
                // backoff) revokes its cancel fence and closes `steer_splits`
                // before any retry sleep or post-loop finalization runs.
                let steer_turn =
                    self.agent_steer()
                        .begin_prompt_turn(agent_id, turn_id, activity.clone());
                let mut steer_splits = self.agent_steer().accept_splits(&steer_turn);
                let base_fut = async {
                    if let Some(input) = local.as_mut() {
                        if required {
                            let admission = input.required.take().ok_or_else(|| {
                                AcpError::Transport(
                                    "required monitor prompt already consumed".into(),
                                )
                            })?;
                            return Box::pin(session::prompt_with_required_admission(
                                input.connection,
                                acp_session_id,
                                prompt.clone(),
                                &activity,
                                admission,
                            ))
                            .await;
                        }
                        let guidance = match input.captured.as_mut() {
                            Some(original) => original.prepare().await,
                            None => None,
                        };
                        session::prompt_with_guidance(
                            input.connection,
                            acp_session_id,
                            prompt.clone(),
                            &activity,
                            guidance,
                        )
                        .await
                    } else {
                        conn.prompt(acp_session_id, prompt.clone(), &activity).await
                    }
                };
                // An Antigravity steer resolves the running prompt at once and
                // carries the rest of the turn on its own `session/prompt`:
                // follow the handoffs so the Intent turn ends only when the
                // last one resolves.
                let prompt_fut = async {
                    let first = base_fut.await;
                    self.follow_steer_handoffs(agent_id, &steer_turn, first)
                        .await
                };
                tokio::pin!(prompt_fut);
                let attempt_result = loop {
                    tokio::select! {
                        res = &mut prompt_fut => break res,
                        maybe = notifications.recv(), if !closed => match maybe {
                            Some(note) => {
                                activity.touch();
                                self.clear_stream_stall(&mut stall_emitted, workspace_id, agent_id)
                                    .await;
                                any_update_received = true;
                                updates_applied |= self
                                    .route_notification(&note, agent_id, workspace_id, &mut transcript)
                                    .await;
                            }
                            None => closed = true,
                        },
                        Some(reply) = steer_splits.recv() => {
                            // Output that arrived before the steer belongs to
                            // the row being closed.
                            while let Ok(note) = notifications.try_recv() {
                                activity.touch();
                                any_update_received = true;
                                updates_applied |= self
                                    .route_notification(&note, agent_id, workspace_id, &mut transcript)
                                    .await;
                            }
                            let split = self
                                .split_steered_segment(
                                    agent_id,
                                    workspace_id,
                                    turn_id,
                                    &mut transcript,
                                    &mut segment_started_at,
                                )
                                .await;
                            let _ = reply.send(split);
                        }
                        () = tokio::time::sleep(stall_check) => {
                            let silent_ms = activity.idle_ms();
                            let tool_call_open = transcript.open_tool_call_count() > 0;
                            let advisory_threshold_ms = if tool_call_open {
                                open_tool_stall_ms
                            } else {
                                stall_threshold_ms
                            };
                            if !stall_emitted && silent_ms >= advisory_threshold_ms {
                                stall_emitted = true;
                                tracing::warn!(
                                    agent = %agent_id,
                                    silent_ms,
                                    tool_call_open,
                                    "mid-turn stream stall — no session/update past threshold (monorepo#3402)"
                                );
                                self.publish_stalled_status_event(workspace_id, agent_id, silent_ms)
                                    .await;
                            }
                            let terminal_ms = if tool_call_open {
                                open_tool_terminal_ms
                            } else {
                                stall_terminal_ms
                            };
                            if silent_ms >= terminal_ms {
                                let open_tool_call = transcript.open_tool_call_label();
                                tracing::warn!(
                                    agent = %agent_id,
                                    silent_ms,
                                    terminal_ms,
                                    open_tool_call = open_tool_call.as_deref().unwrap_or("none"),
                                    "provider stall — no session/update past the terminal threshold; failing the turn (intent#5395)"
                                );
                                break Err(AcpError::ProviderStall {
                                    silent: Duration::from_millis(silent_ms),
                                    open_tool_call,
                                });
                            }
                        }
                    }
                };
                attempt_result
            };
            // Drain updates buffered before this attempt settled BEFORE the
            // retry decision: `prompt_fut` can win the `select!` with streamed
            // notes still sitting in the channel, and a retry armed on a
            // stale `any_update_received = false` would re-dispatch a prompt
            // that did produce output (duplicating it). The post-loop drain
            // below still runs for the final attempt; draining twice is
            // harmless (`try_recv` on an empty channel is a no-op).
            if attempt_result.is_err() {
                while let Ok(note) = notifications.try_recv() {
                    activity.touch();
                    self.clear_stream_stall(&mut stall_emitted, workspace_id, agent_id)
                        .await;
                    any_update_received = true;
                    updates_applied |= self
                        .route_notification(&note, agent_id, workspace_id, &mut transcript)
                        .await;
                }
            }
            // Codex validates its sandbox override at turn/start, not set_mode.
            // Only a recognized pre-start policy rejection may change modes and
            // replay the untouched prompt. Reuse the output/client-work guards
            // above, and recheck after the asynchronous mode change.
            if !required
                && !closed
                && !any_update_received
                && conn.client_request_seq() == client_request_watermark
            {
                if let (Err(error), Some(input)) = (&attempt_result, local.as_ref()) {
                    match intent_acp::codex_sandbox::fallback(
                        input.connection,
                        acp_session_id,
                        error,
                    )
                    .await
                    {
                        Ok(Some(mode)) => {
                            while let Ok(note) = notifications.try_recv() {
                                activity.touch();
                                any_update_received = true;
                                updates_applied |= self
                                    .route_notification(
                                        &note,
                                        agent_id,
                                        workspace_id,
                                        &mut transcript,
                                    )
                                    .await;
                            }
                            if any_update_received
                                || notifications.is_closed()
                                || conn.client_request_seq() != client_request_watermark
                            {
                                break attempt_result;
                            }
                            tracing::warn!(agent = %agent_id, mode, "Codex sandbox rejected by policy; retrying with a stricter mode");
                            self.publish_status_event(
                                workspace_id,
                                agent_id,
                                "prompt",
                                &format!(
                                    "Codex policy requires {mode}; retrying before work started."
                                ),
                                "info",
                            )
                            .await;
                            if let Some(original) =
                                local.as_mut().and_then(|input| input.captured.as_mut())
                            {
                                original.recapture();
                            }
                            continue;
                        }
                        Err(error) => break Err(error),
                        Ok(None) => {}
                    }
                }
            }
            match &attempt_result {
                Err(e)
                    if !required
                        && fetch_retry_attempt < MAX_TRANSIENT_PROMPT_FETCH_RETRIES
                        && !closed
                        && !any_update_received
                        && conn.client_request_seq() == client_request_watermark
                        && intent_acp::is_transient_provider_fetch_failure(e) =>
                {
                    fetch_retry_attempt += 1;
                    let delay = Duration::from_millis(
                        transient_prompt_retry_base_ms() << (fetch_retry_attempt - 1),
                    );
                    tracing::warn!(
                        agent = %agent_id,
                        error = %e,
                        attempt = fetch_retry_attempt,
                        delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                        "transient provider fetch failure — retrying session/prompt (monorepo#3007)"
                    );
                    if let Some(original) = local.as_mut().and_then(|input| input.captured.as_mut())
                    {
                        original.recapture();
                    }
                    tokio::time::sleep(delay).await;
                    // Re-drain after the backoff: a straggling update (or a
                    // channel close) can land DURING the sleep, and
                    // re-dispatching without observing it would duplicate
                    // output the provider already streamed. If the recheck
                    // flips any guard, fall through to classification with
                    // this attempt's error instead of retrying.
                    while let Ok(note) = notifications.try_recv() {
                        activity.touch();
                        self.clear_stream_stall(&mut stall_emitted, workspace_id, agent_id)
                            .await;
                        any_update_received = true;
                        updates_applied |= self
                            .route_notification(&note, agent_id, workspace_id, &mut transcript)
                            .await;
                    }
                    if any_update_received || conn.client_request_seq() != client_request_watermark
                    {
                        tracing::warn!(
                            agent = %agent_id,
                            attempt = fetch_retry_attempt,
                            "output arrived during retry backoff — abandoning retry (monorepo#3007)"
                        );
                        // `fetch_retry_attempt` was already bumped for the
                        // retry that is now abandoned: the failing attempt is
                        // the one dispatched BEFORE that bump.
                        post_output_transient_fetch_failure =
                            Some((fetch_retry_attempt, retry_guard_cause(any_update_received)));
                        break attempt_result;
                    }
                }
                Err(e)
                    if (any_update_received
                        || conn.client_request_seq() != client_request_watermark)
                        && intent_acp::is_transient_provider_fetch_failure(e) =>
                {
                    post_output_transient_fetch_failure = Some((
                        fetch_retry_attempt + 1,
                        retry_guard_cause(any_update_received),
                    ));
                    break attempt_result;
                }
                _ => break attempt_result,
            }
        };
        // Streamed output also proves the provider holds the prompt.
        if result.is_ok() || any_update_received {
            if let Some(captured) = local.as_ref().and_then(|input| input.captured.as_ref()) {
                captured.guidance_delivered();
            }
        }
        // Drain updates buffered before the prompt response resolved. Each
        // drained note is streamed activity that arrived BEFORE the prompt
        // settled (`prompt_fut` can win the `select!` while updates sit
        // buffered — e.g. an agent sending its final update and response
        // back-to-back), so `activity.touch()` here counts it against the
        // silent tail captured below; without it such a turn would read as
        // carrying a long tail it never had.
        while let Ok(note) = notifications.try_recv() {
            activity.touch();
            self.clear_stream_stall(&mut stall_emitted, workspace_id, agent_id)
                .await;
            any_update_received = true;
            updates_applied |= self
                .route_notification(&note, agent_id, workspace_id, &mut transcript)
                .await;
        }
        // Silent tail of the turn (intent-hq/monorepo#2669): ms of
        // `session/update` silence between the turn's last streamed activity
        // (buffered drain included) and the prompt resolving. In that
        // incident bloated sessions resolved a clean `end_turn` after
        // 11-13 min of total silence — the daemon held this exact signal
        // (`activity.idle_ms()`) and discarded it; now it is recorded for
        // `agent.diagnostics` and, past [`silent_tail_suspect_ms`], stamped
        // on the terminal `agent:idle` payload below.
        let silent_tail_ms = activity.idle_ms();
        // §7.1 deterministic attach + held-text flush + block finalization +
        // post-persist marker scans, shared with harness-wake turns. Runs on
        // the error path too so `turn_attachments` cannot leak to a later turn;
        // the interrupt/abort path (worker dropped) is covered by the next
        // turn's drain + the registry TTL.
        let FinalizedTurn {
            message_id,
            usage_cost: turn_cost,
            tool_tally,
            blocks,
            block_count,
            trailing_blocks,
            preview_text_blocks,
            markers,
        } = self
            .finalize_turn_transcript(workspace_id, agent_id, transcript)
            .await;
        // Split the PromptOutcome into its stop reason, the optional
        // end-of-turn usage snapshot (persisted below once the turn's message
        // is durable), and the raw `_meta` payload — the fallback usage
        // source for providers that bill only there (grok's `_meta.usage`
        // whole-prompt bill, intent-hq/intent#3803).
        let mut turn_usage = None;
        let mut turn_meta = None;
        let result = result.map(|outcome| {
            turn_usage = outcome.usage;
            turn_meta = outcome.meta;
            outcome.stop_reason
        });
        let turn_started_at = segment_started_at;
        let last_response_summary = last_response_summary(&blocks);
        // Set only AFTER the successful store append below, so the terminal
        // emit can never advertise a `messageId` for a row that was never
        // written (append failures `?`-propagate before the emit).
        let mut message_persisted = false;
        // Silent-redrive eligibility (monorepo#764): the transport closed
        // before the turn streamed ANYTHING (no session/update applied, zero
        // transcript blocks) — the prompt provably never produced output, so
        // the worker may redrive it once on a fresh child. Classified here,
        // BEFORE the terminal emits below, so a redriven attempt never
        // flashes a failed turn at the FE. Any error after streamed content
        // keeps the existing terminal emit path unchanged.
        // Remote node shutdown / restart interruption: the node stopped or
        // refused this agent because the node daemon is shutting down (e.g. an
        // intentd update), or restarted without journaling an exit. Enroll it
        // as interrupted (suppressing both pre-output silent redrive into the
        // shutting-down node and terminal failure) so it auto-resumes with the
        // standard harness-interruption continuation once the node reconnects.
        if matches!(&result, Err(e) if is_node_shutdown_transport_error(e)) {
            let err = result.expect_err("node shutdown implies Err");
            return self
                .enroll_node_restart_interrupted_turn(
                    agent_id,
                    workspace_id,
                    message_id,
                    turn_started_at,
                    blocks,
                    tool_tally,
                    turn_id,
                    err,
                )
                .await;
        }
        // A remote agent's automatic switch (quota failover, or the timed
        // return home) is unconfirmed until the node runs it: the node
        // starts the agent asynchronously, so a start failure (a backup not
        // signed in there, a failed checkout) surfaces as this first prompt
        // failing before any output. Undo the switch and fail with what to
        // do — never a silent redrive or a further failover
        // (intent-hq/intent#8317).
        let remote_switch_failed = match &result {
            Err(e)
                if !updates_applied
                    && blocks.is_empty()
                    && !matches!(e, AcpError::PromptIdleTimeout(_))
                    && !intent_acp::is_quota_exceeded(e)
                    && self.remote_switch_pending(agent_id) =>
            {
                self.fail_remote_failover(workspace_id, agent_id, &e.to_string())
                    .await
            }
            _ => None,
        };
        let pre_output_transport_failure = matches!(&result, Err(e) if transport_closed_error(e))
            && !updates_applied
            && blocks.is_empty()
            && remote_switch_failed.is_none();
        // Stale-cancel classification (see [`PROMPT_SPURIOUS_CANCEL_PREFIX`]).
        // `redrive_spurious_cancel` is set only when the turn worker took a
        // fresh stale-cancel mark for this attempt. A client request
        // (permission prompt, fs write, terminal) means the turn may have had
        // side effects or a user decision, so it settles instead.
        let spurious_cancel = redrive_spurious_cancel
            && matches!(&result, Ok(StopReason::Cancelled))
            && !closed
            && !any_update_received
            && conn.client_request_seq() == client_request_watermark
            && blocks.is_empty();
        // Idle-timeout classification (warn-and-continue): the turn went the
        // whole idle window with no `session/update` traffic. The partial
        // transcript (if any) is flushed and the normal `agent:stream:end`
        // below still fires, but `agent:failed` is suppressed — the turn
        // worker decides between a warning redrive and (once the consecutive
        // cap is spent) the terminal path, which emits `agent:failed` itself.
        let prompt_idle_timeout = matches!(&result, Err(AcpError::PromptIdleTimeout(_)));
        // Whether the timed-out turn saw ANY `session/update` before going
        // silent — intervening activity that resets the worker's consecutive-
        // timeout counter (marked via the wrapped error's suffix below). Keyed
        // off `any_update_received`, not `updates_applied`: unmapped variants
        // (plan/thought/mode/usage) also reset the idle timer, so they must
        // count as activity for the streak accounting too.
        let idle_timeout_streamed =
            prompt_idle_timeout && (any_update_received || !blocks.is_empty());
        // Sleep-induced turn failure: the turn died with a transient upstream
        // disconnect or provider-fetch failure AND a host suspend overlapped
        // its active window `[turn_started, now]`. Enroll it as interrupted (so the wake
        // orchestrator in Task D can resume it via `session/load`) instead of
        // surfacing a hard terminal failure. Gated on an injected
        // [`SuspendOverlapQuery`]: absent (read-only / unit wiring, or
        // `wakeResume` disabled), this is always false and failures keep
        // today's behavior. Placed BEFORE the plain persist + terminal emits
        // below so it takes precedence over the pre-output silent-redrive path
        // (monorepo#764) for the suspend-overlapping case — a `session/load`
        // resume preserves the partial turn, which a fresh-child redrive would
        // not. `PromptIdleTimeout` is classified non-transient, so an idle
        // timeout never routes here.
        let suspend_interrupt = matches!(&result, Err(e)
            if intent_acp::is_transient_upstream_disconnect(e)
                || intent_acp::is_transient_provider_fetch_failure(e))
            && self
                .suspend_tracker
                .as_ref()
                .and_then(|t| t.did_suspend_overlap(turn_started, Instant::now()))
                .is_some();
        if suspend_interrupt {
            // `matches!` above guarantees the `Err` arm.
            let err = result.expect_err("suspend_interrupt implies Err");
            // The enrollment's interrupt flush records the turn's terminal
            // tool calls (§5.36) when it appends the row.
            return self
                .enroll_suspend_interrupted_turn(
                    agent_id,
                    workspace_id,
                    message_id,
                    turn_started_at,
                    blocks,
                    tool_tally,
                    turn_id,
                    err,
                )
                .await;
        }
        if spurious_cancel {
            tracing::warn!(
                agent = %agent_id,
                "prompt resolved cancelled before any output right after a daemon cancel — handing it back to the worker for one redrive"
            );
            trace_stream_lifecycle(
                Some(message_id.as_str()),
                "message",
                "spurious_cancel",
                Some(turn_started.elapsed()),
                block_count,
                "redrive",
            );
        }
        // Record the silent tail for `agent.diagnostics`
        // (intent-hq/monorepo#2669). A pre-output transport failure is
        // excluded: the attempt is invisible (the worker may silently
        // redrive it), so its tail must not overwrite the last VISIBLE
        // turn's record. Also skipped when the agent's session row is
        // already gone: `agent.delete` does not stop a running turn, so a
        // turn settling after the delete's `clear_turn_silent_tail` sweep
        // would otherwise resurrect the entry for the daemon lifetime.
        // Best-effort — a delete interleaving between this check and the
        // insert leaves one stale u64, which the diagnostics read (it
        // iterates live sessions) never serves.
        if !pre_output_transport_failure
            && !spurious_cancel
            && self.store.get_agent_session_summary(agent_id).await.is_ok()
        {
            self.record_turn_silent_tail(agent_id, silent_tail_ms);
        }
        // Suspicious bare normal ending (intent-hq/monorepo#2669): the turn
        // completed normally after a sustained silent tail — the incident
        // signature of a silently-truncated turn under session bloat. Both
        // normal stop reasons (`end_turn` / `stream_complete`, the same set
        // the abnormal-finish filter below treats as unremarkable) qualify:
        // the incident harness happened to resolve `end_turn`, but a harness
        // ending a truncated turn with `stream_complete` reads identically
        // everywhere else and must not dodge the annotation. Advisory only
        // (healthy long tool-free inference tails exist): stamped on the
        // terminal `agent:idle` payload below as `silentTailMs` +
        // `suspectedTruncated: true` so coordinators and the monorepo#1016
        // stall-annotation consumers get a machine-readable signal; the turn
        // itself is never failed.
        let suspected_truncated = silent_tail_ms >= silent_tail_suspect_ms()
            && result
                .as_ref()
                .ok()
                .and_then(|stop| serde_json::to_value(stop).ok())
                .is_some_and(|v| matches!(v.as_str(), Some("end_turn" | "stream_complete")));
        if suspected_truncated {
            tracing::warn!(
                agent = %agent_id,
                silent_tail_ms,
                "turn resolved normally after a sustained silent tail — suspected truncation (monorepo#2669)"
            );
        }
        // Auto-redrive decision (intent-hq/monorepo#2863): a suspected-
        // truncated turn on a DELEGATED agent whose assigned task is still
        // in_progress (and that has no persisted completion report) is sent
        // back to the agent with a system nudge instead of surfacing a
        // normal idle/completion to watchers — in the incident a single
        // manual nudge restored productivity instantly every time.
        // Bounded per stall episode: streamed activity before the silence
        // restarts the consecutive accounting at 1 (real progress, same
        // semantics as the idle-timeout streak); a fully silent truncated
        // turn increments it; past MAX_CONSECUTIVE_TRUNCATION_REDRIVES the
        // turn falls through to today's idle + advisory fields, which the
        // #1016 stall-annotation path surfaces to the parent. Excluded and
        // left to today's behavior: root/user-facing agents and taskless
        // agents (WARN + advisory only, per the issue's guard scope),
        // question-bearing turns (the redrive would bury the pending Q&A
        // the user has not yet answered), and turns with a ready-to-send
        // queue entry (the imminent drain is itself the nudge). The counter
        // clears on any clean (non-truncated) completion — the stall
        // episode is over.
        let mut truncation_terminal_outcome = "suspected_truncated_ineligible";
        let truncation_redrive = if suspected_truncated
            && !compaction
            && !markers.questions_persisted
            && !self.has_ready_to_send(agent_id)
            && self.truncation_redrive_eligible(agent_id).await
        {
            if any_update_received {
                self.clear_truncation_redrives(agent_id);
            }
            let streak = self.bump_truncation_redrives(agent_id);
            if streak <= MAX_CONSECUTIVE_TRUNCATION_REDRIVES {
                tracing::warn!(
                    agent = %agent_id,
                    streak,
                    silent_tail_ms,
                    "suspected truncation on a delegated in-task agent — arming auto-redrive (monorepo#2863)"
                );
                self.arm_truncation_redrive(agent_id);
                true
            } else {
                truncation_terminal_outcome = "truncation_cap_exhausted";
                tracing::warn!(
                    agent = %agent_id,
                    streak,
                    "suspected truncation — consecutive-redrive cap spent, falling through to idle + advisory (monorepo#2863)"
                );
                false
            }
        } else {
            if !suspected_truncated && result.is_ok() {
                self.clear_truncation_redrives(agent_id);
            }
            false
        };
        // Unwatched background jobs: a delegated agent that ends its turn
        // while a provider background job runs, with nothing set to wake it,
        // sits idle until someone notices. The first time for each job the
        // idle is held back and the turn worker injects a reminder turn; once
        // every job was reminded, the idle carries `unwatchedBackgroundJobs`
        // so the parent's wake flags the stall. A monitor-wake turn
        // (`required`) has no worker to inject the reminder, so it only
        // stamps. The reminder-turn marker is consumed on every turn end.
        let reminder_turn = self.take_background_job_reminder_turn(agent_id);
        let unwatched_jobs = if matches!(&result, Ok(stop) if *stop != StopReason::Cancelled)
            && !compaction
            && !truncation_redrive
            && !markers.questions_persisted
            && !self.has_ready_to_send(agent_id)
        {
            self.unwatched_background_jobs(agent_id).await
        } else {
            None
        };
        let background_job_reminder = !required
            && unwatched_jobs.as_ref().is_some_and(|(generation, jobs)| {
                self.arm_background_job_reminder(agent_id, generation, jobs, reminder_turn)
            });
        // The agent asked to be compacted when this turn ends: the worker
        // compacts it and then continues its work, so the turn's end is not a
        // completion. A turn that failed, was stopped or asked the user a
        // question does not continue; the first two also drop the request.
        let self_compaction = if compaction || !self.self_compaction_requested(agent_id) {
            false
        } else if required || !matches!(&result, Ok(stop) if *stop != StopReason::Cancelled) {
            self.take_self_compaction(agent_id);
            false
        } else {
            !markers.questions_persisted
        };
        // Abnormal finish reason (PROTOCOL §7): a turn that resolved with a
        // non-`end_turn` stop reason (`refusal`, `max_tokens`,
        // `max_turn_requests`, …) is durably tagged on the assistant row so
        // clients can render the ending after a reload. Normal endings
        // (`end_turn` / `stream_complete`) carry only the §7.4 turn window.
        // A zero-output abnormal turn still persists an
        // empty marker row (mirroring the §7.2 pre-first-token interrupt
        // marker): `agent:idle` / `agent:stream:end` are ephemeral, so the
        // row is the only durable record of the ending.
        let abnormal_finish_reason = result
            .as_ref()
            .ok()
            .map(|stop| serde_json::to_value(stop).unwrap_or(Value::Null))
            .filter(|v| !matches!(v.as_str(), Some("end_turn" | "stream_complete") | None));
        if !compaction
            && !spurious_cancel
            && (!blocks.is_empty() || abnormal_finish_reason.is_some())
        {
            let mut blocks = blocks;
            if !blocks.is_empty() {
                self.rewrite_remote_artifact_links_in_blocks(workspace_id, agent_id, &mut blocks)
                    .await;
            }
            let ended_at = now_iso();
            let mut row_metadata = turn_timing_metadata(&turn_started_at, &ended_at);
            if let Some(reason) = &abnormal_finish_reason {
                row_metadata["finishReason"] = reason.clone();
            }
            // Prestaged variant (0109, intent-hq/intent#3884 part 2): heavy
            // tool bodies were staged mid-turn as their calls completed and
            // sit in the transcript as placeholders — the append adopts those
            // rows (reconciling any stale ones) so the turn-end write carries
            // only the delta, not the heavy bytes again.
            let append = self
                .store
                .append_agent_message_prestaged(
                    agent_id,
                    &message_id,
                    "assistant",
                    &Value::Array(blocks),
                    Some(&row_metadata),
                    &ended_at,
                )
                .await;
            let message = match append {
                Ok(message) => message,
                Err(e) => {
                    // The envelope will never be appended (the live guard
                    // clears the slot on this exit): reap the turn's staged
                    // rows now instead of leaving orphans until the next
                    // `Store::open` sweep. Guarded server-side — a no-op when
                    // a racing teardown flush already persisted the envelope
                    // under this id (its append adopted the rows).
                    if let Err(del) = self
                        .store
                        .delete_prestaged_agent_message_payloads(&message_id)
                        .await
                    {
                        tracing::warn!(
                            agent = %agent_id,
                            message_id = %message_id,
                            error = %del,
                            "failed to reap prestaged payloads after append failure (#3884)"
                        );
                    }
                    // Exits before the bookkeeping below: still count the
                    // turn's terminal tool calls (§5.36).
                    self.flush_tool_tally_detached(agent_id, workspace_id, tool_tally.claim());
                    return Err(e);
                }
            };
            trace_stream_lifecycle(
                Some(message_id.as_str()),
                "message",
                "assistant_persisted",
                Some(turn_started.elapsed()),
                block_count,
                if result.is_ok() { "complete" } else { "failed" },
            );
            self.invalidate_agent_list_cache(workspace_id);
            // Persisted-row event pair (PROTOCOL §6.5): the assistant turn
            // flush emits `agent:message` + `agent:last-message` like every
            // other transcript persist, so preview subscribers learn the
            // final persisted `lastToolUse` with zero follow-up RPCs (the
            // streaming activity preview carries no tool input).
            self.publish_agent_message_events(workspace_id, agent_id, &message, turn_id)
                .await;
            message_persisted = true;
        }
        if message_persisted {
            self.surface_persisted_turn_markers(workspace_id, agent_id, &message_id, &markers)
                .await;
        }
        // The turn's message is now durable: clear the live-turn slot so the next
        // `chat.subscribe` snapshot reflects the persisted message (not a stale
        // in-flight copy) BEFORE the terminal `stream:end` is observed. The guard
        // remains as the abort-path fallback. A PINNED slot is left for the
        // teardown flush that owns it (monorepo#2110) — see
        // [`clear_unpinned_live_turn`](Self::clear_unpinned_live_turn).
        self.clear_unpinned_live_turn(agent_id);
        // Turn-end usage bookkeeping, detached (monorepo#738): the global
        // usage-stats recording (fold this turn's token delta + run counters
        // into the current UTC hour bucket of `usage_stats_hourly`) and the
        // live token-usage update (§5.23: REPLACE the session's cumulative
        // snapshot — never sum, ACP counts are cumulative per session — then
        // re-aggregate the workspace tally and emit
        // `workspace:tokenUsage-changed`) run in a spawned task so the
        // terminal `agent:stream:end` below never waits on them —
        // `workspace:tokenUsage-changed` therefore has NO ordering guarantee
        // relative to `agent:stream:end` (the FE handles it independently and
        // no contract depends on the order). Best-effort: failures are logged
        // and never fail the turn.
        //
        // Ordering WITHIN the bookkeeping is still load-bearing: the stats
        // delta is computed against the previously persisted snapshot, so
        // `record_turn_usage_stats` runs before `persist_turn_token_usage`
        // replaces it, and tasks for the SAME agent are chained (each awaits
        // its predecessor via [`TurnBookkeeping`]) so a delayed task from
        // turn N can neither skew turn N+1's stats delta nor overwrite its
        // newer cumulative snapshot.
        // A stale-cancel attempt is not a completed run (the redrive is), but
        // any usage the provider reported for it is still recorded —
        // including a `_meta`-only bill (grok), which the task below resolves
        // via `prompt_meta_turn_usage`, so `turn_meta` alone also schedules it.
        let run_completed = result.is_ok() && !spurious_cancel;
        let tool_tally = tool_tally.claim();
        if turn_usage.is_some()
            || turn_cost.is_some()
            || turn_meta.is_some()
            || run_completed
            || !tool_tally.is_zero()
        {
            let services = self.clone();
            let agent_id_task = agent_id.clone();
            let workspace_id_task = workspace_id.clone();
            let turn_duration = turn_started.elapsed();
            // Capture the turn-end wall clock next to the duration so the two
            // stay consistent: the bookkeeping task below may queue behind a
            // predecessor before it records, and a later clock read would push
            // both the hourly bucket and the per-minute spread window past the
            // real turn end.
            let turn_end = time::OffsetDateTime::now_utc();
            let turn_usage = turn_usage.take();
            let turn_meta = turn_meta.take();
            let prev = self
                .turn_bookkeeping
                .lock()
                .ok()
                .and_then(|mut chain| chain.remove(agent_id));
            let handle = self.store_tasks.spawn_draining(async move {
                if let Some(prev) = prev {
                    let _ = prev.await;
                }
                // grok fallback (intent-hq/intent#3803): no standard report,
                // but the turn's `_meta` may carry the whole-prompt bill —
                // synthesize the standard per-turn report from it so the
                // ordinary seam below ingests it (SUM, grok is PerTurn). A
                // present standard report always wins; runs after the
                // predecessor await so its provider read cannot race turn
                // N-1's bookkeeping.
                let (turn_usage, turn_cost) = if turn_usage.is_none() {
                    match services
                        .prompt_meta_turn_usage(
                            &agent_id_task,
                            &workspace_id_task,
                            turn_meta.as_ref(),
                        )
                        .await
                    {
                        Some((usage, cost)) => (Some(usage), turn_cost.or(cost)),
                        None => (turn_usage, turn_cost),
                    }
                } else {
                    (turn_usage, turn_cost)
                };
                services
                    .record_turn_usage_stats_with_tools(
                        &agent_id_task,
                        &workspace_id_task,
                        turn_usage.as_ref(),
                        turn_duration,
                        turn_end,
                        run_completed,
                        tool_tally,
                    )
                    .await;
                // A turn with neither report has nothing to persist; either
                // one alone still updates its half of the snapshot.
                if turn_usage.is_some() || turn_cost.is_some() {
                    services
                        .persist_turn_token_usage(
                            &agent_id_task,
                            &workspace_id_task,
                            turn_usage.as_ref(),
                            turn_cost,
                        )
                        .await;
                }
            });
            if let Some(handle) = handle {
                if let Ok(mut chain) = self.turn_bookkeeping.lock() {
                    chain.insert(agent_id.clone(), handle);
                }
            }
        }
        // Stale daemon cancel: nothing was persisted and no terminal event
        // fires — the turn worker redrives the prompt and that attempt closes
        // the turn (see [`PROMPT_SPURIOUS_CANCEL_PREFIX`]).
        if spurious_cancel {
            return Err(Error::Internal(format!(
                "{PROMPT_SPURIOUS_CANCEL_PREFIX} stopReason cancelled"
            )));
        }
        // Post-output transient fetch failure (intent-hq/intent#5419): the
        // turn is about to fail terminally exactly as today (Error status,
        // `agent:failed`, no redrive), but the death would otherwise only be
        // discovered later by a delegation-group watch or a coordinator
        // reading the log. Raise a blocker-style attention request on the
        // dying agent through the SAME shared op `ws.agent.reportBlocker`
        // uses — pending fields persisted on the session, linked task →
        // `blocked`, immediate parent + watcher wakes — so whoever is waiting
        // on the agent hears about it at once. Placed AFTER the assistant-row
        // persist so the transcript notice lands after the streamed partial,
        // and BEFORE the terminal persist/emits below: the agent is busy
        // here, so the op parks the user-facing surfacing on the deferred
        // registry and the `Err` arm's `flush_deferred_attention` surfaces it
        // ahead of `agent:failed`. The attention columns are written by the
        // narrow `set_attention_request` writer (not the full-row update the
        // terminal persist uses), so the two writes cannot clobber each
        // other; `park_attention_write` guards only the workspace-level
        // `raise_attention` flag, which this path never touches. Best-effort:
        // a failed raise logs and the terminal path proceeds unchanged.
        if let Some((attempts, cause)) = post_output_transient_fetch_failure {
            if let Err(e) = &result {
                tracing::warn!(
                    agent = %agent_id,
                    error = %e,
                    attempts,
                    cause,
                    "transient provider fetch failure after output/side effect — not retrying in place; attention raised (monorepo#5419)"
                );
                let reason = format!(
                    "Turn failed with a transient provider fetch failure after {cause} \
                     (attempt {attempts} of {}; error class: transient provider fetch failure). \
                     The in-place retry only applies to attempts with no streamed output and no \
                     side-effecting client request, so the turn was not retried and the agent is \
                     stopping with status error. Provider error: {e}",
                    MAX_TRANSIENT_PROMPT_FETCH_RETRIES + 1
                );
                if let Err(raise_err) = self
                    .agent_request_attention_op(
                        workspace_id.clone(),
                        "blocker".to_string(),
                        reason,
                        Some(agent_id.clone()),
                    )
                    .await
                {
                    tracing::warn!(
                        agent = %agent_id,
                        error = %raise_err,
                        "failed to raise attention for the post-output transient fetch failure (monorepo#5419)"
                    );
                }
            }
        }
        // Terminal provider stall (intent-hq/intent#5395): the select loop
        // above ended the attempt because the provider went silent past
        // [`provider_stall_terminal_ms`] with no tool call in flight, or past
        // [`open_tool_call_terminal_ms`] with a tool call hung open. Same
        // terminal path and same blocker-style attention raise as the #5419
        // block above (ordering, deferred flush, and best-effort semantics
        // identical), so the parent / watchers / user learn about the hang at
        // once instead of after an hour of "Thinking".
        if let Err(AcpError::ProviderStall {
            silent,
            open_tool_call,
        }) = &result
        {
            let reason = match open_tool_call {
                Some(label) => format!(
                    "{PROVIDER_STALL_BLOCKER_PREFIX}no session/update from the provider for \
                     {silent:?} with tool call {label} still open (open-tool terminal threshold \
                     {:?}; error class: provider stall). The tool call never reported completion \
                     and emitted nothing for the whole window, so the turn was failed instead of \
                     waiting for the idle timeout; the agent is stopping with status error and its \
                     provider process is restarted on the next turn. Retry the turn to continue.",
                    Duration::from_millis(open_tool_terminal_ms),
                ),
                None => format!(
                    "{PROVIDER_STALL_BLOCKER_PREFIX}no session/update from the provider for \
                     {silent:?} with no tool call in flight (terminal threshold {:?}; error class: \
                     provider stall). The provider is neither streaming nor running a tool, so the \
                     turn was failed instead of waiting for the idle timeout; the agent is stopping \
                     with status error and its provider process is restarted on the next turn. Retry \
                     the turn to continue.",
                    Duration::from_millis(stall_terminal_ms),
                ),
            };
            // The reserved reason prefix marks it daemon-raised, so the
            // agent's next successful turn clears it (intent-hq/intent#7182).
            if let Err(raise_err) = self
                .agent_request_attention_op(
                    workspace_id.clone(),
                    "blocker".to_string(),
                    reason,
                    Some(agent_id.clone()),
                )
                .await
            {
                tracing::warn!(
                    agent = %agent_id,
                    error = %raise_err,
                    "failed to raise attention for the provider stall (intent#5395)"
                );
            }
        }

        // Durable-before-observable for the streaming terminal-failure path
        // (monorepo#2050): an ordinary mid-turn `session/prompt failed:` error
        // is terminal, and this function emits its own terminal
        // `agent:stream:end` + `agent:failed` below. Persist `status = error` +
        // `stop_reason` FIRST — ahead of those emits — and stash the persisted
        // context so the turn worker's `handle_terminal_turn_failure` reuses it
        // (recording the identical-failure streak and writing the Error status
        // EXACTLY once, monorepo#840). Excluded and left to their existing
        // handling: the pre-output transport failure (suppressed for a possible
        // silent redrive) and the idle timeout (warn-and-continue; the worker
        // owns the warn/terminal decision and its own persist). A benign
        // provider-resolved cancel (JSON-RPC `-32800`, or a "cancelled"
        // message) is NOT persisted as an Error — it is the expected outcome of
        // a concurrent stop/cancel — classified here with the SAME predicate
        // the worker's benign check uses so the two verdicts cannot drift. The
        // wrapped text matches the ordinary error the final `map_err` returns
        // below, so the persisted `stop_reason` is byte-identical to what the
        // worker would have written.
        //
        // Auth-required prompt failure (intent-hq/intent#3941): resolved BEFORE
        // the persist seam so the persisted `stop_reason` and the returned
        // error carry the identical actionable message. The provider's cached
        // auth verdict is demoted to a hard `false` so follow-up spawns fail
        // fast at the create/delegate gate instead of dying on their first
        // turn. Falls back to the opaque wrapper when the agent's provider
        // cannot be resolved from the session row.
        let prompt_auth_error = match &result {
            Err(e)
                if !pre_output_transport_failure
                    && !prompt_idle_timeout
                    && is_acp_auth_required(e) =>
            {
                match self
                    .store
                    .get_agent_session_token_usage(workspace_id, agent_id)
                    .await
                {
                    Ok((_, _, provider, _)) => match resolve_provider_id(
                        provider.as_deref(),
                        derived_default_provider(&self.effective_settings()).as_deref(),
                    ) {
                        Some(provider_id) => {
                            self.auth_owner(agent_id, &provider_id).await.demote();
                            Some(provider_id)
                        }
                        None => None,
                    }
                    .map(|provider_id| {
                        crate::execution_call::ai_authorization_error(
                            Error::InvalidParams(format!(
                                "session/prompt: {}",
                                crate::provider_auth::not_authenticated_message(&provider_id)
                            )),
                            &provider_id,
                            intent_core::execution::ExecutionAuthorizationReason::Rejected,
                        )
                    }),
                    Err(e) => {
                        tracing::warn!(agent = %agent_id, error = %e, "read provider for auth-failure mapping failed");
                        None
                    }
                }
            }
            _ => None,
        };
        let prompt_actionable_error = remote_switch_failed
            .or(prompt_auth_error)
            .or_else(|| result.as_ref().err().and_then(prompt_size_error));
        // Quota-exhaustion observation: resolved in the SAME pre-persist seam
        // as the auth mapping above, for the same reason — this is the last
        // place the structured `AcpError` still exists, before the final
        // `map_err` flattens it into the `session/prompt failed: …` wrapper.
        //
        // Unlike the auth branch this changes NOTHING durable: the wrapped
        // error, the persisted `stop_reason`, and the returned error are
        // byte-identical to before, and the failure stays terminal exactly as
        // today. The sole consumer is the additive `errorCode`/`providerId`
        // stamp on the `agent:failed` emit below, which lets the FE offer
        // "retry on another provider" without string-matching the rendered
        // prose. Guarded by the same two suppression predicates as that emit
        // (a pre-output transport failure and an idle timeout both defer their
        // terminal events to the turn worker) so the provider read only costs
        // a row on a failure this path actually reports.
        let (prompt_quota_failure, prompt_quota_provider) = match &result {
            Err(e)
                if !pre_output_transport_failure
                    && !prompt_idle_timeout
                    && intent_acp::is_quota_exceeded(e) =>
            {
                (
                    true,
                    session_provider_id(self, workspace_id, agent_id).await,
                )
            }
            _ => (false, None),
        };
        // Backup failover (PROTOCOL §5.54): a quota rejection with an untried
        // backup profile of the same base switches the agent onto it here,
        // before any terminal effect, so this attempt is swallowed — no
        // Error status / stop_reason, no `agent:failed` — and the turn worker
        // redrives the same user message on the backup. Output this attempt
        // already persisted stays in the transcript. Only a worker-armed turn
        // can fail over, and the chain is bounded per user turn.
        let quota_outcome =
            if !compaction && prompt_quota_failure && prompt_actionable_error.is_none() {
                self.try_quota_failover(
                    workspace_id,
                    agent_id,
                    prompt_quota_provider.as_deref(),
                    &result
                        .as_ref()
                        .err()
                        .map(ToString::to_string)
                        .unwrap_or_default(),
                )
                .await
            } else {
                crate::quota_failover::QuotaFailoverOutcome::Terminal
            };
        let quota_failover = quota_outcome.switched();
        // A remote agent whose backups cannot run on its machine fails with
        // the actionable message instead of the raw quota error.
        let prompt_actionable_error =
            prompt_actionable_error.or_else(|| quota_outcome.into_refusal());
        if let Err(e) = &result {
            if !compaction
                && !pre_output_transport_failure
                && !prompt_idle_timeout
                && !quota_failover
            {
                let fallback = Error::Internal(format!("session/prompt failed: {e}"));
                let wrapped = prompt_actionable_error.as_ref().unwrap_or(&fallback);
                if !crate::agent_manager::prompt_cancellation_error(wrapped) {
                    let classification = prompt_quota_failure.then(|| {
                        crate::agent_manager::TerminalErrorClassification::quota_exceeded(
                            prompt_quota_provider.clone(),
                        )
                    });
                    let persist = crate::agent_manager::persist_terminal_error_status_via_services_with_classification(
                        self,
                        agent_id,
                        workspace_id,
                        &wrapped.to_string(),
                        classification,
                    )
                    .await;
                    self.stash_pending_terminal_error(agent_id, persist);
                    trace_stream_lifecycle(
                        Some(message_id.as_str()),
                        "message",
                        "terminal_failure",
                        Some(turn_started.elapsed()),
                        block_count,
                        "failed",
                    );
                }
            }
        }
        // Exactly ONE terminal stream:end — complete and error both map here
        // (§7), EXCEPT a pre-output transport failure (monorepo#764): the
        // worker either redrives the prompt (the redriven attempt emits the
        // turn's terminal events) or, when the one-retry budget is spent,
        // emits the pair itself via the terminal-failure path.
        //
        // The payload carries `messageId` when the turn persisted an
        // assistant message, and `trailingBlocks` (the drained AtTurnEnd
        // blocks, byte-identical to the persisted trailing blocks, in
        // registration order) when any were drained — omitted otherwise
        // (monorepo#732 fix wave: live delivery of turn-end attachments).
        if !pre_output_transport_failure {
            let outcome = if quota_failover {
                "quota_failover"
            } else if result.is_err() {
                "failed"
            } else if suspected_truncated && truncation_redrive {
                "suspected_truncated_redrive"
            } else if suspected_truncated {
                truncation_terminal_outcome
            } else if background_job_reminder {
                "background_job_reminder"
            } else {
                "complete"
            };
            trace_stream_lifecycle(
                Some(message_id.as_str()),
                "message",
                "agent_stream_end",
                Some(turn_started.elapsed()),
                block_count,
                outcome,
            );
            let end_data = stream_end_payload(StreamEndPayloadInput {
                agent_id,
                message_id: message_persisted.then_some(message_id.as_str()),
                trailing_blocks,
                turn_id,
                finish_reason: abnormal_finish_reason.as_ref(),
                preview_text_blocks: &preview_text_blocks,
            });
            self.publish_agent_event(workspace_id, agent_id, AGENT_STREAM_END, end_data)
                .await;
        }
        // Session-completion lifecycle signal, emitted AFTER the terminal
        // stream:end (the auto-subscription wake keys off this). A normal
        // turn-end goes idle (`agent:idle`); a turn error maps to `agent:failed`.
        // The interrupt/resume path never reaches here — `interrupt()` aborts
        // this worker before the turn resolves and emits only `stream:end` — so
        // `agent:idle` is suppressed for interrupted agents (mirrors the TS
        // `emitAgentIdleEvent` interrupt suppression).
        //
        // PROTOCOL §5.5/§6.5 invariant: `agent:idle` is **also** suppressed
        // while the agent has at least one ready-to-send queued message — the
        // drain loop is about to flip the next message to in-flight, so the
        // agent is not actually idle. A queue containing only under-edit
        // messages (`editing = true`) is treated as empty for this check.
        //
        // An armed truncation auto-redrive (intent-hq/monorepo#2863) also
        // suppresses `agent:idle`: the agent is NOT idle — the turn worker
        // is about to inject the nudge turn on the same session — so a
        // completion wake here would tell the parent the work finished while
        // the redrive is still trying to resume it. On cap exhaustion the
        // flag is false and this arm fires as today (advisory fields
        // included), so watchers get exactly one idle per stall episode.
        // A successful turn retires a daemon-raised provider-stall blocker
        // (intent-hq/intent#7182) before the idle emit, so watchers woken by
        // the idle observe the cleared state. A cancelled turn or an armed
        // truncation redrive is not a successful completion.
        if matches!(&result, Ok(stop) if *stop != StopReason::Cancelled) && !truncation_redrive {
            self.clear_daemon_stall_blocker_after_success(workspace_id, agent_id)
                .await;
        }
        // The context value current at turn end reaches clients before the
        // turn's terminal events (§6.5); the guard then has nothing left.
        if self.end_context_turn(agent_id) {
            self.emit_context_state(agent_id).await;
        }
        match &result {
            _ if compaction => {
                tracing::debug!(
                    agent = %agent_id,
                    ok = result.is_ok(),
                    "agent:idle / agent:failed suppressed — compaction turn (intent#10787)",
                );
            }
            Ok(_) if truncation_redrive => {
                tracing::debug!(
                    agent = %agent_id,
                    "agent:idle suppressed — truncation auto-redrive armed (monorepo#2863)",
                );
            }
            Ok(_) if background_job_reminder => {
                tracing::info!(
                    agent = %agent_id,
                    "agent:idle suppressed — reminding the agent of its unwatched background jobs",
                );
            }
            Ok(_) if self_compaction => {
                tracing::debug!(
                    agent = %agent_id,
                    "agent:idle suppressed — the agent asked to be compacted and then continues",
                );
            }
            Ok(stop_reason) if !self.has_ready_to_send(agent_id) => {
                trace_stream_lifecycle(
                    Some(message_id.as_str()),
                    "message",
                    "agent_idle",
                    Some(turn_started.elapsed()),
                    block_count,
                    if suspected_truncated {
                        truncation_terminal_outcome
                    } else {
                        "complete"
                    },
                );
                // Surface an attention request the turn raised mid-flight
                // BEFORE the idle emit, so subscribers see the notice/toast
                // and then the idle — never a "quiet idle" that later grows
                // an attention card.
                self.flush_deferred_attention(agent_id, workspace_id).await;
                // Suspicious bare `end_turn` after a sustained silent tail
                // (intent-hq/monorepo#2669): `silentTailMs` +
                // `suspectedTruncated: true`, omitted on healthy turns.
                let turn = IdleTurnFields {
                    finish_reason: serde_json::to_value(stop_reason).ok(),
                    last_response_summary,
                    silent_tail_ms: suspected_truncated.then_some(silent_tail_ms),
                    suspected_truncated: suspected_truncated.then_some(true),
                    empty_wake_response: false,
                };
                // A store error is swallowed: the event still fires with the
                // base payload.
                let session = self.store.get_agent_session_summary(agent_id).await.ok();
                let data = self
                    .idle_payload(
                        agent_id,
                        workspace_id,
                        IdlePayloadInput {
                            reason: "stream_complete",
                            turn: &turn,
                            session: session.as_ref(),
                            include_report: true,
                            unwatched_jobs: unwatched_jobs
                                .as_ref()
                                .map(|(_, jobs)| jobs.as_slice()),
                        },
                    )
                    .await;
                // DURABLE-BEFORE-OBSERVABLE: record delegation-group completion
                // BEFORE publishing the idle event so the persisted state is
                // correct if the daemon is killed immediately after the event.
                self.record_group_completion_pre_publish(workspace_id, agent_id, &data)
                    .await;
                // Observable idle means this turn is complete. The worker keeps
                // its slot through the post-turn tail; graceful shutdown must
                // not record that tail as an interrupted turn.
                if let Some(manager) = self.agent_manager() {
                    manager.mark_turn_settled_if_slot_held(agent_id);
                }
                self.publish_agent_event(workspace_id, agent_id, AGENT_IDLE, data)
                    .await;
            }
            Ok(_) => {
                // Ready-to-send messages remain — stay busy and skip the idle
                // signal so the FE/auto-commit do not key off a transient
                // mid-drain "idle" snapshot. The terminal `agent:idle` will
                // fire when the queue is truly drained.
                tracing::debug!(
                    agent = %agent_id,
                    "agent:idle suppressed — ready-to-send queue non-empty",
                );
            }
            Err(e) if quota_failover => {
                // Swallowed (PROTOCOL §5.54 Backup failover): the agent now
                // runs on a backup and stays busy until the redriven turn
                // ends; that turn emits its own terminal events.
                tracing::debug!(
                    agent = %agent_id,
                    error = %e,
                    "quota failure switched to a backup profile — the worker redrives the turn",
                );
            }
            Err(e) if pre_output_transport_failure => {
                // Suppressed (monorepo#764): no user-visible failure for this
                // attempt — the worker decides between a silent redrive and
                // the terminal path (which emits agent:failed + stream:end).
                tracing::debug!(
                    agent = %agent_id,
                    error = %e,
                    "pre-output transport failure — deferring terminal events to the turn worker",
                );
            }
            Err(e) if prompt_idle_timeout => {
                // Suppressed (warn-and-continue): the idle timeout is not a
                // user-visible failure — the partial transcript was flushed
                // and the normal stream:end above closed the turn. The
                // worker decides between a warning redrive and the terminal
                // path (which emits agent:failed itself once the
                // consecutive-timeout cap is spent).
                tracing::debug!(
                    agent = %agent_id,
                    error = %e,
                    "prompt idle timeout — deferring the warn/terminal decision to the turn worker",
                );
            }
            Err(e) => {
                trace_stream_lifecycle(
                    Some(message_id.as_str()),
                    "message",
                    "agent_failed",
                    Some(turn_started.elapsed()),
                    block_count,
                    "failed",
                );
                // A turn error also ends the turn — surface a mid-turn raise
                // now (same ordering rationale as the idle arm above).
                self.flush_deferred_attention(agent_id, workspace_id).await;
                // Auth-required mapping (intent-hq/intent#3941): the event
                // carries the same actionable message as the persisted
                // stop_reason and returned error, not the raw adapter error.
                let error_text = prompt_actionable_error.as_ref().map_or_else(
                    || e.to_string(),
                    |error| match error {
                        Error::InvalidParams(message) => message.clone(),
                        error => error.to_string(),
                    },
                );
                let mut data = json!({ "agentId": agent_id.0, "error": error_text });
                if let Some(auth) = prompt_actionable_error
                    .as_ref()
                    .and_then(Error::execution_authorization)
                {
                    data["executionAuthorization"] = json!(auth);
                }
                if let Some(tid) = turn_id {
                    data["turnId"] = json!(tid);
                }
                // Additive quota signal (absent on every other failure, never
                // `false`/`null`), classified above from the structured
                // `AcpError`. Same shape and same additive contract as
                // `sessionCorrupted` on `agent:status-changed`: a structured
                // restatement of a verdict the daemon already reached, so the
                // client does not have to re-derive it from prose.
                if prompt_quota_failure {
                    crate::agent_manager::stamp_quota_failure(
                        &mut data,
                        prompt_quota_provider.as_deref(),
                    );
                }
                self.publish_agent_event(workspace_id, agent_id, AGENT_FAILED, data)
                    .await;
            }
        }
        result.map_err(|e| {
            if quota_failover {
                Error::Internal(format!(
                    "{} {e}",
                    crate::quota_failover::PROMPT_QUOTA_FAILOVER_PREFIX
                ))
            } else if pre_output_transport_failure {
                Error::Internal(format!("{PROMPT_PRE_OUTPUT_TRANSPORT_PREFIX} {e}"))
            } else if idle_timeout_streamed {
                // Streamed-activity marker for the worker's consecutive-
                // timeout accounting (the suffix rides INSIDE the ordinary
                // wrapper so `prompt_idle_timeout_error` still classifies).
                Error::Internal(format!(
                    "session/prompt failed: {e} {PROMPT_IDLE_TIMEOUT_STREAMED_SUFFIX}"
                ))
            } else if let Some(error) = prompt_actionable_error {
                // Identical actionable message to the persisted stop_reason.
                error
            } else {
                Error::Internal(format!("session/prompt failed: {e}"))
            }
        })
    }

    pub(crate) fn schedule_suspend_self_heal(&self, debounce: Duration) -> bool {
        let services = self.clone();
        let tasks = (*self.settings_tasks).clone();
        self.settings_tasks
            .spawn_draining(async move {
                tokio::select! {
                    biased;
                    () = tasks.closed() => return,
                    () = tokio::time::sleep(debounce) => {}
                }
                services.resume_suspend_interrupted_agents().await;
            })
            .is_some()
    }

    pub(crate) fn schedule_node_restart_self_heal(
        &self,
        machine_id: String,
        debounce: Duration,
    ) -> bool {
        let services = self.clone();
        let tasks = (*self.settings_tasks).clone();
        self.settings_tasks
            .spawn_draining(async move {
                tokio::select! {
                    biased;
                    () = tasks.closed() => return,
                    () = tokio::time::sleep(debounce) => {}
                }
                services.resume_node_interrupted_agents(&machine_id).await;
            })
            .is_some()
    }

    /// Enroll a turn interrupted because its remote execution node shut down
    /// or restarted. Persists the partial turn tagged
    /// [`InterruptReason::DaemonShutdown`], writes an `interrupted_agent` row
    /// tagged [`NODE_RESTART_INTERRUPTED_REASON`], emits the interrupted
    /// `agent:stream:end` (never `agent:failed`), and registers the agent for
    /// automatic resume once the node binds a new link (or schedules an
    /// immediate debounced resume if the node has already reconnected).
    #[expect(clippy::too_many_arguments)]
    async fn enroll_node_restart_interrupted_turn(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        message_id: String,
        started_at: String,
        blocks: Vec<Value>,
        tool_tally: ToolTallyCell,
        turn_id: Option<&str>,
        err: AcpError,
    ) -> Result<StopReason> {
        let correlation_id = message_id.clone();
        let block_count = blocks.len();
        let preview_text_blocks = text_block_strings(&blocks);
        let live = LiveTurnSnapshot {
            message_id,
            blocks,
            final_text_block_open: false,
            started_at,
            last_activity_at: now_iso(),
            flush_pending: false,
            flush_failed: false,
            pending_prefix: None,
            tool_tally,
            held_text: None,
        };
        let interrupted_message_id = self
            .flush_partial_turn_on_interruption(
                agent_id,
                live,
                InterruptReason::DaemonShutdown,
                None,
                false,
            )
            .await
            .appended_message_id()
            .map(str::to_owned);
        let prev_status = match self.store.get_agent_session_summary(agent_id).await {
            Ok(session) => serde_json::to_string(&session.status)
                .unwrap_or_else(|_| "\"active\"".to_string())
                .trim_matches('"')
                .to_string(),
            Err(e) => {
                tracing::debug!(
                    agent = %agent_id,
                    error = %e,
                    "node-restart enrollment: session status lookup failed, defaulting prev_status=active"
                );
                "active".to_string()
            }
        };
        // Park queue draining before publishing the interrupted row so an
        // overlapping reconnect claim cannot release queued follow-up work
        // ahead of the continuation prompt and its tail recap.
        self.park_node_restart_drain(agent_id);
        match self
            .store
            .insert_interrupted_agent_with_reason(
                agent_id,
                workspace_id,
                &prev_status,
                &now_iso(),
                Some(NODE_RESTART_INTERRUPTED_REASON),
            )
            .await
        {
            Ok(_) => {
                if let Some(machine_id) = self
                    .feature_remote_launch_port()
                    .note_node_restart_interrupted(self, agent_id)
                    .await
                {
                    let debounce = wake_resume_self_heal_debounce().min(Duration::from_millis(250));
                    self.schedule_node_restart_self_heal(machine_id, debounce);
                }
            }
            Err(e) => {
                self.unpark_node_restart_drain(agent_id);
                tracing::warn!(
                    agent = %agent_id,
                    workspace_id = %workspace_id.0,
                    error = %e,
                    "failed to enroll node-restart-interrupted agent row"
                );
            }
        }
        let mut end_data = json!({
            "agentId": agent_id.0,
            "stopReason": "interrupted",
            "interruptReason": InterruptReason::DaemonShutdown.as_str(),
        });
        if let Some(ref mid) = interrupted_message_id {
            end_data["messageId"] = json!(mid);
        }
        if let Some(tid) = turn_id {
            end_data["turnId"] = json!(tid);
        }
        stamp_preview_fields(&mut end_data, &preview_text_blocks);
        trace_stream_lifecycle(
            Some(correlation_id.as_str()),
            "message",
            "agent_stream_end",
            None,
            block_count,
            "interrupted",
        );
        self.publish_agent_event(workspace_id, agent_id, AGENT_STREAM_END, end_data)
            .await;
        self.flush_deferred_attention(agent_id, workspace_id).await;
        tracing::info!(
            agent = %agent_id,
            error = %err,
            "turn interrupted by node shutdown — enrolled for reconnect resume"
        );
        Err(Error::Internal(format!(
            "{PROMPT_NODE_RESTART_INTERRUPT_PREFIX} {err}"
        )))
    }

    /// Enroll a sleep-induced turn failure: a transient upstream disconnect or
    /// provider-fetch failure whose active window overlapped a host suspend. The
    /// partial turn is persisted tagged [`InterruptReason::SystemSuspend`]
    /// (empty blocks still record a row — every interruption is durably
    /// anchored), an `interrupted_agent` row is written with `prev_status` = the
    /// session's running status (mirroring the daemon-restart heal path) so the
    /// wake orchestrator (Task D) can resume it via `session/load`, and the
    /// terminal event is the interrupted `agent:stream:end` (`stopReason:
    /// "interrupted"`, `interruptReason: "system_suspend"`) — NOT
    /// `agent:failed` — so no hard error or manual-retry surface reaches the FE.
    ///
    /// Returns the original error wrapped with [`PROMPT_SUSPEND_INTERRUPT_PREFIX`]
    /// so the turn worker suppresses the terminal-failure path.
    #[expect(clippy::too_many_arguments)]
    async fn enroll_suspend_interrupted_turn(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        message_id: String,
        started_at: String,
        blocks: Vec<Value>,
        tool_tally: ToolTallyCell,
        turn_id: Option<&str>,
        err: AcpError,
    ) -> Result<StopReason> {
        let correlation_id = message_id.clone();
        let block_count = blocks.len();
        // Final live-preview values from the partial turn (same contract as the
        // interrupt terminal emit in `agent_manager`).
        let preview_text_blocks = text_block_strings(&blocks);
        // Persist the partial turn tagged as suspend-interrupted. Reuses the
        // shared interrupt-flush path so the persisted row carries the
        // `interruptReason` metadata (and clears the live-turn slot — but only
        // an UNPINNED one: this path flushes caller-held content, it does not
        // own the agent's slot, and a pin there belongs to a concurrent
        // teardown whose flush absorbs the resulting UNIQUE collision).
        let live = LiveTurnSnapshot {
            message_id,
            blocks,
            final_text_block_open: false,
            started_at,
            last_activity_at: now_iso(),
            flush_pending: false,
            flush_failed: false,
            pending_prefix: None,
            tool_tally,
            held_text: None,
        };
        // A failed flush deliberately does NOT reap the turn's mid-turn
        // staged rows (unlike the turn-end/wake failure arms): this path does
        // not own the slot, so a non-`Appended` outcome here can coexist with
        // a concurrent teardown whose pinned retry flush is still entitled to
        // adopt them — reaping would delete the only copy of the heavy bodies
        // out from under it. Truly orphaned rows are bounded and reaped by the
        // `Store::open` sweep.
        let interrupted_message_id = self
            .flush_partial_turn_on_interruption(
                agent_id,
                live,
                InterruptReason::SystemSuspend,
                None,
                false,
            )
            .await
            .appended_message_id()
            .map(str::to_owned);
        // Capture the session's running status for restore-on-resume, serialized
        // to the stored form (e.g. "active", "Waiting") exactly like
        // `heal_stale_agent_sessions`. A lookup failure falls back to "active".
        let prev_status = match self.store.get_agent_session_summary(agent_id).await {
            Ok(session) => serde_json::to_string(&session.status)
                .unwrap_or_else(|_| "\"active\"".to_string())
                .trim_matches('"')
                .to_string(),
            Err(e) => {
                tracing::debug!(
                    agent = %agent_id,
                    error = %e,
                    "suspend enrollment: session status lookup failed, defaulting prev_status=active"
                );
                "active".to_string()
            }
        };
        match self
            .store
            .insert_interrupted_agent_with_reason(
                agent_id,
                workspace_id,
                &prev_status,
                &now_iso(),
                Some(InterruptReason::SystemSuspend.as_str()),
            )
            .await
        {
            Ok(_) => {
                // Self-heal (independent of the host-wake broadcast): the wake
                // orchestrator runs one debounced sweep per detected wake, so a
                // disconnect that surfaces AFTER that sweep would strand this
                // row until the NEXT host wake — even though the normal
                // failure/retry surface was suppressed. Fire a gated, debounced
                // resume directly for this agent so it recovers on its own; the
                // wake sweep stays the catch-all. The debounce usually lets the
                // worker's post-enrollment `kill_child_only` settle first, but
                // it is only a timer: a continuation that lands while the
                // worker still holds the slot is parked in the queue and
                // delivered by the worker's own end-of-turn drain
                // (intent-hq/intent#4972). The row's atomic claim dedupes
                // against a racing wake sweep / `resolveInterrupted`.
                self.schedule_suspend_self_heal(wake_resume_self_heal_debounce());
            }
            Err(e) => {
                // Fail-soft: the interrupted terminal state is still emitted
                // below so the FE never sees a hard error. A missing row only
                // forgoes the wake-triggered/self-heal resume (a manual retry
                // still works).
                tracing::warn!(
                    agent = %agent_id,
                    workspace_id = %workspace_id.0,
                    error = %e,
                    "failed to enroll suspend-interrupted agent row"
                );
            }
        }
        // Terminal event is the interrupted `agent:stream:end` (mirrors the
        // interrupt path in `agent_manager`), NOT `agent:failed` — the FE
        // renders a Stopped/resuming indicator rather than a hard error with a
        // Retry button.
        let mut end_data = json!({
            "agentId": agent_id.0,
            "stopReason": "interrupted",
            "interruptReason": InterruptReason::SystemSuspend.as_str(),
        });
        if let Some(ref mid) = interrupted_message_id {
            end_data["messageId"] = json!(mid);
        }
        if let Some(tid) = turn_id {
            end_data["turnId"] = json!(tid);
        }
        stamp_preview_fields(&mut end_data, &preview_text_blocks);
        trace_stream_lifecycle(
            Some(correlation_id.as_str()),
            "message",
            "agent_stream_end",
            None,
            block_count,
            "interrupted",
        );
        self.publish_agent_event(workspace_id, agent_id, AGENT_STREAM_END, end_data)
            .await;
        // A suspend interruption also ends the turn — surface a mid-turn
        // attention raise now, after the interrupted terminal emit (spec:
        // surface on ANY turn end). Without this the raise would stay parked
        // until a later resumed turn happens to finish — or indefinitely if
        // no resume completes.
        self.flush_deferred_attention(agent_id, workspace_id).await;
        tracing::info!(
            agent = %agent_id,
            error = %err,
            "turn interrupted by system suspend — enrolled for wake-resume"
        );
        // The wrapped marker tells the turn worker to suppress the
        // terminal-failure path (no `agent:failed`, no Error status / retry).
        Err(Error::Internal(format!(
            "{PROMPT_SUSPEND_INTERRUPT_PREFIX} {err}"
        )))
    }

    /// Drive one implicit agent-initiated turn (monorepo#855): the agent's
    /// harness produced out-of-turn `session/update`s with no prompt turn
    /// consuming the channel, so stream them live as their own turn. `first`
    /// is the notification that woke the idle listener; further updates are
    /// drained from `notifications` until the settle window (`settle`) elapses
    /// with no traffic — quiescence finalizes the turn. There is no
    /// `session/prompt` in flight, so the normal exits are quiescence and a
    /// user send racing in (a ready-to-send message breaks the drain early so
    /// the queued prompt turn starts promptly). An `interrupt` /
    /// `interrupt_send_message` / `stop` instead aborts the drive task the
    /// caller registered in `AgentManager::workers`, so the interrupt
    /// snapshot→abort→flush semantics apply, same as a prompt turn.
    ///
    /// Emits `agent:stream:start` `{ agentId, messageId, reason: "harness-wake" }`
    /// before routing, streams via the same [`route_notification`] path
    /// (chunks/tool events + live-turn slot updates), then finalizes:
    /// persists the assistant row (skipped when the burst produced zero
    /// transcript blocks — status-only updates), clears the live-turn slot,
    /// and emits exactly one `agent:stream:end` (with `messageId` when a row
    /// was persisted). The `agent:idle` lifecycle emit stays with the caller,
    /// which owns the single-flight slot.
    ///
    /// Returns a [`HarnessWakeOutcome`]: the persisted assistant `messageId`
    /// (`None` when the burst persisted nothing), the empty-response
    /// classification (intent-hq/monorepo#3262), and the content-free
    /// correlation needed by the caller's later idle diagnostic.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Retain the ordinary driver for callers without a connection route table"
        )
    )]
    pub(crate) async fn run_harness_wake_turn(
        &self,
        notifications: &mut mpsc::UnboundedReceiver<IncomingNotification>,
        first: IncomingNotification,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        settle: std::time::Duration,
    ) -> HarnessWakeOutcome {
        self.run_harness_wake_turn_with_routes(
            notifications,
            first,
            agent_id,
            workspace_id,
            settle,
            Arc::default(),
        )
        .await
    }

    pub(crate) async fn run_harness_wake_turn_with_routes(
        &self,
        notifications: &mut mpsc::UnboundedReceiver<IncomingNotification>,
        first: IncomingNotification,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        settle: std::time::Duration,
        routes: Arc<CallbackToolRoutes>,
    ) -> HarnessWakeOutcome {
        let turn_started = Instant::now();
        let turn_started_at = now_iso();
        let message_id = Uuid::now_v7().to_string();
        let mut transcript = Transcript::new(message_id.clone())
            .with_callback_routes(routes)
            .with_probe_context(self.image_probe_context(agent_id, workspace_id).await)
            .with_cursor_tool_names(self.is_cursor_session(agent_id).await);
        // Live-turn slot + abort-safe guard, same contract as a prompt turn:
        // a `chat.subscribe` arriving mid-wake reconstructs the partial
        // message, and an abort (preempting prompt / stop) clears the slot.
        let live_guard = self.begin_live_turn(agent_id, &message_id, &turn_started_at);
        transcript.attach_live_slot(live_guard.slot());
        self.publish_agent_event(
            workspace_id,
            agent_id,
            AGENT_STREAM_START,
            json!({
                "agentId": agent_id.0,
                "messageId": message_id,
                "reason": "harness-wake",
            }),
        )
        .await;
        let mut updates_applied = self
            .route_notification(&first, agent_id, workspace_id, &mut transcript)
            .await;
        // Drain until quiescence, but an unfinished native tool (including
        // Codex compaction) is still work during silence. Keep its ownership
        // recoverable until a terminal update or the existing open-tool
        // silence budget. Every notification resets that budget. A zero
        // settle window still hands the receiver straight to a prompt owner.
        // Polled in short ticks so a user send that
        // raced in (queued behind this turn's slot) preempts promptly —
        // finalize first, then the caller hands the receiver off to the
        // drained prompt turn.
        let mut last_update = tokio::time::Instant::now();
        let open_tool_timeout = Duration::from_millis(open_tool_call_terminal_ms());
        let mut failure = None;
        // A background task a steer caused (Claude moves the running command
        // to the background when steered, PROTOCOL §5.5 "Steering a running
        // turn") is still work during silence: Claude sends the rest of the
        // steered turn only when the task ends. The turn does not settle
        // while one runs, and the settle window restarts when the last one
        // ends so the reply that follows joins this turn. Other background
        // workers (a dev server) never hold the turn.
        let mut workers_were_live = false;
        loop {
            if settle.is_zero() || self.has_ready_to_send(agent_id) {
                break;
            }
            let workers_live = self.steer_holds_turn(agent_id);
            if workers_were_live && !workers_live {
                last_update = tokio::time::Instant::now();
            }
            workers_were_live = workers_live;
            if workers_live {
                match tokio::time::timeout(Duration::from_millis(50), notifications.recv()).await {
                    Ok(Some(note)) => {
                        updates_applied |= self
                            .route_notification(&note, agent_id, workspace_id, &mut transcript)
                            .await;
                        last_update = tokio::time::Instant::now();
                    }
                    Ok(None) => break,
                    Err(_) => {}
                }
                continue;
            }
            let tool_open = transcript.open_tool_call_count() > 0;
            let quiet_window = if tool_open { open_tool_timeout } else { settle };
            let elapsed = last_update.elapsed();
            if elapsed >= quiet_window {
                if tool_open {
                    failure = Some(
                        AcpError::ProviderStall {
                            silent: elapsed,
                            open_tool_call: transcript.open_tool_call_label(),
                        }
                        .to_string(),
                    );
                }
                break;
            }
            let tick = quiet_window
                .saturating_sub(elapsed)
                .min(std::time::Duration::from_millis(50));
            match tokio::time::timeout(tick, notifications.recv()).await {
                Ok(Some(note)) => {
                    updates_applied |= self
                        .route_notification(&note, agent_id, workspace_id, &mut transcript)
                        .await;
                    last_update = tokio::time::Instant::now();
                }
                Ok(None) => break,
                Err(_) => {}
            }
        }
        let FinalizedTurn {
            message_id,
            usage_cost,
            tool_tally,
            blocks,
            block_count,
            trailing_blocks,
            preview_text_blocks,
            markers,
        } = self
            .finalize_turn_transcript(workspace_id, agent_id, transcript)
            .await;
        // A wake turn has no `session/prompt` and therefore no end-of-turn
        // token report, but the burst may still carry an ACP `usage_update`
        // cost (§5.23) — persist it (cost-only) so it is not lost.
        if let Some(cost) = usage_cost {
            self.persist_cost_only_ordered(agent_id, workspace_id, cost)
                .await;
        }
        // A wake turn records no run, but its terminal tool calls still
        // count toward usage stats (§5.36).
        self.flush_tool_tally_detached(agent_id, workspace_id, tool_tally.claim());
        // Empty-response classification (intent-hq/monorepo#3262): the wake
        // turn OPENED (a chunk/tool-call materialized content) but finalized
        // with nothing meaningful — whitespace-only text/thinking blocks, the
        // incident's single bare "\n". Computed on the finalized blocks
        // BEFORE the append consumes them; the row (when any) still persists
        // as the durable record of the no-op wake.
        let empty_response = harness_wake_response_is_empty(&blocks);
        let mut message_persisted = false;
        if !blocks.is_empty() {
            let mut blocks = blocks;
            self.rewrite_remote_artifact_links_in_blocks(workspace_id, agent_id, &mut blocks)
                .await;
            // Prestaged variant (0109, intent-hq/intent#3884 part 2): wake
            // turns route through the same `route_notification` prestage as
            // prompt turns, so the append adopts any mid-turn staged rows.
            let ended_at = now_iso();
            match self
                .store
                .append_agent_message_prestaged(
                    agent_id,
                    &message_id,
                    "assistant",
                    &Value::Array(blocks),
                    Some(&turn_timing_metadata(&turn_started_at, &ended_at)),
                    &ended_at,
                )
                .await
            {
                Ok(message) => {
                    trace_stream_lifecycle(
                        Some(message_id.as_str()),
                        "message",
                        "assistant_persisted",
                        Some(turn_started.elapsed()),
                        block_count,
                        "complete",
                    );
                    self.invalidate_agent_list_cache(workspace_id);
                    // Same persisted-row event pair as the prompt-turn flush
                    // (§6.5); wake turns carry no turn correlation id.
                    self.publish_agent_message_events(workspace_id, agent_id, &message, None)
                        .await;
                    message_persisted = true;
                }
                Err(e) => {
                    tracing::warn!(agent = %agent_id, error = %e, "harness-wake turn persist failed");
                    // The envelope will never be appended: reap this turn's
                    // staged rows (guarded server-side — no-op if a racing
                    // flush persisted the envelope under this id).
                    if let Err(del) = self
                        .store
                        .delete_prestaged_agent_message_payloads(&message_id)
                        .await
                    {
                        tracing::warn!(
                            agent = %agent_id,
                            message_id = %message_id,
                            error = %del,
                            "failed to reap prestaged payloads after wake-turn persist failure (#3884)"
                        );
                    }
                }
            }
        } else if !updates_applied {
            tracing::debug!(agent = %agent_id, "harness-wake turn produced no content");
        }
        if message_persisted {
            self.surface_persisted_turn_markers(workspace_id, agent_id, &message_id, &markers)
                .await;
        }
        // Pin-respecting, same as the prompt-turn end above (monorepo#2110).
        self.clear_unpinned_live_turn(agent_id);
        let persisted_error = if let Some(error) = &failure {
            let persisted = crate::agent_manager::persist_terminal_error_status_via_services(
                self,
                agent_id,
                workspace_id,
                error,
            )
            .await;
            if let Err(raise_error) = self
                .agent_request_attention_op(
                    workspace_id.clone(),
                    "blocker".to_string(),
                    format!(
                        "{UNSOLICITED_STALL_BLOCKER_PREFIX}{error}. Retry the agent to continue."
                    ),
                    Some(agent_id.clone()),
                )
                .await
            {
                tracing::warn!(agent = %agent_id, error = %raise_error, "failed to raise attention for stalled native tool");
            }
            Some(persisted)
        } else {
            None
        };
        let end_data = stream_end_payload(StreamEndPayloadInput {
            agent_id,
            message_id: message_persisted.then_some(message_id.as_str()),
            trailing_blocks,
            turn_id: None,
            finish_reason: None,
            preview_text_blocks: &preview_text_blocks,
        });
        trace_stream_lifecycle(
            Some(message_id.as_str()),
            "message",
            "agent_stream_end",
            Some(turn_started.elapsed()),
            block_count,
            if failure.is_some() {
                "failed"
            } else {
                "complete"
            },
        );
        self.publish_agent_event(workspace_id, agent_id, AGENT_STREAM_END, end_data)
            .await;
        if failure.is_none() && !empty_response {
            // Successful wake turn: same stall-blocker retirement as the
            // prompt-turn settlement (intent-hq/intent#7182). An empty wake is
            // not a success — `recover_empty_harness_wake` handles it — so it
            // leaves the stall blocker pending.
            self.clear_daemon_stall_blocker_after_success(workspace_id, agent_id)
                .await;
        }
        if let Some(error) = &failure {
            self.flush_deferred_attention(agent_id, workspace_id).await;
            self.publish_agent_event(
                workspace_id,
                agent_id,
                AGENT_FAILED,
                json!({ "agentId": agent_id.0, "error": error }),
            )
            .await;
        }
        if let Some(error) = &persisted_error {
            crate::agent_manager::publish_terminal_error_status_via_services(
                self,
                agent_id,
                workspace_id,
                error,
            )
            .await;
        }
        HarnessWakeOutcome {
            message_id: message_persisted.then_some(message_id.clone()),
            empty_response,
            failed: failure.is_some(),
            lifecycle: HarnessWakeLifecycle {
                correlation_id: message_id,
                block_count,
            },
        }
    }

    /// Recover from an empty harness-wake response (intent-hq/monorepo#3262):
    /// the wake turn opened but finalized with no meaningful content — the
    /// post-interrupt incident signature where a bare newline was accepted as
    /// `harness_wake_complete` and the agent stalled silently. Runs after the
    /// wake turn's slot is released and BEFORE the wake idle emit:
    ///
    /// 1. **Skip** when a ready-to-send queue entry exists (the imminent
    ///    drain is itself the nudge; the wake idle is suppressed on the same
    ///    condition) or when an attention request is already pending (the
    ///    stall is already surfaced — do not stack).
    /// 2. **Redrive** when the agent is redrive-eligible (delegated, in-task,
    ///    no report — [`Self::truncation_redrive_eligible`]) and the
    ///    consecutive counter (shared with the #2863 stall-episode streak) is
    ///    within [`MAX_CONSECUTIVE_TRUNCATION_REDRIVES`]: the harness's
    ///    empty-wake nudge is enqueued as a system-origin message tagged
    ///    `{"type": "empty_wake_redrive"}`; the caller's ready-to-send kick
    ///    drains it as a normal prompt turn. The streak clears on the next
    ///    clean completion, same as the prompt-turn redrive.
    /// 3. **Raise attention** otherwise (root/user-facing or taskless agents,
    ///    or the cap is spent): a `"blocker"` attention request with the
    ///    harness's turn-ended-unexpectedly reason, via the standard
    ///    [`Self::agent_request_attention_op`] surfaces (session fields,
    ///    transcript notice, `agent:attention-requested`, `needs_attention`
    ///    display status, parent wake for delegated callers) — the workspace
    ///    visibly needs input instead of looking healthy.
    ///
    /// Returns `true` when a nudge was enqueued (the caller's queue kick
    /// delivers it), `false` otherwise. Best-effort throughout: store
    /// failures fall through to the attention arm's own error handling and
    /// never fail the wake path.
    pub(crate) async fn recover_empty_harness_wake(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
    ) -> bool {
        if self.has_ready_to_send(agent_id) {
            return false;
        }
        if let Ok(session) = self.store.get_agent_session_summary(agent_id).await {
            if session.attention_request_kind.is_some() {
                return false;
            }
        }
        if self.truncation_redrive_eligible(agent_id).await {
            let streak = self.bump_truncation_redrives(agent_id);
            if streak <= MAX_CONSECUTIVE_TRUNCATION_REDRIVES {
                tracing::warn!(
                    agent = %agent_id,
                    streak,
                    "empty harness-wake response on a delegated in-task agent — enqueueing recovery nudge (monorepo#3262)"
                );
                let nudge = crate::harness::latest().empty_wake_redrive_nudge();
                self.enqueue_message(
                    agent_id,
                    nudge,
                    None,
                    None,
                    Some(json!({ "type": "empty_wake_redrive" })),
                    None,
                    false,
                    MessageOrigin::Automatic,
                );
                self.publish_queue_updated(agent_id).await;
                return true;
            }
            tracing::warn!(
                agent = %agent_id,
                streak,
                "empty harness-wake response — consecutive-redrive cap spent, raising attention (monorepo#3262)"
            );
        }
        // Attention arm: not redrive-eligible (root/user-facing, taskless)
        // or the cap is spent — surface the stall instead of idling
        // silently. The op's attention fields are cleared when the agent
        // next receives a message, so a fresh user prompt retires it.
        let reason = crate::harness::latest().empty_wake_attention_reason();
        if let Err(e) = self
            .agent_request_attention_op(
                workspace_id.clone(),
                "blocker".to_string(),
                reason,
                Some(agent_id.clone()),
            )
            .await
        {
            tracing::warn!(
                agent = %agent_id,
                error = %e,
                "empty harness-wake recovery: attention request failed (monorepo#3262)"
            );
        }
        false
    }

    /// Build an `agent:idle` payload. Every idle site uses this: the prompt
    /// turn end, the harness-wake turn end, and the queue-retraction rebuild
    /// (`redeliver_completion_after_queue_mutation`), so their payloads
    /// cannot drift apart.
    pub(crate) async fn idle_payload(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        input: IdlePayloadInput<'_>,
    ) -> Value {
        let mut data = json!({
            "agentId": agent_id.0,
            "reason": input.reason,
            "status": "idle",
        });
        input.turn.stamp(&mut data);
        if let Some(jobs) = input.unwatched_jobs {
            stamp_unwatched_background_jobs(&mut data, jobs);
        }
        // DELIV-1: `agentName` so subscribers never fall back to a generic
        // label, `isBackground` for notification branching, and the
        // `agent.reportToParent` report under `completionReport` (canonical)
        // and `report` (back-compat).
        if let Some(session) = input.session {
            data["agentName"] = Value::String(session.name.clone());
            data["isBackground"] = Value::Bool(session.is_background);
            // Present only when true (absent ≠ false), like
            // `workspaceArchived`.
            if session.notifications_muted {
                data["notificationsMuted"] = Value::Bool(true);
            }
            if input.include_report {
                if let Some(report) = session.completion_report.clone() {
                    data["completionReport"] = Value::String(report.clone());
                    data["report"] = Value::String(report);
                }
            }
        }
        // Computed at emit time from the agent's pending completion watches
        // (same derivation as the `AgentLite` flag): a follow-up
        // `agent.list` read can race the child's completion consuming the
        // watch.
        data["isWaitingForOtherAgents"] =
            Value::Bool(!self.waiting_watches_for_parent(agent_id).is_empty());
        // Idle-visibility: an idle agent that still owns active hooks or PR
        // monitors is waiting, not stalled (each stamp omitted when none).
        self.ports
            .runtime()
            .annotate_waiting_on_hooks(self, agent_id, &mut data)
            .await;
        self.annotate_waiting_on_pr_monitors(agent_id, &mut data)
            .await;
        self.annotate_workspace_archived(workspace_id, &mut data)
            .await;
        data
    }

    /// Emit the `agent:idle` lifecycle signal for a finished harness-wake turn
    /// (monorepo#855), honoring the same ready-to-send suppression as a prompt
    /// turn's idle emit. `reason: "harness_wake_complete"` distinguishes it
    /// from `stream_complete` for subscribers. `empty_wake_response` stamps
    /// the advisory `emptyWakeResponse: true` (intent-hq/monorepo#3262) so
    /// subscribers can tell a no-op recovery wake from a healthy one; omitted
    /// otherwise (absent ≠ present-false, additive field).
    pub(crate) async fn publish_harness_wake_idle(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        lifecycle: &HarnessWakeLifecycle,
        empty_wake_response: bool,
    ) {
        if self.has_ready_to_send(agent_id) {
            tracing::debug!(
                agent = %agent_id,
                "agent:idle suppressed after harness-wake — ready-to-send queue non-empty",
            );
            return;
        }
        // Surface an attention request the wake turn raised mid-flight before
        // the idle emit (same ordering as the prompt-turn idle).
        self.flush_deferred_attention(agent_id, workspace_id).await;
        let session = self.store.get_agent_session_summary(agent_id).await.ok();
        let turn = IdleTurnFields {
            empty_wake_response,
            ..IdleTurnFields::default()
        };
        let data = self
            .idle_payload(
                agent_id,
                workspace_id,
                IdlePayloadInput {
                    reason: "harness_wake_complete",
                    turn: &turn,
                    session: session.as_ref(),
                    include_report: true,
                    unwatched_jobs: None,
                },
            )
            .await;
        self.record_group_completion_pre_publish(workspace_id, agent_id, &data)
            .await;
        trace_stream_lifecycle(
            Some(lifecycle.correlation_id.as_str()),
            "message",
            "agent_idle",
            None,
            lifecycle.block_count,
            "complete",
        );
        self.publish_agent_event(workspace_id, agent_id, AGENT_IDLE, data)
            .await;
    }

    /// Publish the `agent:idle` a turn held back because the agent had asked
    /// to be compacted and continued, when the user stopped that compaction.
    pub(crate) async fn publish_held_back_idle(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
    ) {
        if self.has_ready_to_send(agent_id) {
            return;
        }
        self.flush_deferred_attention(agent_id, workspace_id).await;
        let session = self.store.get_agent_session_summary(agent_id).await.ok();
        let data = self
            .idle_payload(
                agent_id,
                workspace_id,
                IdlePayloadInput {
                    reason: "stream_complete",
                    turn: &IdleTurnFields::default(),
                    session: session.as_ref(),
                    include_report: true,
                    unwatched_jobs: None,
                },
            )
            .await;
        self.record_group_completion_pre_publish(workspace_id, agent_id, &data)
            .await;
        self.publish_agent_event(workspace_id, agent_id, AGENT_IDLE, data)
            .await;
    }

    /// Stamp `workspaceArchived: true` on an `agent:idle` payload when the
    /// containing workspace's status is `Archived`, so notification clients
    /// can suppress "agent finished" alerts for parked workspaces without a
    /// follow-up `workspace.get` read. Omitted when not archived — absent ≠
    /// present-false (additive field; older-payload readers are unaffected).
    /// Best-effort: a workspace read failure omits the field and the event
    /// still fires with the base payload.
    pub(crate) async fn annotate_workspace_archived(
        &self,
        workspace_id: &WorkspaceId,
        data: &mut Value,
    ) {
        match self.store.get_workspace(workspace_id).await {
            Ok(ws) if ws.status == WorkspaceStatus::Archived => {
                data["workspaceArchived"] = Value::Bool(true);
            }
            Ok(_) => {}
            Err(e) => {
                tracing::debug!(
                    workspace = %workspace_id,
                    error = %e,
                    "agent:idle workspaceArchived stamp: workspace read failed; omitting"
                );
            }
        }
    }

    /// Persist a standalone ACP `usage_update` cost (§5.23), ordered against
    /// the per-agent [`TurnBookkeeping`] chain: a cost arriving between a
    /// prompt releasing its busy slot and that prompt's *detached* bookkeeping
    /// task writing would otherwise read the pre-turn snapshot and write back
    /// the older counters. Awaiting the predecessor first keeps the same
    /// per-agent ordering the prompt path relies on; the write itself is
    /// awaited inline (this path holds no stream deadline), so the chain slot
    /// is left free for the next turn.
    pub(crate) async fn persist_cost_only_ordered(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        cost: UsageCost,
    ) {
        let prev = self
            .turn_bookkeeping
            .lock()
            .ok()
            .and_then(|mut chain| chain.remove(agent_id));
        if let Some(prev) = prev {
            let _ = prev.await;
        }
        self.persist_turn_token_usage(agent_id, workspace_id, None, Some(cost))
            .await;
    }

    /// Synthesize the standard per-turn usage report from the
    /// `PromptResponse._meta.usage` whole-prompt bill for providers that
    /// report usage only there (grok, intent-hq/intent#3803; audit §8.4).
    /// Called by the turn-end bookkeeping task when the standard `usage`
    /// field was absent: parses the bill first (cheap, no I/O — most
    /// providers have no such `_meta` shape) and only then resolves the
    /// session's provider to gate on
    /// [`reads_prompt_meta_usage`](crate::usage_semantics::reads_prompt_meta_usage),
    /// so a non-grok provider that happens to attach a similar `_meta` never
    /// gets misread. `None` when there is no bill, it is empty, or the
    /// provider does not report via `_meta` — the caller then proceeds
    /// exactly as before (report-less turn).
    pub(crate) async fn prompt_meta_turn_usage(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        meta: Option<&Meta>,
    ) -> Option<(session::Usage, Option<UsageCost>)> {
        let bill = crate::usage_semantics::prompt_meta_usage_bill(meta?)?;
        let provider_id = match self
            .store
            .get_agent_session_token_usage(workspace_id, agent_id)
            .await
        {
            Ok((_, _, provider, _)) => resolve_base_provider_id(
                provider.as_deref(),
                derived_default_provider(&self.effective_settings()).as_deref(),
            ),
            // Fail closed: without the provider column the gate cannot
            // confirm a `_meta`-billing provider — skip rather than misread.
            Err(e) => {
                tracing::warn!(agent = %agent_id, error = %e, "read provider for _meta usage failed");
                return None;
            }
        };
        crate::usage_semantics::reads_prompt_meta_usage(provider_id.as_deref()).then_some(bill)
    }

    /// Persist one turn's end-of-turn usage report and refresh the workspace
    /// tally (§5.23). How the report folds into the stored cumulative
    /// snapshot is provider-keyed (see `usage_semantics`,
    /// intent-hq/intent#3794/#3795): for spec-compliant cumulative providers
    /// the mapped report REPLACES the previously stored snapshot; for
    /// per-turn / last-request providers it SUMS into it. Either way the
    /// STORED snapshot remains cumulative per ACP session — the recreate
    /// baseline fold (monorepo#737) is unaffected. The workspace
    /// `TokenUsage` is then re-aggregated, persisted, and
    /// `workspace:tokenUsage-changed` emitted when it changed. Best-effort:
    /// errors are logged, never propagated — usage bookkeeping must not fail
    /// an otherwise-successful turn.
    ///
    /// `cost` is the latest ACP `usage_update` cost observed during the turn,
    /// cumulative per ACP session (latest wins). The two reports are
    /// independent — a provider may send either alone — so each part of the
    /// stored snapshot falls back to its previously persisted value when this
    /// turn carried no fresh report for it: a cost-only turn never zeroes the
    /// counters, and a counters-only turn never drops a cost already
    /// reported for the session.
    ///
    /// Exception: for a provider whose cost arrives on the per-turn
    /// `_meta.usage` bill (grok, #3803 — `reads_prompt_meta_usage`), `cost`
    /// covers the just-finished prompt only, so it SUMS into the stored cost
    /// (`UsageCost::merge`) instead of replacing it — mirroring the counters'
    /// `PerTurn` fold.
    pub(crate) async fn persist_turn_token_usage(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        usage: Option<&session::Usage>,
        cost: Option<UsageCost>,
    ) {
        // The session row is read unconditionally: the stored snapshot backs
        // both the missing-half fallback and the SUM accumulation, and the
        // provider column keys the report semantics. The configured default
        // is passed through so the resolution mirrors the spawn precedence
        // exactly: a session with `provider = NULL` actually runs on the
        // settings-derived default, and classifying it as the Cumulative
        // default would reintroduce the undercount for a SUM default
        // provider (#3794/#3795).
        let (stored, semantics, per_turn_cost, thought_subset) = match self
            .store
            .get_agent_session_token_usage(workspace_id, agent_id)
            .await
        {
            Ok((_, _, provider, stored)) => {
                let provider_id = resolve_base_provider_id(
                    provider.as_deref(),
                    derived_default_provider(&self.effective_settings()).as_deref(),
                );
                (
                    stored,
                    crate::usage_semantics::usage_report_semantics(provider_id.as_deref()),
                    crate::usage_semantics::reads_prompt_meta_usage(provider_id.as_deref()),
                    crate::usage_semantics::reports_thought_subset_of_output(
                        provider_id.as_deref(),
                    ),
                )
            }
            // Degrade, never drop: with no readable prior snapshot the report
            // is persisted as-is (the semantics fall to the REPLACE default —
            // a SUM provider under-counts this one turn rather than
            // re-counting or dropping history).
            Err(e) => {
                tracing::warn!(agent = %agent_id, error = %e, "read prior token usage failed");
                (
                    None,
                    crate::usage_semantics::UsageReportSemantics::Cumulative,
                    false,
                    false,
                )
            }
        };
        let mut snapshot = match usage {
            Some(usage) => {
                let mut report = token_usage::snapshot_from_turn_usage(usage);
                if thought_subset {
                    // codex reports thoughtTokens ⊂ outputTokens; normalize
                    // to the disjoint storage convention (#3796).
                    crate::usage_semantics::carve_thought_from_output(&mut report);
                }
                if semantics.sums_reports() {
                    // Per-turn / last-request report: SUM into the stored
                    // cumulative snapshot (#3794/#3795).
                    let mut acc = stored.clone().unwrap_or_default();
                    token_usage::add_totals(&mut acc, &report);
                    acc
                } else {
                    // Cumulative report: the mapped report IS the snapshot.
                    report
                }
            }
            None => stored.clone().unwrap_or_default(),
        };
        let stored_cost = stored.and_then(|s| s.cost);
        snapshot.cost = if per_turn_cost {
            // Per-turn `_meta.usage` bill (#3803): the fresh figure covers
            // one prompt — SUM with the stored session cost. `merge` also
            // covers the either-half-absent fallbacks.
            //
            // INVARIANT: SUM is safe only because a `reads_prompt_meta_usage`
            // provider's costs all originate from per-turn meta bills — grok
            // never emits `usage_update` costs (audit §8.1), so the cumulative
            // figures `persist_cost_only_ordered` routes through here (and the
            // seam's `turn_cost.or(cost)` preference) can never reach this
            // branch. If grok ever grows `usage_update` costs, key this on the
            // cost's SOURCE (meta bill vs usage_update), not the provider.
            UsageCost::merge(stored_cost.as_ref(), cost.as_ref())
        } else {
            // Cumulative `usage_update` cost: latest wins, stored fallback.
            cost.or(stored_cost)
        };
        if let Err(e) = self
            .store
            .set_agent_session_token_usage(workspace_id, agent_id, &snapshot)
            .await
        {
            tracing::warn!(agent = %agent_id, error = %e, "persist turn token usage failed");
            return;
        }
        if let Err(e) = self
            .recompute_workspace_token_usage(workspace_id, false)
            .await
        {
            tracing::warn!(
                workspace = %workspace_id.as_str(),
                error = %e,
                "recompute workspace token usage after turn failed"
            );
        }
    }

    /// Record one finished prompt turn into the global `usage_stats_hourly`
    /// store (usage-stats cards): the per-turn token delta — provider-keyed
    /// (see `usage_semantics`, intent-hq/intent#3794/#3795): for cumulative
    /// providers the new snapshot minus the previously persisted one,
    /// clamped ≥ 0 per counter; for per-turn / last-request providers the
    /// report itself IS the delta (no subtraction) — plus, for completed
    /// turns only (agent runs = completed prompt turns), a `runs` increment
    /// and the turn's wall-clock duration folded into the bucket's
    /// `longest_run_ms` MAX. Counters land in the current UTC hour bucket
    /// keyed by the session's stats model key — normalized model name,
    /// falling back to the provider id for placeholder/absent models,
    /// `"unknown"` only when the provider is unknowable too (D13) — with no
    /// workspace dimension, stamped with the daemon's local wall-clock
    /// (D12). MUST run BEFORE `persist_turn_token_usage` updates the session
    /// snapshot the cumulative delta is computed against — the per-agent
    /// chained bookkeeping task spawned in
    /// [`run_prompt_turn`](Self::run_prompt_turn) calls the two in that
    /// order. Best-effort: errors are logged, never propagated — stats
    /// bookkeeping must not fail a turn.
    #[cfg(test)]
    pub(crate) async fn record_turn_usage_stats(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        usage: Option<&session::Usage>,
        turn_duration: std::time::Duration,
        turn_end: time::OffsetDateTime,
        run_completed: bool,
    ) {
        self.record_turn_usage_stats_with_tools(
            agent_id,
            workspace_id,
            usage,
            turn_duration,
            turn_end,
            run_completed,
            ToolCallTally::default(),
        )
        .await;
    }

    /// Record a turn's terminal tool calls on their own (§5.36), detached
    /// and best-effort, for turn exits that skip the turn-end bookkeeping
    /// (wake turns, append failures, interrupt flushes). A zero
    /// tally writes nothing.
    pub(crate) fn flush_tool_tally_detached(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        tally: ToolCallTally,
    ) {
        if tally.is_zero() {
            return;
        }
        let services = self.clone();
        let agent_id = agent_id.clone();
        let workspace_id = workspace_id.clone();
        let turn_end = time::OffsetDateTime::now_utc();
        let _ = self.store_tasks.spawn_draining(async move {
            services
                .record_turn_usage_stats_with_tools(
                    &agent_id,
                    &workspace_id,
                    None,
                    std::time::Duration::ZERO,
                    turn_end,
                    false,
                    tally,
                )
                .await;
        });
    }

    /// [`Self::record_turn_usage_stats`] plus the turn's terminal tool-call
    /// tally (§5.36 `toolCalls` / `toolCallsFailed`), folded into the same
    /// bucket write. A failed turn without a usage report still records its
    /// tool calls.
    #[expect(clippy::too_many_arguments)]
    pub(crate) async fn record_turn_usage_stats_with_tools(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        usage: Option<&session::Usage>,
        turn_duration: std::time::Duration,
        turn_end: time::OffsetDateTime,
        run_completed: bool,
        tools: ToolCallTally,
    ) {
        if usage.is_none() && !run_completed && tools.is_zero() {
            return; // failed turn without a usage report or tool calls — nothing to record
        }
        let (model, resolved_model, provider, prev, prev_readable) = match self
            .store
            .get_agent_session_token_usage(workspace_id, agent_id)
            .await
        {
            Ok((model, resolved, provider, prev)) => (model, resolved, provider, prev, true),
            Err(e) => {
                // Without the previous snapshot the delta would re-count the
                // session's full history — drop the token part, keep the run.
                tracing::warn!(agent = %agent_id, error = %e, "read prev token usage for stats failed");
                (None, None, None, None, false)
            }
        };
        // Resolution mirrors the spawn precedence (provider field →
        // configured default) so a session with `provider = NULL` — which
        // actually runs on the settings-derived default — keys the correct
        // report semantics instead of falling to the Cumulative default
        // (#3794/#3795). A still-unresolvable provider falls to the
        // `"unknown"` stats tail (and the cumulative semantics default
        // below).
        let provider_id = prev_readable
            .then(|| {
                resolve_base_provider_id(
                    provider.as_deref(),
                    derived_default_provider(&self.effective_settings()).as_deref(),
                )
            })
            .flatten();
        let semantics = crate::usage_semantics::usage_report_semantics(provider_id.as_deref());
        // codex reports thoughtTokens ⊂ outputTokens; normalize each mapped
        // report to the disjoint storage convention (#3796) — same carve as
        // the session-snapshot seam so the stats delta matches what
        // `persist_turn_token_usage` banks.
        let map_report = |u: &session::Usage| {
            let mut report = token_usage::snapshot_from_turn_usage(u);
            if crate::usage_semantics::reports_thought_subset_of_output(provider_id.as_deref()) {
                crate::usage_semantics::carve_thought_from_output(&mut report);
            }
            report
        };
        let tokens = match usage {
            // Per-turn / last-request report: the report IS the turn's delta
            // (no snapshot subtraction — #3794/#3795).
            Some(u) if semantics.sums_reports() => map_report(u),
            Some(u) if prev_readable => {
                usage_stats::turn_token_delta(prev.as_ref(), &map_report(u))
            }
            _ => intent_core::TokenUsageTotals::default(),
        };
        let run_ms = if run_completed {
            u64::try_from(turn_duration.as_millis()).unwrap_or(u64::MAX)
        } else {
            0
        };
        let delta = intent_store::UsageStatsDelta {
            input_tokens: tokens.input_tokens,
            output_tokens: tokens.output_tokens,
            cache_read_tokens: tokens.cache_read_tokens,
            cache_creation_tokens: tokens.cache_creation_tokens,
            thought_tokens: tokens.thought_tokens,
            runs: u64::from(run_completed),
            longest_run_ms: run_ms,
            total_run_ms: run_ms,
            tool_calls: tools.total,
            tool_calls_failed: tools.failed,
            lines_added: tools.lines_added,
            lines_deleted: tools.lines_deleted,
            ..Default::default()
        };
        self.ensure_usage_activity_tracked_since().await;
        // `turn_end` is captured at the same instant as `turn_duration` at the
        // call site, before this task is spawned/awaited — reading the clock
        // here instead would drift the hourly bucket and the per-minute spread
        // window past the real turn end by however long the bookkeeping queued.
        let now = turn_end;
        let bucket = usage_stats::hour_bucket_utc(now);
        let local = usage_stats::recording_local_offset().map(|o| usage_stats::local_stamp(now, o));
        let model = usage_stats::stats_model_key(
            model.as_deref(),
            resolved_model.as_deref(),
            provider_id.as_deref(),
        );
        let provider_key = usage_stats::stats_provider_key(provider_id.as_deref());
        if let Err(e) = self
            .store
            .add_usage_stats(&bucket, &model, &provider_key, local.as_ref(), &delta)
            .await
        {
            tracing::warn!(agent = %agent_id, error = %e, "record turn usage stats failed");
        }
        // Same clamped per-turn delta, spread evenly across every per-minute
        // bucket the turn spanned in `stats.getRateHistory` (§5.39) so a
        // multi-minute turn reads as a plateau rather than a lone end-minute
        // spike. All-zero deltas (and all-zero split parts) are skipped — they
        // add nothing and would only churn the capped table.
        let rate_delta = intent_store::UsageRateDelta {
            input_tokens: tokens.input_tokens,
            output_tokens: tokens.output_tokens,
            cache_read_tokens: tokens.cache_read_tokens,
            cache_creation_tokens: tokens.cache_creation_tokens,
            thought_tokens: tokens.thought_tokens,
        };
        if !rate_delta.is_zero() {
            for (bucket, part) in
                crate::usage_rate::split_delta_across_minutes(now, turn_duration, &rate_delta)
            {
                if part.is_zero() {
                    continue;
                }
                if let Err(e) = self.store.add_usage_rate(&bucket, &part).await {
                    tracing::warn!(agent = %agent_id, error = %e, "record turn usage rate failed");
                }
            }
        }
    }

    /// Close the running turn's assistant row at a steer (PROTOCOL §5.5
    /// "Steering a running turn"): persist the output so far under the
    /// current message id, then continue the turn under a new id. The
    /// steered user row is persisted after this returns, so it sits between
    /// the two rows in every read. Returns whether the turn split; it stays
    /// whole (nothing lost) when an interrupt flush already owns the live
    /// slot, a running call's block was staged, or the row cannot be stored. The
    /// slot moves to the continued row before the write and keeps the closed
    /// row as a pending prefix, so an interrupt in between stores both.
    async fn split_steered_segment(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        turn_id: Option<&str>,
        transcript: &mut Transcript,
        segment_started_at: &mut String,
    ) -> bool {
        let Some(mut plan) = transcript.split_point() else {
            tracing::debug!(agent = %agent_id, "steer: a staged block would move; the turn keeps one assistant row");
            return false;
        };
        let split_at = now_iso();
        let next_id = Uuid::now_v7().to_string();
        let saved = transcript.split_state();
        let (message_id, blocks) = transcript.split_off_at(&mut plan, next_id.clone());
        let payload_moves = plan.payload_moves;
        let metadata = turn_timing_metadata(segment_started_at, &split_at);
        // Hand the live slot to the continued row BEFORE the write, with the
        // closed row as its pending prefix: a Stop that aborts this worker at
        // any point lets the interrupt flush store both, in order.
        let live_slot = self.resolve_live_turn_slot(agent_id, transcript);
        let (handed_over, dropped) = if let Some(slot) = &live_slot {
            let now_stamp = now_iso();
            if let Ok(mut live) = slot.lock() {
                if live.flush_pending {
                    (false, None)
                } else {
                    live.message_id.clone_from(&next_id);
                    let (_, dropped) = live.sync_from_transcript(transcript, now_stamp, false);
                    live.started_at.clone_from(&split_at);
                    live.pending_prefix = (!blocks.is_empty()).then(|| SplitPrefix {
                        message_id: message_id.clone(),
                        blocks: blocks.clone(),
                        metadata: metadata.clone(),
                        created_at: split_at.clone(),
                        payload_moves: payload_moves.clone(),
                    });
                    (true, Some(dropped))
                }
            } else {
                (false, None)
            }
        } else {
            (true, None)
        };
        drop(dropped);
        if !handed_over {
            transcript.restore_split(saved);
            return false;
        }
        let message = if blocks.is_empty() {
            None
        } else {
            match self
                .store
                .append_split_agent_message(
                    agent_id,
                    &message_id,
                    &Value::Array(blocks.clone()),
                    Some(&metadata),
                    &split_at,
                    &payload_moves,
                )
                .await
            {
                Ok(message) => Some(message),
                Err(e) => {
                    tracing::warn!(agent = %agent_id, message_id = %message_id, error = %e, "steer: failed to persist the output before the steer; the turn keeps one assistant row");
                    let started_at = segment_started_at.clone();
                    transcript.restore_split(saved);
                    let rollback_dropped = live_slot.as_ref().and_then(|slot| {
                        let mut live = slot.lock().ok()?;
                        if live.flush_pending {
                            return None;
                        }
                        live.message_id = message_id;
                        let keep_activity = live.last_activity_at.clone();
                        let (_, dropped) =
                            live.sync_from_transcript(transcript, keep_activity, false);
                        live.started_at = started_at;
                        let old_prefix = live.pending_prefix.take();
                        Some((dropped, old_prefix))
                    });
                    drop(rollback_dropped);
                    return false;
                }
            }
        };
        let old_prefix = live_slot.as_ref().and_then(|slot| {
            let mut live = slot.lock().ok()?;
            if live.flush_pending {
                return None;
            }
            live.pending_prefix.take()
        });
        drop(old_prefix);
        trace_stream_correlation_mapping(&next_id, turn_id);
        *segment_started_at = split_at;
        if let Some(message) = message {
            self.invalidate_agent_list_cache(workspace_id);
            self.publish_agent_message_events(workspace_id, agent_id, &message, turn_id)
                .await;
            let markers = PersistedTurnMarkers::scan(&blocks);
            self.surface_persisted_turn_markers(workspace_id, agent_id, &message_id, &markers)
                .await;
        }
        self.publish_moved_pending_text(workspace_id, agent_id, transcript)
            .await;
        true
    }

    /// Re-emit an open streaming `text`/`thinking` block that a steer split
    /// moved onto the continued assistant row so live `chat.subscribe` clients
    /// receive its already-streamed prefix at `textOffset: 0` before later
    /// chunks append.
    async fn publish_moved_pending_text(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        transcript: &Transcript,
    ) {
        let pending = transcript.pending_text_str();
        if pending.is_empty() {
            return;
        }
        let block_index = transcript.block_count();
        let block_type = if transcript.is_pending_thought() {
            "thinking"
        } else {
            "text"
        };
        let mut delta = json!({
            "agentId": agent_id.0,
            "content": pending,
            "messageId": transcript.message_id(),
            "blockIndex": block_index,
            "blockId": transcript.block_id(block_index),
            "blockType": block_type,
            "textOffset": 0,
        });
        if let Some(media) = transcript.pending_media_arc() {
            delta["media"] = (*media).clone();
        }
        self.publish_agent_event(workspace_id, agent_id, CHAT_STREAM_DELTA, delta)
            .await;
    }

    /// Apply post-persist marker updates (pending questions, surfaced secret
    /// requests, pending proposals) for one persisted assistant message row.
    async fn surface_persisted_turn_markers(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        message_id: &str,
        markers: &PersistedTurnMarkers,
    ) {
        let marker_moved = if markers.questions_persisted {
            self.record_pending_questions_marker(workspace_id, agent_id, message_id)
                .await
        } else {
            false
        };
        if marker_moved {
            self.maybe_emit_display_status_changed(workspace_id).await;
        }
        self.surface_secret_requests(workspace_id, agent_id, &markers.secret_request_ids)
            .await;
        if !markers.proposal_ids.is_empty() {
            self.record_pending_proposals(
                workspace_id,
                agent_id,
                message_id,
                &markers.proposal_ids,
            )
            .await;
        }
    }

    /// Store a steer split's closed row on the interrupt path. A row already
    /// stored under its id (the split's own write won) is left as it is.
    /// Returns whether the row is stored.
    async fn store_split_prefix(&self, agent_id: &AgentId, prefix: SplitPrefix) -> bool {
        match self
            .store
            .append_split_agent_message(
                agent_id,
                &prefix.message_id,
                &Value::Array(prefix.blocks),
                Some(&prefix.metadata),
                &prefix.created_at,
                &prefix.payload_moves,
            )
            .await
        {
            Ok(message) => {
                if let Ok(session) = self.store.get_agent_session_summary(agent_id).await {
                    self.invalidate_agent_list_cache(&session.workspace_id);
                    self.publish_agent_message_events(
                        &session.workspace_id,
                        agent_id,
                        &message,
                        None,
                    )
                    .await;
                }
                true
            }
            Err(e)
                if e.to_string()
                    .contains("UNIQUE constraint failed: agent_message.id") =>
            {
                true
            }
            Err(e) => {
                tracing::warn!(agent = %agent_id, message_id = %prefix.message_id, error = %e, "failed to store the output before a steer at interruption; keeping the live turn");
                false
            }
        }
    }

    /// Mid-turn heavy-payload prestage (0109, intent-hq/intent#3884 part 2):
    /// stage each listed transcript block's over-threshold body into
    /// `agent_message_payload` under the live turn's message id and substitute
    /// the returned slim placeholder in place, so the end-of-turn
    /// [`Store::append_agent_message_prestaged`] adopts the rows instead of
    /// re-writing the heavy bytes. Under-threshold (or already-placeholder)
    /// blocks stage nothing and stay untouched. Fail-soft: a staging error
    /// leaves the full block inline — the one-shot extraction inside the
    /// final append still externalizes it — so a mid-turn store hiccup never
    /// fails the turn.
    async fn prestage_completed_tool_blocks(
        &self,
        agent_id: &AgentId,
        transcript: &mut Transcript,
        ordinals: impl IntoIterator<Item = usize>,
    ) {
        for ordinal in ordinals {
            let Some(block) = transcript.block_at(ordinal) else {
                continue;
            };
            match self
                .store
                .prestage_agent_message_payload(agent_id, transcript.message_id(), ordinal, block)
                .await
            {
                Ok(Some(placeholder)) => {
                    transcript.mark_prestaged(ordinal, placeholder);
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(
                        agent = %agent_id,
                        message_id = %transcript.message_id(),
                        block_ordinal = ordinal,
                        error = %e,
                        "mid-turn payload prestage failed — leaving block inline (#3884)"
                    );
                }
            }
        }
    }

    /// Publish one accumulated chunk: sync the per-agent live-turn slot and
    /// evaluate the activity throttle in one lock acquisition, then emit the
    /// internal `chat:stream:delta` (§7.1) and throttled external
    /// `agent:stream:activity` (§7).
    async fn publish_chunk_events(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        transcript: &mut Transcript,
        chunk: ChunkEvent<'_>,
    ) {
        let message_id = transcript.message_id().to_string();
        // Sync the per-agent live-turn slot and check activity throttling in
        // one lock acquisition (zero outer-map lock when attached).
        let emit_activity = self.sync_live_turn(agent_id, transcript, true);
        // Internal chat-channel delta (§7.1): the full content-bearing
        // payload the per-agent `chat.subscribe` forwarder accumulates
        // into block deltas (D4 block identity kept).
        let mut delta = json!({
            "agentId": agent_id.0,
            "content": chunk.content,
            "messageId": message_id,
            "blockIndex": chunk.block_index,
            "blockId": transcript.block_id(chunk.block_index),
            "blockType": chunk.block_type,
        });
        if let Some(t) = chunk.text {
            // UTF-8 byte position within this block, not the turn.
            // A recovery snapshot can already contain this chunk by
            // the time a standing subscriber consumes its event.
            delta["textOffset"] = json!(transcript.pending_text_len() - t.len());
        }
        if let Some(media) = chunk.media {
            delta["media"] = Value::Object(media);
        }
        self.publish_agent_event(workspace_id, agent_id, CHAT_STREAM_DELTA, delta)
            .await;
        // External activity signal (§7): leading-edge throttled per
        // agent — the first chunk of a turn emits immediately
        // (preserves the FE's pre-first-token status-hint clearing
        // latency), then at most one per second. Carries the
        // server-derived live preview (`lastAgentResponse` / `digest`
        // from the streamed-so-far text) so watched-agent rows update
        // push-style without a refetch.
        if emit_activity {
            let mut activity_data = json!({
                "agentId": agent_id.0,
                "messageId": message_id,
            });
            stamp_live_preview_fields(
                &mut activity_data,
                &transcript.text_block_strings(),
                transcript.final_text_block_open(),
            );
            self.publish_agent_event(workspace_id, agent_id, AGENT_STREAM_ACTIVITY, activity_data)
                .await;
        }
    }

    /// Stream the text block start the leading-directive filter held back
    /// (intent#10267) before a block boundary or the turn end persists it.
    async fn publish_held_text(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        transcript: &mut Transcript,
    ) {
        let Some(released) = transcript.release_held_text() else {
            return;
        };
        let block_index = transcript.block_count();
        let media = transcript.probe_new_images().await;
        self.publish_chunk_events(
            workspace_id,
            agent_id,
            transcript,
            ChunkEvent {
                content: Value::String(released.clone()),
                text: Some(&released),
                block_index,
                block_type: "text",
                media,
            },
        )
        .await;
    }

    /// Map one `session/update` notification and publish/accumulate its
    /// effects. Returns whether the notification mapped to a turn update
    /// (`true` even when a dropped tool update published no event) — the
    /// silent-redrive eligibility in [`run_prompt_turn`](Self::run_prompt_turn)
    /// keys off it (monorepo#764).
    async fn route_notification(
        &self,
        note: &IncomingNotification,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        transcript: &mut Transcript,
    ) -> bool {
        if let Some(compactable) = session::advertised_compact_command(note) {
            self.record_compact_command(agent_id, compactable).await;
            return false;
        }
        self.observe_compaction_update(agent_id, &note.params["update"]);
        let Some(mut mapped) =
            session::map_notification_with_callback_routes(note, transcript.callback_routes())
        else {
            return false;
        };
        if transcript.cursor_tool_names() {
            if let MappedUpdate::ToolCall(call) = &mut mapped {
                session::apply_cursor_tool_names(call);
            }
        }
        // A timed return home is announced at home's first output, ahead of
        // it, and the output proves the configuration's quota to every
        // conversation (PROTOCOL §5.54 backup failover). Skip empty or
        // quota-notice-only text chunks (e.g. Claude Code's synthetic limit
        // message streamed right before its -32603 rejection) so a backup or
        // returning home that immediately rejects the turn is not prematurely
        // confirmed or marked working.
        let confirms_provider_output = match &mapped {
            MappedUpdate::Chunk {
                text: Some(t),
                thought: false,
                ..
            } => !crate::quota_failover::is_quota_notice_text(t),
            MappedUpdate::ToolCall(_) | MappedUpdate::Chunk { .. } => true,
            _ => false,
        };
        if confirms_provider_output {
            if transcript.mark_provider_output_seen() {
                self.note_provider_working(agent_id);
            }
            // A remote agent's pending quota failover is confirmed (and
            // announced) by its first output on the backup; so is a switch
            // its user made, once the run producing it is the switched one.
            self.confirm_remote_model_switch(agent_id);
            Box::pin(self.complete_remote_failover(workspace_id, agent_id)).await;
            Box::pin(self.announce_provider_return_if_pending(workspace_id, agent_id)).await;
        }
        let message_id = transcript.message_id().to_string();
        match mapped {
            MappedUpdate::Chunk {
                content,
                text,
                thought,
            } => {
                // Accumulate into the transcript and compute the block index this
                // chunk lands at; consecutive chunks of the same kind coalesce
                // onto one index (and thus one stable block id), while a
                // thought↔text switch or a non-text block starts a new one.
                // Thought chunks flush as `thinking` blocks (Zed's model) and
                // ride the same `chat:stream:delta` shape.
                // A text chunk that COMPLETES a Markdown image reference
                // also carries the reference's header-probed dimensions as
                // `media` (§7.1 sidecar) — only the entries this chunk
                // resolved; the persisted block carries the union.
                let (block_index, block_type, media, content, text) = if let Some(t) = &text {
                    if thought {
                        self.publish_held_text(workspace_id, agent_id, transcript)
                            .await;
                    }
                    let (index, visible) = transcript.push_chunk(t, thought);
                    // Held back: the block start may be a Codex control
                    // directive (intent#10267); it streams once decided.
                    let Some(visible) = visible else {
                        self.update_live_turn(agent_id, transcript);
                        return true;
                    };
                    let (content, visible) = match visible {
                        Cow::Borrowed(_) => (content, t.clone()),
                        Cow::Owned(v) => (Value::String(v.clone()), v),
                    };
                    let block_type = if thought { "thinking" } else { "text" };
                    let media = transcript.probe_new_images().await;
                    (index, block_type, media, content, Some(visible))
                } else {
                    self.publish_held_text(workspace_id, agent_id, transcript)
                        .await;
                    let block_type = content
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                        .to_string();
                    let index = transcript.push_block(content.clone());
                    self.publish_chunk_events(
                        workspace_id,
                        agent_id,
                        transcript,
                        ChunkEvent {
                            content,
                            text: None,
                            block_index: index,
                            block_type: &block_type,
                            media: None,
                        },
                    )
                    .await;
                    return true;
                };
                self.publish_chunk_events(
                    workspace_id,
                    agent_id,
                    transcript,
                    ChunkEvent {
                        content,
                        text: text.as_deref(),
                        block_index,
                        block_type,
                        media,
                    },
                )
                .await;
                return true;
            }
            MappedUpdate::Notice(notice) => {
                log_provider_notice(
                    &notice,
                    note.params["sessionId"].as_str(),
                    agent_id,
                    Some(workspace_id),
                );
                // Diagnostics are not output: preserve silent-redrive eligibility.
                return false;
            }
            MappedUpdate::Usage(usage) => {
                // Context-window occupancy (intent-hq/intent#3797): recorded
                // latest-wins in the in-memory per-agent registry — a signal
                // for the `contextUsage` read overlay, NEVER folded into the
                // token tallies.
                self.record_context_usage(agent_id, usage.used, usage.size)
                    .await;
                // §5.23: cumulative per ACP session, so the latest report
                // wins. Recorded on the transcript and persisted with the
                // turn's token snapshot; it materializes no transcript
                // content and publishes no event, so this is NOT a turn
                // update (the redrive eligibility must stay unaffected).
                if let Some(cost) = usage.cost {
                    transcript.set_usage_cost(UsageCost {
                        amount: cost.amount,
                        currency: cost.currency,
                    });
                }
                return false;
            }
            MappedUpdate::ToolCall(mut tc) => {
                self.publish_held_text(workspace_id, agent_id, transcript)
                    .await;
                // §5.5b: a backgrounded marker without an explicit status
                // keeps the tool's recorded status (never reopens it).
                if tc.keeps_status {
                    if let Some(status) = transcript.tool_status_for(&tc.tool_call_id) {
                        tc.status = status;
                    }
                }
                // §7.1 deterministic attach: claim the pending `AtToolResult`
                // registry batch for this terminal call (nonce match against
                // the echoed output, `workspace_api` FIFO fallback). A hit
                // yields the canonical resource items to attach — no echo
                // parsing; a miss falls back to the legacy lift inside
                // `record_tool`. `tool_call_update`s are name-less (and
                // usually input-less), so the name gate resolves the name
                // recorded at first sight and the input-shape gate sees the
                // freshest input — withheld once the call was identified
                // authoritatively (intent-hq/intent#4491).
                let known = transcript.tool_name_for(&tc.tool_call_id).is_some();
                let registered: Vec<Value> = if matches!(tc.status, "completed" | "error")
                    && (known || !tc.tool_name.trim().is_empty())
                {
                    let name = transcript
                        .tool_name_for(&tc.tool_call_id)
                        .unwrap_or(&tc.tool_name)
                        .to_string();
                    let input = transcript.unidentified_input_for(&tc);
                    let content_text = transcript.content_text_for(&tc);
                    self.turn_attachments
                        .claim_at_tool_result_with_content(
                            agent_id,
                            tc.output.as_ref(),
                            content_text,
                            &name,
                            input,
                        )
                        .iter()
                        .map(intent_core::TurnAttachment::resource_item)
                        .collect()
                } else {
                    Vec::new()
                };
                // D6: accumulate tool_use/tool_result blocks into the transcript
                // so they persist (and reach `agent.getConversation`). A dropped
                // update (STAB-124: anonymous first sight) publishes no event.
                let Some(recorded) = transcript.record_tool(&tc, registered.clone()) else {
                    return true;
                };
                let block_index = recorded.use_index;
                // On a known toolCallId the transcript block is the
                // authoritative MERGED state — publish its name/title/kind/
                // input so a sparse (e.g. status-only) update doesn't wipe
                // the row live, and `tool_delta`'s rebuilt block stays
                // byte-identical to the persisted one (§7.1). First-sight
                // events carry the mapped fields verbatim, as before.
                let (tool_name, title, tool_kind, input, mcp) = if known {
                    let block = transcript
                        .block_at(block_index)
                        .expect("recorded tool block exists");
                    (
                        block["name"].as_str().unwrap_or(&tc.tool_name).to_string(),
                        block["input"]
                            .get("_acpTitle")
                            .and_then(Value::as_str)
                            .unwrap_or(&tc.title)
                            .to_string(),
                        block["metadata"]["toolKind"]
                            .as_str()
                            .unwrap_or(tc.tool_kind)
                            .to_string(),
                        block["input"].clone(),
                        block["metadata"].get("mcp").cloned(),
                    )
                } else {
                    (
                        tc.tool_name.clone(),
                        tc.title.clone(),
                        tc.tool_kind.to_string(),
                        tc.input.clone(),
                        tc.mcp.as_ref().map(crate::tool_block::mcp_identity_json),
                    )
                };
                // D4: enrich additively — keep the existing fields, add agentId,
                // the (previously dropped) toolCallId, and the block identity.
                let mut data = json!({
                    "agentId": agent_id.0,
                    "toolName": &tool_name,
                    "title": title,
                    "toolKind": tool_kind,
                    "toolCallId": tc.tool_call_id,
                    "input": input,
                    "status": tc.status,
                    "messageId": message_id,
                    "blockIndex": block_index,
                    "blockId": transcript.block_id(block_index),
                });
                if let Some(mcp) = mcp {
                    data["mcp"] = mcp;
                }
                let created_prs = match (&tc.output, tc.status) {
                    (Some(output), "completed" | "error") => {
                        crate::pr_ops::created_pr_refs(&data["input"], output)
                    }
                    _ => Vec::new(),
                };
                if !created_prs.is_empty() {
                    self.spawn_link_created_prs(workspace_id, created_prs);
                }
                if let Some(output) = tc.output {
                    data["output"] = output;
                }
                // §7.1 (monorepo#2029): carry the REAL ids of the blocks this
                // update just materialized. The live `chat.subscribe` mapper
                // used to predict them as `tool_use index + 1`, which collides
                // with an interleaved text block or a parallel call's
                // `tool_use` and clobbers it on every id-keyed client until
                // the terminal reconcile heals it. Present only when the
                // block exists (a `started`/output-less update materializes
                // no result block, so both fields stay absent).
                if let Some(rindex) = recorded.result_index {
                    data["resultBlockIndex"] = json!(rindex);
                    data["resultBlockId"] = json!(transcript.block_id(rindex));
                }
                if !recorded.proposal_indices.is_empty() {
                    data["proposalBlockIds"] = Value::Array(
                        recorded
                            .proposal_indices
                            .iter()
                            .map(|&i| Value::String(transcript.block_id(i)))
                            .collect(),
                    );
                }
                // Carry the claimed canonical batch on the event so the live
                // `chat.subscribe` delta path attaches the SAME blocks the
                // persisted transcript does (byte-identical invariant).
                if !registered.is_empty() {
                    data["registeredAttachments"] = Value::Array(registered);
                }
                self.publish_agent_event(workspace_id, agent_id, AGENT_TOOL_CALL, data)
                    .await;
                // Mid-turn heavy-payload prestage (0109, intent-hq/intent#3884
                // part 2): a terminal status means this call's blocks are
                // final — stage any over-threshold `tool_use.input` /
                // `tool_result.output` body into `agent_message_payload` NOW
                // (under the turn's minted message id) and substitute the
                // returned placeholder in the transcript, so the end-of-turn
                // append writes only the remaining delta. The live event
                // above already carried the full content. A re-patched block
                // (record_tool stripped its slim flags) re-stages here —
                // upsert in place. Runs AFTER the event publish so staging
                // latency never delays the live stream.
                if tc.status == "completed" || tc.status == "error" {
                    // Sync the live-turn slot FIRST: the staging await below
                    // is a suspension point, and an interruption that pins the
                    // slot mid-await must flush a snapshot that already
                    // carries this update (inline heavy body — the prestaged
                    // append's reconcile then drops any newly staged row as
                    // stale and extracts one-shot), never a pre-update
                    // snapshot adopted under fresher staged rows.
                    self.update_live_turn(agent_id, transcript);
                    self.prestage_completed_tool_blocks(
                        agent_id,
                        transcript,
                        [Some(block_index), recorded.result_index]
                            .into_iter()
                            .flatten(),
                    )
                    .await;
                }
                // Sync any prestaged placeholder (or the non-terminal tool
                // update) and evaluate the per-agent activity throttle in a
                // single lock acquisition.
                let emit_activity = self.sync_live_turn(agent_id, transcript, true);
                // External activity signal (§7): tool calls keep the liveness
                // tick (and the pushed preview) alive through tool-heavy
                // stretches where no assistant text streams — otherwise a
                // watched-agent row freezes at the turn's last text
                // (monorepo#1414). Shares the ONE per-agent leading-edge
                // throttle window with the chunk arm, so a turn mixing text
                // and tool calls still emits at most one activity per second.
                // Adds `lastToolUse` describing the call just recorded.
                if emit_activity {
                    let mut activity_data = json!({
                        "agentId": agent_id.0,
                        "messageId": message_id,
                        "lastToolUse": {
                            "name": tool_name,
                            "status": tc.status,
                        },
                    });
                    stamp_live_preview_fields(
                        &mut activity_data,
                        &transcript.text_block_strings(),
                        transcript.final_text_block_open(),
                    );
                    self.publish_agent_event(
                        workspace_id,
                        agent_id,
                        AGENT_STREAM_ACTIVITY,
                        activity_data,
                    )
                    .await;
                }
            }
        }
        true
    }

    /// Publish an `agent:stream:status` turn-startup hint on the bus (PROTOCOL
    /// §6.5 / §7). Mirrors the TS reference `acp-provider.ts` `emitStatus()`
    /// call sites: the FE renders the phase message next to the pre-first-token
    /// spinner and clears it on the first chunk / `agent:stream:end` /
    /// `agent:failed`. Self-sufficient payload — no follow-up fetch required.
    /// `pub(crate)` so the [`AgentManager`] `launch` / `init` emit sites can
    /// hit the same helper.
    pub(crate) async fn publish_status_event(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        phase: &str,
        message: &str,
        level: &str,
    ) {
        self.publish_agent_event(
            workspace_id,
            agent_id,
            AGENT_STREAM_STATUS,
            json!({
                "agentId": agent_id.0,
                "workspaceId": workspace_id,
                "phase": phase,
                "message": message,
                "level": level,
                "timestamp": now_epoch_ms(),
            }),
        )
        .await;
    }

    /// Publish the mid-turn `stalled` `agent:stream:status`
    /// (intent-hq/monorepo#3402): the [`Self::publish_status_event`] shape
    /// plus the additive `silentMs` field carrying the measured silence at
    /// emission, `level: "warn"`. Advisory only — emitted while the turn keeps
    /// running; the FE clears the presentation on `resumed`, any new stream
    /// delta, or turn end/failure.
    async fn publish_stalled_status_event(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        silent_ms: u64,
    ) {
        self.publish_agent_event(
            workspace_id,
            agent_id,
            AGENT_STREAM_STATUS,
            json!({
                "agentId": agent_id.0,
                "workspaceId": workspace_id,
                "phase": "stalled",
                "message": format!("No model activity for {}s", silent_ms / 1000),
                "level": "warn",
                "silentMs": silent_ms,
                "timestamp": now_epoch_ms(),
            }),
        )
        .await;
    }

    /// Clear an emitted mid-turn stall on stream activity
    /// (intent-hq/monorepo#3402): when a `stalled` status is outstanding,
    /// publish the paired `resumed` `agent:stream:status` and re-arm the
    /// detector. Called from EVERY point `run_prompt_turn` observes a
    /// `session/update` — the select-loop arm AND the buffered `try_recv`
    /// drains (`prompt_fut` can win the `select!` with notes still queued;
    /// without this, a stalled turn that resolves with buffered activity
    /// would end on `stalled` → `stream:end` with no `resumed` between).
    async fn clear_stream_stall(
        &self,
        stall_emitted: &mut bool,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
    ) {
        if *stall_emitted {
            *stall_emitted = false;
            self.publish_status_event(
                workspace_id,
                agent_id,
                "resumed",
                "Stream activity resumed",
                "info",
            )
            .await;
        }
    }

    /// Build and publish an agent streaming event onto the bus (§6.6/§10).
    /// `pub(crate)` so the [`AgentManager`] stop path can emit the terminal
    /// `agent:stream:end` when it interrupts a turn (the worker that would
    /// otherwise emit it is aborted). Routes the high-volume stream signals
    /// (`chat:stream:delta`, `agent:stream:activity`) through the transient
    /// (broadcast-only, never persisted) path; all other event types persist
    /// durably.
    pub(crate) async fn publish_agent_event(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        event_type: &str,
        mut data: Value,
    ) {
        // `agent:failed` carries the failing agent's delegation parentage so
        // subscribers (parent coordinators, FE grouping) can attribute a child
        // failure without a follow-up `agent.get`. Optional: OMITTED entirely
        // for parentless agents — never `null`. Enriched centrally here so
        // every terminal-failure emit site (prompt turn, idle-timeout cap,
        // spawn/turn terminal pair) carries it. The same session read also
        // stamps `agentName` (intent-hq/monorepo#2869) so completion-wake
        // subscribers never fall back to rendering the raw agent id.
        // Best-effort: a store error — or a non-object payload (guarded via
        // `as_object_mut` so a malformed `data` can't panic the index-assign)
        // — leaves the payload untouched.
        if event_type == AGENT_FAILED
            && (data.get("parentAgentId").is_none() || data.get("agentName").is_none())
        {
            if let Ok(session) = self.store.get_agent_session_summary(agent_id).await {
                if let Some(map) = data.as_object_mut() {
                    if let Some(parent) = session.parent_agent_id.clone() {
                        map.entry("parentAgentId".to_string())
                            .or_insert(Value::String(parent.0));
                    }
                    map.entry("agentName".to_string())
                        .or_insert(Value::String(session.name.clone()));
                }
            }
        }
        let event = NewEvent {
            workspace_id: workspace_id.clone(),
            timestamp: now_iso(),
            event_type: event_type.to_string(),
            actor: agent_actor(agent_id),
            session_id: Some(agent_id.0.clone()),
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data,
        };
        // Route the stream firehose through the transient path (broadcast-
        // only); persist all other agent events (stream:status, stream:end,
        // tool:call, lifecycle, etc.) for durable audit trail.
        if event_type == CHAT_STREAM_DELTA || event_type == AGENT_STREAM_ACTIVITY {
            crate::publish_event_transient(self.event_bus.as_ref(), &event);
        } else {
            let published = crate::publish_event_returning(self.event_bus.as_ref(), event).await;
            if crate::completion_jobs::is_completion_event_type(event_type) {
                self.agent_completion_triggers(&published).await;
            }
        }
    }

    /// Persist the session-discovered effort levels (PROTOCOL §5.5, Option C)
    /// after a session open: the `thought_level` selector's surfaced levels
    /// ([`ThoughtLevelOption::surfaced_levels`] — advertised values minus the
    /// `"default"` sentinel), `None` when the provider advertised no selector
    /// (clears a set persisted by a previous provider). Emits `agent:updated`
    /// with `effortLevels` ONLY when the stored set actually changed
    /// ([`set_agent_effort_levels`](intent_store::Store::set_agent_effort_levels)
    /// reports the change), so the every-open wholesale replace never spams
    /// the bus. Best-effort: a store error is logged and never fails session
    /// startup.
    pub(crate) async fn persist_session_effort_levels(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        thought_level: Option<&ThoughtLevelOption>,
    ) {
        let levels = thought_level.and_then(ThoughtLevelOption::surfaced_levels);
        match self
            .store
            .set_agent_effort_levels(workspace_id, agent_id, levels.as_deref(), &now_iso())
            .await
        {
            Ok(true) => {
                self.publish_agent_mutation_event(
                    workspace_id,
                    agent_id,
                    AGENT_UPDATED,
                    json!({
                        "agentId": agent_id.0,
                        "effortLevels": levels.map_or(Value::Null, |l| json!(l)),
                    }),
                )
                .await;
            }
            Ok(false) => {
                // Unchanged set — no write, no event (the common case).
            }
            Err(e) => {
                tracing::warn!(
                    agent = %agent_id,
                    error = %e,
                    "persist session effort levels failed"
                );
            }
        }
    }
}

#[cfg(test)]
impl Services {
    #[expect(clippy::too_many_arguments)]
    pub(crate) async fn run_connection_prompt_turn(
        &self,
        connection: &Connection,
        notifications: &mut mpsc::UnboundedReceiver<IncomingNotification>,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        acp_session_id: &str,
        prompt: Vec<ContentBlock>,
        turn_id: Option<&str>,
    ) -> Result<StopReason> {
        self.run_prompt_turn(
            &crate::agent_manager::runtime::ConnectionRuntime(connection),
            notifications,
            agent_id,
            workspace_id,
            acp_session_id,
            prompt,
            turn_id,
        )
        .await
    }
}

#[path = "agent_session/review_startup.rs"]
mod review_startup;
