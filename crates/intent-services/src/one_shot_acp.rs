//! Ephemeral one-shot ACP runner: spawn an adapter, `initialize` +
//! `session/new` + one `session/prompt`, collect the streamed reply text, and
//! kill the child.
//!
//! This is the provider-neutral engine behind `agent.completeOnce` for
//! providers served by an ACP adapter (every provider but auggie): a quick
//! action gets a full reply without ever creating a persistent agent session.
//! The launch description, staged npx-aware timeouts, spawn, exit
//! observation, and process-group reaping are shared with the model probe via
//! [`crate::acp_adapter`]; this module owns only the one-shot stage
//! sequencing.
//!
//! Non-interactive by construction: the session is created with no MCP
//! servers and no client filesystem capabilities, and every agent→client
//! request (`session/request_permission` above all) is answered immediately —
//! permissions with a `cancelled` outcome, anything else with a
//! method-not-found error — so a one-shot can never hang waiting on a human.
//! That auto-answer posture covers the ENTIRE lifecycle: incoming requests
//! are serviced concurrently during setup (`initialize` + `session/new`) and
//! the optional model application, not just during the prompt phase.
//! The child is reaped on every exit path (success, timeout, error, drop).
//!
//! A caller-requested model for a provider with no CLI model flag is applied
//! best-effort after `session/new` via `session/set_config_option`
//! (`configOptions[id="model"]`, the same mechanism the persistent agent
//! path uses for claude-code and pi); a failed or unsupported attempt is
//! logged and the completion proceeds on the adapter's default model.
//! Effort uses the resulting live thought-level selector: explicit invalid
//! or failed values stop before the prompt; saved defaults fall back safely.
//!
//! With [`OneShotTools::Web`] the runner approves a permission request
//! only for a web tool (`WebSearch` / `WebFetch`, named by the tool call's
//! `_meta.claudeCode.toolName`) with its `allow_once` option; every other
//! request keeps the auto-deny. The session's `_meta` decides which tools
//! exist at all (see `complete_ops::one_shot_session_shape`); this policy is
//! the second gate. The turn's tool calls are reported in [`OneShotOutput`].
//!
//! The caller may attach a provider-specific `session/new` `_meta` (the
//! claude-code utility shape that replaces the preset system prompt and
//! disables the built-in tools, see `complete_ops::one_shot_session_shape`);
//! the runner sends it verbatim and omits the key entirely when none is given,
//! so providers without a slimming shape see the exact request they always did.

use std::time::Duration;

use intent_acp::session::SessionConfigOption;
use intent_acp::{Connection, IncomingRequest, JsonRpcError, PermissionOutcome};
use serde_json::{json, Value};
use tokio::sync::mpsc;

use crate::acp_adapter::{
    adapter_slots, exited_detail, initialize_params, observe_exit_status, spawn_adapter_in,
    AdapterSlots, SetupTimeouts, SpawnError,
};

use crate::agent_session::{discover_thought_level, ThoughtLevelOption};

/// The one-shot launch description (shared with the model probe).
pub(crate) use crate::acp_adapter::AcpAdapterCommand as OneShotCommand;

/// Which tools a one-shot may use. `None` is the text-only default.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum OneShotTools {
    #[default]
    None,
    /// The provider's web search and web fetch tools, nothing else.
    Web,
}

/// The tool names [`OneShotTools::Web`] allows (claude-code's built-ins).
pub(crate) const WEB_TOOL_NAMES: &[&str] = &["WebSearch", "WebFetch"];

/// One tool call the turn made: the tool name, when the adapter gave it,
/// and the adapter's display title (for a web tool, the query or URL).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OneShotToolUse {
    pub name: Option<String>,
    pub title: String,
}

/// A finished one-shot: the reply text and the tool calls of the turn.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct OneShotOutput {
    pub text: String,
    pub tool_uses: Vec<OneShotToolUse>,
}

/// Keep the explicit request and both saved candidates until model selection
/// finishes. Cached effort metadata may describe a different model.
#[derive(Debug, Default)]
pub(crate) struct OneShotEffort {
    pub explicit: Option<String>,
    pub saved: Vec<String>,
}

/// How a one-shot selects its model after `session/new`.
pub(crate) enum ModelStep<'a> {
    /// Best-effort `session/set_config_option { configId: "model" }`.
    ConfigOption(Option<&'a str>),
    /// The agent session mechanism for this provider
    /// ([`crate::agent_manager::apply_session_model`]).
    Provider {
        provider: &'a intent_providers::ProviderConfig,
        model: Option<&'a str>,
    },
}

/// What the one-shot driver needs to know about the launched adapter.
pub(crate) struct OneShotLaunch<'a> {
    /// The `session/new` `cwd`.
    pub cwd: std::path::PathBuf,
    pub is_codex: bool,
    pub timeouts: SetupTimeouts,
    pub model: ModelStep<'a>,
    /// The base provider id, when known: some providers report a failed
    /// model request as ordinary text (see [`executor_error`]).
    pub provider_id: Option<&'a str>,
}

/// `agy acp` returns `stopReason: "end_turn"` even when the model request fails
/// (for example an invalid `GEMINI_API_KEY` or a quota error), streaming the
/// failure as an `agent_message_chunk` starting with `⚠ agent executor error:`.
/// Returns whether it is an auth failure and the trimmed text.
pub(crate) fn executor_error(provider_id: &str, text: &str) -> Option<(bool, String)> {
    if provider_id != "antigravity" {
        return None;
    }
    let trimmed = text.trim();
    let lower = trimmed.to_ascii_lowercase();
    if !(lower.starts_with("⚠ agent executor error:") || lower.starts_with("agent executor error:"))
    {
        return None;
    }
    let is_auth = [
        "api key not valid",
        "api_key_invalid",
        "invalid api key",
        "authentication required",
        "unauthenticated",
        "permission_denied",
        "error 401",
        "error 403",
    ]
    .iter()
    .any(|needle| lower.contains(needle));
    Some((is_auth, trimmed.to_owned()))
}

/// Machine-readable one-shot failure reasons. The caller maps these onto the
/// `agent.completeOnce` contract (`{ available: false, reason }` vs an error).
#[derive(Debug)]
pub(crate) enum OneShotError {
    /// The caller's timeout expired while queued for a slot in the daemon-wide
    /// adapter bound — nothing was ever spawned, and no model was ever asked
    /// (monorepo#2062).
    QueueTimeout { waited_ms: u64, limit: u32 },
    /// Explicit effort is not supported by the actual live session.
    InvalidEffort(String),
    /// Explicit effort could not be applied; do not send the prompt.
    ApplyEffort(String),
    /// The selected model must apply and could not; no prompt was sent.
    Model(String),
    /// The turn ended normally but its text is the adapter's report of a
    /// failed model request (Antigravity's `agent executor error`).
    Executor(String),
    /// The adapter process could not be spawned.
    Spawn(String),
    /// A request failed at the transport level or timed out.
    Transport(String),
    /// The adapter returned a JSON-RPC error (auth detection keys off this).
    Rpc(JsonRpcError),
    /// The setup phase (`initialize` + `session/new`) hit its hard cap.
    SetupTimeout,
    /// The `session/prompt` phase hit the caller's timeout.
    PromptTimeout,
    /// The turn completed but the adapter streamed no assistant text.
    Empty,
    /// The adapter exited unsuccessfully before the turn completed; carries
    /// the exit status plus a bounded tail of recent stderr when available.
    Exited(String),
}

impl std::fmt::Display for OneShotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OneShotError::QueueTimeout { waited_ms, limit } => write!(
                f,
                "timed out after {waited_ms}ms waiting for a free adapter slot \
                 (limit {limit}); no completion was started"
            ),
            OneShotError::InvalidEffort(e)
            | OneShotError::ApplyEffort(e)
            | OneShotError::Model(e) => f.write_str(e),
            OneShotError::Executor(e) => write!(f, "adapter reported an error: {e}"),
            OneShotError::Spawn(e) => write!(f, "failed to spawn adapter: {e}"),
            OneShotError::Transport(e) => write!(f, "one-shot transport failed: {e}"),
            OneShotError::Rpc(e) => write!(f, "adapter returned an error: {e}"),
            OneShotError::SetupTimeout => write!(f, "one-shot session setup timed out"),
            OneShotError::PromptTimeout => write!(f, "one-shot prompt timed out"),
            OneShotError::Empty => write!(f, "adapter returned no text"),
            OneShotError::Exited(detail) => {
                write!(f, "adapter exited before completing the turn: {detail}")
            }
        }
    }
}

/// Lazy setting read, polled only after session and model setup.
pub(crate) type FastModePreference<'a> = (
    &'a str,
    std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>>,
);

/// Run one ephemeral ACP completion: claim a slot in the daemon-wide adapter
/// bound, spawn `cmd`, drive the turn with `prompt` as a single text content
/// block, and return the concatenated assistant text. `prompt_timeout` bounds
/// two independent phases: the wait for a slot, and then the
/// `session/prompt` phase — setup uses the launch's npx-aware staged budgets,
/// as before. `config_option_model`, when set, is applied best-effort after
/// `session/new` via `session/set_config_option` (a failure never fails the
/// completion). `session_meta`, when set, rides `session/new` as `_meta`
/// verbatim (absent otherwise). The child is reaped before returning on
/// every path. `fast_mode` reads the daemon preference only at the pre-prompt
/// boundary, so changes made while queued or opening the session are included.
///
/// Reusing the caller's own timeout as the queue budget keeps the contract
/// legible — you wait for a slot at most as long as you were willing to wait
/// for a reply — and a caller that never gets one fails with
/// [`OneShotError::QueueTimeout`], never a hang and never something a client
/// could mistake for a slow model.
pub(crate) async fn run_one_shot_acp(
    fast_mode: Option<FastModePreference<'_>>,
    cmd: OneShotCommand,
    prompt: &str,
    config_option_model: Option<&str>,
    session_meta: Option<Value>,
    prompt_timeout: Duration,
    effort: &OneShotEffort,
) -> Result<String, OneShotError> {
    run_one_shot_acp_in(
        fast_mode,
        adapter_slots(),
        cmd,
        prompt,
        config_option_model,
        session_meta,
        prompt_timeout,
        effort,
    )
    .await
}

/// [`run_one_shot_acp`] against a caller-supplied adapter bound instead of the
/// process-global one. Production always goes through [`run_one_shot_acp`];
/// this seam lets a test with a deliberately short prompt budget run against a
/// private [`AdapterSlots`], so slot pressure from sibling tests sharing the
/// global bound cannot turn its asserted failure into a queue timeout
/// (monorepo#2379).
#[expect(clippy::too_many_arguments)]
pub(crate) async fn run_one_shot_acp_in(
    fast_mode: Option<FastModePreference<'_>>,
    slots: &AdapterSlots,
    cmd: OneShotCommand,
    prompt: &str,
    config_option_model: Option<&str>,
    session_meta: Option<Value>,
    prompt_timeout: Duration,
    effort: &OneShotEffort,
) -> Result<String, OneShotError> {
    run_one_shot_acp_with_tools_in(
        fast_mode,
        slots,
        cmd,
        prompt,
        config_option_model,
        session_meta,
        prompt_timeout,
        effort,
        OneShotTools::None,
    )
    .await
    .map(|output| output.text)
}

/// [`run_one_shot_acp`] with a tool policy, returning the turn's tool calls
/// with the text. `session_meta` must make the same tools available; with
/// [`OneShotTools::None`] this is exactly [`run_one_shot_acp`].
#[cfg(test)]
#[expect(clippy::too_many_arguments)]
pub(crate) async fn run_one_shot_acp_with_tools(
    fast_mode: Option<FastModePreference<'_>>,
    cmd: OneShotCommand,
    prompt: &str,
    config_option_model: Option<&str>,
    session_meta: Option<Value>,
    prompt_timeout: Duration,
    effort: &OneShotEffort,
    tools: OneShotTools,
) -> Result<OneShotOutput, OneShotError> {
    run_one_shot_acp_with_tools_in(
        fast_mode,
        adapter_slots(),
        cmd,
        prompt,
        config_option_model,
        session_meta,
        prompt_timeout,
        effort,
        tools,
    )
    .await
}

#[expect(clippy::too_many_arguments)]
async fn run_one_shot_acp_with_tools_in(
    fast_mode: Option<FastModePreference<'_>>,
    slots: &AdapterSlots,
    cmd: OneShotCommand,
    prompt: &str,
    config_option_model: Option<&str>,
    session_meta: Option<Value>,
    prompt_timeout: Duration,
    effort: &OneShotEffort,
    tools: OneShotTools,
) -> Result<OneShotOutput, OneShotError> {
    let mut adapter = spawn_adapter_in(slots, &cmd, prompt_timeout)
        .await
        .map_err(|e| match e {
            SpawnError::QueueTimeout { waited, limit } => OneShotError::QueueTimeout {
                waited_ms: u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
                limit,
            },
            SpawnError::Spawn(detail) => OneShotError::Spawn(detail),
        })?;

    let launch = OneShotLaunch {
        cwd: cmd.working_dir(),
        is_codex: cmd.is_codex(),
        timeouts: cmd.setup_timeouts(),
        model: ModelStep::ConfigOption(config_option_model),
        provider_id: None,
    };
    let result = drive_one_shot(
        fast_mode,
        &adapter.conn,
        &mut adapter.notifications,
        &mut adapter.requests,
        &launch,
        prompt,
        session_meta,
        prompt_timeout,
        effort,
        tools,
    )
    .await;

    let result = match result {
        Ok(text) => Ok(text),
        Err(err) => Err(attribute_early_exit(err, &mut adapter.child, &adapter.conn).await),
    };
    adapter.child.reap().await;
    result
}

/// [`run_one_shot_acp_with_tools`] on an adapter started by the shared launch
/// path ([`crate::provider_launch`]): the model is applied with the agent
/// session mechanism for this provider, and Antigravity's streamed executor
/// errors fail the turn. The adapter is killed before returning.
pub(crate) async fn run_one_shot_on(
    fast_mode: Option<FastModePreference<'_>>,
    mut adapter: crate::provider_launch::LaunchedAdapter,
    prompt: &str,
    session_meta: Option<Value>,
    prompt_timeout: Duration,
    effort: &OneShotEffort,
    tools: OneShotTools,
) -> Result<OneShotOutput, OneShotError> {
    let provider = adapter.provider;
    let model = adapter.model.clone();
    let launch = OneShotLaunch {
        cwd: adapter.cwd.clone(),
        is_codex: provider.id == "codex",
        timeouts: adapter.timeouts,
        model: ModelStep::Provider {
            provider: &provider,
            model: model.as_deref(),
        },
        provider_id: Some(provider.id),
    };
    let result = drive_one_shot(
        fast_mode,
        adapter.process.connection(),
        &mut adapter.notifications,
        &mut adapter.requests,
        &launch,
        prompt,
        session_meta,
        prompt_timeout,
        effort,
        tools,
    )
    .await;
    let result = match result {
        Ok(output) => Ok(output),
        Err(err) if attributable(&err) => Err(match adapter.process.exit_detail().await {
            Some(detail) => OneShotError::Exited(detail),
            None => err,
        }),
        Err(err) => Err(err),
    };
    adapter.process.kill().await;
    result
}

/// `initialize` → `session/new` (both under the launch's staged setup cap) →
/// best-effort model application → one `session/prompt` bounded by
/// `prompt_timeout`, accumulating `agent_message_chunk` text while answering
/// agent→client requests concurrently through every phase.
#[expect(clippy::too_many_arguments)]
pub(crate) async fn drive_one_shot(
    fast_mode: Option<FastModePreference<'_>>,
    conn: &Connection,
    notifications: &mut mpsc::UnboundedReceiver<intent_acp::IncomingNotification>,
    requests: &mut mpsc::UnboundedReceiver<IncomingRequest>,
    launch: &OneShotLaunch<'_>,
    prompt: &str,
    session_meta: Option<Value>,
    prompt_timeout: Duration,
    effort: &OneShotEffort,
    tools: OneShotTools,
) -> Result<OneShotOutput, OneShotError> {
    // One responder for the whole lifecycle: a response send still pending
    // when a phase resolves is carried into the next phase's loop instead of
    // being dropped at the boundary (see `Responder`).
    let mut responder = Responder::new(conn);

    // Setup is serviced too: an adapter that sends
    // `session/request_permission` during `initialize` or `session/new`
    // still gets the immediate auto-deny instead of stalling setup into a
    // misreported SetupTimeout.
    let (session_id, mut thought_level, mut config_options) = serve_requests_while(
        &mut responder,
        requests,
        tokio::time::timeout(
            launch.timeouts.overall,
            setup_session(
                conn,
                launch.cwd.clone(),
                session_meta,
                launch.timeouts.initialize,
                launch.timeouts.session_new,
            ),
        ),
    )
    .await
    .unwrap_or(Err(OneShotError::SetupTimeout))?;

    if launch.is_codex {
        serve_requests_while(
            &mut responder,
            requests,
            crate::codex_session_title::confirm(
                conn,
                &session_id,
                "Intent utility",
                launch.timeouts.session_new,
            ),
        )
        .await
        .map_err(map_acp_error)?;
    }

    let model_response = match &launch.model {
        ModelStep::ConfigOption(Some(model)) => {
            apply_config_option_model(
                &mut responder,
                requests,
                &session_id,
                model,
                launch.timeouts.session_new,
            )
            .await
        }
        ModelStep::ConfigOption(None) => None,
        ModelStep::Provider { provider, model } => {
            let advertised = config_options.clone();
            serve_requests_while(
                &mut responder,
                requests,
                tokio::time::timeout(
                    launch.timeouts.session_new,
                    crate::agent_manager::apply_session_model(
                        conn,
                        provider,
                        &session_id,
                        *model,
                        advertised.as_ref(),
                    ),
                ),
            )
            .await
            .map_err(|_| OneShotError::Transport("model selection timed out".into()))?
            .map_err(|e| match e {
                // The provider cannot apply this model: the caller's error.
                intent_core::Error::InvalidParams(message)
                | intent_core::Error::InvalidInput(message) => OneShotError::Model(message),
                other => OneShotError::Transport(other.to_string()),
            })?
        }
    };
    if let Some(response) = model_response {
        crate::fast_mode::refresh_options(&mut config_options, Some(&response));
        // A valid replacement list without thought_level clears the old
        // selector. Missing/malformed lists preserve it for old adapters.
        if let Some(options) = parse_config_options(&response) {
            thought_level = discover_thought_level(Some(&options));
        }
    }
    apply_effort(
        &mut responder,
        requests,
        &session_id,
        thought_level.as_ref(),
        effort,
        launch.timeouts.session_new,
    )
    .await?;
    // Fast preferences are sampled after both model and effort selection.
    if let Some((provider, preference)) = fast_mode {
        let enabled = preference.await;
        serve_requests_while(
            &mut responder,
            requests,
            crate::fast_mode::apply(conn, &session_id, provider, enabled, &mut config_options),
        )
        .await
        .map_err(|e| OneShotError::Transport(e.to_string()))?;
    }

    let params = json!({
        "sessionId": session_id,
        "prompt": [{ "type": "text", "text": prompt }],
    });
    // `prompt_timeout` is the single bound on the prompt phase. The transport
    // request timeout only starts once the line is queued to the writer, so
    // the outer timeout also covers the send itself (a writer channel wedged
    // by a non-reading adapter). Dropping the request future on timeout is
    // cancel-safe — the transport's drop guard removes the pending entry.
    let prompt_fut = tokio::time::timeout(
        prompt_timeout,
        conn.request_timeout("session/prompt", params, prompt_timeout),
    );
    tokio::pin!(prompt_fut);

    let mut text = String::new();
    let mut calls = ToolCalls::default();
    let mut notifications_open = true;
    let mut requests_open = true;
    let outcome = loop {
        tokio::select! {
            resp = &mut prompt_fut => break resp,
            note = notifications.recv(), if notifications_open => match note {
                // The turn's assistant text arrives as streamed chunks; the
                // `session/prompt` response itself carries only a stopReason.
                Some(note) => {
                    append_chunk_text(&note, &mut text);
                    calls.observe(&note);
                }
                // Channel closed (connection dropped the sender): disable this
                // branch so the select! cannot busy-spin.
                None => notifications_open = false,
            },
            () = responder.flush(), if responder.in_flight() => {}
            req = requests.recv(), if requests_open && !responder.in_flight() => match req {
                Some(req) => {
                    // The transport dispatches stdout lines in order, so the
                    // `tool_call` a permission request refers to is already
                    // queued: read it before deciding.
                    while let Ok(note) = notifications.try_recv() {
                        append_chunk_text(&note, &mut text);
                        calls.observe(&note);
                    }
                    let approve = calls.approval(tools, &req);
                    responder.start_with(req, approve);
                }
                None => requests_open = false,
            },
        }
    };

    match outcome.unwrap_or_else(|_| Err(intent_acp::AcpError::Timeout("session/prompt".into()))) {
        Ok(_) => {
            // Drain any chunk that raced the prompt response into the channel
            // before deciding the turn produced nothing.
            while let Ok(note) = notifications.try_recv() {
                append_chunk_text(&note, &mut text);
                calls.observe(&note);
            }
            if text.trim().is_empty() {
                Err(OneShotError::Empty)
            } else if let Some((_, report)) = launch
                .provider_id
                .and_then(|provider| executor_error(provider, &text))
            {
                Err(OneShotError::Executor(report))
            } else {
                Ok(OneShotOutput {
                    text,
                    tool_uses: calls.uses,
                })
            }
        }
        Err(intent_acp::AcpError::Timeout(_)) => Err(OneShotError::PromptTimeout),
        Err(err) => Err(map_acp_error(err)),
    }
}

/// Drive `fut` to completion while answering agent→client requests concurrently
/// (the same auto-deny/refuse posture as the prompt phase), so no phase of
/// the one-shot lifecycle can hang on an unanswered client-served request.
/// A send still in flight when `fut` resolves stays in `responder` for the
/// caller's next phase to finish.
async fn serve_requests_while<F: std::future::Future>(
    responder: &mut Responder<'_>,
    requests: &mut mpsc::UnboundedReceiver<IncomingRequest>,
    fut: F,
) -> F::Output {
    tokio::pin!(fut);
    let mut requests_open = true;
    loop {
        tokio::select! {
            out = &mut fut => return out,
            () = responder.flush(), if responder.in_flight() => {}
            req = requests.recv(), if requests_open && !responder.in_flight() => match req {
                Some(req) => responder.start(req),
                // Channel closed (connection dropped the sender): disable
                // this branch so the select! cannot busy-spin.
                None => requests_open = false,
            },
        }
    }
}

/// The at-most-one in-flight [`auto_respond`] send of the one-shot's serving
/// loops, polled as its own `select!` branch rather than awaited inside a
/// handler.
///
/// Response sends go through the transport's bounded writer channel, so an
/// adapter that floods client-served requests without reading its stdin
/// eventually makes a send block. Awaiting that send inline would stop the
/// loop polling the phase future — and with it the phase timeout — turning a
/// hostile adapter into an unbounded hang (monorepo#5465). Kept as a sibling
/// branch, a stalled send never delays the phase; the budgets stay the hard
/// ceiling. While a send is in flight the loop stops pulling further requests
/// (their queue is unbounded and the transport reader keeps draining, so
/// nothing deadlocks), preserving the in-order answer the auto-deny posture
/// always gave.
///
/// One responder lives for the whole lifecycle (setup → model → prompt): a
/// send still pending when a phase resolves is carried into the next phase's
/// loop rather than dropped at the boundary. `Pending` there says nothing
/// about the writer — Tokio's cooperative budget makes a bounded `send`
/// yield even on an empty channel, and a briefly full writer drains as soon
/// as the adapter reads — so the send keeps being polled under the following
/// budget. Only the send pending when the final phase resolves is abandoned,
/// together with the adapter.
struct Responder<'c> {
    conn: &'c Connection,
    in_flight: Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'c>>>,
}

impl<'c> Responder<'c> {
    fn new(conn: &'c Connection) -> Self {
        Self {
            conn,
            in_flight: None,
        }
    }

    fn in_flight(&self) -> bool {
        self.in_flight.is_some()
    }

    fn start(&mut self, req: IncomingRequest) {
        self.start_with(req, None);
    }

    /// [`Self::start`], selecting `approve` (a permission option id) instead
    /// of the auto-deny when the tool policy allows the request.
    fn start_with(&mut self, req: IncomingRequest, approve: Option<String>) {
        debug_assert!(self.in_flight.is_none());
        self.in_flight = Some(Box::pin(auto_respond(self.conn, req, approve)));
    }

    /// Drive the in-flight send to completion and clear it. Only polled
    /// under an `in_flight()` precondition; the pending future is left in
    /// place when this is dropped mid-poll, so it resumes on the next call.
    async fn flush(&mut self) {
        if let Some(fut) = self.in_flight.as_mut() {
            fut.await;
            self.in_flight = None;
        }
    }
}

/// Best-effort `session/set_config_option { configId: "model" }`: the model
/// mechanism for providers with no CLI model flag (claude-code / pi expose
/// the model as a `configOptions[id="model"]` select in the `session/new`
/// result). A rejected, unsupported, or timed-out attempt is logged and the
/// completion proceeds on the adapter's default model — a best-effort model
/// is never an error.
async fn apply_config_option_model(
    responder: &mut Responder<'_>,
    requests: &mut mpsc::UnboundedReceiver<IncomingRequest>,
    session_id: &str,
    model: &str,
    timeout: Duration,
) -> Option<Value> {
    let conn = responder.conn;
    let params = json!({ "sessionId": session_id, "configId": "model", "value": model });
    // The outer timeout also bounds the send itself (see the prompt phase).
    let outcome = serve_requests_while(
        responder,
        requests,
        tokio::time::timeout(
            timeout,
            conn.request_timeout("session/set_config_option", params, timeout),
        ),
    )
    .await
    .unwrap_or_else(|_| {
        Err(intent_acp::AcpError::Timeout(
            "session/set_config_option".into(),
        ))
    });
    match outcome {
        Ok(response) => Some(response),
        Err(err) => {
            tracing::debug!(
                "one-shot session/set_config_option(model={model}) failed; \
             continuing with the adapter default: {err}"
            );
            None
        }
    }
}

/// `initialize` then `session/new` with no MCP servers (plus the caller's
/// `_meta`, when given), returning the adapter's session id.
async fn setup_session(
    conn: &Connection,
    cwd: std::path::PathBuf,
    session_meta: Option<Value>,
    initialize_timeout: Duration,
    session_new_timeout: Duration,
) -> Result<(String, Option<ThoughtLevelOption>, Option<Value>), OneShotError> {
    conn.request_timeout("initialize", initialize_params(), initialize_timeout)
        .await
        .map_err(map_acp_error)?;

    let mut session_params = json!({
        "cwd": cwd.to_string_lossy(),
        "mcpServers": [],
    });
    if let Some(meta) = session_meta {
        session_params["_meta"] = meta;
    }
    let result = conn
        .request_timeout("session/new", session_params, session_new_timeout)
        .await
        .map_err(map_acp_error)?;
    let session_id = result
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| OneShotError::Transport("session/new returned no sessionId".to_string()))?;
    let thought_level =
        parse_config_options(&result).and_then(|options| discover_thought_level(Some(&options)));
    Ok((
        session_id,
        thought_level,
        result.get("configOptions").cloned(),
    ))
}

fn parse_config_options(response: &Value) -> Option<Vec<SessionConfigOption>> {
    serde_json::from_value(response.get("configOptions")?.clone()).ok()
}

/// Validate against the final live selector and apply before any prompt.
/// Explicit errors stop execution. Stale saved defaults degrade gracefully.
async fn apply_effort(
    responder: &mut Responder<'_>,
    requests: &mut mpsc::UnboundedReceiver<IncomingRequest>,
    session_id: &str,
    selector: Option<&ThoughtLevelOption>,
    effort: &OneShotEffort,
    timeout: Duration,
) -> Result<(), OneShotError> {
    let candidates: Vec<&str> = match effort.explicit.as_deref() {
        Some(value) => vec![value],
        None => effort.saved.iter().map(String::as_str).collect(),
    };
    for requested in candidates {
        let supported = selector.and_then(|s| {
            s.values
                .iter()
                .find(|v| v.eq_ignore_ascii_case(requested))
                .map(String::as_str)
                .or_else(|| s.values.is_empty().then_some(requested))
                .map(|value| (s, value))
        });
        let Some((selector, value)) = supported else {
            if effort.explicit.is_some() {
                let detail = selector.map_or_else(
                    || "effort is unsupported by this session".to_owned(),
                    |s| format!("available choices: {}", s.values.join(", ")),
                );
                return Err(OneShotError::InvalidEffort(format!(
                    "reasoningEffort {requested:?} is not supported; {detail}"
                )));
            }
            tracing::warn!(
                effort = requested,
                "unsupported saved quick-action effort; trying the next default"
            );
            continue;
        };
        if selector.current_value.eq_ignore_ascii_case(value) {
            return Ok(());
        }
        let conn = responder.conn;
        let params =
            json!({"sessionId": session_id, "configId": selector.config_id, "value": value});
        let result = serve_requests_while(
            responder,
            requests,
            tokio::time::timeout(
                timeout,
                conn.request_timeout("session/set_config_option", params, timeout),
            ),
        )
        .await
        .unwrap_or_else(|_| {
            Err(intent_acp::AcpError::Timeout(
                "session/set_config_option".into(),
            ))
        });
        let failure = match result {
            Err(err) => Some(err.to_string()),
            Ok(response) => response
                .get("configOptions")
                .and_then(Value::as_array)
                .and_then(|options| options.iter().find(|o| o["id"] == selector.config_id))
                .and_then(|o| o["currentValue"].as_str())
                .filter(|actual| !actual.eq_ignore_ascii_case(value))
                .map(|actual| format!("provider returned {actual:?} instead of {value:?}")),
        };
        if let Some(failure) = failure {
            if effort.explicit.is_some() {
                return Err(OneShotError::ApplyEffort(format!(
                    "failed to apply reasoningEffort: {failure}"
                )));
            }
            tracing::warn!(
                effort = requested,
                error = failure,
                "saved quick-action effort could not be applied; keeping provider default"
            );
        }
        return Ok(());
    }
    Ok(())
}

/// Append the text of an `agent_message_chunk` `session/update` to the
/// accumulated reply. Non-text blocks and every other update variant
/// (thoughts, tool calls, plans) are ignored: the one-shot contract is the
/// assistant's visible answer.
fn append_chunk_text(note: &intent_acp::IncomingNotification, text: &mut String) {
    if note.method != "session/update" {
        return;
    }
    let Some(update) = note.params.get("update") else {
        return;
    };
    if update.get("sessionUpdate").and_then(Value::as_str) != Some("agent_message_chunk") {
        return;
    }
    let Some(content) = update.get("content") else {
        return;
    };
    if content.get("type").and_then(Value::as_str) != Some("text") {
        return;
    }
    if let Some(chunk) = content.get("text").and_then(Value::as_str) {
        text.push_str(chunk);
    }
}

/// The tool calls a turn made, keyed by `toolCallId`, read from
/// `session/update` `tool_call` / `tool_call_update` notifications.
#[derive(Debug, Default)]
struct ToolCalls {
    ids: std::collections::HashMap<String, usize>,
    uses: Vec<OneShotToolUse>,
}

impl ToolCalls {
    fn observe(&mut self, note: &intent_acp::IncomingNotification) {
        if note.method != "session/update" {
            return;
        }
        let update = &note.params["update"];
        let kind = update["sessionUpdate"].as_str();
        if !matches!(kind, Some("tool_call" | "tool_call_update")) {
            return;
        }
        let Some(id) = update["toolCallId"].as_str() else {
            return;
        };
        let name = tool_name(update);
        let title = update["title"].as_str().filter(|t| !t.trim().is_empty());
        if let Some(&at) = self.ids.get(id) {
            let known = &mut self.uses[at];
            if known.name.is_none() {
                known.name = name;
            }
            if let Some(title) = title {
                title.clone_into(&mut known.title);
            }
        } else {
            // A call first seen as an update still counts.
            self.ids.insert(id.to_owned(), self.uses.len());
            self.uses.push(OneShotToolUse {
                name,
                title: title.unwrap_or_default().to_owned(),
            });
        }
    }

    /// The permission option to select for `req` under `tools`, or `None`
    /// to deny. Only a web tool, named by the request itself or by the
    /// `tool_call` it refers to, is approved, and only with `allow_once`:
    /// never a persistent rule.
    fn approval(&self, tools: OneShotTools, req: &IncomingRequest) -> Option<String> {
        if tools != OneShotTools::Web || req.method != "session/request_permission" {
            return None;
        }
        let call = &req.params["toolCall"];
        let name = tool_name(call).or_else(|| {
            let id = call["toolCallId"].as_str()?;
            self.uses[*self.ids.get(id)?].name.clone()
        })?;
        if !WEB_TOOL_NAMES.contains(&name.as_str()) {
            return None;
        }
        req.params["options"]
            .as_array()?
            .iter()
            .find(|o| o["kind"].as_str() == Some("allow_once"))
            .and_then(|o| o["optionId"].as_str())
            .map(str::to_owned)
    }
}

/// claude-code's tool name on a tool call (`_meta.claudeCode.toolName`).
fn tool_name(call: &Value) -> Option<String> {
    call["_meta"]["claudeCode"]["toolName"]
        .as_str()
        .map(str::to_owned)
}

/// Answer one agent→client request without any user interaction: a
/// `session/request_permission` resolves as `cancelled` (the auto-deny the
/// one-shot posture requires) unless the tool policy chose an option to
/// `approve`, and any other client-served method is refused with
/// method-not-found so the adapter fails fast instead of blocking.
async fn auto_respond(conn: &Connection, req: IncomingRequest, approve: Option<String>) {
    if req.method == "session/request_permission" {
        let outcome = match approve {
            Some(option_id) => PermissionOutcome::Selected { option_id },
            None => PermissionOutcome::Cancelled,
        };
        let _ = conn
            .respond_result(req.id, outcome.to_response_value())
            .await;
        return;
    }
    let _ = conn
        .respond_error(
            req.id,
            JsonRpcError {
                code: -32601,
                message: format!("{} is not served by one-shot completions", req.method),
                data: None,
            },
        )
        .await;
}

/// Fold an early adapter exit into the one-shot error: when the child already
/// exited before the turn completed, report the exit status plus a bounded
/// stderr tail instead of a generic transport/timeout/empty reason. Spawn and
/// RPC errors pass through untouched (auth detection keys off `Rpc`), as do
/// clean exits and a queue timeout (which never spawned a child to attribute
/// an exit to).
async fn attribute_early_exit(
    err: OneShotError,
    child: &mut tokio::process::Child,
    conn: &Connection,
) -> OneShotError {
    if !attributable(&err) {
        return err;
    }
    let status = observe_exit_status(child, conn).await;
    match exited_detail(status, &conn.recent_stderr()) {
        Some(detail) => OneShotError::Exited(detail),
        None => err,
    }
}

/// Whether an adapter exit may explain `err`: RPC errors pass through
/// untouched (auth detection keys off `Rpc`), as do failures decided before
/// or apart from the process.
fn attributable(err: &OneShotError) -> bool {
    !matches!(
        err,
        OneShotError::Spawn(_)
            | OneShotError::Rpc(_)
            | OneShotError::QueueTimeout { .. }
            | OneShotError::InvalidEffort(_)
            | OneShotError::ApplyEffort(_)
            | OneShotError::Model(_)
            | OneShotError::Executor(_)
    )
}

fn map_acp_error(err: intent_acp::AcpError) -> OneShotError {
    match err {
        // The transport synthesizes a code-0 "agent stdout closed" JSON-RPC
        // error when the child's stdout closes with requests still pending.
        // That is a transport failure, not an adapter response — keeping it
        // out of `Rpc` lets exit attribution rewrite it and keeps auth
        // detection keyed to genuine adapter errors.
        intent_acp::AcpError::Rpc(e) if e.code == 0 && e.message == "agent stdout closed" => {
            OneShotError::Transport(e.message)
        }
        intent_acp::AcpError::Rpc(e) => OneShotError::Rpc(e),
        other => OneShotError::Transport(other.to_string()),
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod effort_tests;
