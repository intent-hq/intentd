//! Error type for the ACP client transport and handshake (§6.2–§6.4).

use std::fmt;
use std::time::Duration;

use crate::spawn::LaunchMode;

/// Stable Display prefix of [`AcpError::PromptIdleTimeout`]. The service layer
/// flattens prompt errors to strings at its wrap boundary
/// (`session/prompt failed: …`), so downstream classification is
/// prefix-anchored string matching — this const is the contract that survives
/// the flatten (see `acp_error_prompt_idle_timeout_display_is_prefix_anchored`
/// in `tests.rs`, which pins the Display rendering to it).
pub const PROMPT_IDLE_TIMEOUT_PREFIX: &str = "session/prompt idle timeout";

/// Stable Display prefix of [`AcpError::ProviderStall`] (intent-hq/intent#5395),
/// pinned for the same reason as [`PROMPT_IDLE_TIMEOUT_PREFIX`]: the service
/// layer flattens the error to `session/prompt failed: …`, so the stall is
/// recognisable downstream (persisted `stop_reason`, `agent:failed`, logs)
/// only through this prefix.
pub const PROVIDER_STALL_PREFIX: &str = "provider stall";

/// Display body of [`AcpError::ProviderStall`], anchored on
/// [`PROVIDER_STALL_PREFIX`] for both shapes (tool-free and open-tool).
fn provider_stall_display(silent: &Duration, open_tool_call: Option<&str>) -> String {
    match open_tool_call {
        Some(label) => format!(
            "{PROVIDER_STALL_PREFIX}: no session/update for {silent:?} with tool call {label} still open"
        ),
        None => format!(
            "{PROVIDER_STALL_PREFIX}: no session/update for {silent:?} with no tool call in flight"
        ),
    }
}

/// A JSON-RPC 2.0 error object returned by the agent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonRpcError {
    /// Numeric error code.
    pub code: i64,
    /// Human-readable error message.
    pub message: String,
    /// Optional structured error data.
    pub data: Option<serde_json::Value>,
}

/// Cap on the rendered `data` payload appended by [`JsonRpcError`]'s Display
/// (monorepo#519): `data` is provider-controlled and unbounded, and the
/// rendered string flows into `stop_reason` persistence, `agent:failed`
/// events, and logs. Sized so real actionable details (e.g. the `ChatGPT`
/// backend 400 nested by codex-acp, ~300 bytes — monorepo#479) render in
/// full while pathological payloads stay bounded.
pub(crate) const MAX_RENDERED_DATA_BYTES: usize = 1024;

impl fmt::Display for JsonRpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "JSON-RPC error {}: {}", self.code, self.message)?;
        // Providers put the real failure detail in `data` (e.g. codex-acp's
        // -32603 "Internal error" carries the actual cause there), so append
        // it when present. Strings render raw (no JSON quoting noise); other
        // values render as compact JSON; null/absent/empty add nothing. The
        // appended portion is capped at [`MAX_RENDERED_DATA_BYTES`] — the
        // leading detail is where the actionable message lives.
        match &self.data {
            None | Some(serde_json::Value::Null) => Ok(()),
            Some(serde_json::Value::String(s)) if s.is_empty() => Ok(()),
            Some(serde_json::Value::String(s)) => write_bounded_data(f, s),
            Some(other) => write_bounded_data(f, &other.to_string()),
        }
    }
}

/// Append `: {data}` to the rendered error, truncating past
/// [`MAX_RENDERED_DATA_BYTES`] with an ellipsis marker (backing off to the
/// previous char boundary so multi-byte chars never split).
fn write_bounded_data(f: &mut fmt::Formatter<'_>, data: &str) -> fmt::Result {
    if data.len() <= MAX_RENDERED_DATA_BYTES {
        return write!(f, ": {data}");
    }
    let mut end = MAX_RENDERED_DATA_BYTES;
    while !data.is_char_boundary(end) {
        end -= 1;
    }
    write!(f, ": {}… [truncated]", &data[..end])
}

/// Errors raised while spawning, talking to, or handshaking with an ACP agent.
#[derive(Debug, thiserror::Error)]
pub enum AcpError {
    /// The provider process could not be spawned or its pipes were missing.
    #[error("failed to spawn provider: {0}")]
    Spawn(String),

    /// The program `spawn_provider` launched is established to be missing:
    /// the spawn failed with `ENOENT` and the program does not exist at its
    /// resolved path / in any directory of the child's `PATH`. Structurally
    /// distinct from [`AcpError::Spawn`] so a missing **bare** command —
    /// nothing resolved a provider binary and the `PATH` lookup failed — is
    /// told apart from a resolved binary path that vanished
    /// (intent-hq/intent#4971). An `ENOENT` whose program exists (missing
    /// working directory or shebang interpreter) stays [`AcpError::Spawn`].
    /// `command` is the program as launched.
    #[error("provider executable not found: `{command}` ({launch})")]
    ProviderNotFound {
        /// The program passed to the OS spawn.
        command: String,
        /// The launch tier that selected `command`.
        launch: LaunchMode,
    },

    /// The transport (writer/reader task or pipe) is closed or broke.
    #[error("transport closed: {0}")]
    Transport(String),

    /// A request did not receive a response within the timeout.
    #[error("request `{0}` timed out")]
    Timeout(String),

    /// The `session/prompt` turn went the whole idle window with no
    /// `session/update` traffic (activity-based idle timeout, distinct from
    /// the per-request [`AcpError::Timeout`]). Carries the idle window that
    /// elapsed. Structurally distinguishable so the turn worker can
    /// warn-and-continue instead of failing the turn; the Display rendering
    /// is pinned to [`PROMPT_IDLE_TIMEOUT_PREFIX`].
    #[error("session/prompt idle timeout ({0:?} of silence)")]
    PromptIdleTimeout(Duration),

    /// The provider stalled mid-turn (intent-hq/intent#5395): `session/prompt`
    /// stayed in flight with no `session/update` traffic of any kind for
    /// longer than the service layer's terminal stall threshold — either with
    /// no tool call open (the provider is neither streaming nor running a
    /// tool) or with a tool call open that emitted nothing for the whole
    /// (longer) open-tool ceiling (the tool's completion was lost, the
    /// opencode/grok reconnect signature). Carries the silence that elapsed
    /// and, for the open-tool case, a label naming the hung tool call.
    /// Terminal by design (unlike the warn-and-continue
    /// [`AcpError::PromptIdleTimeout`]): the turn fails with this error and
    /// attention is raised; the Display rendering is pinned to
    /// [`PROVIDER_STALL_PREFIX`].
    #[error("{}", provider_stall_display(silent, open_tool_call.as_deref()))]
    ProviderStall {
        silent: Duration,
        open_tool_call: Option<String>,
    },

    /// The agent returned a JSON-RPC error response.
    #[error("{0}")]
    Rpc(JsonRpcError),

    /// Serialization/deserialization of a payload failed.
    #[error("serialization error: {0}")]
    Serde(String),

    /// The agent requires authentication; carries the provider login hint.
    #[error("{0}")]
    Auth(String),

    /// A protocol-level violation (malformed/unexpected message).
    #[error("protocol error: {0}")]
    Protocol(String),

    /// A client-served filesystem request failed: either a sandbox violation
    /// (path outside the session worktree) or an underlying IO error (§6.7).
    #[error("filesystem error: {0}")]
    Fs(String),

    /// A client-served terminal request failed on the PTY host (spawn failure,
    /// unknown terminal id, or IO error) (§6.7).
    #[error("terminal error: {0}")]
    Terminal(String),
}

impl From<serde_json::Error> for AcpError {
    fn from(e: serde_json::Error) -> Self {
        AcpError::Serde(e.to_string())
    }
}

/// Convenience result alias for ACP operations.
pub type AcpResult<T> = Result<T, AcpError>;

/// Connection-class disconnect markers: substrings (matched case-insensitively)
/// that identify a transient upstream drop — the kind a laptop sleep or a
/// remote-side reconnect produces, which a sleep-resume attempt can recover
/// from. Kept to the concrete phrasings that transports and upstream providers
/// actually emit; anything not on this allowlist is treated as terminal.
const TRANSIENT_DISCONNECT_MARKERS: &[&str] = &[
    // TCP resets and their raw errno/OS renderings.
    "connection reset",
    "reset by peer",
    "econnreset",
    "connection aborted",
    "econnaborted",
    // Half-open / dead pipe writes.
    "broken pipe",
    "epipe",
    // Truncated reads: the peer vanished mid-frame.
    "unexpected eof",
    "unexpected end of file",
    "connection closed",
    "closed mid-response",
    "closed mid response",
    "stream closed",
    // The turn ended without the terminal `stop_reason` frame — the upstream
    // stream was cut short rather than completing.
    "stream ended",
    "without a stop reason",
    "without stop reason",
    "ended without stop",
];

/// Terminal markers that override the transient allowlist: an HTTP 4xx-class
/// failure or an auth/quota rejection must surface even if its text also
/// happens to mention a closed connection. These are unambiguous request-level
/// phrasings, not connection-class noise.
const TERMINAL_MESSAGE_MARKERS: &[&str] = &[
    // HTTP 4xx status phrasings (client errors — retrying can't fix them).
    "http 4",
    "status 4",
    "status: 4",
    "status code 4",
    // JSON renderings (no space after the colon), e.g. a bridge error
    // embedding `{"status":404,...}` verbatim.
    "\"status\":4",
    "\"status\": 4",
    "400 bad request",
    "401 unauthorized",
    "403 forbidden",
    "404 not found",
    "422 unprocessable",
    "429 too many requests",
    "bad request",
    "unauthorized",
    "forbidden",
    "too many requests",
    // Provider request-level rejections (Anthropic/OpenAI-style error types
    // and their common phrasings) — retrying cannot fix these either.
    "invalid_request_error",
    "authentication_error",
    "permission_error",
    "not_found_error",
    "model not found",
    "invalid api key",
];

/// Usage/quota-exhaustion markers (matched case-insensitively): the phrasings
/// providers emit when a turn was rejected because the account ran out of
/// budget rather than because the request was malformed — HTTP 429 in its bare
/// and prose renderings, the Anthropic/OpenAI error-type names, and the
/// plain-English wordings the CLI bridges echo out of the upstream response
/// body.
///
/// Complements [`TERMINAL_MESSAGE_MARKERS`]: provider quotas remain terminal
/// even when a bridge also reports a transient fetch/disconnect marker and no
/// HTTP status (intent-hq/intent#6750). [`message_is_quota_exceeded`] applies
/// the local-resource exclusion before these markers can veto a retry.
///
/// Broad provider wordings (including bare `"429"`) are intentionally
/// conservative: a false positive can suppress an automatic retry, but cannot
/// swallow a terminal rejection or start a retry storm.
const QUOTA_MESSAGE_MARKERS: &[&str] = &[
    // HTTP 429, bare (status codes, JSON `"status":429`) and in prose.
    "429",
    "too many requests",
    // Provider error-type names (Anthropic/OpenAI style), as they appear in
    // the JSON body a bridge nests into its JSON-RPC `data`.
    "rate_limit_error",
    "insufficient_quota",
    // Plain-English phrasings: upstream `message` strings and the wordings
    // provider CLIs print for a spent plan allowance.
    "rate limit",
    "quota",
    "usage limit",
    // ACP QuotaExceededError (codex-acp 2.14.0+): raised with JSON-RPC error
    // code -32003 for usage and spend limits, without repeating codexErrorInfo
    // in `data`. Anchored to JsonRpcError's Display prefix so bare `-32003`
    // prose never matches.
    "json-rpc error -32003:",
    // The adapter failure kinds (intent-hq/intent#7615). claude-agent-acp
    // stamps its JSON-RPC `data` with `{"errorKind":"rate_limit"}` for every
    // Claude Code plan limit (and maps `billing_error` to quota_exhausted);
    // codex-acp nests `codexErrorInfo` `usageLimitExceeded`, the spend-limit
    // kinds, and `rateLimitExceeded`. Keyed on `errorkind` rather than a bare
    // `rate_limit`, which also names config fields and unrelated settings.
    "\"errorkind\":\"rate_limit\"",
    "\"errorkind\": \"rate_limit\"",
    "\"errorkind\":\"billing_error\"",
    "\"errorkind\": \"billing_error\"",
    "usagelimitexceeded",
    "apikeyspendlimitexceeded",
    "projectspendlimitexceeded",
    "organizationspendlimitexceeded",
    "ratelimitexceeded",
    // Claude Code's account-usage wordings. A false positive here silently
    // switches the user's account, so the SDK's bare
    // `USAGE_LIMIT_ERROR_PREFIXES` ("You've hit your", "You've reached your")
    // are deliberately absent — the SDK only trusts them on its synthetic
    // limit message, and elsewhere they also open context-length, max-turns,
    // attachment and MCP/tool session-limit errors. Generic windows are
    // pinned to the CLI's " · resets" suffix; the rest name the plan
    // allowance explicitly.
    "limit \u{b7} resets",
    "weekly limit",
    "spend limit",
    "5-hour limit",
    "opus limit",
    "fable limit",
    "from=cc_cli_limit_message",
    "is out of usage \u{b7}",
    "out of usage credits",
    "out of extra usage",
    "doesn't include usage credits",
    "doesn't include extra usage",
    "usage allocation has been disabled",
];

/// LOCAL-resource exhaustion phrasings that must never read as a PROVIDER
/// quota rejection, checked as a denylist ahead of [`QUOTA_MESSAGE_MARKERS`].
///
/// [`is_quota_exceeded`] excludes these structurally, by only considering the
/// [`AcpError::Rpc`] / [`AcpError::Auth`] variants that can carry an upstream
/// rejection. [`message_is_quota_exceeded`] has no variant to inspect — it
/// runs on text already flattened through the `session/prompt failed: …` wrap
/// boundary, and its caller cannot tell a provider rejection from a spawn or
/// pre-turn persist failure. Without this guard, `EDQUOT` — whose standard
/// strerror rendering is literally "Disk quota exceeded" — would match the
/// broad `"quota"` marker and stamp a full disk as a provider allowance
/// problem, offering the user a provider switch that cannot possibly help.
const LOCAL_RESOURCE_QUOTA_MARKERS: &[&str] = &[
    // EDQUOT, by name and by its strerror rendering on both platforms.
    "disk quota",
    "edquot",
    // ENOSPC neighbours that some IO layers phrase with "quota".
    "quota exceeded while writing",
];

/// Provider-fetch failure markers (matched case-insensitively) beyond the
/// connection-class [`TRANSIENT_DISCONNECT_MARKERS`]: the shapes a provider
/// bridge (e.g. codex-acp / auggie wrapping a Node `fetch`) renders into its
/// `-32603 Internal error` when the upstream model endpoint is transiently
/// unreachable (intent-hq/monorepo#3007). The observed instance:
/// `fetch failed (EPIPE: connect EPIPE 34.36.229.120:443):
/// {"apiStatus":"unavailable",…}`.
const TRANSIENT_PROVIDER_FETCH_MARKERS: &[&str] = &[
    // The provider itself reported a transient availability problem.
    "\"apistatus\":\"unavailable\"",
    "\"apistatus\": \"unavailable\"",
    "apistatus: unavailable",
    "\"apistatus\":\"overloaded\"",
    "\"apistatus\": \"overloaded\"",
    "apistatus: overloaded",
    // Node/undici connect-level fetch failures.
    "fetch failed",
    "econnrefused",
    "etimedout",
    "socket hang up",
    // AbortSignal.timeout and undici body-stream aborts (intent-hq/intent#6750).
    // Do not match bare "terminated": unrelated process exits stay terminal.
    "aborted due to timeout",
    "timeouterror",
    "\"details\":\"terminated\"",
    "\"details\": \"terminated\"",
    "typeerror: terminated",
];

/// Classify a rendered error message: does it describe a transient upstream
/// disconnect (eligible for sleep-resume) rather than a terminal failure?
///
/// The service layer flattens prompt errors to plain strings at its wrap
/// boundary (see [`PROMPT_IDLE_TIMEOUT_PREFIX`]), so downstream callers only
/// have the message. This is the shared string path used by both that flattened
/// form and [`is_transient_upstream_disconnect`].
///
/// Denylist wins over allowlist: a message carrying a terminal marker (4xx /
/// auth / quota) is never transient, even if it also mentions a closed
/// connection.
pub(crate) fn message_is_transient_upstream_disconnect(message: &str) -> bool {
    let msg = message.to_ascii_lowercase();
    if TERMINAL_MESSAGE_MARKERS.iter().any(|m| msg.contains(m)) || message_is_quota_exceeded(&msg) {
        return false;
    }
    TRANSIENT_DISCONNECT_MARKERS.iter().any(|m| msg.contains(m))
}

/// Decide whether `err` is a transient upstream disconnect that a sleep-resume
/// attempt can recover from, as opposed to a real, terminal error that must
/// still surface.
///
/// Structurally terminal variants ([`AcpError::Auth`], [`AcpError::Serde`],
/// [`AcpError::Protocol`], [`AcpError::PromptIdleTimeout`],
/// [`AcpError::ProviderStall`]) are rejected by construction — regardless of
/// any incidental substring in their rendered text. Everything else is
/// classified by its rendered message via
/// [`message_is_transient_upstream_disconnect`], since connection-class drops
/// surface as [`AcpError::Transport`]/[`AcpError::Rpc`] text (and, once
/// flattened, as bare strings).
///
/// Pure classification only: no I/O, no state, no resume decision.
#[must_use]
pub fn is_transient_upstream_disconnect(err: &AcpError) -> bool {
    match err {
        // Explicit cancellation must never enroll the turn for wake recovery.
        AcpError::Rpc(JsonRpcError { code: -32800, .. })
        | AcpError::Auth(_)
        | AcpError::Serde(_)
        | AcpError::Protocol(_)
        | AcpError::PromptIdleTimeout(_)
        | AcpError::ProviderStall { .. } => false,
        other => message_is_transient_upstream_disconnect(&other.to_string()),
    }
}

/// Decide whether `err` is a transient provider-fetch failure that an
/// in-place `session/prompt` retry can recover from
/// (intent-hq/monorepo#3007): the provider bridge answered the prompt with a
/// JSON-RPC error whose rendered text describes a transient upstream fault —
/// a fetch failure (EPIPE/ECONNRESET/ECONNREFUSED/timeout/body-stream abort)
/// or an explicit provider `apiStatus: unavailable`/`overloaded` payload.
///
/// Variant scope is narrower than [`is_transient_upstream_disconnect`]:
/// only [`AcpError::Rpc`] qualifies. A provider bridge that answered with an
/// error is alive and can serve a retried prompt on the same connection;
/// transport-shaped failures (closed pipe, dead child — including the
/// synthesized code-0 "agent stdout closed") are excluded because retrying on
/// a dead transport cannot succeed — those keep their existing recovery paths
/// (silent redrive on a fresh child, sleep-resume enrollment). The terminal
/// denylist wins as usual: auth failures, invalid requests, and
/// model-not-found rejections are never retried.
#[must_use]
pub fn is_transient_provider_fetch_failure(err: &AcpError) -> bool {
    match err {
        AcpError::Rpc(e) => {
            // Provider-supplied details cannot turn cancelled work into a retry.
            e.code != -32800
                && !(e.code == 0 && e.message == "agent stdout closed")
                && message_is_transient_provider_fetch_failure(&err.to_string())
        }
        _ => false,
    }
}

/// Message-level classification backing [`is_transient_provider_fetch_failure`]:
/// the rendered text (message + bounded `data`) matches a transient
/// provider-fetch or connection-class marker, and no terminal marker.
/// Denylist wins over allowlist, same contract as
/// [`message_is_transient_upstream_disconnect`].
pub(crate) fn message_is_transient_provider_fetch_failure(message: &str) -> bool {
    let msg = message.to_ascii_lowercase();
    if TERMINAL_MESSAGE_MARKERS.iter().any(|m| msg.contains(m)) || message_is_quota_exceeded(&msg) {
        return false;
    }
    TRANSIENT_PROVIDER_FETCH_MARKERS
        .iter()
        .any(|m| msg.contains(m))
        || TRANSIENT_DISCONNECT_MARKERS.iter().any(|m| msg.contains(m))
}

/// Message-level classification backing [`is_quota_exceeded`]: the rendered
/// text (message + bounded `data`) carries a [`QUOTA_MESSAGE_MARKERS`]
/// phrasing.
///
/// `pub` (unlike the two transient message helpers, which stay `pub(crate)`)
/// because the service layer flattens prompt errors to plain strings at its
/// wrap boundary (`session/prompt failed: …`) and the terminal-failure
/// publisher in `intent-services` only ever holds that flattened text — it has
/// no [`AcpError`] left to hand to [`is_quota_exceeded`].
///
/// Note the ASYMMETRY with the transient classifiers: they consult
/// [`TERMINAL_MESSAGE_MARKERS`] as a denylist because they are deciding
/// whether to RETRY. This one must NOT consult that list — a quota failure
/// *is* terminal, so it already contains the very phrasings being looked for,
/// and consulting it would classify nothing.
///
/// It does consult [`LOCAL_RESOURCE_QUOTA_MARKERS`], which is a different
/// question: not "should this be retried" but "is this even a PROVIDER
/// failure". Callers on this path hold only flattened text and cannot tell a
/// provider rejection from a local IO failure, so the disk-quota exclusion
/// that [`is_quota_exceeded`] gets structurally from its variant filter has
/// to be made textually here.
#[must_use]
pub fn message_is_quota_exceeded(message: &str) -> bool {
    let msg = message.to_ascii_lowercase();
    // Denylist wins: a local-resource exhaustion never reads as a provider
    // allowance problem, however broadly the provider markers below match.
    if LOCAL_RESOURCE_QUOTA_MARKERS.iter().any(|m| msg.contains(m)) {
        return false;
    }
    QUOTA_MESSAGE_MARKERS.iter().any(|m| msg.contains(m))
}

/// Decide whether `err` describes a provider usage/quota rejection — the turn
/// failed because the account's allowance is spent (HTTP 429, an upstream
/// `rate_limit_error`, an exhausted plan quota), not because the request was
/// wrong.
///
/// The terminal-failure publisher uses this to stamp a machine-readable
/// `errorCode` on `agent:failed`, so clients can offer "retry on another
/// provider". Its shared message classifier also vetoes transient retry/resume
/// classification when a provider quota rejection accompanies a network error.
///
/// Classifies against the FULL rendered Display, so the bounded
/// [`MAX_RENDERED_DATA_BYTES`] slice of a [`JsonRpcError`]'s `data` is covered:
/// provider bridges nest the real upstream body there, which is exactly where
/// the 429 / `rate_limit_error` text actually lives (the same shape as the
/// provider-fetch classifier above). Reading only `message` — as
/// `intent-services`' auth classifier deliberately does, to protect its
/// expensive false-positive path — would miss every bridge-wrapped instance.
///
/// Restricted to [`AcpError::Rpc`] and [`AcpError::Auth`]: those are the only
/// variants that can carry an upstream provider rejection. The exclusion that
/// matters is [`AcpError::Fs`] / [`AcpError::Terminal`] / [`AcpError::Spawn`],
/// whose text can legitimately say "quota" about a **disk** quota — a local IO
/// failure that no amount of provider-switching fixes.
#[must_use]
pub fn is_quota_exceeded(err: &AcpError) -> bool {
    match err {
        AcpError::Rpc(_) | AcpError::Auth(_) => message_is_quota_exceeded(&err.to_string()),
        _ => false,
    }
}

#[cfg(test)]
mod classifier_tests {
    use super::*;

    #[test]
    fn classifies_connection_reset_strings_as_transient() {
        for msg in [
            "transport closed: Connection reset by peer (os error 54)",
            "read error: ECONNRESET",
            "write failed: Broken pipe (os error 32)",
            "reader error: unexpected EOF during frame read",
            "connection closed by upstream before response",
            "provider closed mid-response",
            "stream ended without a stop reason",
            "the turn ended without stop reason",
        ] {
            assert!(
                message_is_transient_upstream_disconnect(msg),
                "expected transient: {msg:?}"
            );
        }
    }

    #[test]
    fn classifies_transient_transport_error_variant() {
        let err = AcpError::Transport("Connection reset by peer".to_string());
        assert!(is_transient_upstream_disconnect(&err));
    }

    #[test]
    fn classifies_rpc_connection_drop_as_transient() {
        let err = AcpError::Rpc(JsonRpcError {
            code: -32603,
            message: "upstream connection closed mid-response".to_string(),
            data: None,
        });
        assert!(is_transient_upstream_disconnect(&err));
    }

    #[test]
    fn classifies_auth_error_as_terminal() {
        let err = AcpError::Auth("login required: run `provider auth login`".to_string());
        assert!(!is_transient_upstream_disconnect(&err));
    }

    #[test]
    fn classifies_protocol_and_serde_errors_as_terminal() {
        let protocol = AcpError::Protocol("invalid session/prompt response".to_string());
        let serde = AcpError::Serde("expected value at line 1 column 1".to_string());
        assert!(!is_transient_upstream_disconnect(&protocol));
        assert!(!is_transient_upstream_disconnect(&serde));
    }

    #[test]
    fn classifies_idle_timeout_as_terminal() {
        let err = AcpError::PromptIdleTimeout(Duration::from_secs(120));
        assert!(!is_transient_upstream_disconnect(&err));
    }

    #[test]
    fn classifies_http_4xx_messages_as_terminal() {
        for msg in [
            "HTTP 400 Bad Request",
            "request failed with status 401",
            "403 Forbidden",
            "429 Too Many Requests",
        ] {
            assert!(
                !message_is_transient_upstream_disconnect(msg),
                "expected terminal: {msg:?}"
            );
        }
    }

    #[test]
    fn classifier_denylist_beats_allowlist() {
        // A 4xx that also mentions a closed connection stays terminal.
        let msg = "HTTP 400 Bad Request: connection closed";
        assert!(!message_is_transient_upstream_disconnect(msg));
    }

    #[test]
    fn classifier_rejects_unrelated_errors() {
        for msg in [
            "failed to spawn provider: no such file or directory",
            "filesystem error: path outside session worktree",
            "some unrelated failure",
        ] {
            assert!(
                !message_is_transient_upstream_disconnect(msg),
                "expected terminal: {msg:?}"
            );
        }
    }

    /// The observed monorepo#3007 shape: `-32603` wrapping a Node fetch EPIPE
    /// with an `apiStatus: unavailable` payload in `data` classifies as a
    /// transient provider-fetch failure.
    #[test]
    fn classifies_provider_fetch_epipe_unavailable_as_transient() {
        let err = AcpError::Rpc(JsonRpcError {
            code: -32603,
            message: "Internal error".to_string(),
            data: Some(serde_json::Value::String(
                "fetch failed (EPIPE: connect EPIPE 34.36.229.120:443): \
                 {\"apiStatus\":\"unavailable\",\"message\":\"fetch failed (EPIPE: connect EPIPE 34.36.229.120:443)\"}"
                    .to_string(),
            )),
        });
        assert!(is_transient_provider_fetch_failure(&err));
    }

    #[test]
    fn classifies_provider_fetch_failure_messages_as_transient() {
        for msg in [
            "JSON-RPC error -32603: Internal error: fetch failed (ECONNREFUSED)",
            "JSON-RPC error -32603: Internal error: {\"apiStatus\":\"unavailable\"}",
            "JSON-RPC error -32603: Internal error: {\"apiStatus\": \"overloaded\"}",
            "JSON-RPC error -32603: Internal error: socket hang up",
            "JSON-RPC error -32603: Internal error: connect ETIMEDOUT 1.2.3.4:443",
            "JSON-RPC error -32603: Internal error: The operation was aborted due to timeout",
            "JSON-RPC error -32603: Internal error: TimeoutError: request timed out",
            "JSON-RPC error -32603: Internal error: {\"details\":\"terminated\"}",
            "JSON-RPC error -32603: Internal error: {\"details\": \"terminated\"}",
            "JSON-RPC error -32603: Internal error: TypeError: terminated",
        ] {
            assert!(
                message_is_transient_provider_fetch_failure(msg),
                "expected transient: {msg:?}"
            );
        }
    }

    /// Genuinely terminal provider rejections never classify as retryable
    /// fetch failures — the denylist wins even when the text also carries a
    /// fetch-failure phrase.
    #[test]
    fn provider_fetch_classifier_keeps_terminal_errors_terminal() {
        for msg in [
            "JSON-RPC error -32603: Internal error: 401 Unauthorized",
            "JSON-RPC error -32603: Internal error: invalid_request_error",
            "JSON-RPC error -32603: Internal error: model not found: claude-nope",
            "JSON-RPC error -32603: Internal error: fetch failed: 403 Forbidden",
            // JSON status rendering (no space after the colon).
            "JSON-RPC error -32603: Internal error: fetch failed: {\"status\":404,\"error\":\"not found\"}",
            "JSON-RPC error -32603: Internal error: invalid api key",
            "HTTP 400 Bad Request: The operation was aborted due to timeout",
            "401 Unauthorized: TimeoutError",
            "HTTP 429 Too Many Requests: {\"details\":\"terminated\"}",
            "invalid api key: TypeError: terminated",
            "terminated",
            "process terminated by user",
            "Internal error: process: terminated by signal",
            "Internal error: subprocess: terminated",
            "Internal error: {\"details\":\"terminated by user\"}",
            "Internal error: unterminated string",
            "The operation was aborted by the user",
            "some unrelated failure",
        ] {
            assert!(
                !message_is_transient_provider_fetch_failure(msg),
                "expected terminal: {msg:?}"
            );
        }
    }

    #[test]
    fn explicit_cancellation_is_not_a_transient_provider_fetch_failure() {
        for err in cancellation_errors_with_transient_details() {
            assert!(!is_transient_provider_fetch_failure(&err), "{err}");
        }
    }

    #[test]
    fn explicit_cancellation_is_not_a_transient_upstream_disconnect() {
        for err in cancellation_errors_with_transient_details() {
            assert!(!is_transient_upstream_disconnect(&err), "{err}");
        }
    }

    fn cancellation_errors_with_transient_details() -> Vec<AcpError> {
        [
            "The operation was aborted due to timeout",
            "TimeoutError: request timed out",
            "TypeError: terminated",
            "Connection reset by peer",
            "fetch failed (ECONNRESET)",
        ]
        .into_iter()
        .flat_map(|detail| {
            [
                AcpError::Rpc(JsonRpcError {
                    code: -32800,
                    message: detail.to_string(),
                    data: None,
                }),
                AcpError::Rpc(JsonRpcError {
                    code: -32800,
                    message: "request cancelled".to_string(),
                    data: Some(serde_json::json!({ "details": detail })),
                }),
            ]
        })
        .chain(std::iter::once(AcpError::Rpc(JsonRpcError {
            code: -32800,
            message: "request cancelled".to_string(),
            data: Some(serde_json::json!({ "details": "terminated" })),
        })))
        .collect()
    }

    #[test]
    fn classifies_undici_termination_in_rpc_data_as_transient() {
        let err = AcpError::Rpc(JsonRpcError {
            code: -32603,
            message: "Internal error".to_string(),
            data: Some(serde_json::json!({ "details": "terminated" })),
        });
        assert!(is_transient_provider_fetch_failure(&err));
    }

    #[test]
    fn classifies_quota_messages_as_quota_exceeded() {
        for msg in [
            "JSON-RPC error -32603: Internal error: 429 Too Many Requests",
            "JSON-RPC error -32603: Internal error: {\"status\":429}",
            "JSON-RPC error -32603: Internal error: {\"type\":\"rate_limit_error\"}",
            "JSON-RPC error -32603: Internal error: You have exceeded your rate limit",
            "JSON-RPC error -32603: Internal error: insufficient_quota",
            "JSON-RPC error -32603: Internal error: monthly quota exhausted",
            "JSON-RPC error -32603: Internal error: usage limit reached — resets at 5pm",
        ] {
            assert!(message_is_quota_exceeded(msg), "expected quota: {msg:?}");
        }
    }

    /// The exact errors Claude Code returned for a spent weekly limit and a
    /// spent monthly spend cap (intent-hq/intent#7615): no 429, no
    /// `rate_limit_error` — only the CLI wording and `"errorKind":"rate_limit"`.
    const CLAUDE_WEEKLY_LIMIT: &str = "JSON-RPC error -32603: Internal error: You've hit your \
        weekly limit · resets Oct 27, 11am (UTC): {\"errorKind\":\"rate_limit\"}";
    const CLAUDE_SPEND_LIMIT: &str = "JSON-RPC error -32603: Internal error: You've hit your \
        monthly spend limit · raise it at https://claude.ai/settings/usage?from=cc_cli_limit_message \
        · your weekly limit resets Oct 27, 11am (UTC): {\"errorKind\":\"rate_limit\"}";

    /// Asserts `message` (as the adapter sends it, `data` =
    /// `{"errorKind":"rate_limit"}`) classifies as quota through both entry
    /// points and stays terminal for the transient classifiers.
    fn assert_claude_limit_is_quota(message: &str, rendered: &str) {
        assert!(
            message_is_quota_exceeded(rendered),
            "expected quota: {rendered:?}"
        );
        let err = AcpError::Rpc(JsonRpcError {
            code: -32603,
            message: message.to_string(),
            data: Some(serde_json::json!({ "errorKind": "rate_limit" })),
        });
        assert_eq!(err.to_string(), rendered);
        assert!(is_quota_exceeded(&err), "expected quota: {err}");
        assert!(!is_transient_upstream_disconnect(&err));
        assert!(!is_transient_provider_fetch_failure(&err));
    }

    #[test]
    fn classifies_claude_code_weekly_limit_error_as_quota() {
        assert_claude_limit_is_quota(
            "Internal error: You've hit your weekly limit · resets Oct 27, 11am (UTC)",
            CLAUDE_WEEKLY_LIMIT,
        );
    }

    #[test]
    fn classifies_claude_code_monthly_spend_limit_error_as_quota() {
        assert_claude_limit_is_quota(
            "Internal error: You've hit your monthly spend limit · raise it at \
             https://claude.ai/settings/usage?from=cc_cli_limit_message · your weekly limit \
             resets Oct 27, 11am (UTC)",
            CLAUDE_SPEND_LIMIT,
        );
    }

    /// Each account-limit signal on its own: the adapters' structured kinds
    /// (claude-agent-acp `errorKind`, compact and spaced; codex-acp
    /// `codexErrorInfo`) and Claude Code's account-usage wordings. Collects
    /// every miss so one red run names them all.
    #[test]
    fn classifies_provider_limit_wordings_as_quota() {
        let missed: Vec<&str> = [
            "JSON-RPC error -32603: Internal error: {\"errorKind\":\"rate_limit\"}",
            "JSON-RPC error -32603: Internal error: {\"errorKind\": \"rate_limit\"}",
            "JSON-RPC error -32603: Internal error: {\"errorKind\":\"billing_error\"}",
            "JSON-RPC error -32603: Internal error: {\"errorKind\": \"billing_error\"}",
            "JSON-RPC error -32003: Your API key has reached its monthly budget",
            "JSON-RPC error -32603: Internal error: {\"message\":\"limit\",\"codexErrorInfo\":\"usageLimitExceeded\"}",
            "JSON-RPC error -32603: Internal error: {\"codexErrorInfo\":\"apiKeySpendLimitExceeded\"}",
            "JSON-RPC error -32603: Internal error: {\"codexErrorInfo\":\"projectSpendLimitExceeded\"}",
            "JSON-RPC error -32603: Internal error: {\"codexErrorInfo\":\"organizationSpendLimitExceeded\"}",
            "JSON-RPC error -32603: Internal error: {\"codexErrorInfo\":\"rateLimitExceeded\"}",
            "Internal error: You've hit your limit · resets 3pm (UTC)",
            "Internal error: You've hit your session limit · resets 4pm",
            "Internal error: You\u{2019}ve hit your weekly limit",
            "Internal error: You've reached your Opus limit",
            "Internal error: You've reached your Fable limit.",
            "Internal error: You've reached your Fable limit. Switch to another model, or manage usage credits at https://claude.ai/settings/usage?from=cc_cli_limit_message, to continue.",
            "Internal error: You've reached your Sonnet limit. Switch to another model, or manage usage credits at https://claude.ai/settings/usage?from=cc_cli_limit_message, to continue.",
            "Internal error: 5-hour limit reached · resets 3pm",
            "Internal error: Claude usage limit reached. Your limit will reset at 5pm",
            "Internal error: You're out of usage credits",
            "Internal error: Your org is out of usage · add funds to continue",
            "Internal error: Your seat type doesn't include usage credits",
            "Internal error: Your usage allocation has been disabled by your admin",
            "Internal error: You're out of extra usage",
        ]
        .into_iter()
        .filter(|msg| !message_is_quota_exceeded(msg))
        .collect();
        assert!(missed.is_empty(), "expected quota: {missed:#?}");
    }

    /// Limits that are NOT the account's allowance must never fail over: a
    /// false positive silently switches the user's account.
    #[test]
    fn non_account_limits_are_not_quota() {
        let misread: Vec<&str> = [
            "Internal error: You've reached your maximum context length",
            "Internal error: prompt is too long: 210000 tokens > 200000 maximum",
            "Internal error: You've reached your max turns",
            "Internal error: You've hit your maximum number of turns",
            "MCP tool failed: session limit reached",
            "MCP tool failed: session limit exceeded",
            "Internal error: You've reached your attachment size limit",
            "Internal error: You've reached your attachment limit (20 files)",
            "Internal error: file exceeds the 30 MB upload size limit",
            "Internal error: You've hit your maximum login attempts",
            "Internal error: Invalid API key · Please run /login",
            "JSON-RPC error -32603: Internal error: {\"errorKind\":\"authentication_failed\"}",
            "config parse error: unknown field rate_limit",
            "Internal error: You've hit your maximum number of attachments",
            "Internal error: This model requires usage credits",
            "Internal error: model requires usage credits",
            "config parse error: unknown field `rate_limit`, expected one of `model`",
        ]
        .into_iter()
        .filter(|msg| message_is_quota_exceeded(msg))
        .collect();
        assert!(misread.is_empty(), "expected non-quota: {misread:#?}");
    }

    /// The new limit markers never outrank the local-resource denylist.
    #[test]
    fn local_disk_quota_still_wins_over_limit_wordings() {
        for msg in [
            "spawn failed: Disk quota exceeded (os error 69); {\"errorKind\":\"rate_limit\"}",
            "persist failed: EDQUOT while writing; You've hit your weekly limit",
            "persist failed: quota exceeded while writing transcript",
        ] {
            assert!(
                !message_is_quota_exceeded(msg),
                "expected non-quota: {msg:?}"
            );
        }
    }

    #[test]
    fn classifies_acp_quota_exceeded_error_code_as_quota_and_terminal() {
        let with_pool = AcpError::Rpc(JsonRpcError {
            code: -32003,
            message: "Account balance reached; fetch failed".to_string(),
            data: Some(serde_json::json!({
                "poolId": "codex",
                "meterId": "primary",
                "resetsAt": "2026-12-12T17:00:00.000Z"
            })),
        });
        assert!(is_quota_exceeded(&with_pool));
        assert!(message_is_quota_exceeded(&format!(
            "session/prompt failed: {with_pool}"
        )));
        assert!(!is_transient_upstream_disconnect(&with_pool));
        assert!(!is_transient_provider_fetch_failure(&with_pool));

        for (code, message) in [
            (-32000, "Authentication required"),
            (-32002, "Resource not found"),
            (-32004, "Service overloaded"),
        ] {
            let err = AcpError::Rpc(JsonRpcError {
                code,
                message: message.to_string(),
                data: None,
            });
            assert!(!is_quota_exceeded(&err), "expected non-quota: {err}");
        }
    }

    #[test]
    fn quota_classifier_rejects_unrelated_messages() {
        for msg in [
            "JSON-RPC error -32603: Internal error: 401 Unauthorized",
            "JSON-RPC error -32603: Internal error: model not found: claude-nope",
            "transport closed: Connection reset by peer (os error 54)",
            "failed to spawn provider: no such file or directory",
            "some unrelated failure",
            "JSON-RPC error -32603: Internal error: {\"errorKind\":\"overloaded\"}",
            "JSON-RPC error -32603: Internal error: {\"errorKind\":\"max_output_tokens\"}",
            "JSON-RPC error -32603: Internal error: prompt is too long: context limit exceeded",
            "JSON-RPC error -32603: Internal error: session not found",
        ] {
            assert!(
                !message_is_quota_exceeded(msg),
                "expected non-quota: {msg:?}"
            );
        }
    }

    /// The payload shape that matters: the 429 rides in the JSON-RPC `data`,
    /// not the `message`, so classification must run over the full rendered
    /// Display (which folds in the bounded `data` slice) — the trap the
    /// message-only auth classifier falls into.
    #[test]
    fn classifies_quota_nested_in_rpc_data() {
        let err = AcpError::Rpc(JsonRpcError {
            code: -32603,
            message: "Internal error".to_string(),
            data: Some(serde_json::Value::String(
                "{\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\",\
                 \"message\":\"This request would exceed your organization's rate limit\"}}"
                    .to_string(),
            )),
        });
        assert!(is_quota_exceeded(&err));
        // The rendered Display is what carries it — `message` alone does not.
        assert!(!message_is_quota_exceeded("Internal error"));
    }

    /// Provider quota rejections win over transient markers even without a
    /// rendered HTTP status (intent-hq/intent#6750).
    #[test]
    fn quota_errors_stay_terminal_for_the_transient_classifiers() {
        for quota in [
            "429 Too Many Requests",
            "rate_limit_error",
            "insufficient_quota",
            "rate limit reached",
            "monthly quota exhausted",
            "usage limit reached",
        ] {
            for transient in ["{\"details\":\"terminated\"}", "fetch failed", "ECONNRESET"] {
                let err = AcpError::Rpc(JsonRpcError {
                    code: -32603,
                    message: "Internal error".to_string(),
                    data: Some(serde_json::Value::String(format!("{quota}: {transient}"))),
                });
                assert!(is_quota_exceeded(&err), "expected quota: {err}");
                assert!(
                    !is_transient_upstream_disconnect(&err),
                    "expected terminal: {err}"
                );
                assert!(
                    !is_transient_provider_fetch_failure(&err),
                    "expected terminal: {err}"
                );
            }
        }
    }

    /// The STRING classifier carries the same disk-quota exclusion, because
    /// its caller (the terminal-failure publisher) holds only flattened text
    /// and cannot fall back on the variant filter. `EDQUOT` renders as "Disk
    /// quota exceeded", which the broad `"quota"` marker would otherwise
    /// match — stamping a full disk as a provider allowance problem and
    /// offering a provider switch that cannot help.
    #[test]
    fn message_classifier_rejects_local_resource_quota_phrasings() {
        for msg in [
            "spawn failed: Disk quota exceeded (os error 69)",
            "session/prompt failed: write error: EDQUOT",
            "persist failed: quota exceeded while writing transcript",
        ] {
            assert!(
                !message_is_quota_exceeded(msg),
                "local-resource failure misread as a provider quota: {msg}"
            );
            // Local quota wording must not become a provider-quota veto on
            // an otherwise transient network error.
            let network_error = format!("{msg}; ECONNRESET");
            assert!(message_is_transient_upstream_disconnect(&network_error));
            assert!(message_is_transient_provider_fetch_failure(&network_error));
        }
        // The provider phrasings it exists to catch still classify.
        for msg in [
            "session/prompt failed: HTTP 429 Too Many Requests",
            "session/prompt failed: {\"type\":\"rate_limit_error\"}",
            "session/prompt failed: plan usage limit reached",
        ] {
            assert!(
                message_is_quota_exceeded(msg),
                "provider quota rejection missed: {msg}"
            );
        }
    }

    /// Only provider-rejection variants qualify. A local **disk** quota
    /// failure names the same word and must never be reported as a provider
    /// usage limit — switching providers cannot fix a full filesystem.
    #[test]
    fn quota_classifier_rejects_local_disk_quota_variants() {
        for err in [
            AcpError::Fs("filesystem error: disk quota exceeded".to_string()),
            AcpError::Terminal("write failed: disk quota exceeded".to_string()),
            AcpError::Spawn("no space left: quota exceeded".to_string()),
            AcpError::Transport("connection reset by peer".to_string()),
        ] {
            assert!(!is_quota_exceeded(&err), "expected non-quota: {err}");
        }
        // …while the provider-rejection variants do classify.
        assert!(is_quota_exceeded(&AcpError::Auth(
            "usage limit reached for this plan".to_string()
        )));
    }

    /// Only `Rpc`-variant errors qualify: transport-shaped failures keep
    /// their existing recovery paths (silent redrive, sleep-resume).
    #[test]
    fn provider_fetch_classifier_rejects_non_rpc_variants() {
        let transport = AcpError::Transport("broken pipe (EPIPE)".to_string());
        assert!(!is_transient_provider_fetch_failure(&transport));
        let stdout_closed = AcpError::Rpc(JsonRpcError {
            code: 0,
            message: "agent stdout closed".to_string(),
            data: None,
        });
        assert!(!is_transient_provider_fetch_failure(&stdout_closed));
        let auth = AcpError::Auth("login required".to_string());
        assert!(!is_transient_provider_fetch_failure(&auth));
    }
}
