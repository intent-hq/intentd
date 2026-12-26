//! Daemon-owned guided provider auth flow (`providers.authFlow.*`, PROTOCOL
//! §5.62).
//!
//! Runs the official `claude` CLI (`claude auth login --claudeai` or
//! `claude setup-token`) inside a private, non-broadcast [`intent_pty::PtyHost`]
//! (`scrollback_bytes: 0`, `listed: false`, `cols: 512`). A disposable
//! `$BROWSER` capture shim intercepts the full loopback OAuth URL and
//! `callbackPort` before any OS browser opens, while a cursor-aware VT parser
//! reads the shortened manual-code URL, code-entry prompt, and (in `setupToken`
//! mode) the `sk-ant-oat…` token into a [`Zeroizing`] buffer.
//!
//! Secret hygiene: `sk-ant-oat…` tokens, OAuth `code` / `state` parameters, and
//! raw `submitCode` / `deliverCallback` inputs never enter logs, events, or RPC
//! replies. In `setupToken` mode the captured token is persisted directly into
//! [`crate::provider_profiles`] from inside the daemon.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use intent_core::events::PROVIDERS_AUTH_FLOW_CHANGED;
use intent_core::{now_iso, Error, Result, WorkspaceId};
use intent_providers::installed_cli::InstalledCli;
use intent_pty::{ExitWait, OutputSink, PtyHost, PtyId, PtySize, SpawnSpec};
use intent_store::NewEvent;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{mpsc, Mutex, Notify};
use zeroize::Zeroizing;

use crate::{system_actor, Services};

/// Overall timeout for an interactive provider sign-in flow.
const DEFAULT_FLOW_TIMEOUT: Duration = Duration::from_secs(10 * 60);
/// Poll interval for the `$BROWSER` shim output file.
const SHIM_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// Wide private PTY so Ink/Node never line-wraps OAuth URLs or tokens.
const AUTH_PTY_SIZE: PtySize = PtySize {
    rows: 40,
    cols: 512,
};
/// Maximum length of a redacted diagnostic excerpt surfaced on failure.
const MAX_DIAGNOSTIC_CHARS: usize = 512;
/// Bounded ring size retained internally for failure diagnostics.
const MAX_PARSER_TAIL_BYTES: usize = 4096;
/// Timeout for a single loopback callback replay to `127.0.0.1:<port>`.
const CALLBACK_REPLAY_TIMEOUT: Duration = Duration::from_secs(10);

const ALLOWED_AUTH_HOSTS: &[&str] = &[
    "claude.ai",
    "claude.com",
    "platform.claude.com",
    "console.anthropic.com",
];

static NEXT_FLOW_ID: AtomicU64 = AtomicU64::new(1);

static URL_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"https://[^\s"'<>]+"#).expect("valid url regex"));
static OAUTH_URL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"https://[^\s"'<>]*/oauth/[^\s"'<>]*"#).expect("valid oauth url regex")
});
static SETUP_TOKEN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|[^A-Za-z0-9_-])(sk-ant-oat\d*-[A-Za-z0-9_-]{16,})")
        .expect("valid setup token regex")
});
static ANY_ANTHROPIC_SECRET_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"sk-ant-[A-Za-z0-9_-]+").expect("valid secret regex"));
static BEARER_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\bBearer\s+\S+").expect("valid bearer regex"));
static QUERY_SECRET_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(code|state|token|access_token|refresh_token)=[^&\s]+")
        .expect("valid query secret regex")
});

fn is_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum AuthFlowMode {
    AuthLogin,
    SetupToken,
}

impl AuthFlowMode {
    fn parse(raw: &str) -> Result<Self> {
        match raw {
            "authLogin" => Ok(Self::AuthLogin),
            "setupToken" => Ok(Self::SetupToken),
            other => Err(Error::InvalidParams(format!(
                "invalid params: unsupported auth flow mode {other:?}; expected \"authLogin\" or \"setupToken\""
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AuthFlowPhase {
    Preparing,
    AwaitingBrowser,
    Verifying,
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
}

impl AuthFlowPhase {
    fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::TimedOut
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AuthFlowIdentity {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) email: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) org_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) subscription_type: Option<String>,
}

impl AuthFlowIdentity {
    fn is_empty(&self) -> bool {
        self.email.is_none() && self.org_name.is_none() && self.subscription_type.is_none()
    }

    fn from_status_json(value: &Value) -> Option<Self> {
        let obj = value.get("identity")?.as_object()?;
        let field = |k: &str| {
            obj.get(k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let identity = Self {
            email: field("email"),
            org_name: field("orgName"),
            subscription_type: field("subscriptionType"),
        };
        (!identity.is_empty()).then_some(identity)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AuthFlowError {
    pub(crate) code: String,
    pub(crate) message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) diagnostic: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AuthFlowSnapshot {
    pub(crate) flow_id: String,
    pub(crate) provider_id: String,
    pub(crate) mode: AuthFlowMode,
    pub(crate) phase: AuthFlowPhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) browser_auth_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) manual_auth_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) callback_port: Option<u16>,
    pub(crate) accepts_code: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) profile_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) provider_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) identity: Option<AuthFlowIdentity>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<AuthFlowError>,
}

impl AuthFlowSnapshot {
    fn to_json(&self) -> Value {
        serde_json::to_value(self).unwrap_or_else(|_| json!({}))
    }
}

struct ActiveFlow {
    generation: u64,
    snapshot: AuthFlowSnapshot,
    pty_id: Option<PtyId>,
    cancel_notify: Arc<Notify>,
    committing_or_committed: bool,
    submitted_secrets: Arc<std::sync::Mutex<Vec<Zeroizing<String>>>>,
}

/// Shared daemon state for `providers.authFlow.*` (§5.62).
///
/// Owns its own private [`PtyHost`] so auth PTYs are never listed or reachable
/// through `terminal.*`.
#[derive(Clone)]
pub(crate) struct ProviderAuthFlowState {
    inner: Arc<ProviderAuthFlowInner>,
}

struct ProviderAuthFlowInner {
    pty_host: Arc<PtyHost>,
    commit_lock: Mutex<()>,
    active: Mutex<Option<ActiveFlow>>,
    flow_timeout: Duration,
    #[cfg(test)]
    cli_override: std::sync::Mutex<Option<PathBuf>>,
    #[cfg(test)]
    skip_post_auth_probe: std::sync::atomic::AtomicBool,
}

impl ProviderAuthFlowState {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(ProviderAuthFlowInner {
                pty_host: Arc::new(PtyHost::new()),
                commit_lock: Mutex::new(()),
                active: Mutex::new(None),
                flow_timeout: DEFAULT_FLOW_TIMEOUT,
                #[cfg(test)]
                cli_override: std::sync::Mutex::new(None),
                #[cfg(test)]
                skip_post_auth_probe: std::sync::atomic::AtomicBool::new(false),
            }),
        }
    }

    #[cfg(all(test, unix))]
    pub(crate) fn set_cli_override(&self, path: Option<PathBuf>) {
        *self.inner.cli_override.lock().unwrap() = path;
    }

    #[cfg(test)]
    pub(crate) fn set_skip_post_auth_probe(&self, skip: bool) {
        self.inner
            .skip_post_auth_probe
            .store(skip, Ordering::SeqCst);
    }

    /// Reap any active auth PTY on daemon shutdown.
    pub(crate) async fn shutdown(&self) {
        let _commit_guard = self.inner.commit_lock.lock().await;
        let cancel = {
            let mut slot = self.inner.active.lock().await;
            slot.take().map(|flow| flow.cancel_notify)
        };
        if let Some(notify) = cancel {
            notify.notify_waiters();
        }
        let _ = self.inner.pty_host.kill_all().await;
    }
}

/// Validated `providers.authFlow.start` arguments.
struct StartRequest {
    mode: AuthFlowMode,
    profile_id: Option<String>,
    profile_name: Option<String>,
    backup: bool,
    remote_compatible: Option<bool>,
    email: Option<String>,
    sso: bool,
}

fn parse_start_request(params: &Value) -> Result<StartRequest> {
    let provider_id = params
        .get("providerId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::InvalidParams("missing required parameter: providerId".into()))?;
    if provider_id != "claude-code" {
        return Err(Error::provider_profile(
            false,
            format!("invalid params: provider {provider_id:?} does not support guided auth flows"),
            json!({ "code": "provider-unsupported", "providerId": provider_id }),
        ));
    }

    let mode_raw = params
        .get("mode")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::InvalidParams("missing required parameter: mode".into()))?;
    let mode = AuthFlowMode::parse(mode_raw)?;

    let profile_id = opt_nonempty_str(params, "profileId")?;
    let profile_name = opt_nonempty_str(params, "profileName")?;
    let backup = opt_bool(params, "backup")?.unwrap_or(false);
    let remote_compatible = opt_bool(params, "remoteCompatible")?;
    let email = opt_nonempty_str(params, "email")?;
    if let Some(ref e) = email {
        if e.chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '\0')
            || !e.contains('@')
        {
            return Err(Error::InvalidParams(
                "invalid params: email must be a valid address without whitespace".into(),
            ));
        }
    }
    let sso = opt_bool(params, "sso")?.unwrap_or(false);

    Ok(StartRequest {
        mode,
        profile_id,
        profile_name,
        backup,
        remote_compatible,
        email,
        sso,
    })
}

fn opt_nonempty_str(params: &Value, key: &str) -> Result<Option<String>> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_owned()))
            }
        }
        Some(_) => Err(Error::InvalidParams(format!(
            "invalid params: {key} must be a string"
        ))),
    }
}

fn opt_bool(params: &Value, key: &str) -> Result<Option<bool>> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(Error::InvalidParams(format!(
            "invalid params: {key} must be a boolean"
        ))),
    }
}

/// Validated auth URL plus its optional local loopback callback port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedAuthUrl {
    pub(crate) url: String,
    pub(crate) callback_port: Option<u16>,
}

/// Validate that `raw` is an `https://` OAuth URL on an allowlisted Anthropic
/// auth host, and extract its `localhost` / `127.0.0.1` `redirect_uri` port if
/// present.
pub(crate) fn validate_auth_url(raw: &str) -> Option<ParsedAuthUrl> {
    let trimmed = raw.trim().trim_end_matches(['.', ',', ')', ']']);
    let parsed = url::Url::parse(trimmed).ok()?;
    if parsed.scheme() != "https" {
        return None;
    }
    let host = parsed.host_str()?.to_ascii_lowercase();
    if !ALLOWED_AUTH_HOSTS.contains(&host.as_str()) {
        return None;
    }
    if !parsed.path().contains("/oauth/") {
        return None;
    }
    let callback_port = parsed
        .query_pairs()
        .find(|(k, _)| k == "redirect_uri")
        .and_then(|(_, v)| parse_loopback_callback_port(&v));
    Some(ParsedAuthUrl {
        url: parsed.to_string(),
        callback_port,
    })
}

fn parse_loopback_callback_port(redirect_uri: &str) -> Option<u16> {
    let parsed = url::Url::parse(redirect_uri).ok()?;
    if parsed.scheme() != "http" {
        return None;
    }
    let host = parsed.host_str()?.to_ascii_lowercase();
    if host != "localhost" && host != "127.0.0.1" {
        return None;
    }
    let port = parsed.port()?;
    (port > 0).then_some(port)
}

/// Validate and normalize an OAuth callback query string (e.g.
/// `code=abc&state=xyz` or `?code=abc&state=xyz`). Rejects control characters,
/// whitespace, slashes, and fragments, and requires non-empty `code` and
/// `state` parameters.
pub(crate) fn validate_callback_query(raw: &str) -> Result<String> {
    let stripped = raw.trim().strip_prefix('?').unwrap_or(raw.trim());
    if stripped.is_empty()
        || stripped.contains('#')
        || stripped.contains('/')
        || stripped
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(Error::provider_profile(
            false,
            "invalid params: callback query must contain code and state parameters",
            json!({ "code": "invalid-callback" }),
        ));
    }
    let mut has_code = false;
    let mut has_state = false;
    for (k, v) in url::form_urlencoded::parse(stripped.as_bytes()) {
        if k == "code" && !v.is_empty() {
            has_code = true;
        } else if k == "state" && !v.is_empty() {
            has_state = true;
        }
    }
    if !has_code || !has_state {
        return Err(Error::provider_profile(
            false,
            "invalid params: callback query must include both code and state",
            json!({ "code": "invalid-callback" }),
        ));
    }
    Ok(stripped.to_owned())
}

/// Parsed user input from `providers.authFlow.submitCode`.
#[derive(Debug, PartialEq, Eq)]
enum SubmittedInput {
    /// A pasted `http://localhost:<port>/callback?code=...&state=...` URL.
    CallbackUrl {
        query: String,
        code_hash_state: String,
    },
    /// A raw verification code (e.g. `<code>#<state>`).
    RawCode(String),
}

fn parse_submitted_code(raw: &str) -> Result<SubmittedInput> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed
            .chars()
            .any(|c| c == '\r' || c == '\n' || c.is_control())
    {
        return Err(Error::InvalidParams(
            "invalid params: code must be a non-empty single-line string".into(),
        ));
    }
    if let Ok(parsed) = url::Url::parse(trimmed) {
        if parsed.scheme() == "http" {
            let host = parsed
                .host_str()
                .map(str::to_ascii_lowercase)
                .unwrap_or_default();
            if (host == "localhost" || host == "127.0.0.1") && parsed.path().ends_with("/callback")
            {
                if let Some(query) = parsed.query() {
                    if let Ok(valid_query) = validate_callback_query(query) {
                        let mut code_val = None;
                        let mut state_val = None;
                        for (k, v) in url::form_urlencoded::parse(valid_query.as_bytes()) {
                            if k == "code" {
                                code_val = Some(v.into_owned());
                            } else if k == "state" {
                                state_val = Some(v.into_owned());
                            }
                        }
                        if let (Some(c), Some(s)) = (code_val, state_val) {
                            return Ok(SubmittedInput::CallbackUrl {
                                query: valid_query,
                                code_hash_state: format!("{c}#{s}"),
                            });
                        }
                    }
                }
            }
        }
    }
    Ok(SubmittedInput::RawCode(trimmed.to_owned()))
}

fn redact_line(raw: &str) -> String {
    let step0 = OAUTH_URL_RE.replace_all(raw, "[REDACTED_URL]");
    let step1 = ANY_ANTHROPIC_SECRET_RE.replace_all(&step0, "[REDACTED]");
    let step2 = BEARER_RE.replace_all(&step1, "Bearer [REDACTED]");
    QUERY_SECRET_RE
        .replace_all(&step2, "$1=[REDACTED]")
        .into_owned()
}

/// Scrub Anthropic tokens, Bearer headers, outbound OAuth URLs, OAuth
/// `code`/`state` query parameters, and any caller-supplied submitted secrets
/// from a diagnostic string before surfacing it on the wire.
#[cfg(test)]
pub(crate) fn redact_diagnostic(raw: &str) -> Option<String> {
    redact_diagnostic_with_secrets(raw, &[])
}

pub(crate) fn redact_diagnostic_with_secrets(
    raw: &str,
    extra_secrets: &[Zeroizing<String>],
) -> Option<String> {
    let mut scrubbed = raw.to_owned();
    for secret in extra_secrets {
        let s = secret.as_str();
        if s.len() >= 3 && scrubbed.contains(s) {
            scrubbed = scrubbed.replace(s, "[REDACTED]");
        }
    }
    let redacted = redact_line(&scrubbed);
    let collapsed = redacted
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    if collapsed.is_empty() {
        return None;
    }
    let truncated = if collapsed.chars().count() > MAX_DIAGNOSTIC_CHARS {
        let mut out: String = collapsed.chars().take(MAX_DIAGNOSTIC_CHARS).collect();
        out.push('…');
        out
    } else {
        collapsed
    };
    Some(truncated)
}

/// Cursor-aware ANSI/VT normalizer and Claude CLI output parser.
///
/// Ink encodes spaces using CSI cursor-forward escapes (`\x1b[<n>C`), so a
/// naive CSI stripper collapses words (`Pastecodehereifprompted`). This parser
/// translates cursor-forward moves into spaces, preserves visible OSC-8 link
/// text, and tracks UTF-8 / escape boundaries across arbitrary PTY chunks.
pub(crate) struct ClaudeOutputParser {
    mode: AuthFlowMode,
    esc_state: EscState,
    utf8_carry: Vec<u8>,
    /// Bounded queue of already-redacted completed lines.
    redacted_lines: VecDeque<String>,
    redacted_bytes: usize,
    /// Current incomplete line held until newline/delimiter so tokens split
    /// across PTY chunks are redacted as a single unbroken sequence.
    pending_line: Zeroizing<String>,
    /// True while discarding the tail of an oversized secret word on a single
    /// newline-free line until the next whitespace delimiter.
    overflow_redacting: bool,
    /// Scratch buffer used for URL / token / prompt detection.
    scan_buf: Zeroizing<String>,
    pub(crate) manual_auth_url: Option<String>,
    pub(crate) accepts_code: bool,
    pub(crate) setup_token: Option<Zeroizing<String>>,
    pub(crate) subscription_required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum EscState {
    Ground,
    Esc,
    Csi(String),
    Osc { saw_esc: bool },
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ParseDelta {
    pub(crate) snapshot_changed: bool,
    pub(crate) token_captured: bool,
}

impl ClaudeOutputParser {
    pub(crate) fn new(mode: AuthFlowMode) -> Self {
        Self {
            mode,
            esc_state: EscState::Ground,
            utf8_carry: Vec::new(),
            redacted_lines: VecDeque::new(),
            redacted_bytes: 0,
            pending_line: Zeroizing::new(String::new()),
            overflow_redacting: false,
            scan_buf: Zeroizing::new(String::new()),
            manual_auth_url: None,
            accepts_code: false,
            setup_token: None,
            subscription_required: false,
        }
    }

    fn push_redacted_line(&mut self, line: String) {
        if line.is_empty() {
            return;
        }
        self.redacted_bytes += line.len() + 1;
        self.redacted_lines.push_back(line);
        while self.redacted_bytes > MAX_PARSER_TAIL_BYTES {
            if let Some(front) = self.redacted_lines.pop_front() {
                self.redacted_bytes = self.redacted_bytes.saturating_sub(front.len() + 1);
            } else {
                break;
            }
        }
    }

    fn flush_pending_line(&mut self) {
        if !self.pending_line.is_empty() {
            let line = redact_line(&self.pending_line);
            self.pending_line.clear();
            self.push_redacted_line(line);
        }
        self.overflow_redacting = false;
    }

    fn ingest_diagnostic_text(&mut self, text: &str) {
        for ch in text.chars() {
            if ch == '\n' {
                self.flush_pending_line();
                continue;
            }
            if self.overflow_redacting {
                if ch.is_whitespace() {
                    self.overflow_redacting = false;
                    self.pending_line.push(ch);
                }
                continue;
            }
            self.pending_line.push(ch);
            if self.pending_line.len() > MAX_PARSER_TAIL_BYTES {
                if let Some((ws_idx, ws_ch)) = self
                    .pending_line
                    .char_indices()
                    .rev()
                    .find(|(_, c)| c.is_whitespace())
                {
                    let prefix = self.pending_line[..ws_idx].to_owned();
                    let tail = self.pending_line[ws_idx + ws_ch.len_utf8()..].to_owned();
                    let redacted_prefix = redact_line(&prefix);
                    self.push_redacted_line(redacted_prefix);
                    self.pending_line.clear();
                    self.pending_line.push_str(&tail);
                } else {
                    // Single unbroken word exceeds MAX_PARSER_TAIL_BYTES.
                    let redacted = redact_line(&self.pending_line);
                    self.push_redacted_line(redacted);
                    self.pending_line.clear();
                    self.overflow_redacting = true;
                }
            }
        }
    }

    pub(crate) fn push_bytes(&mut self, bytes: &[u8]) -> ParseDelta {
        let mut combined = Vec::with_capacity(self.utf8_carry.len() + bytes.len());
        combined.extend_from_slice(&self.utf8_carry);
        combined.extend_from_slice(bytes);
        self.utf8_carry.clear();

        let mut decoded = Zeroizing::new(String::new());
        let mut slice: &[u8] = &combined;
        while !slice.is_empty() {
            match std::str::from_utf8(slice) {
                Ok(valid) => {
                    decoded.push_str(valid);
                    break;
                }
                Err(err) => {
                    let valid_up_to = err.valid_up_to();
                    if valid_up_to > 0 {
                        if let Ok(valid) = std::str::from_utf8(&slice[..valid_up_to]) {
                            decoded.push_str(valid);
                        }
                    }
                    if let Some(error_len) = err.error_len() {
                        decoded.push('\u{FFFD}');
                        slice = &slice[valid_up_to + error_len..];
                    } else {
                        self.utf8_carry.extend_from_slice(&slice[valid_up_to..]);
                        break;
                    }
                }
            }
        }

        let mut emitted = Zeroizing::new(String::new());
        for ch in decoded.chars() {
            self.process_char(ch, &mut emitted);
        }
        if emitted.is_empty() {
            return ParseDelta::default();
        }

        self.scan_buf.push_str(&emitted);
        let mut delta = ParseDelta::default();

        // 1. Capture setup-token FIRST and scrub it from scan_buf immediately.
        // Require a trailing non-token delimiter byte during streaming so a
        // PTY chunk boundary mid-token (including right after `-`) never
        // truncates the captured secret.
        if self.mode == AuthFlowMode::SetupToken && self.setup_token.is_none() {
            if let Some(caps) = SETUP_TOKEN_RE.captures(&self.scan_buf) {
                if let Some(m) = caps.get(1) {
                    if let Some(&next) = self.scan_buf.as_bytes().get(m.end()) {
                        if !is_token_byte(next) {
                            self.setup_token = Some(Zeroizing::new(m.as_str().to_owned()));
                            delta.token_captured = true;
                            let scrubbed = ANY_ANTHROPIC_SECRET_RE
                                .replace_all(&self.scan_buf, "[REDACTED]")
                                .into_owned();
                            *self.scan_buf = scrubbed;
                        }
                    }
                }
            }
        }

        // Line-buffered diagnostic ingestion so split secrets are redacted across chunks.
        self.ingest_diagnostic_text(&emitted);

        // 2. Manual auth URL from stdout. Require at least one trailing
        // delimiter byte during streaming so a chunk split mid-URL does not
        // latch a truncated manualAuthUrl.
        if self.manual_auth_url.is_none() {
            for m in URL_RE.find_iter(&self.scan_buf) {
                if m.end() < self.scan_buf.len() {
                    if let Some(valid) = validate_auth_url(m.as_str()) {
                        self.manual_auth_url = Some(valid.url);
                        delta.snapshot_changed = true;
                        break;
                    }
                }
            }
        }

        // 3. Code-entry prompt detection.
        if !self.accepts_code {
            let lower = self.scan_buf.to_ascii_lowercase();
            let compact: String = lower.chars().filter(|c| !c.is_whitespace()).collect();
            if lower.contains("paste code here")
                || lower.contains("enter code")
                || compact.contains("pastecodehere")
            {
                self.accepts_code = true;
                delta.snapshot_changed = true;
            }
        }

        // 4. Subscription-required error marker.
        if !self.subscription_required {
            let lower = self.scan_buf.to_ascii_lowercase();
            if lower.contains("does not have an active")
                || lower.contains("requires a claude pro")
                || lower.contains("requires a claude max")
                || lower.contains("active claude subscription")
                || lower.contains("not available on the free plan")
            {
                self.subscription_required = true;
            }
        }

        // Keep scan_buf bounded on a UTF-8 whitespace boundary while preserving
        // any in-progress trailing token/URL.
        if self.scan_buf.len() > MAX_PARSER_TAIL_BYTES * 2 {
            let mut target_cut = self.scan_buf.len().saturating_sub(MAX_PARSER_TAIL_BYTES);
            while target_cut < self.scan_buf.len() && !self.scan_buf.is_char_boundary(target_cut) {
                target_cut += 1;
            }
            let cut = self.scan_buf[target_cut..]
                .char_indices()
                .find(|(_, c)| c.is_whitespace())
                .map_or(self.scan_buf.len(), |(rel, c)| {
                    target_cut + rel + c.len_utf8()
                });
            if cut > 0 && cut <= self.scan_buf.len() {
                let tail = self.scan_buf[cut..].to_owned();
                *self.scan_buf = tail;
            }
        }

        delta
    }

    fn process_char(&mut self, ch: char, out: &mut String) {
        match &mut self.esc_state {
            EscState::Ground => match ch {
                '\x1b' => self.esc_state = EscState::Esc,
                '\r' => out.push('\n'),
                '\n' | '\t' => out.push(ch),
                c if !c.is_control() => out.push(c),
                _ => {}
            },
            EscState::Esc => match ch {
                '[' => self.esc_state = EscState::Csi(String::new()),
                ']' => self.esc_state = EscState::Osc { saw_esc: false },
                _ => self.esc_state = EscState::Ground,
            },
            EscState::Csi(params) => {
                if ('@'..='~').contains(&ch) {
                    match ch {
                        // Cursor Forward (CUF): Ink uses \x1b[1C for spaces.
                        'C' => {
                            let count = params.trim().parse::<usize>().unwrap_or(1).clamp(1, 16);
                            for _ in 0..count {
                                out.push(' ');
                            }
                        }
                        // Cursor Down / Next Line.
                        'B' | 'E' => out.push('\n'),
                        _ => {}
                    }
                    self.esc_state = EscState::Ground;
                } else if params.len() < 64 {
                    params.push(ch);
                }
            }
            EscState::Osc { saw_esc } => {
                if ch == '\x07' || (*saw_esc && ch == '\\') {
                    self.esc_state = EscState::Ground;
                } else {
                    *saw_esc = ch == '\x1b';
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn redacted_diagnostic(&self) -> Option<String> {
        self.redacted_diagnostic_with_secrets(&[])
    }

    pub(crate) fn redacted_diagnostic_with_secrets(
        &self,
        extra_secrets: &[Zeroizing<String>],
    ) -> Option<String> {
        let mut combined = String::with_capacity(self.redacted_bytes + self.pending_line.len() + 1);
        for line in &self.redacted_lines {
            combined.push_str(line);
            combined.push('\n');
        }
        if !self.pending_line.is_empty() {
            combined.push_str(&redact_line(&self.pending_line));
        }
        redact_diagnostic_with_secrets(&combined, extra_secrets)
    }

    /// Finalize token and URL capture at EOF when the CLI exited without a
    /// trailing newline.
    pub(crate) fn finish(&mut self) {
        if self.mode == AuthFlowMode::SetupToken && self.setup_token.is_none() {
            if let Some(caps) = SETUP_TOKEN_RE.captures(&self.scan_buf) {
                if let Some(m) = caps.get(1) {
                    let tok = m.as_str();
                    if !tok.ends_with('-') {
                        self.setup_token = Some(Zeroizing::new(tok.to_owned()));
                        let scrubbed = ANY_ANTHROPIC_SECRET_RE
                            .replace_all(&self.scan_buf, "[REDACTED]")
                            .into_owned();
                        *self.scan_buf = scrubbed;
                    }
                }
            }
        }
        if self.manual_auth_url.is_none() {
            for m in URL_RE.find_iter(&self.scan_buf) {
                if let Some(valid) = validate_auth_url(m.as_str()) {
                    self.manual_auth_url = Some(valid.url);
                    break;
                }
            }
        }
        self.flush_pending_line();
    }
}

/// Disposable directory holding our `$BROWSER` capture shim (and, for
/// `setupToken`, an isolated temp `CLAUDE_CONFIG_DIR`). Cleaned up on drop.
struct AuthFlowTempSpace {
    _dir: tempfile::TempDir,
    shim_path: PathBuf,
    url_file: PathBuf,
    temp_claude_config_dir: Option<PathBuf>,
}

impl AuthFlowTempSpace {
    fn create(isolated_config_dir: bool) -> Result<Self> {
        let dir = tempfile::Builder::new()
            .prefix("intent-claude-auth-")
            .tempdir()
            .map_err(|e| Error::Internal(format!("create auth flow temp dir failed: {e}")))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700));
        }

        let url_file = dir.path().join("browser-url.txt");
        let shim_path = write_browser_shim(dir.path())?;
        let temp_claude_config_dir = if isolated_config_dir {
            let cfg = dir.path().join("claude-config");
            std::fs::create_dir_all(&cfg).map_err(|e| {
                Error::Internal(format!("create temp CLAUDE_CONFIG_DIR failed: {e}"))
            })?;
            Some(cfg)
        } else {
            None
        };

        Ok(Self {
            _dir: dir,
            shim_path,
            url_file,
            temp_claude_config_dir,
        })
    }

    fn read_captured_url(&self) -> Option<String> {
        let raw = std::fs::read_to_string(&self.url_file).ok()?;
        let line = raw.lines().next()?.trim();
        (!line.is_empty()).then(|| line.to_owned())
    }
}

fn write_browser_shim(dir: &Path) -> Result<PathBuf> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join("browser-shim.sh");
        let script = "#!/bin/sh\nif [ -n \"$INTENT_AUTH_URL_FILE\" ] && [ -n \"$1\" ]; then\n  printf '%s\\n' \"$1\" > \"$INTENT_AUTH_URL_FILE.tmp\" && mv \"$INTENT_AUTH_URL_FILE.tmp\" \"$INTENT_AUTH_URL_FILE\"\nfi\nexit 0\n";
        std::fs::write(&path, script)
            .map_err(|e| Error::Internal(format!("write browser shim failed: {e}")))?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
            .map_err(|e| Error::Internal(format!("chmod browser shim failed: {e}")))?;
        Ok(path)
    }
    #[cfg(windows)]
    {
        let path = dir.join("browser-shim.cmd");
        let script = concat!(
            "@echo off\r\n",
            "setlocal DisableDelayedExpansion\r\n",
            "if \"%INTENT_AUTH_URL_FILE%\"==\"\" exit /b 0\r\n",
            "if \"%~1\"==\"\" exit /b 0\r\n",
            "set \"URL=%~1\"\r\n",
            "set \"OUT=%INTENT_AUTH_URL_FILE%\"\r\n",
            "set \"TMP=%INTENT_AUTH_URL_FILE%.tmp\"\r\n",
            "setlocal EnableDelayedExpansion\r\n",
            ">\"!TMP!\" (echo(!URL!)\r\n",
            "move /y \"!TMP!\" \"!OUT!\" >nul\r\n",
            "exit /b 0\r\n",
        );
        std::fs::write(&path, script)
            .map_err(|e| Error::Internal(format!("write browser shim failed: {e}")))?;
        Ok(path)
    }
}

async fn resolve_claude_binary(
    state: &ProviderAuthFlowState,
) -> std::result::Result<PathBuf, String> {
    #[cfg(test)]
    {
        let cli_override = state.inner.cli_override.lock().unwrap().clone();
        if let Some(path) = cli_override {
            return Ok(path);
        }
    }
    let _ = state;

    if let Ok(Ok(runtime)) = tokio::task::spawn_blocking(|| InstalledCli::Claude.resolve()).await {
        return Ok(runtime.path().to_path_buf());
    }

    if let Some(bundled) = intent_providers::adapter_cli::missing_fallback("claude-code") {
        let home = directories::BaseDirs::new().map(|d| d.home_dir().to_path_buf());
        if let Some(root) = home.as_deref().and_then(crate::bundled_cli::root_in) {
            match crate::bundled_cli::ensure(&root, InstalledCli::Claude, &bundled).await {
                Ok(runtime) => return Ok(runtime.path().to_path_buf()),
                Err(err) => {
                    return Err(format!(
                        "Claude Code CLI is not installed and preparing the bundled CLI failed: {err}"
                    ));
                }
            }
        }
    }

    Err("Claude Code CLI is not installed on this host. Install `claude` and retry.".into())
}

async fn publish_flow_event(services: &Services, snapshot: &AuthFlowSnapshot) {
    crate::publish_event(
        services.event_bus.as_ref(),
        NewEvent {
            workspace_id: WorkspaceId::from_string(String::new()),
            timestamp: now_iso(),
            event_type: PROVIDERS_AUTH_FLOW_CHANGED.to_string(),
            actor: system_actor(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: snapshot.to_json(),
        },
    )
    .await;
}

async fn replay_loopback_callback(port: u16, query: &str) -> Result<bool> {
    let url = format!("http://127.0.0.1:{port}/callback?{query}");
    #[expect(
        clippy::disallowed_methods,
        reason = "desktop-only loopback OAuth callback replay (refused in orchestrator mode)"
    )]
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(CALLBACK_REPLAY_TIMEOUT)
        .no_proxy()
        .build()
        .map_err(|e| Error::Internal(format!("build loopback HTTP client failed: {e}")))?;
    let resp = client.get(&url).send().await.map_err(|_| {
        Error::Internal("could not reach the local Claude callback listener".into())
    })?;
    Ok(resp.status().as_u16() < 400)
}

impl Services {
    /// `providers.authFlow.start` (PROTOCOL §5.62).
    pub(crate) async fn provider_auth_flow_start_impl(&self, params: Value) -> Result<Value> {
        Self::require_administrator("providers.authFlow.start")?;
        self.refuse_in_orchestrator_mode("providers.authFlow.start")?;
        if self.settings_tasks.is_closed() || self.store_tasks.is_closed() {
            return Err(Error::Internal("daemon is shutting down".into()));
        }

        let req = parse_start_request(&params)?;

        // Validate target profile upfront before cancelling any live flow or
        // spawning a CLI process.
        let (target_config_dir, initial_provider_ref) = match (&req.mode, &req.profile_id) {
            (AuthFlowMode::AuthLogin, Some(profile_id)) => {
                let (provider_ref, dir) = self.claude_profile_config_dir(profile_id).await?;
                std::fs::create_dir_all(&dir)
                    .map_err(|e| Error::Internal(format!("create profile folder failed: {e}")))?;
                (Some(dir), Some(provider_ref))
            }
            (AuthFlowMode::AuthLogin, None) => (None, Some("claude-code".to_owned())),
            (AuthFlowMode::SetupToken, Some(profile_id)) => {
                let provider_ref = self.validate_claude_profile_exists(profile_id)?;
                (None, Some(provider_ref))
            }
            (AuthFlowMode::SetupToken, None) => (None, None),
        };

        let generation = NEXT_FLOW_ID.fetch_add(1, Ordering::Relaxed);
        let flow_id = format!("auth-flow-{generation}");
        let cancel_notify = Arc::new(Notify::new());
        let snapshot = AuthFlowSnapshot {
            flow_id: flow_id.clone(),
            provider_id: "claude-code".to_owned(),
            mode: req.mode,
            phase: AuthFlowPhase::Preparing,
            browser_auth_url: None,
            manual_auth_url: None,
            callback_port: None,
            accepts_code: false,
            profile_id: req.profile_id.clone(),
            provider_ref: initial_provider_ref,
            identity: None,
            error: None,
        };

        let state = (*self.provider_auth_flow).clone();
        let submitted_secrets = Arc::new(std::sync::Mutex::new(Vec::new()));
        let previous = {
            let _commit_guard = state.inner.commit_lock.lock().await;
            let mut slot = state.inner.active.lock().await;
            slot.replace(ActiveFlow {
                generation,
                snapshot: snapshot.clone(),
                pty_id: None,
                cancel_notify: cancel_notify.clone(),
                committing_or_committed: false,
                submitted_secrets: submitted_secrets.clone(),
            })
        };

        // Cooperatively cancel any replaced flow and reap its PTY.
        if let Some(prev) = previous {
            prev.cancel_notify.notify_waiters();
            if let Some(pty_id) = prev.pty_id {
                let _ = state.inner.pty_host.kill(pty_id).await;
            }
        }

        publish_flow_event(self, &snapshot).await;

        let services = self.clone();
        let _runner = self.store_tasks.spawn_draining(run_auth_flow(
            services,
            state,
            generation,
            req,
            target_config_dir,
            cancel_notify,
            submitted_secrets,
        ));

        Ok(snapshot.to_json())
    }

    /// `providers.authFlow.status` (PROTOCOL §5.62).
    pub(crate) async fn provider_auth_flow_status_impl(
        &self,
        flow_id: Option<String>,
    ) -> Result<Value> {
        Self::require_administrator("providers.authFlow.status")?;
        let state = (*self.provider_auth_flow).clone();
        let slot = state.inner.active.lock().await;
        let flow = match (slot.as_ref(), flow_id.as_deref()) {
            (Some(active), None) => Some(active.snapshot.to_json()),
            (Some(active), Some(wanted)) if active.snapshot.flow_id == wanted => {
                Some(active.snapshot.to_json())
            }
            _ => None,
        };
        Ok(json!({ "flow": flow }))
    }

    /// `providers.authFlow.submitCode` (PROTOCOL §5.62).
    pub(crate) async fn provider_auth_flow_submit_code_impl(
        &self,
        flow_id: String,
        code: String,
    ) -> Result<Value> {
        Self::require_administrator("providers.authFlow.submitCode")?;
        let parsed = parse_submitted_code(&code)?;
        let state = (*self.provider_auth_flow).clone();

        let (pty_id, callback_port, submitted_secrets) = {
            let slot = state.inner.active.lock().await;
            let Some(active) = slot.as_ref() else {
                return Err(flow_not_waiting(&flow_id));
            };
            if active.snapshot.flow_id != flow_id
                || active.snapshot.phase != AuthFlowPhase::AwaitingBrowser
            {
                return Err(flow_not_waiting(&flow_id));
            }
            let Some(pty_id) = active.pty_id else {
                return Err(flow_not_waiting(&flow_id));
            };
            (
                pty_id,
                active.snapshot.callback_port,
                active.submitted_secrets.clone(),
            )
        };

        let record_secret = |val: &str| {
            let trimmed = val.trim();
            if trimmed.len() >= 3 {
                if let Ok(mut guard) = submitted_secrets.lock() {
                    guard.push(Zeroizing::new(trimmed.to_owned()));
                }
            }
        };

        match parsed {
            SubmittedInput::CallbackUrl {
                query,
                code_hash_state,
            } => {
                record_secret(&query);
                record_secret(&code_hash_state);
                if let Some((c, s)) = code_hash_state.split_once('#') {
                    record_secret(c);
                    record_secret(s);
                }
                if let Some(port) = callback_port {
                    if matches!(replay_loopback_callback(port, &query).await, Ok(true)) {
                        return Ok(json!({ "ok": true, "accepted": true }));
                    }
                }
                let line = Zeroizing::new(format!("{code_hash_state}\r"));
                state.inner.pty_host.write(pty_id, line.as_bytes())?;
            }
            SubmittedInput::RawCode(raw) => {
                record_secret(&raw);
                if let Some((c, s)) = raw.split_once('#') {
                    record_secret(c);
                    record_secret(s);
                }
                let line = Zeroizing::new(format!("{raw}\r"));
                state.inner.pty_host.write(pty_id, line.as_bytes())?;
            }
        }
        Ok(json!({ "ok": true, "accepted": true }))
    }

    /// `providers.authFlow.deliverCallback` (PROTOCOL §5.62).
    pub(crate) async fn provider_auth_flow_deliver_callback_impl(
        &self,
        flow_id: String,
        query: String,
    ) -> Result<Value> {
        Self::require_administrator("providers.authFlow.deliverCallback")?;
        let valid_query = validate_callback_query(&query)?;
        let state = (*self.provider_auth_flow).clone();

        let callback_port = {
            let slot = state.inner.active.lock().await;
            let Some(active) = slot.as_ref() else {
                return Err(flow_not_waiting(&flow_id));
            };
            if active.snapshot.flow_id != flow_id
                || active.snapshot.phase != AuthFlowPhase::AwaitingBrowser
            {
                return Err(flow_not_waiting(&flow_id));
            }
            active.snapshot.callback_port.ok_or_else(|| {
                Error::provider_profile(
                    false,
                    "invalid params: active auth flow does not have a loopback callback port",
                    json!({ "code": "flow-not-waiting" }),
                )
            })?
        };

        let delivered = replay_loopback_callback(callback_port, &valid_query).await?;
        Ok(json!({ "ok": true, "delivered": delivered }))
    }

    /// `providers.authFlow.cancel` (PROTOCOL §5.62).
    pub(crate) async fn provider_auth_flow_cancel_impl(
        &self,
        flow_id: Option<String>,
    ) -> Result<Value> {
        Self::require_administrator("providers.authFlow.cancel")?;
        let state = (*self.provider_auth_flow).clone();

        let cancelled_info = {
            let _commit_guard = state.inner.commit_lock.lock().await;
            let mut slot = state.inner.active.lock().await;
            match slot.as_mut() {
                Some(active)
                    if !active.snapshot.phase.is_terminal()
                        && !active.committing_or_committed
                        && flow_id
                            .as_deref()
                            .is_none_or(|wanted| active.snapshot.flow_id == wanted) =>
                {
                    active.snapshot.phase = AuthFlowPhase::Cancelled;
                    active.snapshot.accepts_code = false;
                    let pty_id = active.pty_id.take();
                    let notify = active.cancel_notify.clone();
                    let snapshot = active.snapshot.clone();
                    Some((pty_id, notify, snapshot))
                }
                _ => None,
            }
        };

        let Some((pty_id, notify, snapshot)) = cancelled_info else {
            return Ok(json!({ "ok": true, "cancelled": false }));
        };

        notify.notify_waiters();
        if let Some(pty_id) = pty_id {
            let _ = state.inner.pty_host.kill(pty_id).await;
        }
        publish_flow_event(self, &snapshot).await;
        Ok(json!({ "ok": true, "cancelled": true }))
    }
}

fn flow_not_waiting(flow_id: &str) -> Error {
    Error::provider_profile(
        false,
        format!("invalid params: auth flow {flow_id:?} is not awaiting sign-in"),
        json!({ "code": "flow-not-waiting" }),
    )
}

async fn update_active_snapshot(
    services: &Services,
    state: &ProviderAuthFlowState,
    generation: u64,
    mutate: impl FnOnce(&mut AuthFlowSnapshot) -> bool,
) -> bool {
    let updated = {
        let mut slot = state.inner.active.lock().await;
        let Some(active) = slot.as_mut() else {
            return false;
        };
        if active.generation != generation || active.snapshot.phase.is_terminal() {
            return false;
        }
        if mutate(&mut active.snapshot) {
            if active.snapshot.phase.is_terminal() {
                active.pty_id = None;
            }
            Some(active.snapshot.clone())
        } else {
            None
        }
    };
    if let Some(snapshot) = updated {
        publish_flow_event(services, &snapshot).await;
        return true;
    }
    false
}

async fn fail_flow(
    services: &Services,
    state: &ProviderAuthFlowState,
    generation: u64,
    code: &str,
    message: impl Into<String>,
    diagnostic: Option<String>,
) {
    let message = message.into();
    let _ = update_active_snapshot(services, state, generation, |s| {
        s.phase = AuthFlowPhase::Failed;
        s.accepts_code = false;
        s.error = Some(AuthFlowError {
            code: code.to_owned(),
            message,
            diagnostic,
        });
        true
    })
    .await;
}

async fn run_auth_flow(
    services: Services,
    state: ProviderAuthFlowState,
    generation: u64,
    req: StartRequest,
    target_config_dir: Option<PathBuf>,
    cancel_notify: Arc<Notify>,
    submitted_secrets: Arc<std::sync::Mutex<Vec<Zeroizing<String>>>>,
) {
    let binary = match resolve_claude_binary(&state).await {
        Ok(bin) => bin,
        Err(message) => {
            fail_flow(
                &services,
                &state,
                generation,
                "cli-unavailable",
                message,
                None,
            )
            .await;
            return;
        }
    };

    let temp_space = match AuthFlowTempSpace::create(req.mode == AuthFlowMode::SetupToken) {
        Ok(ts) => ts,
        Err(err) => {
            fail_flow(
                &services,
                &state,
                generation,
                "auth-failed",
                err.to_string(),
                None,
            )
            .await;
            return;
        }
    };

    let mut args: Vec<String> = match req.mode {
        AuthFlowMode::AuthLogin => {
            let mut a = vec![
                "auth".to_owned(),
                "login".to_owned(),
                "--claudeai".to_owned(),
            ];
            if let Some(ref email) = req.email {
                a.push("--email".to_owned());
                a.push(email.clone());
            }
            if req.sso {
                a.push("--sso".to_owned());
            }
            a
        }
        AuthFlowMode::SetupToken => vec!["setup-token".to_owned()],
    };
    let _ = &mut args;

    let mut spec = SpawnSpec::new(
        format!("provider-auth-flow-{generation}"),
        binary.to_string_lossy().into_owned(),
    );
    spec.args = args;
    spec.size = AUTH_PTY_SIZE;
    spec.scrollback_bytes = 0;
    spec.listed = false;
    spec.env_remove = vec![
        "ANTHROPIC_API_KEY".to_owned(),
        "ANTHROPIC_AUTH_TOKEN".to_owned(),
        "CLAUDE_CODE_OAUTH_TOKEN".to_owned(),
    ];
    spec.env.push((
        "PATH".to_owned(),
        intent_providers::enhanced_path(Some(&binary)),
    ));
    spec.env
        .push(("TERM".to_owned(), "xterm-256color".to_owned()));
    spec.env
        .push(("COLUMNS".to_owned(), AUTH_PTY_SIZE.cols.to_string()));
    spec.env
        .push(("LINES".to_owned(), AUTH_PTY_SIZE.rows.to_string()));
    spec.env.push((
        "BROWSER".to_owned(),
        temp_space.shim_path.to_string_lossy().into_owned(),
    ));
    spec.env.push((
        "INTENT_AUTH_URL_FILE".to_owned(),
        temp_space.url_file.to_string_lossy().into_owned(),
    ));
    if let Some(ref cfg_dir) = target_config_dir {
        spec.env.push((
            "CLAUDE_CONFIG_DIR".to_owned(),
            cfg_dir.to_string_lossy().into_owned(),
        ));
    } else if let Some(ref temp_cfg) = temp_space.temp_claude_config_dir {
        spec.env.push((
            "CLAUDE_CONFIG_DIR".to_owned(),
            temp_cfg.to_string_lossy().into_owned(),
        ));
    } else {
        // PtyHost applies env_remove after env, so only remove when not overriding.
        spec.env_remove.push("CLAUDE_CONFIG_DIR".to_owned());
    }

    let (chunk_tx, mut chunk_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    spec.output_sink = Some(OutputSink::new(move |bytes| {
        let _ = chunk_tx.send(bytes.to_vec());
    }));

    let pty_id = match state.inner.pty_host.spawn(spec) {
        Ok(id) => id,
        Err(err) => {
            fail_flow(
                &services,
                &state,
                generation,
                "cli-unavailable",
                format!("Failed to start Claude Code CLI: {err}"),
                None,
            )
            .await;
            return;
        }
    };

    // Attach pty_id to the active slot; if cancelled while preparing, kill immediately.
    let still_active = {
        let mut slot = state.inner.active.lock().await;
        match slot.as_mut() {
            Some(active)
                if active.generation == generation && !active.snapshot.phase.is_terminal() =>
            {
                active.pty_id = Some(pty_id);
                true
            }
            _ => false,
        }
    };
    if !still_active {
        let _ = state.inner.pty_host.kill(pty_id).await;
        return;
    }

    let mut parser = ClaudeOutputParser::new(req.mode);
    let mut shim_captured = false;
    let deadline = tokio::time::sleep(state.inner.flow_timeout);
    tokio::pin!(deadline);
    let mut shim_tick = tokio::time::interval(SHIM_POLL_INTERVAL);
    shim_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let exit_fut = state
        .inner
        .pty_host
        .wait_exit(pty_id, ExitWait::SCRIPT, None);
    tokio::pin!(exit_fut);

    let mut exit_result = None;
    let mut chunk_rx_open = true;

    loop {
        tokio::select! {
            biased;
            () = cancel_notify.notified() => {
                let _ = state.inner.pty_host.kill(pty_id).await;
                return;
            }
            () = &mut deadline => {
                let _ = state.inner.pty_host.kill(pty_id).await;
                let diag = {
                    let secrets = submitted_secrets.lock().unwrap();
                    parser.redacted_diagnostic_with_secrets(&secrets)
                };
                let _ = update_active_snapshot(&services, &state, generation, |s| {
                    s.phase = AuthFlowPhase::TimedOut;
                    s.accepts_code = false;
                    s.error = Some(AuthFlowError {
                        code: "timed-out".to_owned(),
                        message: "Claude sign-in timed out before completing.".to_owned(),
                        diagnostic: diag,
                    });
                    true
                }).await;
                return;
            }
            maybe_chunk = chunk_rx.recv(), if chunk_rx_open => {
                match maybe_chunk {
                    Some(chunk) => {
                        let delta = parser.push_bytes(&chunk);
                        if delta.snapshot_changed {
                            let manual = parser.manual_auth_url.clone();
                            let accepts = parser.accepts_code;
                            let _ = update_active_snapshot(&services, &state, generation, |s| {
                                let mut changed = false;
                                if s.manual_auth_url.is_none() && manual.is_some() {
                                    s.manual_auth_url = manual;
                                    changed = true;
                                }
                                if accepts && !s.accepts_code {
                                    s.accepts_code = true;
                                    changed = true;
                                }
                                if s.phase == AuthFlowPhase::Preparing
                                    && (s.browser_auth_url.is_some() || s.manual_auth_url.is_some())
                                {
                                    s.phase = AuthFlowPhase::AwaitingBrowser;
                                    changed = true;
                                }
                                changed
                            }).await;
                        }
                        if delta.token_captured && req.mode == AuthFlowMode::SetupToken {
                            break;
                        }
                    }
                    None => {
                        chunk_rx_open = false;
                    }
                }
            }
            _ = shim_tick.tick(), if !shim_captured => {
                if let Some(raw_url) = temp_space.read_captured_url() {
                    shim_captured = true;
                    if let Some(valid) = validate_auth_url(&raw_url) {
                        let _ = update_active_snapshot(&services, &state, generation, |s| {
                            s.browser_auth_url = Some(valid.url);
                            s.callback_port = valid.callback_port;
                            if s.phase == AuthFlowPhase::Preparing {
                                s.phase = AuthFlowPhase::AwaitingBrowser;
                            }
                            true
                        }).await;
                    }
                }
            }
            res = &mut exit_fut => {
                exit_result = Some(res);
                break;
            }
        }
    }

    // Drain any buffered output chunks already queued from OutputSink.
    while let Ok(chunk) = chunk_rx.try_recv() {
        let _ = parser.push_bytes(&chunk);
    }
    parser.finish();

    // Always release the exited/finished PTY session from our private PtyHost.
    let _ = state.inner.pty_host.kill(pty_id).await;

    let captured_token = parser.setup_token.take();
    let redacted_diag = || {
        let secrets = submitted_secrets.lock().unwrap();
        parser.redacted_diagnostic_with_secrets(&secrets)
    };

    match req.mode {
        AuthFlowMode::SetupToken => {
            if let Some(token) = captured_token {
                // Serialize cancellation / replacement starts against persisting
                // the captured setup token so a cancelled flow never writes a
                // profile and an already-persisted profile is never reported as
                // cancelled.
                let commit_guard = state.inner.commit_lock.lock().await;
                let verifying_snapshot = {
                    let mut slot = state.inner.active.lock().await;
                    match slot.as_mut() {
                        Some(active)
                            if active.generation == generation
                                && !active.snapshot.phase.is_terminal() =>
                        {
                            active.committing_or_committed = true;
                            active.pty_id = None;
                            active.snapshot.phase = AuthFlowPhase::Verifying;
                            active.snapshot.accepts_code = false;
                            Some(active.snapshot.clone())
                        }
                        _ => None,
                    }
                };
                let Some(verifying_snapshot) = verifying_snapshot else {
                    return;
                };
                publish_flow_event(&services, &verifying_snapshot).await;

                let saved = services
                    .persist_claude_setup_token_profile(
                        req.profile_id.clone(),
                        req.profile_name.clone(),
                        req.backup,
                        req.remote_compatible,
                        token,
                    )
                    .await;
                match saved {
                    Ok((profile_id, provider_ref)) => {
                        drop(commit_guard);
                        let identity =
                            probe_claude_identity(&services, &state, &provider_ref).await;
                        let _ = update_active_snapshot(&services, &state, generation, |s| {
                            s.phase = AuthFlowPhase::Succeeded;
                            s.profile_id = Some(profile_id);
                            s.provider_ref = Some(provider_ref);
                            s.identity = identity;
                            s.error = None;
                            true
                        })
                        .await;
                    }
                    Err(err) => {
                        fail_flow(
                            &services,
                            &state,
                            generation,
                            "profile-save-failed",
                            format!("Sign-in succeeded, but saving the profile failed: {err}"),
                            None,
                        )
                        .await;
                        drop(commit_guard);
                    }
                }
            } else {
                let code = if parser.subscription_required {
                    "subscription-required"
                } else {
                    "auth-failed"
                };
                let message = if parser.subscription_required {
                    "A paid Claude subscription (Pro, Max, Ultra, Team, or Enterprise) is required for setup tokens."
                } else {
                    "Claude Code exited without producing a setup token."
                };
                fail_flow(
                    &services,
                    &state,
                    generation,
                    code,
                    message,
                    redacted_diag(),
                )
                .await;
            }
        }
        AuthFlowMode::AuthLogin => {
            let exited_ok = matches!(
                exit_result,
                Some(ref tail) if tail.exit.as_ref().is_some_and(|e| e.success)
            );
            if !exited_ok {
                let code = if parser.subscription_required {
                    "subscription-required"
                } else {
                    "auth-failed"
                };
                let message = if parser.subscription_required {
                    "A Claude subscription is required to sign in with this option."
                } else {
                    "Claude sign-in did not complete."
                };
                fail_flow(
                    &services,
                    &state,
                    generation,
                    code,
                    message,
                    redacted_diag(),
                )
                .await;
                return;
            }

            if !update_active_snapshot(&services, &state, generation, |s| {
                s.phase = AuthFlowPhase::Verifying;
                s.accepts_code = false;
                true
            })
            .await
            {
                return;
            }

            let target_ref = req.profile_id.as_ref().map_or_else(
                || "claude-code".to_owned(),
                |id| format!("claude-code@{id}"),
            );
            let identity = probe_claude_identity(&services, &state, &target_ref).await;
            let _ = update_active_snapshot(&services, &state, generation, |s| {
                s.phase = AuthFlowPhase::Succeeded;
                s.provider_ref = Some(target_ref);
                s.identity = identity;
                s.error = None;
                true
            })
            .await;
        }
    }
}

async fn probe_claude_identity(
    services: &Services,
    state: &ProviderAuthFlowState,
    provider_ref: &str,
) -> Option<AuthFlowIdentity> {
    #[cfg(test)]
    if state.inner.skip_post_auth_probe.load(Ordering::SeqCst) {
        return None;
    }
    let _ = state;

    let paths: std::collections::HashMap<String, String> = services
        .effective_settings()
        .providers
        .paths
        .into_iter()
        .collect();
    if provider_ref.contains('@') {
        let overlay = services.resolve_profile_env(provider_ref).await.ok()??;
        let override_path = paths.get("claude-code").cloned();
        let entry =
            crate::provider_auth::profile_auth_status(Arc::new(overlay), true, override_path).await;
        AuthFlowIdentity::from_status_json(&entry)
    } else {
        let result = crate::provider_auth::provider_auth_status(Some("claude-code"), true, &paths)
            .await
            .ok()?;
        let entry = result
            .get("providers")?
            .as_array()?
            .iter()
            .find(|p| p.get("id").and_then(Value::as_str) == Some("claude-code"))?;
        AuthFlowIdentity::from_status_json(entry)
    }
}

#[cfg(test)]
#[path = "claude_auth_flow_tests.rs"]
mod tests;
