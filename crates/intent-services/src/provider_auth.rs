//! Daemon-owned provider auth-status probes (`host.providerAuthStatus`).
//!
//! Centralizes the per-provider "am I logged in?" checks the reference FE
//! orchestrated client-side (`provider-availability.service.ts`) so every
//! client can ask the daemon instead. One probe per provider, mirroring the
//! FE semantics being replaced:
//!
//! - **auggie** — the real `auggie` CLI with its registry `auth_check_args`
//!   (`token print`; exit 0 ⇒ authenticated). The command's output IS the auth
//!   session secret, so it rides the generic exit-code arm where stdout and
//!   stderr are discarded — never captured, logged, or surfaced.
//! - **claude-code** — two-stage (intent-hq/intent#3941): the real `claude`
//!   CLI with its registry `auth_check_args`: an explicit JSON `loggedIn`
//!   boolean is authoritative, regardless of the auth command's exit code,
//!   and skips the adapter; a logged-in report's identity metadata (email /
//!   orgName / subscriptionType) rides the cached verdict and the RPC
//!   response. Only inconclusive CLI outcomes fall back to an
//!   ACP probe via the pinned claude-agent-acp npx adapter. The
//!   fallback can only demote or stay unknown: explicit auth-required error
//!   ⇒ `false`; anything else — including a served model catalog, which the
//!   adapter returns without credentials — ⇒ unknown. Only the CLI probe
//!   can confirm `true` ([`crate::provider_models`]).
//! - **codex** — the real `codex` CLI with `login status` (same exit-code
//!   semantics; the codex-acp adapter is never spawned here).
//! - **opencode** — `opencode models`: non-zero exit ⇒ `false`; `true` iff at
//!   least one `provider/model` line ([`crate::provider_models`]). Without an
//!   installed CLI it runs from the pinned npm package via npx
//!   ([`crate::provider_cli_launch`]), whose free models need no account.
//! - **droid** — ACP probe (initialize + session/new): non-empty model list ⇒
//!   `true`; explicit auth-required error ⇒ `false`; else unknown.
//! - **grok** — `grok models` parsed via
//!   [`intent_providers::parse_grok_models_command_output`] (the exit code is
//!   never trusted).
//! - **cursor** — `cursor-agent models` parsed via
//!   [`intent_providers::cursor::parse_cursor_models_command_output`]: model
//!   rows ⇒ `true`, the explicit "Authentication required" error ⇒ `false`,
//!   else unknown. Covers a stored login and `CURSOR_API_KEY` alike (the
//!   stored login wins when both exist) and, unlike an ACP probe, starts no
//!   chat in the user's Cursor history.
//! - **pi** — ACP probe via the pinned pi-acp npx adapter, gated on the `pi`
//!   CLI being installed: non-empty model list ⇒ `true`; an empty list or an
//!   auth-required error ⇒ `false`; else unknown.
//!
//! Not-installed providers are never probed (`authenticated: null`), except
//! those that run from an npm package through npx (their own pinned package,
//! or Intent's bundled Codex / Claude Code CLI): signed out unless the CLI
//! confirms a sign-in, apart from opencode's readiness probe. The
//! install gate honors `providers.paths` overrides threaded by the transport
//! layer (monorepo#1086 — the settings live above this crate; the discovery
//! surface threads them the same way, monorepo#1065), so a provider reachable
//! only via a valid override is still probed. Probes run in parallel, each
//! bounded by its own timeout. Results are cached per provider for a short
//! TTL with single-flighted probes (the pattern of [`crate::model_catalog`],
//! simplified); `force` bypasses the cache read but still joins any in-flight
//! probe.
//!
//! `intentd doctor` shares [`check_provider_auth_cli`] (the exit-code + JSON/model
//! CLI probe) so the doctor report and the RPC cannot drift. claude-code's
//! ACP fallback lives only here, above that shared helper — no doctor drift
//! is possible because doctor never prints an auth annotation for npx-only
//! providers (`report_provider_availability` skips their auth probe;
//! claude-code's doctor line reports npx availability only).

use std::collections::HashMap;
use std::ffi::OsStr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::OnceCell;

/// Every provider `host.providerAuthStatus` can probe, in response order.
pub(crate) const AUTH_PROBE_PROVIDERS: &[&str] = &[
    "auggie",
    "claude-code",
    "codex",
    "opencode",
    "droid",
    "grok",
    "pi",
    "antigravity",
    "cursor",
    "dsh",
];

/// Timeout for one CLI auth probe (`auth status` / `login status` /
/// `grok models` / `auggie token print`). Matches the doctor's historical 8s
/// budget; opencode uses [`OPENCODE_READY_TIMEOUT`] and the droid/pi ACP
/// probes carry their own budgets in [`crate::provider_models`].
const CLI_AUTH_TIMEOUT: Duration = Duration::from_secs(8);

/// How long one provider's probe outcome is served from cache. Auth state
/// changes rarely (a login/logout in a terminal), so a short TTL keeps
/// repeated status calls from re-spawning CLIs while staying fresh enough
/// for a recheck button (`force: true` bypasses it entirely).
const AUTH_CACHE_TTL: Duration = Duration::from_secs(60);

/// Outcome of one CLI auth probe, shared by `intentd doctor` (which formats
/// every variant distinctly) and the RPC (which folds the last three to
/// `null`/unknown).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CliAuthProbe {
    /// The CLI reported an authenticated state (provider-specific signal).
    Authenticated,
    /// The CLI reported an unauthenticated state (provider-specific signal).
    NotAuthenticated,
    /// The probe ran but produced no auth signal (e.g. missing JSON boolean
    /// or grok: exit 0, no markers, no models).
    StatusUnknown,
    /// The CLI could not be spawned, or ran but failed outright.
    Failed,
    /// The probe hit [`CLI_AUTH_TIMEOUT`].
    TimedOut,
}

impl CliAuthProbe {
    /// The wire mapping for `host.providerAuthStatus`:
    /// `authenticated: true | false | null`.
    pub(crate) fn auth_status(self) -> Option<bool> {
        match self {
            CliAuthProbe::Authenticated => Some(true),
            CliAuthProbe::NotAuthenticated => Some(false),
            CliAuthProbe::StatusUnknown | CliAuthProbe::Failed | CliAuthProbe::TimedOut => None,
        }
    }
}

/// Identity metadata a provider's auth probe can report alongside its
/// verdict (today: claude-code's `auth status` JSON — see
/// [`check_claude_code_auth_cli`]). Each field is whitespace-trimmed; an
/// all-absent identity is never constructed ([`claude_identity`] returns
/// `None` instead), so a stored/wire identity always carries at least one
/// field.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AuthIdentity {
    email: Option<String>,
    org_name: Option<String>,
    subscription_type: Option<String>,
}

impl AuthIdentity {
    fn is_empty(&self) -> bool {
        self.email.is_none() && self.org_name.is_none() && self.subscription_type.is_none()
    }

    /// The wire projection for `host.providerAuthStatus`: an
    /// `identity: { email?, orgName?, subscriptionType? }` object carrying
    /// only the captured fields.
    fn to_json(&self) -> Value {
        let mut object = serde_json::Map::new();
        if let Some(email) = &self.email {
            object.insert("email".into(), Value::String(email.clone()));
        }
        if let Some(org_name) = &self.org_name {
            object.insert("orgName".into(), Value::String(org_name.clone()));
        }
        if let Some(subscription_type) = &self.subscription_type {
            object.insert(
                "subscriptionType".into(),
                Value::String(subscription_type.clone()),
            );
        }
        Value::Object(object)
    }
}

/// One provider's resolved auth outcome: the tri-state `authenticated`
/// verdict plus the optional identity metadata that rides it — through the
/// cache entry and onto the wire entry alike.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct AuthVerdict {
    authenticated: Option<bool>,
    identity: Option<AuthIdentity>,
    /// Optional human-readable status text for the wire entry
    /// (`statusNote`). Cursor only: says the stored login is in use when
    /// `CURSOR_API_KEY` is also set.
    status_note: Option<String>,
}

impl AuthVerdict {
    /// A verdict with no identity metadata — every provider except
    /// claude-code, and claude-code's non-logged-in outcomes.
    fn plain(authenticated: Option<bool>) -> Self {
        Self {
            authenticated,
            identity: None,
            status_note: None,
        }
    }
}

/// Best-effort CLI authentication probe for an installed provider: run its
/// `auth_check_args` with a short timeout. Most providers signal auth via the
/// exit code (0 ⇒ authenticated); Claude's JSON `loggedIn` boolean is trusted
/// instead, with missing/malformed output left unknown. grok's `models` probe
/// exits 0 in both auth states, so its stdout is parsed for explicit auth markers; and
/// opencode's `models` probe requires at least one `provider/model` stdout
/// line beyond exit 0 (credentials may come from `opencode auth login`, env
/// vars, or a project `.env`). Shared by `intentd doctor` and
/// `host.providerAuthStatus` so the two cannot drift.
///
/// The generic (exit-code) arm nulls stdout and stderr — auggie's `token print`
/// probe prints the auth session secret, so its output must never be captured.
///
/// Every arm spawns via [`probe_command`], which prepends the resolved
/// binary's own directory to the child's PATH (monorepo#1863): an
/// nvm-installed CLI's `#!/usr/bin/env node` shebang resolves the sibling
/// `node` even when the daemon's PATH (systemd user unit) carries none. An
/// exit of 127 (command-resolution failure) means the probe could not run at
/// all, so it maps to [`CliAuthProbe::Failed`] — never to
/// [`CliAuthProbe::NotAuthenticated`].
pub async fn check_provider_auth_cli(
    provider_id: &str,
    program: &OsStr,
    auth_check_args: &[&str],
) -> CliAuthProbe {
    check_provider_auth_cli_in(provider_id, program, auth_check_args, None, None).await
}

/// The login-shell credential capture a profile-less launch gap-fills
/// (`intent_acp` `build_command`). The first capture can block on the
/// login shell, so it runs off the async executor; a failure is empty.
async fn captured_credential_env() -> &'static std::collections::BTreeMap<String, String> {
    static EMPTY: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
    tokio::task::spawn_blocking(intent_core::path_utils::login_shell_credential_env)
        .await
        .unwrap_or(&EMPTY)
}

/// Gap-fill `captured` into a probe the way a profile-less launch does:
/// a variable the daemon's own environment sets is never overridden.
/// SECURITY: the values are secrets — never log them.
fn gap_fill_credentials(
    cmd: &mut tokio::process::Command,
    captured: &std::collections::BTreeMap<String, String>,
) {
    for (key, value) in captured {
        if std::env::var_os(key).is_none() {
            cmd.env(key, value);
        }
    }
}

/// [`check_provider_auth_cli`], optionally under a resolved installed
/// context (a named profile): the probe then runs with exactly that
/// context's environment, as its launches do. Without one it runs with the
/// environment a profile-less launch gets: the daemon's own, gap-filled
/// with the captured login-shell credentials.
///
/// `overlay` is a named profile's launch overlay for a provider without an
/// installed context (Grok, Auggie, Cursor): applied over the gap-filled
/// environment, as its launches apply it.
async fn check_provider_auth_cli_in(
    provider_id: &str,
    program: &OsStr,
    auth_check_args: &[&str],
    context: Option<&crate::installed_cli::InstalledContext>,
    overlay: Option<&intent_acp::ProfileEnv>,
) -> CliAuthProbe {
    let captured = if context.is_none() && provider_id != "claude-code" {
        captured_credential_env().await
    } else {
        static EMPTY: std::collections::BTreeMap<String, String> =
            std::collections::BTreeMap::new();
        &EMPTY
    };
    check_provider_auth_cli_with(
        provider_id,
        program,
        auth_check_args,
        context,
        overlay,
        captured,
    )
    .await
}

/// [`check_provider_auth_cli_in`] with the captured credentials given
/// (the test seam). claude-code applies its own allow-listed merge.
async fn check_provider_auth_cli_with(
    provider_id: &str,
    program: &OsStr,
    auth_check_args: &[&str],
    context: Option<&crate::installed_cli::InstalledContext>,
    overlay: Option<&intent_acp::ProfileEnv>,
    captured: &std::collections::BTreeMap<String, String>,
) -> CliAuthProbe {
    let probe_command = |program: &OsStr| {
        let mut cmd = probe_command(program);
        if let Some(context) = context {
            context.apply(&mut cmd);
        } else {
            gap_fill_credentials(&mut cmd, captured);
            if let Some(overlay) = overlay {
                overlay.apply_to_command(&mut cmd);
            }
        }
        cmd
    };
    match provider_id {
        "claude-code" => {
            check_claude_code_auth_cli(program, auth_check_args, context)
                .await
                .probe
        }
        "grok" => {
            let mut cmd = probe_command(program);
            cmd.args(auth_check_args)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null())
                .kill_on_drop(true);
            match tokio::time::timeout(CLI_AUTH_TIMEOUT, cmd.output()).await {
                Ok(Ok(output)) => {
                    let stdout = String::from_utf8_lossy(&output.stdout);
                    let parsed = intent_providers::parse_grok_models_command_output(&stdout);
                    grok_probe_outcome(
                        parsed.authenticated,
                        parsed.models.is_empty(),
                        output.status.success(),
                    )
                }
                Ok(Err(_)) => CliAuthProbe::Failed,
                Err(_) => CliAuthProbe::TimedOut,
            }
        }
        "cursor" => {
            let mut cmd = probe_command(program);
            cmd.args(auth_check_args);
            match crate::cursor_cli::run_cursor_cli(cmd, CLI_AUTH_TIMEOUT).await {
                Some(output) if could_not_run(output.status) => CliAuthProbe::Failed,
                Some(output) => cursor_probe_outcome(
                    &String::from_utf8_lossy(&output.stdout),
                    &String::from_utf8_lossy(&output.stderr),
                    output.status.success(),
                ),
                None => CliAuthProbe::TimedOut,
            }
        }
        "opencode" => {
            let mut cmd = probe_command(program);
            cmd.args(auth_check_args);
            opencode_ready_probe(cmd, OPENCODE_READY_TIMEOUT).await
        }
        _ => {
            let mut cmd = probe_command(program);
            cmd.args(auth_check_args)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .kill_on_drop(true);
            match tokio::time::timeout(CLI_AUTH_TIMEOUT, cmd.status()).await {
                Ok(Ok(status)) if status.success() => CliAuthProbe::Authenticated,
                Ok(Ok(status)) if could_not_run(status) => CliAuthProbe::Failed,
                Ok(Ok(_)) => CliAuthProbe::NotAuthenticated,
                Ok(Err(_)) => CliAuthProbe::Failed,
                Err(_) => CliAuthProbe::TimedOut,
            }
        }
    }
}

/// Run an `opencode models` readiness command: exit 0 with at least one
/// `provider/model` line is ready (the free Zen models need no account).
async fn opencode_ready_probe(mut cmd: tokio::process::Command, timeout: Duration) -> CliAuthProbe {
    // opencode reads project config from its working folder; the daemon's
    // own can be unreadable (`/root`), which fails the probe as signed out.
    cmd.current_dir(crate::provider_cli_launch::neutral_cwd())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    match tokio::time::timeout(timeout, cmd.output()).await {
        Ok(Ok(output)) if could_not_run(output.status) => CliAuthProbe::Failed,
        Ok(Ok(output)) if !output.status.success() => CliAuthProbe::NotAuthenticated,
        Ok(Ok(output)) => {
            if opencode_models_ready(&String::from_utf8_lossy(&output.stdout)) {
                CliAuthProbe::Authenticated
            } else {
                CliAuthProbe::NotAuthenticated
            }
        }
        Ok(Err(_)) => CliAuthProbe::Failed,
        Err(_) => CliAuthProbe::TimedOut,
    }
}

/// Outcome of the claude-code CLI probe: the shared probe verdict plus the
/// identity metadata a logged-in JSON report carries.
struct ClaudeCliStatus {
    probe: CliAuthProbe,
    identity: Option<AuthIdentity>,
}

/// The claude-code arm of [`check_provider_auth_cli`], additionally
/// capturing identity metadata. The parse is strict — only a top-level
/// object with a boolean `loggedIn` counts as machine-readable output — and
/// identity is kept only from a logged-in report: a logged-out report's
/// identity fields are dropped, and inconclusive outcomes never carry
/// identity. The shared wrapper discards the identity so `intentd doctor`
/// keeps its verdict-only view.
async fn check_claude_code_auth_cli(
    program: &OsStr,
    auth_check_args: &[&str],
    context: Option<&crate::installed_cli::InstalledContext>,
) -> ClaudeCliStatus {
    // Services/GUI launches may inherit no shell credentials. Use the same
    // cached shell inputs and provider allow-list as installed Claude launches;
    // inherited values (including empty or non-Unicode ones) still win. The
    // first shell capture can block, so keep it off the async executor. A
    // resolved context (a named profile) already carries those inputs with
    // the profile applied over them, so it replaces this merge entirely.
    let program = program.to_owned();
    let context = context.cloned();
    let Ok(mut cmd) = tokio::task::spawn_blocking(move || {
        let mut cmd = probe_command(&program);
        if let Some(context) = context {
            context.apply(&mut cmd);
            return cmd;
        }
        for (key, value) in intent_core::path_utils::login_shell_credential_env() {
            if intent_providers::installed_cli::InstalledCli::Claude.accepts_env(key)
                && std::env::var_os(key).is_none()
            {
                cmd.env(key, value);
            }
        }
        cmd
    })
    .await
    else {
        return ClaudeCliStatus {
            probe: CliAuthProbe::Failed,
            identity: None,
        };
    };
    cmd.args(auth_check_args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    match tokio::time::timeout(CLI_AUTH_TIMEOUT, cmd.output()).await {
        Ok(Ok(output)) if could_not_run(output.status) || output.status.code().is_none() => {
            ClaudeCliStatus {
                probe: CliAuthProbe::Failed,
                identity: None,
            }
        }
        Ok(Ok(output)) => {
            // Never log the payload: auth status may include account details.
            let parsed = serde_json::from_slice::<Value>(&output.stdout).ok();
            let logged_in = parsed
                .as_ref()
                .and_then(|value| value.get("loggedIn").and_then(Value::as_bool));
            match logged_in {
                Some(true) => ClaudeCliStatus {
                    probe: CliAuthProbe::Authenticated,
                    identity: parsed.as_ref().and_then(claude_identity),
                },
                Some(false) => ClaudeCliStatus {
                    probe: CliAuthProbe::NotAuthenticated,
                    identity: None,
                },
                None if output.status.success() => ClaudeCliStatus {
                    probe: CliAuthProbe::StatusUnknown,
                    identity: None,
                },
                None => ClaudeCliStatus {
                    probe: CliAuthProbe::Failed,
                    identity: None,
                },
            }
        }
        Ok(Err(_)) => ClaudeCliStatus {
            probe: CliAuthProbe::Failed,
            identity: None,
        },
        Err(_) => ClaudeCliStatus {
            probe: CliAuthProbe::TimedOut,
            identity: None,
        },
    }
}

/// Identity fields of a parsed `claude auth status` object — `email`,
/// `orgName`, `subscriptionType`: strings only, whitespace-trimmed, empty
/// values dropped. `None` when no field survives, so an empty identity is
/// never cached or serialized.
fn claude_identity(value: &Value) -> Option<AuthIdentity> {
    let field = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let identity = AuthIdentity {
        email: field("email"),
        org_name: field("orgName"),
        subscription_type: field("subscriptionType"),
    };
    (!identity.is_empty()).then_some(identity)
}

/// Base command for a CLI auth probe: the resolved binary spawned with the
/// enhanced PATH — its own parent directory prepended, then the enriched
/// tool dirs and the inherited PATH ([`intent_providers::enhanced_path`],
/// the same env the provider session / model-catalog probe spawns use). The
/// discovery tiers (intentd#1045) can find a binary in a directory the
/// daemon's PATH does not carry (an nvm versions bin dir under a systemd
/// user unit); spawning with the bare daemon env then fails with exit 127
/// because `#!/usr/bin/env node` cannot resolve the sibling `node`
/// (monorepo#1863).
///
/// A path-shaped `program` (more than one component — e.g. a relative
/// `providers.paths.*` override, which `resolve_auggie_override` accepts as
/// any existing file) is lexically absolutized first (no symlink
/// resolution): `enhanced_path` only prepends the parent dir of an absolute
/// path. A bare name (doctor's fallback when discovery has no resolved
/// path) is passed through untouched — absolutizing it would put the
/// process CWD at the head of the child's PATH.
fn probe_command(program: &OsStr) -> tokio::process::Command {
    let program_path = std::path::Path::new(program);
    let program_path = if program_path.components().count() > 1 {
        std::path::absolute(program_path).unwrap_or_else(|_| program_path.to_path_buf())
    } else {
        program_path.to_path_buf()
    };
    let mut cmd = tokio::process::Command::new(&program_path);
    // Run every CLI/npx auth probe from a readable neutral folder, never the
    // daemon's own cwd (which can be `/root` under a system service or a
    // workspace whose `package.json` trips `npx`'s local tree scan).
    cmd.current_dir(crate::provider_cli_launch::neutral_cwd())
        .env("PATH", intent_providers::enhanced_path(Some(&program_path)));
    cmd
}

/// Whether an exit status is the shell/loader command-resolution failure
/// code (127 — e.g. `env: 'node': No such file or directory` from a
/// Node-shebang CLI). Such a probe never ran the CLI's auth check, so it
/// carries no auth verdict.
fn could_not_run(status: std::process::ExitStatus) -> bool {
    status.code() == Some(127)
}

/// Map a parsed `grok models` run to a probe outcome. Explicit markers win;
/// with no marker, a non-empty model list means the CLI is serving models
/// (authenticated); no markers and no models distinguishes a probe that ran
/// but said nothing (exit 0) from one that failed outright.
fn grok_probe_outcome(
    marker: Option<bool>,
    models_empty: bool,
    exit_success: bool,
) -> CliAuthProbe {
    match (marker, models_empty) {
        (Some(false), _) => CliAuthProbe::NotAuthenticated,
        (Some(true), _) | (None, false) => CliAuthProbe::Authenticated,
        (None, true) if exit_success => CliAuthProbe::StatusUnknown,
        (None, true) => CliAuthProbe::Failed,
    }
}

/// Map one `cursor-agent models` run to a probe outcome. Never log the
/// output: it lists the account's models.
fn cursor_probe_outcome(stdout: &str, stderr: &str, exit_success: bool) -> CliAuthProbe {
    let parsed =
        intent_providers::cursor::parse_cursor_models_command_output(stdout, stderr, exit_success);
    match parsed.authenticated {
        Some(true) => CliAuthProbe::Authenticated,
        Some(false) => CliAuthProbe::NotAuthenticated,
        None if exit_success => CliAuthProbe::StatusUnknown,
        None => CliAuthProbe::Failed,
    }
}

/// Signed-in Cursor status text when both credentials exist.
pub(crate) const CURSOR_STORED_LOGIN_IN_USE_NOTE: &str =
    "Using the stored Cursor login. CURSOR_API_KEY is also set; Cursor uses the stored login while it exists.";

/// The Cursor `statusNote` for a signed-in account: when `CURSOR_API_KEY`
/// reaches the CLI (daemon env or captured login-shell env) and `cursor-agent
/// status --format json` reports a stored access token, say the stored login
/// is in use. Any probe failure omits the note.
async fn cursor_stored_login_note(
    program: &OsStr,
    overlay: Option<&intent_acp::ProfileEnv>,
) -> Option<String> {
    let captured = captured_credential_env().await;
    // The key the probe actually sees: the overlay's set or unset wins over
    // the daemon's and the login shell's.
    let overlay_key = overlay.and_then(|o| {
        o.entries()
            .filter(|(k, _)| k.eq_ignore_ascii_case("CURSOR_API_KEY"))
            .last()
            .map(|(_, v)| v.is_some_and(|v| !v.is_empty()))
    });
    let key_present = overlay_key.unwrap_or_else(|| {
        std::env::var_os("CURSOR_API_KEY").is_some_and(|v| !v.is_empty())
            || captured
                .get("CURSOR_API_KEY")
                .is_some_and(|v| !v.is_empty())
    });
    if !key_present {
        return None;
    }
    let mut cmd = probe_command(program);
    gap_fill_credentials(&mut cmd, captured);
    if let Some(overlay) = overlay {
        overlay.apply_to_command(&mut cmd);
    }
    cmd.args(["status", "--format", "json"]);
    let output = crate::cursor_cli::run_cursor_cli(cmd, CLI_AUTH_TIMEOUT).await?;
    cursor_status_note(true, &String::from_utf8_lossy(&output.stdout))
}

/// Pure seam for [`cursor_stored_login_note`]: a note only when the key is
/// present and the status JSON reports a stored access token. Never log the
/// payload (it carries the account email).
fn cursor_status_note(key_present: bool, status_json: &str) -> Option<String> {
    let stored = serde_json::from_str::<Value>(&intent_core::ansi::strip_ansi(status_json))
        .ok()?
        .get("hasAccessToken")
        .and_then(Value::as_bool)?;
    (key_present && stored).then(|| CURSOR_STORED_LOGIN_IN_USE_NOTE.to_string())
}

/// Timeout for the opencode readiness probe (`opencode models` can be slower
/// than a simple auth-file read; parity with the FE's 10s budget).
const OPENCODE_READY_TIMEOUT: Duration = Duration::from_secs(10);

/// Whether `opencode models` stdout carries at least one `provider/model`
/// line (parity with the FE `checkOpenCodeReady` line test).
fn opencode_models_ready(stdout: &str) -> bool {
    stdout.lines().any(|line| {
        let trimmed = line.trim();
        !trimmed.is_empty() && trimmed.contains('/') && !trimmed.starts_with('#')
    })
}

/// Run one provider's auth probe. The caller has already gated on the
/// provider being installed (`program` is its resolved binary; pi passes the
/// resolved `pi` CLI purely as the install gate — its probe runs the pinned
/// npx adapter). CLI-probed providers (auggie, codex, opencode, grok) share
/// [`check_provider_auth_cli`] with `intentd doctor`; claude-code runs the
/// identity-capturing [`check_claude_code_auth_cli`] variant of that same
/// probe, then [`claude_code_auth_verdict`] decides whether the ACP fallback
/// probe is consulted. Only claude-code can attach identity metadata today.
///
/// `override_path` is the raw `providers.paths` value for the provider's
/// [`override_key`]. `program` (the install-gate binary from
/// [`resolve_probe_binary`]) already reflects it where it applies; the
/// Claude ACP fallback always uses the pinned adapter and canonical installed
/// CLI. Legacy adapter overrides are rejected on the fallback path, just as
/// they are for persistent sessions and one-shot launches.
async fn probe_provider(
    provider_id: &'static str,
    program: std::ffi::OsString,
    override_path: Option<&str>,
    profile: Option<Arc<intent_acp::ProfileEnv>>,
) -> AuthVerdict {
    // A named profile probes exactly what its launches run: the installed
    // CLI under the profile's resolved context. Default keeps today's path.
    let context = match (
        &profile,
        intent_providers::installed_cli::InstalledCli::for_provider(provider_id),
    ) {
        (Some(profile), Some(cli)) => {
            match crate::installed_cli::InstalledContext::discover_or_bundled(
                cli,
                Some(profile.clone()),
                false,
            )
            .await
            {
                Ok(context) => Some(context),
                Err(_) => return AuthVerdict::default(),
            }
        }
        (Some(_), None) | (None, _) => None,
    };
    // A named profile of a provider without an installed context probes
    // with the overlay its launches run with (its API key home included).
    let overlay = match (&profile, &context) {
        (Some(profile), None) => Some(crate::agent_manager::local_launch_overlay(profile)),
        _ => None,
    };
    let program = context
        .as_ref()
        .map_or(program, |c| c.runtime.path().as_os_str().to_owned());
    match provider_id {
        "cursor" => {
            let args = intent_providers::find_provider(provider_id)
                .and_then(|cfg| cfg.auth_check_args)
                .unwrap_or_default();
            let authenticated =
                check_provider_auth_cli_in(provider_id, &program, args, None, overlay.as_ref())
                    .await
                    .auth_status();
            // A key profile never uses the stored login, so the note that
            // the stored login wins applies to the Default only.
            // A profile on the memory credential store never uses the stored
            // login; anything else (an overridden Default too) still can.
            let memory_store = overlay.as_ref().is_some_and(|o| {
                o.entries().any(|(k, v)| {
                    k == intent_providers::CURSOR_CREDENTIAL_STORE_ENV && v == Some("memory")
                })
            });
            let status_note = if authenticated == Some(true) && !memory_store {
                cursor_stored_login_note(&program, overlay.as_ref()).await
            } else {
                None
            };
            AuthVerdict {
                authenticated,
                identity: None,
                status_note,
            }
        }
        // The adapter signs a Codex API key profile in at launch, so a
        // `login status` before the first launch says nothing about the key.
        "codex"
            if context.as_ref().is_some_and(
                crate::installed_cli::InstalledContext::signs_in_with_codex_api_key,
            ) =>
        {
            AuthVerdict::plain(Some(true))
        }
        "auggie" | "codex" | "opencode" | "grok" => {
            let args = intent_providers::find_provider(provider_id)
                .and_then(|cfg| cfg.auth_check_args)
                .unwrap_or_default();
            if args.is_empty() {
                return AuthVerdict::default();
            }
            AuthVerdict::plain(
                check_provider_auth_cli_in(
                    provider_id,
                    &program,
                    args,
                    context.as_ref(),
                    overlay.as_ref(),
                )
                .await
                .auth_status(),
            )
        }
        "claude-code" => {
            let args = intent_providers::find_provider(provider_id)
                .and_then(|cfg| cfg.auth_check_args)
                .unwrap_or_default();
            if args.is_empty() {
                return AuthVerdict::default();
            }
            let status = check_claude_code_auth_cli(&program, args, context.as_ref()).await;
            let authenticated = claude_code_auth_verdict(status.probe, move || {
                let adapter_override =
                    intent_providers::find_provider(provider_id).and_then(|cfg| {
                        intent_providers::resolve_npx_only_override(cfg, override_path)
                    });
                crate::provider_models::probe_claude_code_auth(adapter_override, profile)
            })
            .await;
            AuthVerdict {
                authenticated,
                identity: status.identity,
                status_note: None,
            }
        }
        "droid" => AuthVerdict::plain(
            crate::provider_models::probe_droid_auth(program.into(), profile.clone()).await,
        ),
        "pi" => AuthVerdict::plain(crate::provider_models::probe_pi_auth().await),
        "antigravity" => AuthVerdict::plain(
            crate::provider_models::probe_antigravity_auth_for(program.into(), overlay).await,
        ),
        // DSH has no ACP sign-in; its `deepseek-official` route needs a
        // DeepSeek API key (a key profile's overlay carries it). Presence
        // check only — no DSH process starts.
        "dsh" => {
            let env = crate::dsh_cli::launch_env(overlay.as_ref());
            AuthVerdict::plain(Some(
                tokio::task::spawn_blocking(move || crate::dsh_cli::api_key_known_in(&env))
                    .await
                    .unwrap_or(false),
            ))
        }
        _ => AuthVerdict::default(),
    }
}

/// Two-stage claude-code auth verdict (intent-hq/intent#3941). An explicit
/// `loggedIn` boolean from `claude auth status` is trusted as-is, without
/// spawning the adapter. Unlike the original #3941 fallback, a reported
/// logout is not hidden to accommodate suspected CLI false negatives; the
/// explicit live provider test can establish working authentication instead.
/// Only inconclusive outcomes (`StatusUnknown` / `Failed` / `TimedOut`) consult
/// `acp_fallback` — [`crate::provider_models::probe_claude_code_auth`], the
/// pinned claude-agent-acp adapter probe. The fallback can only demote to
/// `Some(false)` (the adapter's explicit auth-required error) or stay
/// unknown — never confirm `Some(true)`, because the adapter serves its
/// model catalog without credentials and there is no cheap auth-exercising
/// handshake step. The fallback is injected so the mapping is unit-testable
/// without spawning real CLIs.
async fn claude_code_auth_verdict<F, Fut>(cli: CliAuthProbe, acp_fallback: F) -> Option<bool>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Option<bool>>,
{
    match cli {
        CliAuthProbe::Authenticated => Some(true),
        CliAuthProbe::NotAuthenticated => Some(false),
        CliAuthProbe::StatusUnknown | CliAuthProbe::Failed | CliAuthProbe::TimedOut => {
            acp_fallback().await
        }
    }
}

/// The `providers.paths` key a probe provider's install gate reads: the
/// provider that OWNS its primary binary
/// ([`intent_providers::ProviderConfig::primary_binary_provider_id`]),
/// matching spawn resolution. Today every probe-able provider owns its own
/// primary (only unsloth remaps, and unsloth is not probe-able).
fn override_key(provider_id: &'static str) -> &'static str {
    intent_providers::find_provider(provider_id).map_or(
        provider_id,
        intent_providers::ProviderConfig::primary_binary_provider_id,
    )
}

/// checkAuggie-parity validation for auggie's threaded override
/// (`context.auggiePath` → `providers.paths.auggie`, applied under the
/// `auggie` key by the transport layer): trimmed and an existing file or
/// symlink — the same acceptance as the transport's `resolve_auggie_path`,
/// not `find_provider_binary`'s absolute+executable explicit tier. An invalid
/// value falls through to canonical discovery.
fn resolve_auggie_override(path: &str) -> Option<std::path::PathBuf> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return None;
    }
    let p = std::path::PathBuf::from(trimmed);
    (p.is_file() || p.is_symlink()).then_some(p)
}

/// Resolve a probe-able provider's install gate: the binary the probe needs
/// on the daemon host, or `None` when the provider is not installed (never
/// probed). claude-code gates on the real `claude` CLI (auth is owned by the
/// CLI, not the npx adapter); codex gates on the real `codex` CLI (not
/// codex-acp); pi gates on the `pi` CLI even though its probe runs the pinned
/// npx adapter.
///
/// `override_path` is the raw `providers.paths` value for the provider's
/// [`override_key`], applied as `find_provider_binary`'s explicit-path tier
/// (monorepo#1086) — but only when the gate command IS the registry primary
/// command the key describes. The special-case gates (claude-code, codex, pi)
/// probe a binary that is not their registry primary (`claude-agent-acp`,
/// `codex-acp`, `pi-acp`), so an adapter override must not shadow or stand in
/// for the real CLI there; those gates ignore the override for the CLI check.
/// Claude also rejects legacy adapter overrides in its ACP fallback. A valid applied
/// override wins (and is what the probe spawns — pi never gets here); an
/// invalid one warns and falls through to the auto-detection tiers. auggie's
/// override is validated with checkAuggie
/// parity instead ([`resolve_auggie_override`]), falling through to
/// [`crate::auggie_discovery::find_auggie`].
fn resolve_probe_binary(
    provider_id: &str,
    override_path: Option<&str>,
) -> Option<std::ffi::OsString> {
    let command = match provider_id {
        "auggie" => {
            if let Some(p) = override_path.and_then(resolve_auggie_override) {
                return Some(p.into_os_string());
            }
            return crate::auggie_discovery::find_auggie().map(std::path::PathBuf::into_os_string);
        }
        "claude-code" => "claude",
        "codex" => "codex",
        "opencode" => "opencode",
        "droid" => "droid",
        "grok" => "grok",
        "pi" => "pi",
        "antigravity" => intent_providers::antigravity::COMMAND,
        "cursor" => intent_providers::cursor::CURSOR_COMMAND,
        "dsh" => intent_providers::dsh::COMMAND,
        _ => return None,
    };
    let override_applies =
        intent_providers::find_provider(provider_id).is_some_and(|cfg| cfg.command == command);
    intent_providers::find_provider_binary(
        provider_id,
        command,
        override_path.filter(|_| override_applies),
    )
    .map(std::path::PathBuf::into_os_string)
}

/// Per-provider auth-status cache: last outcome + fetch instant, plus a
/// single-flight slot so concurrent status calls share one probe. In-memory
/// only — a daemon restart re-probes.
struct AuthStatusCache {
    entries: Mutex<HashMap<String, (Instant, AuthVerdict)>>,
    inflight: Mutex<HashMap<String, Arc<OnceCell<AuthVerdict>>>>,
    /// Per-provider runtime-demotion counter ([`AuthStatusCache::demote`]).
    /// A probe captures the counter when it starts and its store is dropped
    /// if a demotion landed in between ([`AuthStatusCache::store_probe`]),
    /// so an already-in-flight probe's older verdict cannot overwrite the
    /// authoritative runtime auth failure (PR #1650 review).
    demotions: Mutex<HashMap<String, u64>>,
}

impl AuthStatusCache {
    fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            demotions: Mutex::new(HashMap::new()),
        }
    }

    fn fresh(&self, provider_id: &str) -> Option<AuthVerdict> {
        self.fresh_entry(provider_id).map(|(_, verdict)| verdict)
    }

    /// [`AuthStatusCache::fresh`] with the instant the verdict was stored.
    fn fresh_entry(&self, provider_id: &str) -> Option<(Instant, AuthVerdict)> {
        let entries = self.entries.lock().expect("auth cache poisoned");
        let (at, verdict) = entries.get(provider_id)?;
        (at.elapsed() < AUTH_CACHE_TTL).then(|| (*at, verdict.clone()))
    }

    fn store(&self, provider_id: &str, verdict: AuthVerdict) {
        self.entries
            .lock()
            .expect("auth cache poisoned")
            .insert(provider_id.to_owned(), (Instant::now(), verdict));
    }

    /// The provider's current demotion counter — captured by a probe before
    /// it runs so [`AuthStatusCache::store_probe`] can detect a concurrent
    /// runtime demotion.
    fn demotion_epoch(&self, provider_id: &str) -> u64 {
        self.demotions
            .lock()
            .expect("auth demotions poisoned")
            .get(provider_id)
            .copied()
            .unwrap_or(0)
    }

    /// Store a probe outcome under `cache_key` UNLESS a runtime
    /// demotion/promotion landed on `epoch_key` since `epoch` was captured:
    /// the runtime observed an authoritative outcome from the provider's
    /// adapter, which supersedes a probe that started earlier. When
    /// `cache_key != epoch_key` (a fallback `#npx` probe) and the epoch is
    /// unchanged, any stale entry under `epoch_key` is removed atomically
    /// under the same lock so a pre-login demotion cannot shadow the fresh
    /// fallback verdict.
    ///
    /// The demotions lock is held across the store so a demotion cannot slip
    /// between the check and the write (lock order: demotions → entries, same
    /// as [`AuthStatusCache::demote`]).
    ///
    /// Returns the verdict callers must serve: the stored probe outcome, or —
    /// when superseded — the authoritative cached verdict that displaced it,
    /// so joined `providerAuthStatus` responses never expose a stale verdict
    /// (or identity metadata) that a mid-flight demotion just cleared.
    fn store_probe_for(
        &self,
        cache_key: &str,
        epoch_key: &str,
        verdict: AuthVerdict,
        epoch: u64,
    ) -> AuthVerdict {
        let demotions = self.demotions.lock().expect("auth demotions poisoned");
        if demotions.get(epoch_key).copied().unwrap_or(0) != epoch {
            tracing::debug!(
                provider = epoch_key,
                cache_key,
                "auth probe outcome discarded — an authoritative runtime verdict superseded it"
            );
            return self.fresh(epoch_key).unwrap_or_default();
        }
        let mut entries = self.entries.lock().expect("auth cache poisoned");
        if cache_key != epoch_key {
            entries.remove(epoch_key);
        }
        entries.insert(cache_key.to_owned(), (Instant::now(), verdict.clone()));
        verdict
    }

    #[cfg(test)]
    fn store_probe(&self, provider_id: &str, verdict: AuthVerdict, epoch: u64) -> AuthVerdict {
        self.store_probe_for(provider_id, provider_id, verdict, epoch)
    }

    /// Harden the provider's verdict to `Some(false)` after an authoritative
    /// runtime auth failure and bump the demotion counter so any probe
    /// already in flight discards its (older) outcome instead of overwriting
    /// this one. Any cached identity is cleared — the runtime auth failure
    /// invalidates probe-time identity metadata. Lock order: demotions →
    /// entries (see [`AuthStatusCache::store_probe`]).
    fn demote(&self, provider_id: &str) {
        let mut demotions = self.demotions.lock().expect("auth demotions poisoned");
        *demotions.entry(provider_id.to_owned()).or_insert(0) += 1;
        self.store(provider_id, AuthVerdict::plain(Some(false)));
    }

    /// Harden the provider's verdict to `Some(true)` after the runtime
    /// observed an authoritative end-to-end success (a live test prompt
    /// answered). Bumps the same counter as [`AuthStatusCache::demote`] so a
    /// probe already in flight discards its (older) outcome instead of
    /// overwriting this one; lock order: demotions → entries. Cached identity
    /// is preserved on the refreshed entry only while the entry is still
    /// *fresh* — a test-prompt success proves the same session still works but
    /// reports no identity of its own, and an expired entry's identity may
    /// belong to a previous account (CLI account switch), so it is never
    /// revived past the TTL.
    fn promote(&self, provider_id: &str) {
        let mut demotions = self.demotions.lock().expect("auth demotions poisoned");
        *demotions.entry(provider_id.to_owned()).or_insert(0) += 1;
        let prior = self.fresh(provider_id);
        self.store(
            provider_id,
            AuthVerdict {
                authenticated: Some(true),
                identity: prior.as_ref().and_then(|verdict| verdict.identity.clone()),
                status_note: prior.and_then(|verdict| verdict.status_note),
            },
        );
    }

    fn join_inflight(&self, provider_id: &str) -> Arc<OnceCell<AuthVerdict>> {
        self.inflight
            .lock()
            .expect("auth inflight poisoned")
            .entry(provider_id.to_owned())
            .or_default()
            .clone()
    }

    fn finish_inflight(&self, provider_id: &str, cell: &Arc<OnceCell<AuthVerdict>>) {
        let mut inflight = self.inflight.lock().expect("auth inflight poisoned");
        if inflight
            .get(provider_id)
            .is_some_and(|cur| Arc::ptr_eq(cur, cell))
        {
            inflight.remove(provider_id);
        }
    }
}

/// The process-wide auth-status cache.
fn cache() -> &'static AuthStatusCache {
    static CACHE: OnceLock<AuthStatusCache> = OnceLock::new();
    CACHE.get_or_init(AuthStatusCache::new)
}

/// Resolve the cache key a (possibly alias/legacy) provider id gates and
/// demotes under: persisted legacy default aliases (`default` / `acp` /
/// `augment`) and unknown ids spawn the catalog fallback provider
/// ([`intent_providers::provider_config`]), so the verdict must be keyed by
/// the id that actually runs, not the persisted alias — otherwise an
/// alias-backed demotion is a no-op and alias-backed creates stay permissive
/// (PR #1650 review). Known catalog ids map to themselves.
///
/// A named profile reference has no base-keyed verdict (`None`): its verdict
/// lives under [`profile_auth_cache_key`], so a profile's outcome never
/// demotes, promotes or stands in for the base's Default configuration, and
/// vice versa (PROTOCOL §5.54).
fn auth_cache_key(provider_id: &str) -> Option<&'static str> {
    if crate::provider_profiles::is_qualified_ref(provider_id) {
        return None;
    }
    Some(intent_providers::provider_config(provider_id).id)
}

/// Whether `provider_id` is a base provider whose Default configuration can
/// carry saved environment overrides (PROTOCOL §5.54), so its auth status
/// and test prompt run through the services layer with that overlay.
#[must_use]
pub fn supports_default_overrides(provider_id: &str) -> bool {
    crate::provider_profiles::is_default_config_ref(provider_id)
}

/// Read-only view of one provider's *fresh* cached auth verdict:
/// `Some(false)` only when a still-fresh cache entry holds an explicit
/// not-authenticated probe outcome; `Some(true)` for a fresh authenticated
/// outcome; `None` when the cache entry is absent, expired, or holds an
/// inconclusive (unknown) outcome. Never triggers a probe — callers gating
/// on it (the agent create/delegate auth gate in [`crate::agent_ops`]) must
/// stay permissive on `None`. Legacy alias ids resolve to the catalog
/// fallback provider's verdict ([`auth_cache_key`]) — the provider an
/// alias-backed create would actually spawn. Identity metadata never
/// influences the gate — it is wire-only enrichment.
pub(crate) fn cached_auth_verdict(provider_id: &str) -> Option<bool> {
    cache()
        .fresh(auth_cache_key(provider_id)?)
        .and_then(|verdict| verdict.authenticated)
}

/// The shared "provider is not authenticated" message body: names the
/// provider and the catalog login remedy ([`intent_providers::login_command`]);
/// for claude-code it also spells out the desktop-app caveat — a Claude
/// desktop-app sign-in does not carry over to the CLI credential chain
/// (intent-hq/intent#3941). Used by both the create/delegate gate in
/// [`crate::agent_ops`] and the runtime session/prompt auth-failure mapping
/// so the two surfaces stay word-for-word consistent.
pub(crate) fn not_authenticated_message(provider_id: &str) -> String {
    let display = intent_providers::provider_config(provider_id).display_name;
    let login_cmd =
        intent_providers::login_command(intent_providers::base_provider_id(provider_id));
    let caveat = match intent_providers::base_provider_id(provider_id) {
        "claude-code" => {
            " Note: signing into the Claude desktop app does not carry over to the CLI — run \
             \"claude\" in a terminal, then \"/login\"."
        }
        "cursor" => CURSOR_CREDENTIALS_NOTE,
        "dsh" => crate::dsh_cli::DSH_CREDENTIALS_NOTE,
        _ => "",
    };
    format!(
        "provider \"{provider_id}\" ({display}) is not authenticated — run \
         \"{login_cmd}\" in a terminal, then retry.{caveat}"
    )
}

/// How Cursor picks credentials, appended to its not-authenticated message:
/// `cursor-agent` also accepts `CURSOR_API_KEY`, but a stored login wins
/// over the key when both exist.
pub(crate) const CURSOR_CREDENTIALS_NOTE: &str =
    " Cursor also accepts a CURSOR_API_KEY in the daemon's environment; when both exist, \
     the stored \"cursor-agent login\" wins over the key.";

/// Demote one provider's cached auth verdict to a hard `false` after the
/// runtime observed an authoritative auth-required error from its adapter
/// (session/new / session/load / session/prompt). This makes the
/// create/delegate gate in [`crate::agent_ops`] reject follow-up spawns for
/// the cache TTL instead of letting each one die on its first turn. Legacy
/// alias ids demote the catalog fallback provider they actually spawn
/// ([`auth_cache_key`]). The demotion also supersedes any probe already in
/// flight ([`AuthStatusCache::demote`]) so a stale probe outcome cannot
/// overwrite this authoritative `false`, and clears any cached identity
/// metadata with it.
pub(crate) fn demote_auth_verdict(provider_id: &str) {
    if let Some(key) = auth_cache_key(provider_id) {
        cache().demote(key);
    }
}

/// Promote one provider's cached auth verdict to a hard `true` after the
/// runtime observed an authoritative end-to-end success — a live test prompt
/// (`host.providerTestPrompt`) got a real answer from the adapter, which is
/// stronger evidence than any local probe. Legacy alias ids promote the
/// catalog fallback provider they actually spawn ([`auth_cache_key`]), and
/// the promotion supersedes any probe already in flight
/// ([`AuthStatusCache::promote`]) so a stale probe outcome cannot overwrite
/// this authoritative `true`. Cached identity metadata is preserved on the
/// refreshed entry.
pub(crate) fn promote_auth_verdict(provider_id: &str) {
    if let Some(key) = auth_cache_key(provider_id) {
        cache().promote(key);
    }
}

/// Test seam: plant a verdict in the process-wide auth cache so gate tests
/// are deterministic without spawning probes. Seed `None` to restore the
/// permissive cached-unknown state.
#[cfg(any(test, feature = "test-hooks"))]
pub fn seed_auth_verdict_for_tests(provider_id: &'static str, value: Option<bool>) {
    cache().store(provider_id, AuthVerdict::plain(value));
}

/// Whether an ACP failure is the provider refusing to work until it is
/// signed in: the same classification a local session's runtime auth
/// failure uses.
#[must_use]
pub fn is_auth_required(error: &intent_acp::AcpError) -> bool {
    crate::agent_session::is_acp_auth_required(error)
}

/// A provider's default account (the machine's own environment, no
/// profile), as its sign-in probe last reported it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DefaultSignIn {
    /// `Some(true)` signed in, `Some(false)` signed out, `None` when the
    /// provider has no probe, is not installed or the probe was
    /// inconclusive.
    pub signed_in: Option<bool>,
    /// When the verdict was observed; `None` when it was not cached.
    pub probed_at: Option<Instant>,
}

/// The default account's sign-in for `provider_id`, from the same cached,
/// single-flighted probe as `host.providerAuthStatus` (probed again once
/// its cache entry is older than the TTL). `override_path` is the
/// provider's `providers.paths` entry, as a launch resolves it. A provider
/// without a probe is unknown.
pub async fn default_sign_in(provider_id: &str, override_path: Option<String>) -> DefaultSignIn {
    let Some(id) = AUTH_PROBE_PROVIDERS
        .iter()
        .copied()
        .find(|id| *id == provider_id)
    else {
        return DefaultSignIn::default();
    };
    let verdict = resolve_auth_status(id, false, override_path).await;
    let sign_in = match cache().fresh_entry(id) {
        Some((at, cached)) => DefaultSignIn {
            signed_in: cached.authenticated,
            probed_at: Some(at),
        },
        None => DefaultSignIn {
            signed_in: verdict.authenticated,
            probed_at: None,
        },
    };
    default_account_sign_in(id, sign_in)
}

/// Providers whose sign-in probe runs an ACP adapter without the
/// login-shell credentials a profile-less launch gap-fills, so a daemon
/// started outside a login shell can see a signed-out account that its
/// launches would find signed in.
const PROBES_WITHOUT_LAUNCH_ENV: &[&str] = &["droid", "pi", "antigravity"];

/// What a probe says about the default account a launch uses: a signed-out
/// verdict from a probe without the launch's environment is only `unknown`,
/// so placement does not skip a machine on it.
fn default_account_sign_in(provider_id: &str, mut sign_in: DefaultSignIn) -> DefaultSignIn {
    if PROBES_WITHOUT_LAUNCH_ENV.contains(&provider_id) && sign_in.signed_in == Some(false) {
        sign_in.signed_in = None;
    }
    sign_in
}

/// Test seam: make one provider's cached verdict `by` older, so a test
/// can step past the TTL without waiting.
#[cfg(all(test, unix))]
fn age_cached_verdict_for_tests(provider_id: &str, by: Duration) {
    let mut entries = cache().entries.lock().expect("auth cache poisoned");
    if let Some((at, _)) = entries.get_mut(provider_id) {
        *at = at.checked_sub(by).expect("instant in range");
    }
}

/// Resolve one provider's auth status through the cache: non-forced reads
/// within TTL serve the cached outcome without touching the filesystem;
/// otherwise the binary is resolved and the probe runs single-flighted
/// (concurrent callers — forced or not — share the in-flight result).
/// Not-installed providers short-circuit to `None` without probing, or run
/// the bundled-CLI / npx probe ([`fallback_probe`]) cached under its own key,
/// so an install is picked up immediately; an uninstall — or an
/// `override_path` change to an already-cached provider — within the
/// TTL serves the stale cached value until expiry (accepted — the next
/// expired or forced read reports `None`).
async fn resolve_auth_status(
    provider_id: &'static str,
    force: bool,
    override_path: Option<String>,
) -> AuthVerdict {
    if !force {
        if let Some(cached) = cache().fresh(provider_id) {
            return cached;
        }
    }
    let Some(program) = resolve_probe_binary(provider_id, override_path.as_deref()) else {
        let Some(probe) = fallback_probe(provider_id) else {
            return AuthVerdict::default();
        };
        let key = npx_cache_key(provider_id);
        if !force {
            if let Some(cached) = cache().fresh(&key) {
                return cached;
            }
        }
        return resolve_cached_for(&key, provider_id, probe).await;
    };
    resolve_cached(provider_id, async {
        probe_provider(provider_id, program, override_path.as_deref(), None).await
    })
    .await
}

/// An existing complete Intent-managed bundled CLI for `provider_id` when the
/// host CLI is missing. Never downloads or installs anything.
async fn existing_bundled_cli(
    provider_id: &'static str,
) -> Option<intent_providers::installed_cli::InstalledCliRuntime> {
    let cli = intent_providers::installed_cli::InstalledCli::for_provider(provider_id)?;
    let bundled = intent_providers::adapter_cli::missing_fallback(provider_id)?;
    let home = crate::bundled_cli::default_home()?;
    let root = crate::bundled_cli::root_in(&home)?;
    tokio::task::spawn_blocking(move || crate::bundled_cli::existing(&root, cli, &bundled))
        .await
        .ok()
        .flatten()
}

/// The sign-in probe for a provider with no installed CLI that still runs
/// via Intent's bundled CLI (`~/.local/share/intent/providers/bundled-cli`)
/// or from an npm package through npx ([`crate::provider_cli_launch`]).
/// Never downloads: a bundled copy not yet installed and an npx package not
/// yet cached are both unknown, and so is a provider without an auth command
/// (Droid). An existing complete bundled CLI (e.g. installed by guided Claude
/// sign-in or an earlier launch) is probed directly before falling back to
/// npx's cache. Otherwise the CLI's own tri-state verdict stands, so only an
/// explicit logout is `false` and slow or inconclusive checks never block
/// agent creation.
fn fallback_probe(
    provider_id: &'static str,
) -> Option<std::pin::Pin<Box<dyn std::future::Future<Output = AuthVerdict> + Send>>> {
    let provider = intent_providers::find_provider(provider_id)?;
    let has_bundled = intent_providers::installed_cli::InstalledCli::for_provider(provider_id)
        .is_some()
        && intent_providers::adapter_cli::missing_fallback(provider_id).is_some();
    let npx_fallback = crate::provider_cli_launch::ProviderCli::npx_with_bundled(provider_id);
    if !has_bundled && npx_fallback.is_none() {
        return None;
    }
    let auth_args = provider.auth_check_args.unwrap_or_default();
    Some(Box::pin(async move {
        if auth_args.is_empty() {
            return AuthVerdict::default();
        }
        if has_bundled {
            if let Some(runtime) = existing_bundled_cli(provider_id).await {
                return match provider_id {
                    "claude-code" => {
                        let status =
                            check_claude_code_auth_cli(runtime.path().as_os_str(), auth_args, None)
                                .await;
                        AuthVerdict {
                            authenticated: status.probe.auth_status(),
                            identity: status.identity,
                            status_note: None,
                        }
                    }
                    _ => AuthVerdict::plain(
                        check_provider_auth_cli_in(
                            provider_id,
                            runtime.path().as_os_str(),
                            auth_args,
                            None,
                            None,
                        )
                        .await
                        .auth_status(),
                    ),
                };
            }
        }
        let Some((cli, command)) = npx_fallback else {
            return AuthVerdict::default();
        };
        if !cli.runs_without_download(CLI_AUTH_TIMEOUT).await {
            return AuthVerdict::default();
        }
        // A stub left by an unfinished install is not a sign-out: remove it
        // so the next launch or Log in installs the CLI again.
        if cli
            .remove_unfinished_install(
                command,
                crate::provider_cli_launch::UNFINISHED_INSTALL_GRACE,
            )
            .await
        {
            return AuthVerdict::default();
        }
        let (program, mut args) = cli.cached_program();
        args.extend_from_slice(auth_args);
        match provider_id {
            "opencode" => {
                let mut cmd = probe_command(program.as_os_str());
                cmd.args(&args);
                AuthVerdict::plain(
                    opencode_ready_probe(cmd, OPENCODE_READY_TIMEOUT)
                        .await
                        .auth_status(),
                )
            }
            "claude-code" => {
                let status = check_claude_code_auth_cli(program.as_os_str(), &args, None).await;
                AuthVerdict {
                    authenticated: status.probe.auth_status(),
                    identity: status.identity,
                    status_note: None,
                }
            }
            _ => AuthVerdict::plain(
                check_provider_auth_cli_in(provider_id, program.as_os_str(), &args, None, None)
                    .await
                    .auth_status(),
            ),
        }
    }))
}

/// Cache key of an npx sign-in verdict: separate from the installed CLI's,
/// so installing the CLI is picked up at once.
fn npx_cache_key(provider_id: &str) -> String {
    format!("{provider_id}#npx")
}

/// Run `probe` single-flighted under `cache_key` and store its outcome unless
/// a runtime demotion/promotion on `epoch_key` superseded it. When
/// `cache_key != epoch_key` (fallback `#npx` probes), an unsuperseded probe
/// atomically clears any stale cached entry under `epoch_key` so a pre-login
/// demotion never shadows the fresh verdict.
async fn resolve_cached_for<F>(cache_key: &str, epoch_key: &str, probe: F) -> AuthVerdict
where
    F: std::future::Future<Output = AuthVerdict>,
{
    let cell = cache().join_inflight(cache_key);
    let verdict = cell
        .get_or_init(|| async {
            // Captured before the probe runs: a runtime demotion landing
            // while the probe is in flight supersedes its (older) outcome —
            // `store_probe_for` drops the store instead of overwriting the
            // authoritative hard `false` (PR #1650 review), and hands back
            // the superseding cached verdict so every joined caller serves
            // the authoritative outcome, not the stale probe result.
            let epoch = cache().demotion_epoch(epoch_key);
            let verdict = probe.await;
            cache().store_probe_for(cache_key, epoch_key, verdict, epoch)
        })
        .await
        .clone();
    cache().finish_inflight(cache_key, &cell);
    verdict
}

/// Run `probe` single-flighted under cache key `key` and store its outcome
/// unless a runtime demotion/promotion of the same key superseded it.
async fn resolve_cached<F>(key: &str, probe: F) -> AuthVerdict
where
    F: std::future::Future<Output = AuthVerdict>,
{
    resolve_cached_for(key, key, probe).await
}

/// Auth-cache key of a named profile: its reference plus the saved settings
/// fingerprint, so a verdict never crosses profiles, the Default
/// configuration, or a saved edit (PROTOCOL §5.54).
pub(crate) fn profile_auth_cache_key(profile: &intent_acp::ProfileEnv) -> String {
    profile.cache_key()
}

/// [`promote_auth_verdict`] for one profile's saved settings only.
pub(crate) fn promote_profile_auth_verdict(profile: &intent_acp::ProfileEnv) {
    cache().promote(&profile_auth_cache_key(profile));
}

/// [`demote_auth_verdict`] for one profile's saved settings only.
pub(crate) fn demote_profile_auth_verdict(profile: &intent_acp::ProfileEnv) {
    cache().demote(&profile_auth_cache_key(profile));
}

/// The fresh cached verdict of one profile's saved settings (see
/// [`cached_auth_verdict`]); never consults the base provider's verdict.
pub(crate) fn cached_profile_auth_verdict(profile: &intent_acp::ProfileEnv) -> Option<bool> {
    cache()
        .fresh(&profile_auth_cache_key(profile))
        .and_then(|verdict| verdict.authenticated)
}

/// Cached-npx sign-in probe for a named profile of a provider with a
/// `fallback_npx_package` (`auggie`, `grok`) when its host CLI is not
/// installed. Never downloads: an uncached package returns unknown (`None`).
fn fallback_npx_profile_probe(
    provider_id: &'static str,
    profile: Arc<intent_acp::ProfileEnv>,
) -> Option<std::pin::Pin<Box<dyn std::future::Future<Output = AuthVerdict> + Send>>> {
    if intent_providers::installed_cli::InstalledCli::for_provider(provider_id).is_some() {
        return None;
    }
    let provider = intent_providers::find_provider(provider_id)?;
    let auth_args = provider.auth_check_args.unwrap_or_default();
    if auth_args.is_empty() {
        return None;
    }
    let (cli, command) = crate::provider_cli_launch::ProviderCli::npx_with_bundled(provider_id)?;
    Some(Box::pin(async move {
        if !cli.runs_without_download(CLI_AUTH_TIMEOUT).await {
            return AuthVerdict::default();
        }
        if cli
            .remove_unfinished_install(
                command,
                crate::provider_cli_launch::UNFINISHED_INSTALL_GRACE,
            )
            .await
        {
            return AuthVerdict::default();
        }
        let overlay = crate::agent_manager::local_launch_overlay(&profile);
        let (program, mut args) = cli.cached_program();
        args.extend_from_slice(auth_args);
        AuthVerdict::plain(
            check_provider_auth_cli_in(
                provider_id,
                program.as_os_str(),
                &args,
                None,
                Some(&overlay),
            )
            .await
            .auth_status(),
        )
    }))
}

/// Auth status of a named profile, probed with the profile's resolved context
/// or launch overlay — the same environment its model probes, one-shot calls
/// and persistent launches use — and cached under [`profile_auth_cache_key`].
/// Falls back to an existing complete bundled CLI (Claude Code / Codex) or a
/// cached npx package (Auggie / Grok) when the host CLI is missing; never
/// downloads. Returns the wire entry `{ id: providerRef, authenticated, identity? }`.
pub(crate) async fn profile_auth_status(
    profile: Arc<intent_acp::ProfileEnv>,
    force: bool,
    override_path: Option<String>,
) -> Value {
    let reference = profile.provider_ref().to_owned();
    let key = profile_auth_cache_key(&profile);
    let cached = if force { None } else { cache().fresh(&key) };
    let verdict = if let Some(cached) = cached {
        cached
    } else if let Some(base) =
        intent_providers::find_provider(intent_providers::base_provider_id(&reference))
            .map(|provider| provider.id)
    {
        let program = if let Some(bin) = resolve_probe_binary(base, override_path.as_deref()) {
            Some(bin)
        } else {
            existing_bundled_cli(base)
                .await
                .map(|runtime| runtime.path().as_os_str().to_owned())
        };
        if let Some(program) = program {
            resolve_cached(&key, async {
                probe_provider(base, program, override_path.as_deref(), Some(profile)).await
            })
            .await
        } else if let Some(probe) = fallback_npx_profile_probe(base, profile) {
            let npx_key = npx_cache_key(&key);
            if !force {
                if let Some(cached) = cache().fresh(&npx_key) {
                    return auth_status_entry(&reference, &cached);
                }
            }
            resolve_cached_for(&npx_key, &key, probe).await
        } else {
            AuthVerdict::default()
        }
    } else {
        AuthVerdict::default()
    };
    auth_status_entry(&reference, &verdict)
}

/// `host.providerAuthStatus` (§5.14): probe auth status for every probe-able
/// provider (or one, when `provider_id` is given) and return
/// `{ providers: [{ id, authenticated, identity? }] }` with
/// `authenticated: true | false | null` (`null` = unknown / probe failed /
/// not installed) and the additive optional `identity` object present only
/// when the provider's probe captured identity metadata (today: claude-code's
/// logged-in JSON report). Probes run in parallel, each bounded by its own
/// timeout. An unknown `provider_id` is an invalid-params error (`-32602`).
///
/// `provider_paths` carries the `providers.paths` overrides (plus the
/// transport-applied `context.auggiePath` precedence under `auggie`), read
/// by the caller because the settings live above this function — the same
/// threading the discovery surface uses (monorepo#1065). The install gate
/// applies each provider's override so overridden providers get probed
/// (monorepo#1086); an empty map preserves auto-detection-only behavior.
///
/// # Errors
///
/// Returns an error string when `provider_id` names an unknown provider.
pub async fn provider_auth_status<S: std::hash::BuildHasher>(
    provider_id: Option<&str>,
    force: bool,
    provider_paths: &HashMap<String, String, S>,
) -> Result<Value, String> {
    let selected: Vec<&'static str> = match provider_id {
        Some(requested) => match AUTH_PROBE_PROVIDERS.iter().find(|id| **id == requested) {
            Some(id) => vec![id],
            None => return Err(format!("Unknown providerId: {requested}")),
        },
        None => AUTH_PROBE_PROVIDERS.to_vec(),
    };
    // JoinSet (not bare `tokio::spawn`) so dropping this future — client
    // disconnect / request cancellation — aborts in-flight probe tasks
    // instead of leaving CLIs/ACP probes running in the background.
    // request-scope: allow — joined in place; provider sign-in probes, no store access
    let mut set = tokio::task::JoinSet::new();
    for (index, id) in selected.iter().enumerate() {
        let id: &'static str = id;
        let override_path = provider_paths.get(override_key(id)).cloned();
        set.spawn(async move { (index, resolve_auth_status(id, force, override_path).await) });
    }
    // A panicked probe task degrades to unknown rather than failing the
    // whole status call; response order stays fixed regardless of
    // completion order.
    let mut statuses: Vec<AuthVerdict> = vec![AuthVerdict::default(); selected.len()];
    while let Some(joined) = set.join_next().await {
        if let Ok((index, verdict)) = joined {
            statuses[index] = verdict;
        }
    }
    let providers: Vec<Value> = selected
        .iter()
        .zip(statuses)
        .map(|(id, verdict)| auth_status_entry(id, &verdict))
        .collect();
    Ok(json!({ "providers": providers }))
}

/// `host.providerAuthStatus` on an orchestrator (provider-profiles.md
/// "Profiles on an orchestrator"): every provider is *configured*
/// (`authenticated: null`) and nothing is probed.
///
/// # Errors
///
/// Returns an error string when `provider_id` names an unknown provider.
pub fn unverified_auth_status(provider_id: Option<&str>) -> Result<Value, String> {
    let selected: Vec<&'static str> = match provider_id {
        Some(requested) => match AUTH_PROBE_PROVIDERS.iter().find(|id| **id == requested) {
            Some(id) => vec![id],
            None => return Err(format!("Unknown providerId: {requested}")),
        },
        None => AUTH_PROBE_PROVIDERS.to_vec(),
    };
    let providers: Vec<Value> = selected
        .iter()
        .map(|id| json!({ "id": id, "authenticated": null }))
        .collect();
    Ok(json!({ "providers": providers }))
}

/// One `providers[]` wire entry: `{ id, authenticated }` plus the additive
/// `identity` object when the probe captured identity metadata.
fn auth_status_entry(id: &str, verdict: &AuthVerdict) -> Value {
    let mut entry = json!({ "id": id, "authenticated": verdict.authenticated });
    if let Some(identity) = &verdict.identity {
        entry["identity"] = identity.to_json();
    }
    if let Some(note) = &verdict.status_note {
        entry["statusNote"] = json!(note);
    }
    entry
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_probe_wire_mapping() {
        assert_eq!(CliAuthProbe::Authenticated.auth_status(), Some(true));
        assert_eq!(CliAuthProbe::NotAuthenticated.auth_status(), Some(false));
        assert_eq!(CliAuthProbe::StatusUnknown.auth_status(), None);
        assert_eq!(CliAuthProbe::Failed.auth_status(), None);
        assert_eq!(CliAuthProbe::TimedOut.auth_status(), None);
    }

    #[test]
    fn grok_outcome_markers_win_over_models_and_exit() {
        assert_eq!(
            grok_probe_outcome(Some(true), true, false),
            CliAuthProbe::Authenticated
        );
        assert_eq!(
            grok_probe_outcome(Some(false), false, true),
            CliAuthProbe::NotAuthenticated
        );
        // No marker but a parsed model list ⇒ the CLI is serving models.
        assert_eq!(
            grok_probe_outcome(None, false, false),
            CliAuthProbe::Authenticated
        );
        // No markers, no models: exit code distinguishes silent from broken.
        assert_eq!(
            grok_probe_outcome(None, true, true),
            CliAuthProbe::StatusUnknown
        );
        assert_eq!(grok_probe_outcome(None, true, false), CliAuthProbe::Failed);
    }

    /// auggie has no bespoke probe any more: it rides the registry
    /// `auth_check_args` (`token print`) through the generic exit-code arm of
    /// [`check_provider_auth_cli`], whose stdout/stderr are nulled — the
    /// command's output is the auth session secret.
    #[test]
    fn auggie_probes_via_registry_auth_check_args() {
        let auggie = intent_providers::find_provider("auggie").expect("auggie in registry");
        assert_eq!(auggie.auth_check_args, Some(&["token", "print"][..]));
    }

    /// Behavioral pin for auggie's routing: `check_provider_auth_cli` under
    /// `provider_id: "auggie"` must land on the generic exit-code arm — the
    /// outcome follows the exit status alone, and the stub's stdout (standing
    /// in for the auth session secret `auggie token print` emits) never
    /// influences it. A future refactor that gave auggie a capturing arm would
    /// break this test.
    #[cfg(unix)]
    #[tokio::test]
    async fn auggie_probe_rides_generic_exit_code_arm() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir("auggie-exit-code");
        // Both stubs print secret-shaped output; only the exit code differs.
        for (name, exit, expected) in [
            ("auggie-in", 0, CliAuthProbe::Authenticated),
            ("auggie-out", 1, CliAuthProbe::NotAuthenticated),
        ] {
            let stub = dir.path().join(name);
            std::fs::write(
                &stub,
                format!("#!/bin/sh\necho 'sess-secret-must-not-be-read'\nexit {exit}\n"),
            )
            .unwrap();
            std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
            let probe =
                check_provider_auth_cli("auggie", stub.as_os_str(), &["token", "print"]).await;
            assert_eq!(probe, expected, "stub {name}");
        }
    }

    /// `cursor-agent models` decides Cursor auth from its output: model rows
    /// (stored login, or `CURSOR_API_KEY` alone) ⇒ authenticated; the
    /// explicit "Authentication required" error ⇒ not authenticated; a run
    /// that listed nothing is unknown, a crash is a failure.
    #[cfg(unix)]
    #[tokio::test]
    async fn cursor_probe_parses_models_output() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir("cursor-models");
        let args = intent_providers::find_provider("cursor")
            .unwrap()
            .auth_check_args
            .unwrap();
        assert_eq!(args, &["models"]);
        let signed_in = "printf 'Available models\\n\\nauto - Auto (current, default)\\ngpt-5.2 - GPT-5.2\\n'; exit 0";
        let signed_out = "echo \"Error: Authentication required. Run 'agent login', pass --api-key/--auth-token, or set CURSOR_API_KEY/CURSOR_AUTH_TOKEN.\" >&2; exit 1";
        let key_only =
            format!("if [ -n \"$CURSOR_API_KEY\" ]; then {signed_in}; else {signed_out}; fi");
        for (name, body, captured, expected) in [
            (
                "signed-in",
                signed_in.to_string(),
                None,
                CliAuthProbe::Authenticated,
            ),
            (
                "signed-out",
                signed_out.to_string(),
                None,
                CliAuthProbe::NotAuthenticated,
            ),
            (
                "empty",
                "printf 'Available models\\n'; exit 0".into(),
                None,
                CliAuthProbe::StatusUnknown,
            ),
            (
                "crash",
                "echo boom >&2; exit 3".into(),
                None,
                CliAuthProbe::Failed,
            ),
            (
                "key-only-without-key",
                key_only.clone(),
                None,
                CliAuthProbe::NotAuthenticated,
            ),
            (
                "key-only-with-key",
                key_only,
                Some("crsr-test-key"),
                CliAuthProbe::Authenticated,
            ),
        ] {
            let stub = dir.path().join(name);
            std::fs::write(&stub, format!("#!/bin/sh\n{body}\n")).unwrap();
            std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
            if std::env::var_os("CURSOR_API_KEY").is_some() && captured.is_none() {
                continue;
            }
            let captured: std::collections::BTreeMap<String, String> = captured
                .map(|key| [("CURSOR_API_KEY".to_string(), key.to_string())].into())
                .unwrap_or_default();
            let probe = check_provider_auth_cli_with(
                "cursor",
                stub.as_os_str(),
                args,
                None,
                None,
                &captured,
            )
            .await;
            assert_eq!(probe, expected, "stub {name}");
        }
    }

    /// A Grok or Cursor API key profile's auth probe runs with the overlay
    /// its launches use: its own key over a login-shell one, and its own home
    /// (Cursor: the memory credential store too), so the user's saved login
    /// never answers for the profile.
    #[cfg(unix)]
    #[tokio::test]
    async fn key_profile_auth_probe_uses_the_profile_launch_overlay() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir("key-profile-probe");
        let home = tempfile::tempdir().unwrap();
        let captured: std::collections::BTreeMap<String, String> = [
            ("XAI_API_KEY".to_string(), "xai-shell".to_string()),
            ("CURSOR_API_KEY".to_string(), "shell-key".to_string()),
        ]
        .into();
        let grok_stub = dir.path().join("grok");
        std::fs::write(
            &grok_stub,
            "#!/bin/sh\ncase \"$GROK_HOME\" in */.intent/grok-api-key/*) ;; *) echo 'You are not authenticated.'; exit 0;; esac\nif [ \"$XAI_API_KEY\" = xai-profile ]; then printf 'You are using XAI_API_KEY.\\n\\nAvailable models:\\n  * grok-4.6 (default)\\n'; else echo 'You are not authenticated.'; fi\n",
        )
        .unwrap();
        let cursor_stub = dir.path().join("cursor");
        std::fs::write(
            &cursor_stub,
            "#!/bin/sh\nif [ \"$AGENT_CLI_CREDENTIAL_STORE\" = memory ] && [ \"$CURSOR_API_KEY\" = profile-key ] && [ -d \"$CURSOR_CONFIG_DIR\" ]; then printf 'Available models\\n\\nauto - Auto\\n'; exit 0; fi\necho 'Error: Authentication required.' >&2; exit 1\n",
        )
        .unwrap();
        for stub in [&grok_stub, &cursor_stub] {
            std::fs::set_permissions(stub, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let grok = intent_acp::ProfileEnv::new(
            "grok@work",
            "f1",
            vec![("XAI_API_KEY".into(), Some("xai-profile".into()))],
        )
        .with_api_key_home(Some(home.path()));
        let cursor = intent_acp::ProfileEnv::new(
            "cursor@work",
            "f1",
            vec![
                ("CURSOR_API_KEY".into(), Some("profile-key".into())),
                ("CURSOR_AUTH_TOKEN".into(), None),
            ],
        )
        .with_api_key_home(Some(home.path()));
        for (provider, stub, overlay) in [
            ("grok", &grok_stub, &grok),
            ("cursor", &cursor_stub, &cursor),
        ] {
            let args = intent_providers::find_provider(provider)
                .unwrap()
                .auth_check_args
                .unwrap();
            let with = check_provider_auth_cli_with(
                provider,
                stub.as_os_str(),
                args,
                None,
                Some(overlay),
                &captured,
            )
            .await;
            assert_eq!(with, CliAuthProbe::Authenticated, "{provider}");
            let without = check_provider_auth_cli_with(
                provider,
                stub.as_os_str(),
                args,
                None,
                None,
                &captured,
            )
            .await;
            assert_eq!(without, CliAuthProbe::NotAuthenticated, "{provider}");
        }
    }

    /// Claude's JSON boolean wins over both conventional and contradictory
    /// auth exit codes. Invalid output never turns process success into login.
    #[cfg(unix)]
    #[tokio::test]
    async fn claude_code_cli_parses_explicit_auth_status() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir("claude-json");
        let args = intent_providers::find_provider("claude-code")
            .unwrap()
            .auth_check_args
            .unwrap();
        assert_eq!(args, &["auth", "status"]);
        let payloads = [
            (
                r#"{"loggedIn":false,"authMethod":"none","apiProvider":"firstParty"}"#,
                Some(false),
            ),
            (r#"{ "loggedIn": true }"#, Some(true)),
            ("", None),
            ("not json", None),
            (r#"{"loggedIn":false"#, None),
            (r#"{"authMethod":"oauth","apiProvider":"firstParty"}"#, None),
            (r#"{"loggedIn":"false"}"#, None),
            (r#"{"loggedIn":"true"}"#, None),
            (r#"{"loggedIn":null}"#, None),
            (r#"{"loggedIn":1}"#, None),
            (r#"[{"loggedIn":true}]"#, None),
            ("true", None),
        ];
        for (index, (payload, logged_in)) in payloads.iter().enumerate() {
            for exit in [0, 1] {
                let stub = dir.path().join(format!("claude-{index}-{exit}"));
                std::fs::write(
                    &stub,
                    format!(
                        "#!/bin/sh\n[ \"$*\" = 'auth status' ] || exit 127\nprintf '%s\\n' '{payload}'\nexit {exit}\n"
                    ),
                )
                .unwrap();
                std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
                let probe = check_provider_auth_cli("claude-code", stub.as_os_str(), args).await;
                assert_eq!(probe.auth_status(), *logged_in, "case {index}, exit {exit}");
                if logged_in.is_some() {
                    let verdict = claude_code_auth_verdict(probe, || async {
                        panic!("explicit CLI status must not invoke the adapter")
                    })
                    .await;
                    assert_eq!(verdict, *logged_in);
                }
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn claude_code_cli_execution_failures_are_unknown() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir("claude-failure");
        let stub = dir.path().join("claude");
        let args = &["auth", "status"];
        let missing = check_provider_auth_cli("claude-code", stub.as_os_str(), args).await;
        assert_eq!(missing, CliAuthProbe::Failed);
        assert_eq!(missing.auth_status(), None);

        // Even a boolean printed before a command-resolution failure or signal
        // cannot establish that the CLI completed its auth check.
        for end in ["exit 127", "kill -TERM $$"] {
            std::fs::write(
                &stub,
                format!("#!/bin/sh\necho '{{\"loggedIn\":true}}'\n{end}\n"),
            )
            .unwrap();
            std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
            let probe = check_provider_auth_cli("claude-code", stub.as_os_str(), args).await;
            assert_eq!(probe, CliAuthProbe::Failed);
            assert_eq!(probe.auth_status(), None);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn claude_code_cli_timeout_is_unknown() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir("claude-timeout");
        let stub = dir.path().join("claude");
        // exec avoids leaving a shell child behind when kill_on_drop fires.
        std::fs::write(
            &stub,
            "#!/bin/sh\necho '{\"loggedIn\":true}'\nexec sleep 60\n",
        )
        .unwrap();
        std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
        let probe =
            check_provider_auth_cli("claude-code", stub.as_os_str(), &["auth", "status"]).await;
        assert_eq!(probe, CliAuthProbe::TimedOut);
        assert_eq!(probe.auth_status(), None);
    }

    /// Identity metadata rides a logged-in JSON report only: strings are
    /// whitespace-trimmed with empty/non-string fields dropped, a logged-out
    /// report's identity fields are discarded, and a bare logged-in report
    /// carries no identity object at all.
    #[cfg(unix)]
    #[tokio::test]
    async fn claude_code_cli_captures_identity_only_when_logged_in() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir("claude-identity");
        let args = &["auth", "status"];
        let full = AuthIdentity {
            email: Some("dev@example.com".into()),
            org_name: Some("Example Org".into()),
            subscription_type: Some("max".into()),
        };
        let trimmed = AuthIdentity {
            email: None,
            org_name: Some("Example Org".into()),
            subscription_type: None,
        };
        let cases: [(&str, CliAuthProbe, Option<AuthIdentity>); 5] = [
            (
                r#"{"loggedIn":true,"email":"dev@example.com","orgName":"Example Org","subscriptionType":"max"}"#,
                CliAuthProbe::Authenticated,
                Some(full),
            ),
            (
                r#"{"loggedIn":true,"email":"   ","orgName":" Example Org ","subscriptionType":42}"#,
                CliAuthProbe::Authenticated,
                Some(trimmed),
            ),
            (r#"{"loggedIn":true}"#, CliAuthProbe::Authenticated, None),
            (
                r#"{"loggedIn":false,"email":"dev@example.com","orgName":"Example Org"}"#,
                CliAuthProbe::NotAuthenticated,
                None,
            ),
            (
                r#"{"email":"dev@example.com"}"#,
                CliAuthProbe::StatusUnknown,
                None,
            ),
        ];
        for (index, (payload, probe, identity)) in cases.iter().enumerate() {
            let stub = dir.path().join(format!("claude-{index}"));
            std::fs::write(
                &stub,
                format!(
                    "#!/bin/sh\n[ \"$*\" = 'auth status' ] || exit 127\nprintf '%s\\n' '{payload}'\nexit 0\n"
                ),
            )
            .unwrap();
            std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
            let status = check_claude_code_auth_cli(stub.as_os_str(), args, None).await;
            assert_eq!(status.probe, *probe, "case {index}");
            assert_eq!(status.identity, *identity, "case {index}");
        }
    }

    /// monorepo#1863 regression: the probe child's PATH must carry the
    /// resolved binary's own directory so an nvm-installed CLI's
    /// `#!/usr/bin/env node` shebang resolves the sibling `node`. The stub
    /// execs a bare-named sibling that only resolves through that prepended
    /// directory (it exists nowhere on the inherited PATH) — before the fix
    /// the spawn exited 127 and the probe reported `NotAuthenticated`.
    #[cfg(unix)]
    #[tokio::test]
    async fn probe_child_path_carries_resolved_binary_dir() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir("path-prepend");
        let sibling = dir.path().join("intent-test-sibling-node");
        std::fs::write(&sibling, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&sibling, std::fs::Permissions::from_mode(0o755)).unwrap();
        let stub = dir.path().join("auggie");
        std::fs::write(&stub, "#!/bin/sh\nexec intent-test-sibling-node\n").unwrap();
        std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
        let probe = check_provider_auth_cli("auggie", stub.as_os_str(), &["token", "print"]).await;
        assert_eq!(probe, CliAuthProbe::Authenticated);
    }

    /// monorepo#1863 regression: exit 127 is a command-resolution failure —
    /// the probe never ran the CLI's auth check — so it maps to Failed
    /// (`authenticated: null` on the wire), never to `NotAuthenticated`. Pinned
    /// on both exit-code arms (generic and opencode).
    #[cfg(unix)]
    #[tokio::test]
    async fn exit_127_is_probe_failure_not_logged_out() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir("exit-127");
        let stub = dir.path().join("stub-cli");
        std::fs::write(&stub, "#!/bin/sh\nexit 127\n").unwrap();
        std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
        for provider_id in ["auggie", "opencode"] {
            let probe = check_provider_auth_cli(provider_id, stub.as_os_str(), &["status"]).await;
            assert_eq!(probe, CliAuthProbe::Failed, "provider {provider_id}");
            assert_eq!(probe.auth_status(), None, "provider {provider_id}");
        }
    }

    /// Reads the PATH env `probe_command` sets on the child (no spawn).
    fn probe_command_child_path(program: &str) -> String {
        probe_command(std::ffi::OsStr::new(program))
            .as_std()
            .get_envs()
            .find(|(k, _)| *k == std::ffi::OsStr::new("PATH"))
            .and_then(|(_, v)| v)
            .expect("probe_command sets PATH")
            .to_string_lossy()
            .into_owned()
    }

    /// monorepo#1863 follow-up (PR review): a relative `providers.paths.*`
    /// override is a valid resolution, but `enhanced_path` only prepends the
    /// parent dir of an absolute path — so `probe_command` must lexically
    /// absolutize a path-shaped program first. Pinned by inspecting the
    /// child's PATH env directly (no spawn).
    #[test]
    fn probe_command_absolutizes_relative_program_for_path() {
        let path_env = probe_command_child_path("rel-dir/fake-cli");
        let expected_dir = std::path::absolute("rel-dir").expect("absolutize test dir");
        let first = path_env
            .split(if cfg!(windows) { ';' } else { ':' })
            .next()
            .expect("PATH has entries");
        assert_eq!(std::path::Path::new(first), expected_dir);
    }

    /// Counterpart pin: a bare program name (doctor's fallback when
    /// discovery has no resolved path) is NOT absolutized — that would put
    /// the process CWD at the head of the child's PATH, letting a
    /// CWD-resident binary shadow the real one.
    #[test]
    fn probe_command_bare_name_does_not_prepend_cwd() {
        let path_env = probe_command_child_path("fake-cli");
        let cwd = std::env::current_dir().expect("cwd");
        let first = path_env
            .split(if cfg!(windows) { ';' } else { ':' })
            .next()
            .expect("PATH has entries");
        assert_ne!(std::path::Path::new(first), cwd);
    }

    /// Every CLI/npx auth probe runs from a readable neutral folder so an
    /// unreadable daemon cwd (`/root`) or a workspace `package.json` cannot
    /// break `npx --no` probes for Auggie, Grok, Codex, or Claude Code.
    #[test]
    fn probe_command_runs_from_neutral_cwd() {
        let cmd = probe_command(std::ffi::OsStr::new("npx"));
        let dir = cmd
            .as_std()
            .get_current_dir()
            .expect("probe_command sets a neutral working directory");
        assert_eq!(dir, crate::provider_cli_launch::neutral_cwd());
        assert!(std::fs::read_dir(dir).is_ok(), "{dir:?} must be readable");
    }

    #[test]
    fn opencode_ready_requires_provider_model_line() {
        assert!(opencode_models_ready("anthropic/claude-sonnet-4\n"));
        assert!(opencode_models_ready("noise\nopenai/gpt-5\n"));
        assert!(!opencode_models_ready(""));
        assert!(!opencode_models_ready("# provider/model header\n"));
        assert!(!opencode_models_ready("no models configured\n"));
    }

    /// Only inconclusive CLI results consult ACP. A served model catalog
    /// supplies no auth evidence, so the fallback stays unknown in that case.
    #[tokio::test]
    async fn claude_code_inconclusive_cli_consults_acp_fallback() {
        use std::sync::atomic::{AtomicBool, Ordering};
        for cli in [
            CliAuthProbe::StatusUnknown,
            CliAuthProbe::Failed,
            CliAuthProbe::TimedOut,
        ] {
            for fallback in [Some(false), None] {
                let called = AtomicBool::new(false);
                let verdict = claude_code_auth_verdict(cli, || async {
                    called.store(true, Ordering::SeqCst);
                    fallback
                })
                .await;
                assert!(
                    called.load(Ordering::SeqCst),
                    "{cli:?} must consult the fallback"
                );
                assert_eq!(verdict, fallback, "{cli:?} verdict follows the fallback");
            }
        }
    }

    /// Explicit login AND logout skip ACP, regardless of its possible outcome.
    #[tokio::test]
    async fn claude_code_explicit_cli_status_skips_acp_fallback() {
        for cli in [CliAuthProbe::Authenticated, CliAuthProbe::NotAuthenticated] {
            let verdict = claude_code_auth_verdict(cli, || async {
                panic!("explicit login/logout must not spawn the adapter")
            })
            .await;
            assert_eq!(verdict, cli.auth_status());
        }
    }

    /// Run this wiring test in a separate process so its canonical CLI, npm
    /// discovery and login-shell caches cannot affect other tests or host auth.
    #[cfg(unix)]
    fn claude_fallback_subprocess() -> bool {
        use std::os::unix::fs::PermissionsExt;
        use std::process::{Command, Stdio};
        if std::env::var_os("INTENT_TEST_AUTH_FALLBACK_CHILD").is_some() {
            return false;
        }
        let dir = unique_temp_dir("claude-pinned-fallback");
        let bin = dir.path().join("bin");
        std::fs::create_dir(&bin).unwrap();
        let scripts = [
            ("shell", "#!/bin/sh\nexit 0\n".to_owned()),
            ("node", "#!/bin/sh\nexit 99\n".to_owned()),
            (
                "claude-agent-acp",
                "#!/bin/sh\n: > \"$HOME/legacy-ran\"\nexit 99\n".to_owned(),
            ),
            (
                "claude",
                r#"#!/bin/sh
case "$*" in
  'auth status') printf 'auth\n' >> "$HOME/cli-calls"; cat "$HOME/auth-reply" ;;
  --version)
    [ "$CLAUDE_CODE_EXECUTABLE" = "$0" ] || exit 91
    printf 'version\n' >> "$HOME/cli-calls"
    printf '%s\n' '@CURRENT@' ;;
  *) exit 92 ;;
esac
"#
                .replace(
                    "@CURRENT@",
                    &intent_providers::test_support::current_cli_version(
                        intent_providers::installed_cli::InstalledCli::Claude,
                    ),
                ),
            ),
            (
                "npx",
                intent_acp::fake_npx::FakeNpx::new(intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE)
                    .then(
                        r#"[ "$CLAUDE_CODE_EXECUTABLE" = "$HOME/bin/claude" ] || exit 94
printf '%s\n' "$*" >> "$HOME/packages"
IFS= read -r request
printf '%s\n' "$request" >> "$HOME/requests"
printf '%s\n' '{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"Authentication required"}}'
while IFS= read -r unexpected; do exit 95; done"#,
                    )
                    .script(),
            ),
        ];
        for (name, script) in scripts {
            let path = bin.join(name);
            std::fs::write(&path, script).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let log_path = dir.path().join("test.log");
        let log = std::fs::File::create(&log_path).unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "provider_auth::tests::claude_code_probe_uses_pinned_fallback_and_ignores_override",
                "--nocapture",
                "--test-threads=1",
            ])
            .env_clear()
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|value| ("LLVM_PROFILE_FILE", value)))
            .env("INTENT_TEST_AUTH_FALLBACK_CHILD", "1")
            .env("HOME", dir.path())
            .env("USERPROFILE", dir.path())
            .env("SHELL", bin.join("shell"))
            .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
            .env("CLAUDE_CODE_EXECUTABLE", bin.join("claude-agent-acp"))
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log));
        let mut child = intentd_test_support::GuardedChild::spawn(&mut command).unwrap();
        let status = child
            .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(60)))
            .unwrap()
            .expect("isolated auth wiring test timed out");
        assert!(
            status.success(),
            "{}",
            std::fs::read_to_string(log_path).unwrap()
        );
        true
    }

    /// Conclusive CLI reports skip ACP. An inconclusive report uses the pinned
    /// package with the canonical installed CLI, never a legacy adapter override.
    /// Only an explicit ACP authentication error demotes the unknown verdict.
    #[cfg(unix)]
    #[tokio::test]
    async fn claude_code_probe_uses_pinned_fallback_and_ignores_override() {
        if claude_fallback_subprocess() {
            return;
        }
        let root = std::path::PathBuf::from(std::env::var_os("HOME").unwrap());
        let claude = root.join("bin/claude");
        let legacy = root.join("bin/claude-agent-acp");
        let override_path = Some(legacy.to_str().unwrap());
        assert_eq!(
            resolve_probe_binary("claude-code", override_path),
            Some(claude.clone().into_os_string())
        );
        for logged_in in [true, false] {
            std::fs::write(
                root.join("auth-reply"),
                json!({"loggedIn": logged_in}).to_string(),
            )
            .unwrap();
            let verdict = probe_provider(
                "claude-code",
                claude.clone().into_os_string(),
                override_path,
                None,
            )
            .await;
            assert_eq!(verdict.authenticated, Some(logged_in));
            assert!(
                !root.join("packages").exists(),
                "conclusive CLI auth must skip ACP"
            );
        }
        std::fs::write(root.join("auth-reply"), "{}").unwrap();
        let verdict =
            probe_provider("claude-code", claude.into_os_string(), override_path, None).await;
        assert_eq!(verdict.authenticated, Some(false));
        assert!(verdict.identity.is_none());
        assert_eq!(
            std::fs::read_to_string(root.join("packages")).unwrap(),
            format!(
                "{}\n",
                intent_acp::fake_npx::FakeNpx::new(intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE)
                    .command_line()
            )
        );
        let requests = std::fs::read_to_string(root.join("requests")).unwrap();
        let requests: Vec<Value> = requests
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            requests.len(),
            1,
            "auth fallback must never send a paid prompt"
        );
        assert_eq!(requests[0]["method"], "initialize");
        // Catalog preparation observes the selected CLI, then the adapter
        // launch revalidates it before spawning the pinned package.
        assert_eq!(
            std::fs::read_to_string(root.join("cli-calls")).unwrap(),
            "auth\nauth\nauth\nversion\nversion\n"
        );
        assert!(
            !root.join("legacy-ran").exists(),
            "legacy override must never execute"
        );
    }

    #[tokio::test]
    async fn unknown_provider_id_is_invalid_params() {
        let err = provider_auth_status(Some("not-a-provider"), false, &HashMap::new())
            .await
            .expect_err("unknown provider must error");
        assert!(err.contains("not-a-provider"), "{err}");
    }

    #[tokio::test]
    async fn scoped_result_carries_exactly_one_entry() {
        // Runs the real resolve path: on hosts without grok the probe is
        // skipped (authenticated: null); with grok installed, `grok models`
        // actually runs, bounded by the probe timeout. The assertions are
        // shape-only so the test passes in both environments. The spawned
        // Node CLI skips its compile cache (which would otherwise leave
        // `node-compile-cache/` in TMPDIR) via the crate-wide ctor in
        // `src/tests.rs` that exports NODE_DISABLE_COMPILE_CACHE=1.
        let result = provider_auth_status(Some("grok"), false, &HashMap::new())
            .await
            .expect("grok is a known provider");
        let providers = result["providers"].as_array().expect("providers array");
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0]["id"], "grok");
        assert!(
            providers[0]["authenticated"].is_boolean() || providers[0]["authenticated"].is_null()
        );
    }

    /// The full sweep answers in `AUTH_PROBE_PROVIDERS` order whatever order
    /// the parallel probes finish in (the index-slotted `JoinSet`). The WSS
    /// e2e test checks the provider set against the registry; this pins the
    /// order. Like the scoped test above, probes run for real on hosts that
    /// have the CLIs, so only the shape and order are asserted.
    #[tokio::test]
    async fn full_sweep_answers_in_probe_list_order() {
        let result = provider_auth_status(None, false, &HashMap::new())
            .await
            .expect("full sweep");
        let ids: Vec<&str> = result["providers"]
            .as_array()
            .expect("providers array")
            .iter()
            .map(|entry| entry["id"].as_str().expect("provider id"))
            .collect();
        assert_eq!(ids, AUTH_PROBE_PROVIDERS);
    }

    /// A fresh RAII temp dir; removed on drop (including on panic). Set
    /// `INTENTD_TEST_KEEP_TMP` (non-empty) to keep it around for debugging.
    /// The default account's sign-in is probed once and served from the
    /// cache, with the instant it was observed, until the entry is older
    /// than the TTL; then the next read probes again.
    #[cfg(unix)]
    #[tokio::test]
    async fn default_sign_in_serves_the_cached_probe_until_the_ttl_then_probes_again() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir("default-sign-in");
        let calls = dir.path().join("calls");
        let stub = dir.path().join("opencode");
        let write_stub = |body: &str| {
            std::fs::write(
                &stub,
                format!(
                    "#!/bin/sh\n[ \"$*\" = 'models' ] || exit 64\necho x >> '{}'\n{body}\n",
                    calls.display()
                ),
            )
            .unwrap();
            std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
        };
        let probes = || {
            std::fs::read_to_string(&calls)
                .unwrap_or_default()
                .lines()
                .count()
        };
        let path = Some(stub.to_str().unwrap().to_owned());
        write_stub("echo openai/gpt-5");

        let first = default_sign_in("opencode", path.clone()).await;
        assert_eq!(first.signed_in, Some(true));
        let probed_at = first.probed_at.expect("a probed verdict is cached");
        assert_eq!(probes(), 1);

        // Within the TTL: the cached verdict, without spawning the CLI.
        write_stub("exit 1");
        let cached = default_sign_in("opencode", path.clone()).await;
        assert_eq!(cached, first);
        assert_eq!(probes(), 1);

        // Past the TTL: probed again, with a newer observation.
        age_cached_verdict_for_tests("opencode", AUTH_CACHE_TTL);
        let again = default_sign_in("opencode", path).await;
        assert_eq!(again.signed_in, Some(false));
        assert!(again.probed_at.expect("cached") > probed_at.checked_sub(AUTH_CACHE_TTL).unwrap());
        assert_eq!(probes(), 2);
    }

    /// droid, pi and antigravity probe without the login-shell credentials
    /// a launch gets, so their signed-out verdict reads as unknown for the
    /// default account; a signed-in one stands, and other providers keep
    /// theirs.
    #[tokio::test]
    async fn default_sign_in_does_not_trust_signed_out_from_probes_without_the_launch_env() {
        for id in ["droid", "pi", "antigravity"] {
            let prior = cache().fresh(id);
            cache().store(id, AuthVerdict::plain(Some(false)));
            let sign_in = default_sign_in(id, None).await;
            assert_eq!(sign_in.signed_in, None, "{id}");
            assert!(sign_in.probed_at.is_some(), "{id}: still an observation");
            cache().store(id, AuthVerdict::plain(Some(true)));
            assert_eq!(
                default_sign_in(id, None).await.signed_in,
                Some(true),
                "{id}"
            );
            cache().store(id, prior.unwrap_or_default());
        }
        let probed = DefaultSignIn {
            signed_in: Some(false),
            probed_at: None,
        };
        for id in ["claude-code", "codex", "opencode", "grok", "auggie"] {
            assert_eq!(default_account_sign_in(id, probed), probed, "{id}");
        }
    }

    /// A provider without a sign-in probe is unknown and never cached.
    #[tokio::test]
    async fn default_sign_in_without_a_probe_is_unknown() {
        for id in ["mock", "unsloth", "not-a-provider"] {
            assert_eq!(
                default_sign_in(id, None).await,
                DefaultSignIn::default(),
                "{id}"
            );
        }
    }

    /// A daemon started outside a login shell (a GUI app or service) sees
    /// a CLI's credential location only through the captured login-shell
    /// environment, which a profile-less launch gap-fills; the default
    /// probe sees the same account.
    #[cfg(unix)]
    #[tokio::test]
    async fn default_cli_probe_sees_the_login_shell_credentials_a_launch_gets() {
        use std::os::unix::fs::PermissionsExt;
        if std::env::var_os("CODEX_HOME").is_some() {
            eprintln!("skipping: CODEX_HOME is set in the test environment");
            return;
        }
        let dir = unique_temp_dir("shell-codex-home");
        let home = dir.path().join("codex-home");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("auth.json"), "{}").unwrap();
        let stub = dir.path().join("codex");
        std::fs::write(
            &stub,
            "#!/bin/sh\n[ \"$*\" = 'login status' ] || exit 64\n[ -n \"$CODEX_HOME\" ] && [ -f \"$CODEX_HOME/auth.json\" ]\n",
        )
        .unwrap();
        std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
        let args = &["login", "status"];
        let shell_only = std::collections::BTreeMap::from([(
            "CODEX_HOME".to_owned(),
            home.to_str().unwrap().to_owned(),
        )]);
        let probe =
            check_provider_auth_cli_with("codex", stub.as_os_str(), args, None, None, &shell_only)
                .await;
        assert_eq!(probe, CliAuthProbe::Authenticated);
        let without = check_provider_auth_cli_with(
            "codex",
            stub.as_os_str(),
            args,
            None,
            None,
            &std::collections::BTreeMap::new(),
        )
        .await;
        assert_eq!(without, CliAuthProbe::NotAuthenticated);
    }

    fn unique_temp_dir(tag: &str) -> tempfile::TempDir {
        let mut dir = tempfile::Builder::new()
            .prefix(&format!("intent-provider-auth-{tag}-"))
            .tempdir()
            .expect("create test tempdir");
        if std::env::var_os("INTENTD_TEST_KEEP_TMP").is_some_and(|v| !v.is_empty()) {
            dir.disable_cleanup(true);
        }
        dir
    }

    #[cfg(unix)]
    fn make_executable(path: &std::path::Path) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    /// Pins the gate's `providers.paths` key mapping to spawn resolution
    /// (`primary_binary_provider_id`): every probe-able provider owns its own
    /// primary today, so the key is the provider id itself. If a probe-able
    /// provider ever remaps (the way unsloth rides opencode), this test forces
    /// the gate to be revisited alongside spawn resolution.
    #[test]
    fn probe_override_keys_match_spawn_resolution() {
        for id in AUTH_PROBE_PROVIDERS {
            let cfg = intent_providers::find_provider(id).expect("probe provider in registry");
            assert_eq!(cfg.primary_binary_provider_id(), *id, "provider {id}");
            assert_eq!(override_key(id), *id, "provider {id}");
        }
    }

    /// monorepo#1086 regression: a valid `providers.paths` override resolves
    /// the install gate even when nothing is auto-detectable, so the provider
    /// gets probed instead of reporting `authenticated: null` unconditionally.
    #[cfg(unix)]
    #[test]
    fn valid_override_resolves_install_gate() {
        let dir = unique_temp_dir("valid-override");
        for provider in ["droid", "antigravity", "cursor"] {
            let bin = dir.path().join(provider);
            make_executable(&bin);
            let resolved = resolve_probe_binary(provider, Some(bin.to_str().unwrap()));
            assert_eq!(resolved, Some(bin.into_os_string()));
        }
    }

    /// An invalid override (missing / relative / non-executable) keeps the
    /// pre-override fall-through semantics: the gate resolves exactly what it
    /// would with no override at all.
    #[test]
    fn invalid_override_falls_through_to_auto_detection() {
        let baseline = resolve_probe_binary("droid", None);
        for bad in [
            "",
            "   ",
            "relative/droid",
            "/nonexistent/intent-test/droid",
        ] {
            assert_eq!(
                resolve_probe_binary("droid", Some(bad)),
                baseline,
                "{bad:?}"
            );
        }
    }

    /// The special-case gates (claude-code, codex, pi) probe a binary that is
    /// not the registry primary their `providers.paths` key describes, so a
    /// valid adapter override must neither open the gate nor shadow a
    /// PATH-resolved real CLI — the gate resolves exactly what no override
    /// would.
    #[cfg(unix)]
    #[test]
    fn special_case_gates_ignore_adapter_overrides() {
        for id in ["claude-code", "codex", "pi"] {
            let cfg = intent_providers::find_provider(id).expect("registry entry");
            assert_ne!(
                cfg.command, id,
                "{id}: gate command matches registry primary; drop it from this test"
            );
            let dir = unique_temp_dir(&format!("adapter-override-{id}"));
            let adapter = dir.path().join(cfg.command);
            make_executable(&adapter);
            let baseline = resolve_probe_binary(id, None);
            assert_eq!(
                resolve_probe_binary(id, Some(adapter.to_str().unwrap())),
                baseline,
                "{id}"
            );
        }
    }

    /// auggie's gate honors the threaded override with checkAuggie parity
    /// (existing file or symlink) and falls through to `find_auggie` on an
    /// invalid value.
    #[test]
    fn auggie_override_matches_check_auggie_semantics() {
        let dir = unique_temp_dir("auggie-override");
        let bin = dir.path().join("auggie");
        std::fs::write(&bin, "").unwrap();
        assert_eq!(
            resolve_probe_binary("auggie", Some(bin.to_str().unwrap())),
            Some(bin.into_os_string())
        );
        let baseline = resolve_probe_binary("auggie", None);
        for bad in ["", "   ", "/nonexistent/intent-test/auggie"] {
            assert_eq!(
                resolve_probe_binary("auggie", Some(bad)),
                baseline.clone(),
                "{bad:?}"
            );
        }
    }

    /// Runtime demotion (intent-hq/intent#3941): an authoritative
    /// auth-required failure hardens the cached verdict to `false` so the
    /// create/delegate gate rejects follow-up spawns for the cache TTL.
    /// Legacy alias ids (`acp` / `augment` / `default`) demote — and gate —
    /// under the catalog fallback provider they actually spawn, so an
    /// alias-backed demotion is not a silent no-op (PR #1650 review).
    #[test]
    fn demote_auth_verdict_hardens_probe_provider_and_canonicalizes_aliases() {
        // "pi": a provider no other test seeds, so mutating the
        // process-global cache here cannot race a parallel test that
        // consults the create/delegate gate for a real default provider.
        let prior = cache().fresh("pi");
        demote_auth_verdict("pi");
        assert_eq!(cached_auth_verdict("pi"), Some(false));
        cache().store("pi", prior.unwrap_or_default());

        // Alias/unknown ids resolve to the catalog fallback provider (the
        // one an alias-backed create actually spawns) for both the demotion
        // write and the gate read; known ids map to themselves. Pinned on
        // `auth_cache_key` directly — `demote_auth_verdict` and
        // `cached_auth_verdict` are one-line compositions over it, and
        // demoting the real fallback here would plant a hard `false` that
        // parallel tests could observe through the gate.
        let fallback = intent_providers::provider_config("acp").id;
        for alias in ["acp", "augment", "default", "not-a-provider"] {
            assert_eq!(auth_cache_key(alias), Some(fallback), "{alias}");
        }
        assert_eq!(auth_cache_key("pi"), Some("pi"));
        assert_eq!(auth_cache_key("claude-code"), Some("claude-code"));
    }

    /// A profile reference never reads, demotes or promotes the base
    /// provider's Default verdict (PROTOCOL §5.54): the runtime auth-failure
    /// path and the create gate key profiles separately.
    #[test]
    fn profile_references_never_touch_the_base_default_verdict() {
        let prior = cache().fresh("pi");
        cache().store("pi", AuthVerdict::plain(Some(true)));
        for reference in ["codex@xwork", "claude-code@xwork", "codex@BAD"] {
            assert_eq!(auth_cache_key(reference), None, "{reference}");
            assert_eq!(cached_auth_verdict(reference), None, "{reference}");
            demote_auth_verdict(reference);
            promote_auth_verdict(reference);
        }
        assert_eq!(cached_auth_verdict("pi"), Some(true));
        cache().store("pi", prior.unwrap_or_default());
        assert!(not_authenticated_message("claude-code@xwork").contains("desktop app"));
    }

    /// A probe already in flight when a runtime demotion lands must not
    /// overwrite the authoritative hard `false` with its older outcome:
    /// `store_probe` drops the store when the demotion epoch moved (PR
    /// #1650 review). A probe with an unmoved epoch still stores normally.
    /// Unique cache key (cache-level seams take any key) so the
    /// process-global mutation cannot race parallel tests; the public
    /// `demote_auth_verdict` composition over `auth_cache_key` is covered by
    /// the demotion test above.
    #[test]
    fn stale_probe_outcome_cannot_overwrite_runtime_demotion() {
        let key = "test-stale-probe-demote";

        // Probe captured its epoch, then a demotion landed mid-flight. The
        // superseded probe hands back the authoritative demoted verdict —
        // what every joined `providerAuthStatus` caller must serve — instead
        // of its own stale outcome.
        let epoch = cache().demotion_epoch(key);
        cache().demote(key);
        let served = cache().store_probe(key, AuthVerdict::plain(Some(true)), epoch);
        assert_eq!(
            cache().fresh(key),
            Some(AuthVerdict::plain(Some(false))),
            "stale probe stored"
        );
        assert_eq!(
            served,
            AuthVerdict::plain(Some(false)),
            "stale probe served"
        );

        // A fresh probe (epoch captured after the demotion) stores normally.
        let epoch = cache().demotion_epoch(key);
        let served = cache().store_probe(key, AuthVerdict::plain(Some(true)), epoch);
        assert_eq!(
            cache().fresh("test-stale-probe-demote"),
            Some(AuthVerdict::plain(Some(true)))
        );
        assert_eq!(served, AuthVerdict::plain(Some(true)));
    }

    /// Fallback (`#npx`) probes share the base/profile key's demotion epoch:
    /// - A pre-existing runtime demotion on the base/profile key is atomically
    ///   cleared when a subsequent fallback probe succeeds without a newer
    ///   demotion (so forced post-login rechecks unblock both default and
    ///   profile auth gates).
    /// - A runtime demotion that lands while a fallback probe is in flight
    ///   supersedes the probe (and any concurrent joiner), preserving the
    ///   authoritative `Some(false)` and never writing stale `Some(true)` or
    ///   identity to `#npx`.
    #[tokio::test]
    async fn fallback_probe_epoch_clears_prior_demotion_and_respects_midflight_demotion() {
        let identity = AuthIdentity {
            email: Some("dev@example.com".into()),
            org_name: None,
            subscription_type: None,
        };

        // 1. Pre-existing demotion on a profile key is cleared atomically when
        // a forced fallback probe completes without a newer demotion.
        let prof = profile("grok@test-fallback-recover", "f1", &[]);
        let prof_key = profile_auth_cache_key(&prof);
        let prof_npx = npx_cache_key(&prof_key);
        demote_profile_auth_verdict(&prof);
        assert_eq!(cached_profile_auth_verdict(&prof), Some(false));

        let recovered = resolve_cached_for(&prof_npx, &prof_key, async {
            AuthVerdict::plain(Some(true))
        })
        .await;
        assert_eq!(recovered, AuthVerdict::plain(Some(true)));
        assert_eq!(
            cached_profile_auth_verdict(&prof),
            None,
            "stale pre-login profile demotion must be cleared atomically"
        );
        assert_eq!(
            cache().fresh(&prof_npx),
            Some(AuthVerdict::plain(Some(true)))
        );

        // 2. Mid-flight demotion supersedes an in-flight fallback probe AND any
        // concurrent caller that joins it after the demotion landed.
        let base_key = "test-fallback-midflight-demote";
        let npx_key = npx_cache_key(base_key);
        let pause = intentd_test_support::PausePoint::new("fallback auth probe");
        let probe_pause = Arc::clone(&pause);
        let stale_identity = identity.clone();

        let first = tokio::spawn({
            let npx_key = npx_key.clone();
            async move {
                resolve_cached_for(&npx_key, base_key, async move {
                    probe_pause.pause().await;
                    AuthVerdict {
                        authenticated: Some(true),
                        identity: Some(stale_identity),
                        status_note: None,
                    }
                })
                .await
            }
        });

        pause.wait_reached().await;
        cache().demote(base_key);

        // A second caller (modeling a concurrent `force: true` recheck) joins
        // the already-in-flight pre-demotion probe; it must NOT erase the
        // authoritative mid-flight demotion.
        let mut second = std::pin::pin!(resolve_cached_for(&npx_key, base_key, async {
            panic!("second caller must join the in-flight probe")
        }));
        tokio::select! {
            biased;
            _ = &mut second => panic!("second caller must wait on in-flight probe"),
            () = std::future::ready(()) => {}
        }
        pause.release();

        let (r1, r2) = tokio::join!(first, second);
        assert_eq!(r1.unwrap(), AuthVerdict::plain(Some(false)));
        assert_eq!(r2, AuthVerdict::plain(Some(false)));
        assert_eq!(
            cache().fresh(base_key),
            Some(AuthVerdict::plain(Some(false))),
            "authoritative mid-flight demotion must remain intact"
        );
        assert_eq!(
            cache().fresh(&npx_key),
            None,
            "superseded fallback probe must not populate #npx with stale verdict"
        );
    }

    /// A live test-prompt success hardens the verdict to `true`, and its
    /// epoch bump supersedes a probe already in flight — the mirror image of
    /// the demotion test above. Unique cache key for the same parallel-test
    /// hygiene; `promote_auth_verdict` is the one-line composition of
    /// [`AuthStatusCache::promote`] over `auth_cache_key`, pinned above.
    #[test]
    fn promote_auth_verdict_hardens_verdict_and_supersedes_inflight_probe() {
        let key = "test-stale-probe-promote";

        let epoch = cache().demotion_epoch(key);
        cache().promote(key);
        assert_eq!(cache().fresh(key), Some(AuthVerdict::plain(Some(true))));
        // The stale probe (epoch captured before the promotion) is dropped,
        // and the superseded probe serves the authoritative hard `true`.
        let served = cache().store_probe(key, AuthVerdict::plain(Some(false)), epoch);
        assert_eq!(
            cache().fresh(key),
            Some(AuthVerdict::plain(Some(true))),
            "stale probe stored"
        );
        assert_eq!(served, AuthVerdict::plain(Some(true)), "stale probe served");
    }

    /// Promotion never revives identity metadata past the cache TTL: an
    /// expired entry's identity may belong to a previous account (CLI account
    /// switch after expiry), so a later test-prompt promotion refreshes the
    /// verdict to a hard `true` WITHOUT the stale identity. Unique cache key:
    /// this test owns it, so the process-global mutation cannot race parallel
    /// tests.
    #[test]
    fn promotion_never_revives_expired_identity() {
        let expired_at = Instant::now()
            .checked_sub(AUTH_CACHE_TTL + Duration::from_secs(1))
            .expect("test clock predates process start");
        cache().entries.lock().expect("auth cache poisoned").insert(
            "test-identity-expired-promote".into(),
            (
                expired_at,
                AuthVerdict {
                    authenticated: Some(true),
                    identity: Some(AuthIdentity {
                        email: Some("old-account@example.com".into()),
                        org_name: Some("Old Org".into()),
                        subscription_type: Some("max".into()),
                    }),
                    status_note: None,
                },
            ),
        );
        cache().promote("test-identity-expired-promote");
        assert_eq!(
            cache().fresh("test-identity-expired-promote"),
            Some(AuthVerdict::plain(Some(true)))
        );
    }

    /// Demotion clears the cached identity along with hardening the verdict
    /// (a runtime auth failure invalidates probe-time identity), while
    /// promotion preserves it (a test-prompt success proves the same session
    /// still works but reports no identity of its own). Unique cache keys:
    /// this test owns them, so the process-global mutation cannot race
    /// parallel tests.
    #[test]
    fn demotion_clears_identity_promotion_preserves_it() {
        let identity = AuthIdentity {
            email: Some("dev@example.com".into()),
            org_name: Some("Example Org".into()),
            subscription_type: Some("max".into()),
        };
        cache().store(
            "test-identity-demote",
            AuthVerdict {
                authenticated: Some(true),
                identity: Some(identity.clone()),
                status_note: None,
            },
        );
        cache().demote("test-identity-demote");
        assert_eq!(
            cache().fresh("test-identity-demote"),
            Some(AuthVerdict::plain(Some(false)))
        );

        cache().store(
            "test-identity-promote",
            AuthVerdict {
                authenticated: Some(false),
                identity: Some(identity.clone()),
                status_note: None,
            },
        );
        cache().promote("test-identity-promote");
        assert_eq!(
            cache().fresh("test-identity-promote"),
            Some(AuthVerdict {
                authenticated: Some(true),
                identity: Some(identity),
                status_note: None,
            })
        );
    }

    /// Mixed Cursor credentials: with `CURSOR_API_KEY` set and a stored
    /// login (`status --format json` → `hasAccessToken: true`), the signed-in
    /// entry says the stored login is in use; otherwise no note.
    #[test]
    fn cursor_status_note_names_the_stored_login_only_in_the_mixed_case() {
        let stored = r#"{"status":"authenticated","isAuthenticated":true,"hasAccessToken":true,"hasRefreshToken":true}"#;
        let key_only =
            r#"{"status":"authenticated","isAuthenticated":true,"hasAccessToken":false}"#;
        assert_eq!(
            cursor_status_note(true, stored).as_deref(),
            Some(CURSOR_STORED_LOGIN_IN_USE_NOTE)
        );
        assert_eq!(cursor_status_note(false, stored), None);
        assert_eq!(cursor_status_note(true, key_only), None);
        assert_eq!(cursor_status_note(true, "not json"), None);
        let entry = auth_status_entry(
            "cursor",
            &AuthVerdict {
                authenticated: Some(true),
                identity: None,
                status_note: cursor_status_note(true, stored),
            },
        );
        assert_eq!(
            entry,
            json!({ "id": "cursor", "authenticated": true, "statusNote": CURSOR_STORED_LOGIN_IN_USE_NOTE })
        );
        assert!(entry["statusNote"]
            .as_str()
            .unwrap()
            .contains("stored Cursor login"));
    }

    /// The wire entry carries the additive `identity` object only when the
    /// probe captured identity metadata, and the object carries only the
    /// captured fields.
    #[test]
    fn auth_status_entry_carries_identity_only_when_captured() {
        let plain = auth_status_entry("codex", &AuthVerdict::plain(Some(true)));
        assert_eq!(plain, json!({ "id": "codex", "authenticated": true }));
        let unknown = auth_status_entry("droid", &AuthVerdict::default());
        assert_eq!(unknown, json!({ "id": "droid", "authenticated": null }));

        let partial = AuthVerdict {
            authenticated: Some(true),
            identity: Some(AuthIdentity {
                email: Some("dev@example.com".into()),
                org_name: None,
                subscription_type: None,
            }),
            status_note: None,
        };
        assert_eq!(
            auth_status_entry("claude-code", &partial),
            json!({
                "id": "claude-code",
                "authenticated": true,
                "identity": { "email": "dev@example.com" }
            })
        );
    }

    /// The shared login message names the provider, carries the catalog
    /// login command, and appends the desktop-app caveat only for
    /// claude-code — one builder keeps the gate and the runtime seams
    /// word-for-word consistent.
    #[test]
    fn not_authenticated_message_names_provider_and_login_remedy() {
        let claude = not_authenticated_message("claude-code");
        assert!(claude.contains("\"claude-code\""), "{claude}");
        assert!(
            claude.contains(&intent_providers::login_command("claude-code")),
            "{claude}"
        );
        assert!(claude.contains("desktop app"), "{claude}");

        let droid = not_authenticated_message("droid");
        assert!(droid.contains("\"droid\""), "{droid}");
        assert!(
            droid.contains(&intent_providers::login_command("droid")),
            "{droid}"
        );
        assert!(!droid.contains("desktop app"), "{droid}");
        assert!(!droid.contains("CURSOR_API_KEY"), "{droid}");

        let cursor = not_authenticated_message("cursor");
        assert!(
            cursor.contains(&format!(
                "\"{}\"",
                intent_providers::login_command("cursor")
            )),
            "{cursor}"
        );
        assert!(cursor.contains("CURSOR_API_KEY"), "{cursor}");
        assert!(cursor.contains("stored"), "{cursor}");
    }

    // -----------------------------------------------------------------------
    // Named provider profiles (PROTOCOL §5.54)
    // -----------------------------------------------------------------------

    fn profile(
        reference: &str,
        fingerprint: &str,
        entries: &[(&str, Option<&str>)],
    ) -> Arc<intent_acp::ProfileEnv> {
        Arc::new(intent_acp::ProfileEnv::new(
            reference,
            fingerprint,
            entries
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.map(str::to_owned)))
                .collect(),
        ))
    }

    /// An installed-CLI fixture whose auth answer depends only on the probe
    /// environment, never on the developer's real account.
    #[cfg(unix)]
    fn fixture_context(
        cli: intent_providers::installed_cli::InstalledCli,
        root: &std::path::Path,
        auth_script: &str,
        profile: Arc<intent_acp::ProfileEnv>,
    ) -> crate::installed_cli::InstalledContext {
        let context = crate::installed_cli::test_context_in(cli, root);
        std::fs::write(context.runtime.path(), auth_script).unwrap();
        context.with_profile(Some(profile))
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn claude_profile_auth_probe_uses_the_profile_environment() {
        use intent_providers::installed_cli::InstalledCli;
        let script = "#!/bin/sh\nif [ \"$ANTHROPIC_API_KEY\" = work ]; then printf '%s\\n' '{\"loggedIn\":true,\"email\":\"work@example.invalid\"}'; else printf '%s\\n' '{\"loggedIn\":false}'; fi\n";
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let work = fixture_context(
            InstalledCli::Claude,
            dirs[0].path(),
            script,
            profile(
                "claude-code@work",
                "f1",
                &[("ANTHROPIC_API_KEY", Some("work"))],
            ),
        );
        let personal = fixture_context(
            InstalledCli::Claude,
            dirs[1].path(),
            script,
            profile("claude-code@personal", "f1", &[("ANTHROPIC_API_KEY", None)]),
        );
        let args = intent_providers::find_provider("claude-code")
            .and_then(|cfg| cfg.auth_check_args)
            .unwrap();
        let (w, p) = tokio::join!(
            check_claude_code_auth_cli(work.runtime.path().as_os_str(), args, Some(&work)),
            check_claude_code_auth_cli(personal.runtime.path().as_os_str(), args, Some(&personal)),
        );
        assert_eq!(w.probe, CliAuthProbe::Authenticated);
        assert_eq!(
            w.identity.and_then(|i| i.email).as_deref(),
            Some("work@example.invalid")
        );
        assert_eq!(p.probe, CliAuthProbe::NotAuthenticated);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_profile_auth_probe_reads_the_profile_account_home() {
        use intent_providers::installed_cli::InstalledCli;
        let root = tempfile::tempdir().unwrap();
        let (work_home, personal_home) = (root.path().join("work"), root.path().join("personal"));
        std::fs::create_dir_all(&work_home).unwrap();
        std::fs::create_dir_all(&personal_home).unwrap();
        std::fs::write(work_home.join("auth.json"), "{}").unwrap();
        let script = "#!/bin/sh\n[ -f \"$CODEX_HOME/auth.json\" ]\n";
        let args = intent_providers::find_provider("codex")
            .and_then(|cfg| cfg.auth_check_args)
            .unwrap();
        for (home, expected) in [
            (&work_home, CliAuthProbe::Authenticated),
            (&personal_home, CliAuthProbe::NotAuthenticated),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let context = fixture_context(
                InstalledCli::Codex,
                dir.path(),
                script,
                profile(
                    "codex@p",
                    "f1",
                    &[("CODEX_HOME", Some(home.to_str().unwrap()))],
                ),
            );
            let probe = check_provider_auth_cli_in(
                "codex",
                context.runtime.path().as_os_str(),
                args,
                Some(&context),
                None,
            )
            .await;
            assert_eq!(probe, expected, "{}", home.display());
        }
    }

    #[tokio::test]
    async fn profile_auth_verdicts_never_cross_profiles_default_or_edits() {
        let work = profile("codex@xwork", "f1", &[]);
        let edited = profile("codex@xwork", "f2", &[]);
        let personal = profile("codex@xpersonal", "f1", &[]);
        let probes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let probe = |value: bool| {
            let probes = probes.clone();
            async move {
                probes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                AuthVerdict::plain(Some(value))
            }
        };
        let w = resolve_cached(&profile_auth_cache_key(&work), probe(true)).await;
        assert_eq!(w.authenticated, Some(true));
        assert_eq!(cached_profile_auth_verdict(&work), Some(true));
        assert_eq!(cached_profile_auth_verdict(&edited), None);
        assert_eq!(cached_profile_auth_verdict(&personal), None);
        let p = resolve_cached(&profile_auth_cache_key(&personal), probe(false)).await;
        assert_eq!(p.authenticated, Some(false));
        // A failure of one profile neither demotes nor authenticates another,
        // and neither touches the base provider's Default verdict.
        assert_eq!(cached_profile_auth_verdict(&work), Some(true));
        cache().demote(&profile_auth_cache_key(&personal));
        assert_eq!(cached_profile_auth_verdict(&work), Some(true));
        assert_ne!(
            Some(profile_auth_cache_key(&work).as_str()),
            auth_cache_key("codex")
        );
        assert_eq!(probes.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// Subprocess harness with clean HOME and a failing `npx` (no `_npx` cache)
    /// and complete Intent-managed bundled copies of Claude Code and Codex
    /// under `$HOME/.local/share/intent/providers/bundled-cli`.
    #[cfg(unix)]
    fn bundled_cli_auth_subprocess() -> bool {
        use intent_providers::installed_cli::InstalledCli;
        use std::os::unix::fs::PermissionsExt;
        use std::process::{Command, Stdio};
        if std::env::var_os("INTENT_TEST_BUNDLED_AUTH_CHILD").is_some() {
            return false;
        }
        let dir = unique_temp_dir("bundled-cli-auth");
        let bin = dir.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        for (name, script) in [
            ("shell", "#!/bin/sh\nexit 0\n"),
            ("npx", "#!/bin/sh\n: > \"$HOME/npx-called\"\nexit 1\n"),
        ] {
            let path = bin.join(name);
            std::fs::write(&path, script).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let root = crate::bundled_cli::root_in(dir.path()).unwrap();
        for (provider_id, cli, script) in [
            (
                "claude-code",
                InstalledCli::Claude,
                r#"#!/bin/sh
[ "$*" = 'auth status' ] || exit 64
if [ -n "$CLAUDE_CONFIG_DIR" ] && [ -f "$CLAUDE_CONFIG_DIR/auth-reply" ]; then
  cat "$CLAUDE_CONFIG_DIR/auth-reply"
else
  cat "$HOME/claude-auth-reply"
fi
"#,
            ),
            (
                "codex",
                InstalledCli::Codex,
                r#"#!/bin/sh
[ "$*" = 'login status' ] || exit 64
[ -f "$HOME/codex-logged-in" ]
"#,
            ),
        ] {
            let bundled = intent_providers::adapter_cli::missing_fallback(provider_id).unwrap();
            let version_dir = crate::bundled_cli::version_dir(&root, &bundled);
            let bundled_bin = version_dir.join("node_modules/.bin");
            std::fs::create_dir_all(&bundled_bin).unwrap();
            let exe = bundled_bin.join(cli.command());
            std::fs::write(&exe, script).unwrap();
            std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
            std::fs::write(version_dir.join(".intent-bundled-ready"), bundled.spec()).unwrap();
        }

        let log_path = dir.path().join("test.log");
        let log = std::fs::File::create(&log_path).unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "provider_auth::tests::bundled_cli_auth_probes_without_host_cli_or_npx_cache",
                "--nocapture",
                "--test-threads=1",
            ])
            .env_clear()
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|value| ("LLVM_PROFILE_FILE", value)))
            .env("INTENT_TEST_BUNDLED_AUTH_CHILD", "1")
            .env("HOME", dir.path())
            .env("USERPROFILE", dir.path())
            .env("SHELL", bin.join("shell"))
            .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log));
        let mut child = intentd_test_support::GuardedChild::spawn(&mut command).unwrap();
        let status = child
            .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(60)))
            .unwrap()
            .expect("isolated bundled-cli auth test timed out");
        assert!(
            status.success(),
            "{}",
            std::fs::read_to_string(log_path).unwrap()
        );
        true
    }

    /// Regression: guided Claude login installs `@anthropic-ai/claude-code`
    /// under Intent's `bundled-cli` directory rather than npm's `_npx` cache.
    /// `host.providerAuthStatus` and `profile_auth_status` must probe an
    /// existing complete bundled CLI (Claude Code and Codex) directly without
    /// downloading or requiring an `_npx` cache hit, and a forced post-login
    /// probe must clear any pre-login runtime demotion on the base key.
    #[cfg(unix)]
    #[tokio::test]
    async fn bundled_cli_auth_probes_without_host_cli_or_npx_cache() {
        if bundled_cli_auth_subprocess() {
            return;
        }
        let home = std::path::PathBuf::from(std::env::var_os("HOME").unwrap());

        // 1. Default Claude Code via bundled CLI (logged in with identity, then logged out).
        std::fs::write(
            home.join("claude-auth-reply"),
            r#"{"loggedIn":true,"email":"ubuntu@example.com","orgName":"Acme","subscriptionType":"max"}"#,
        )
        .unwrap();
        let claude_verdict = fallback_probe("claude-code")
            .expect("claude-code fallback probe")
            .await;
        assert_eq!(claude_verdict.authenticated, Some(true));
        assert_eq!(
            claude_verdict.identity,
            Some(AuthIdentity {
                email: Some("ubuntu@example.com".into()),
                org_name: Some("Acme".into()),
                subscription_type: Some("max".into()),
            })
        );
        assert!(
            !home.join("npx-called").exists(),
            "existing bundled CLI must be probed directly without calling npx"
        );

        std::fs::write(home.join("claude-auth-reply"), r#"{"loggedIn":false}"#).unwrap();
        let claude_out = fallback_probe("claude-code")
            .expect("claude-code fallback probe")
            .await;
        assert_eq!(claude_out.authenticated, Some(false));
        assert!(claude_out.identity.is_none());

        // 2. Default Codex via bundled CLI (logged out, then logged in).
        let codex_out = fallback_probe("codex").expect("codex fallback probe").await;
        assert_eq!(codex_out.authenticated, Some(false));
        std::fs::write(home.join("codex-logged-in"), "1").unwrap();
        let codex_in = fallback_probe("codex").expect("codex fallback probe").await;
        assert_eq!(codex_in.authenticated, Some(true));
        assert!(
            !home.join("npx-called").exists(),
            "existing bundled Codex CLI must be probed directly without calling npx"
        );

        // 3. Full `provider_auth_status` + pre-login demotion clearing + `profile_auth_status`
        // when no host `claude` CLI exists anywhere in enhanced_path_dirs.
        if resolve_probe_binary("claude-code", None).is_none() {
            std::fs::write(
                home.join("claude-auth-reply"),
                r#"{"loggedIn":true,"email":"ubuntu@example.com","subscriptionType":"pro"}"#,
            )
            .unwrap();
            demote_auth_verdict("claude-code");
            assert_eq!(cached_auth_verdict("claude-code"), Some(false));

            let forced = provider_auth_status(Some("claude-code"), true, &HashMap::new())
                .await
                .expect("forced status");
            assert_eq!(
                forced["providers"][0],
                json!({
                    "id": "claude-code",
                    "authenticated": true,
                    "identity": {
                        "email": "ubuntu@example.com",
                        "subscriptionType": "pro"
                    }
                })
            );
            assert_ne!(
                cached_auth_verdict("claude-code"),
                Some(false),
                "forced post-login probe must clear pre-login runtime demotion"
            );
            let cached = provider_auth_status(Some("claude-code"), false, &HashMap::new())
                .await
                .expect("cached status");
            assert_eq!(cached["providers"][0]["authenticated"], json!(true));

            // Named Claude Code profile with isolated CLAUDE_CONFIG_DIR.
            let profile_dir = home.join("work-claude");
            std::fs::create_dir_all(&profile_dir).unwrap();
            std::fs::write(
                profile_dir.join("auth-reply"),
                r#"{"loggedIn":true,"email":"work@example.com"}"#,
            )
            .unwrap();
            let work_profile = profile(
                "claude-code@work",
                "f1",
                &[("CLAUDE_CONFIG_DIR", Some(profile_dir.to_str().unwrap()))],
            );
            let entry = profile_auth_status(work_profile, true, None).await;
            assert_eq!(
                entry,
                json!({
                    "id": "claude-code@work",
                    "authenticated": true,
                    "identity": { "email": "work@example.com" }
                })
            );
            assert!(
                !home.join("npx-called").exists(),
                "full status and profile probes must not call npx when bundled CLI exists"
            );
        }
    }
}
