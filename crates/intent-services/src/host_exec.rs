//! Daemon-owned one-shot process exec for `host.exec` (PROTOCOL §5.14).
//!
//! Spawns `command` with `args` on the daemon host (no shell interpolation —
//! `argv` only), captures stdout/stderr/exit code, and enforces a
//! workspace-containment guard on `cwd` in the same spirit as `file_ops`:
//! a lexical resolve against the workspace root (component-aware
//! `Path::starts_with`, so sibling paths like `/tmp/ws2` cannot escape a
//! `/tmp/ws` root) followed by a symlink-aware canonicalize re-check
//! ([`enforce_cwd_symlink_containment`], intent-hq/intent#3847) so a symlink
//! inside the root cannot point the spawn outside it.
//! Reuses the process-group leader + `kill_on_drop` discipline (`mcp_servers` /
//! `intent-acp::spawn`) so a `timeoutMs` reaps the whole tree (no orphaned
//! grandchildren). The child env is assembled with a strict precedence:
//! caller-supplied `env` wins, then the daemon's own process env (a var
//! already set in `std::env` is never overridden), and allow-listed
//! credential vars captured from the login shell
//! (`intent_core::path_utils::login_shell_credential_env`) fill gaps only.
//! PATH is enriched via `intent_providers::enhanced_path` (caller `env["PATH"]`
//! still wins). Secret-safe: no env values — captured or otherwise — are ever
//! logged, traced, or returned; only stdout/stderr/exitCode/timedOut cross
//! the wire.
//!
//! This is a one-shot primitive: long-lived / streaming processes stay on the
//! `script.*` / `terminal.*` surface (§5.8, §12).

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use intent_core::{WorkspaceApi, WorkspaceId};
use intent_providers::enhanced_path;
use serde_json::{json, Map, Value};
use tokio::io::AsyncReadExt;
use tokio::process::Command;

use crate::file_ops;

/// Grace period between SIGTERM and SIGKILL when reaping a timed-out child,
/// mirroring `mcp_servers::reap`'s `TERM_GRACE`.
#[cfg(unix)]
const TERM_GRACE: Duration = Duration::from_millis(500);

/// How long a timed-out command waits for a killed child to exit before
/// returning `timedOut: true`, and how often a shutdown/stop reap re-kills
/// (and logs) a child that has not exited yet.
const REAP_WAIT: Duration = Duration::from_secs(2);

/// Longest wait for stdout/stderr pipes to reach EOF once a timed-out or
/// stopped child has been reaped. Buffered bytes from an exited process are
/// readable immediately; anything still open past this window is an escaped
/// process holding the pipe fd, which must not push cleanup past the caller's
/// eval budget.
const PIPE_DRAIN_WAIT: Duration = Duration::from_millis(500);

/// Wire error codes surfaced by `host.exec` (PROTOCOL §9: `-32602` for invalid
/// params, `-32603` for internal execution failures).
pub const INVALID_PARAMS: i32 = -32602;
pub const INTERNAL_ERROR: i32 = -32603;

/// Settings-driven allow/deny hook seam (v1: stub always allows). The daemon
/// composition root will plug a real policy later; for now the seam exists so
/// callers can gate exec without changing the wire contract.
pub trait ExecPolicy: Send + Sync {
    /// `Ok(())` allows the invocation; `Err(reason)` rejects it with `reason`
    /// surfaced as `-32603` at the transport layer.
    ///
    /// # Errors
    ///
    /// Returns `Err(reason)` when the policy rejects the invocation.
    fn evaluate(&self, command: &str, args: &[String]) -> Result<(), String>;
}

/// v1 stub: every command is allowed. The seam is what matters; policies land
/// separately behind this trait.
pub(crate) struct AllowAllPolicy;

impl ExecPolicy for AllowAllPolicy {
    fn evaluate(&self, _command: &str, _args: &[String]) -> Result<(), String> {
        Ok(())
    }
}

/// Parsed `host.exec` params. `command` is required; `args`/`env` default empty;
/// `cwd` requires `workspace_id` so the containment guard has a root to check
/// against. `timeout_ms` capped by [`MAX_TIMEOUT_MS`].
#[derive(Debug)]
pub struct HostExecArgs {
    pub command: String,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub env: BTreeMap<String, String>,
    pub timeout_ms: Option<u64>,
    pub workspace_id: Option<String>,
}

/// Upper bound on `timeoutMs` to keep a runaway request from wedging the daemon
/// (10 minutes matches the outer bound on other short-lived host probes).
pub(crate) const MAX_TIMEOUT_MS: u64 = 10 * 60 * 1000;

/// A `host.exec` failure with the error code the transport should surface.
#[derive(Debug)]
pub struct HostExecError {
    pub code: i32,
    pub message: String,
    /// The JSON-RPC `error.data`, when the failure documents one.
    pub data: Option<serde_json::Value>,
    pub kind: HostExecErrorKind,
}

/// Why a `host.exec` call failed, beyond its wire code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostExecErrorKind {
    /// The request or the command failed.
    Failure,
    /// The daemon is shutting down: the call was refused or its command was
    /// reaped. It maps to [`intent_core::Error::ShuttingDown`].
    ShuttingDown,
    /// A cloud tenant runs nothing on the server host
    /// (`intent_core::TenantKind::Cloud`). It maps to
    /// [`intent_core::Error::CloudManaged`]; `data` carries
    /// `{ code: "cloud-managed", detail }`.
    CloudManaged,
    /// A self-hosted orchestrator refuses pod-local execution by default
    /// unless `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1` is set. It maps
    /// to [`intent_core::Error::OrchestratorMode`]; `data` carries
    /// `{ code: "orchestrator-mode", detail }`.
    OrchestratorMode,
}

impl HostExecError {
    /// `what` is refused for a cloud tenant: `-32003`, `data.code:
    /// "cloud-managed"`.
    pub(crate) fn cloud_managed(what: &str) -> Self {
        let detail = format!("{what} runs only on a machine for an Intent cloud tenant");
        Self {
            code: -32003,
            data: Some(serde_json::json!({
                "code": intent_core::CLOUD_MANAGED_CODE,
                "detail": detail,
            })),
            message: format!("Managed by Intent cloud: {detail}"),
            kind: HostExecErrorKind::CloudManaged,
        }
    }

    /// `what` is refused on a self-hosted orchestrator whose head execution
    /// opt-in is disabled: `-32003`, `data.code: "orchestrator-mode"`.
    pub(crate) fn orchestrator_mode(what: &str) -> Self {
        let detail = intent_core::orchestrator_head_execution_refusal_message(what);
        Self {
            code: -32003,
            data: Some(serde_json::json!({
                "code": "orchestrator-mode",
                "detail": detail,
            })),
            message: format!("Not available on an orchestrator: {detail}"),
            kind: HostExecErrorKind::OrchestratorMode,
        }
    }

    fn invalid(msg: impl Into<String>) -> Self {
        Self {
            code: INVALID_PARAMS,
            message: msg.into(),
            data: None,
            kind: HostExecErrorKind::Failure,
        }
    }
    fn internal(msg: impl Into<String>) -> Self {
        Self {
            code: INTERNAL_ERROR,
            message: msg.into(),
            data: None,
            kind: HostExecErrorKind::Failure,
        }
    }
    pub(crate) fn shutting_down(msg: impl Into<String>) -> Self {
        Self {
            kind: HostExecErrorKind::ShuttingDown,
            ..Self::internal(msg)
        }
    }
}

/// Parse a JSON-RPC params object into [`HostExecArgs`]. Rejects a missing /
/// empty `command`, non-string `args`/`env`, and negative `timeoutMs`.
///
/// # Errors
///
/// Returns an invalid-params `HostExecError` when required parameters are missing or malformed.
pub fn parse_args(params: &Map<String, Value>) -> Result<HostExecArgs, HostExecError> {
    // `secretEnv` belongs to the agent `ws.host.exec` binding only (PROTOCOL
    // §5.56): the agent path resolves and strips it before parsing, so its
    // presence here means a client connection, which has no agent identity.
    if params.contains_key("secretEnv") {
        return Err(HostExecError::invalid(
            "Invalid parameter: secretEnv is only available to agents through ws.host.exec",
        ));
    }
    let command = params
        .get("command")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| HostExecError::invalid("Missing required parameter: command"))?
        .to_string();
    let args: Vec<String> = match params.get("args") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(a)) => {
            let mut out = Vec::with_capacity(a.len());
            for v in a {
                match v.as_str() {
                    Some(s) => out.push(s.to_string()),
                    None => {
                        return Err(HostExecError::invalid(
                            "Invalid parameter: args must be an array of strings",
                        ))
                    }
                }
            }
            out
        }
        _ => {
            return Err(HostExecError::invalid(
                "Invalid parameter: args must be an array of strings",
            ))
        }
    };
    let env = match params.get("env") {
        None | Some(Value::Null) => BTreeMap::new(),
        Some(Value::Object(o)) => {
            let mut out = BTreeMap::new();
            for (k, v) in o {
                match v.as_str() {
                    Some(s) => {
                        out.insert(k.clone(), s.to_string());
                    }
                    None => {
                        return Err(HostExecError::invalid(
                            "Invalid parameter: env values must be strings",
                        ))
                    }
                }
            }
            out
        }
        _ => {
            return Err(HostExecError::invalid(
                "Invalid parameter: env must be an object of string values",
            ))
        }
    };
    let cwd = params
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::to_string)
        .filter(|s| !s.is_empty());
    let workspace_id = params
        .get("workspaceId")
        .and_then(Value::as_str)
        .map(str::to_string)
        .filter(|s| !s.is_empty());
    let timeout_ms = match params.get("timeoutMs") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let n = v.as_u64().ok_or_else(|| {
                HostExecError::invalid("Invalid parameter: timeoutMs must be a positive integer")
            })?;
            Some(n.min(MAX_TIMEOUT_MS))
        }
    };
    if cwd.is_some() && workspace_id.is_none() {
        return Err(HostExecError::invalid(
            "Invalid parameter: cwd requires workspaceId for the containment guard",
        ));
    }
    Ok(HostExecArgs {
        command,
        args,
        cwd,
        env,
        timeout_ms,
        workspace_id,
    })
}

/// Lexical `..`/`.` normalization (mirrors `file_ops::normalize_lexical`,
/// duplicated here because `file_ops` keeps it crate-private).
fn normalize_lexical(p: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in p.components() {
        match comp {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Node-style `path.resolve(base, rel)` (mirrors `file_ops::node_resolve`):
/// absolute `rel` wins; otherwise join onto an absolute `base`. Unlike Node's
/// `path.resolve`, an empty or non-absolute `base` is an explicit error rather
/// than a silent rebase onto the daemon's CWD — the containment guard cannot
/// be honoured against a base we didn't choose, and quietly falling back to
/// `std::env::current_dir()` is the same archetype as the fixed terminal-cwd
/// escape (a caller thinks it constrained the exec to a workspace root; the
/// daemon-CWD fallback lets it escape).
fn node_resolve(base: &str, rel: &str) -> Result<PathBuf, HostExecError> {
    let rel_path = Path::new(rel);
    let combined = if rel_path.is_absolute() {
        PathBuf::from(rel)
    } else {
        let base_path = Path::new(base);
        if !base_path.is_absolute() {
            return Err(HostExecError::internal(
                "cwd resolution requires an absolute workspace root",
            ));
        }
        base_path.join(rel)
    };
    Ok(normalize_lexical(&combined))
}

/// Resolve the workspace filesystem root, then apply the same lexical
/// prefix-check `file_ops` uses. An empty root (unset `worktreePath`/`path`)
/// rejects any `cwd` — the containment guard cannot be enforced without one.
/// Every agent is contained to the workspace root.
/// Public so the streaming surface (`host_exec_stream`) can reuse the guard
/// bit-identically instead of re-deriving it.
pub(crate) async fn resolve_cwd_within_workspace(
    api: &dyn WorkspaceApi,
    workspace_id: &str,
    cwd: &str,
    _caller_agent_id: Option<&intent_core::AgentId>,
) -> Result<PathBuf, HostExecError> {
    let ws = api
        .get_workspace(WorkspaceId::from(workspace_id))
        .await
        .map_err(|e| HostExecError::internal(format!("workspace lookup failed: {e}")))?;

    let root = file_ops::workspace_root(&ws);

    if root.is_empty() {
        return Err(HostExecError::internal(
            "Access denied: workspace has no filesystem root",
        ));
    }
    let full = node_resolve(&root, cwd)?;
    if !cwd_within_root(Path::new(&root), &full) {
        return Err(HostExecError::internal(
            "Access denied: cwd outside workspace",
        ));
    }
    enforce_cwd_symlink_containment(&root, &full)?;
    Ok(full)
}

/// Symlink-aware second gate on the exec `cwd` (intent-hq/intent#3847),
/// applied AFTER the lexical [`cwd_within_root`] check passes: the lexical
/// guard cannot see a symlink inside the root pointing outside it — the
/// spawned child would chdir through it and run outside the workspace. The
/// cwd must exist for the spawn to succeed anyway, so canonicalize it
/// directly (no deepest-ancestor handling needed, unlike the `file.*` write
/// path) and re-check against the canonicalized root with the same
/// component-aware boundary; any canonicalize failure (missing cwd, broken
/// symlink) fails closed with the existing containment message.
///
/// Residual TOCTOU window (accepted, NOT a guarantee): between this check
/// and `Command::spawn`, a concurrently running local process could swap the
/// verified cwd for an out-of-root symlink and the child would chdir through
/// it. Winning that race requires already having concurrent code execution
/// on the daemon host, which is outside this guard's threat model
/// (intent-hq/intent#3847 covers planted static symlinks, which this gate
/// fully closes); see `file_ops::enforce_symlink_containment` for the same
/// accepted residual on the `file.*` path.
fn enforce_cwd_symlink_containment(root: &str, full: &Path) -> Result<(), HostExecError> {
    let denied = || HostExecError::internal("Access denied: cwd outside workspace");
    // Internal-only containment gate: both operands stay verbatim on Windows so
    // `starts_with` matches even when a nested path exceeds MAX_PATH, and
    // neither canonical path escapes this function.
    #[expect(clippy::disallowed_methods)]
    let canon_root = std::fs::canonicalize(root).map_err(|_| denied())?;
    #[expect(clippy::disallowed_methods)]
    let canon_full = std::fs::canonicalize(full).map_err(|_| denied())?;
    if !cwd_within_root(&canon_root, &canon_full) {
        return Err(denied());
    }
    Ok(())
}

/// Component-aware containment check for the `cwd` guard: a raw-string
/// `starts_with` on `root` admits sibling prefixes (root `/tmp/ws` wrongly
/// matches `/tmp/ws2`); `Path::starts_with` compares whole components, so
/// only `/tmp/ws` and `/tmp/ws/…` are accepted.
fn cwd_within_root(root: &Path, full: &Path) -> bool {
    full.starts_with(root)
}

/// Default `cwd` for an exec that names a workspace but supplies no explicit
/// `cwd`: the workspace's filesystem root, so relative paths in the command
/// (e.g. `git -C .worktrees/x`) resolve against the workspace instead of the
/// daemon's own process cwd (intent-hq/monorepo#3231 — in-hook `git fetch`
/// silently ran from the daemon's cwd). Falls back to `None` (daemon cwd)
/// when the workspace cannot be loaded, has no filesystem root (remote /
/// skip-worktree rows), or the root no longer exists on disk (`current_dir`
/// on a missing path would fail the spawn outright), preserving the previous
/// behavior for rootless workspaces — there is no caller-supplied `cwd`
/// here, so the fallback is a functional default, not a containment escape.
pub(crate) async fn default_cwd_for_workspace(
    api: &dyn WorkspaceApi,
    workspace_id: &str,
) -> Option<PathBuf> {
    let ws = api
        .get_workspace(WorkspaceId::from(workspace_id))
        .await
        .ok()?;
    let root = file_ops::workspace_root(&ws);
    if root.is_empty() {
        return None;
    }
    let path = PathBuf::from(root);
    if path.is_dir() {
        Some(path)
    } else {
        None
    }
}

/// Assemble the tokio `Command` for a validated exec request. Pipes stdio,
/// sets `kill_on_drop`, puts the child in its own process group (unix), and
/// assembles the child env per the precedence contract in the module doc
/// (caller `env` > daemon process env > captured login-shell credential vars;
/// enhanced PATH with caller `env["PATH"]` winning). Exposed for tests.
#[must_use]
pub fn build_command(args: &HostExecArgs, cwd_resolved: Option<&Path>) -> Command {
    build_command_with_captured(
        args,
        cwd_resolved,
        intent_core::path_utils::login_shell_credential_env(),
    )
}

/// Injectable core of [`build_command`]: `captured` is the login-shell
/// credential env map. Production passes the process-global cached capture;
/// tests inject a fake map so they never spawn a real shell.
fn build_command_with_captured(
    args: &HostExecArgs,
    cwd_resolved: Option<&Path>,
    captured: &BTreeMap<String, String>,
) -> Command {
    let mut cmd = Command::new(&args.command);
    cmd.args(&args.args);
    if let Some(dir) = cwd_resolved {
        cmd.current_dir(dir);
    }
    // Captured login-shell credential vars fill gaps only: a var already in
    // the daemon's own process env is inherited untouched, and the caller's
    // `env` (applied last, below) still wins.
    for (k, v) in captured_env_to_apply(captured, &args.env, |k| std::env::var_os(k).is_some()) {
        cmd.env(k, v);
    }
    // Enrich PATH so a user-supplied `env["PATH"]` still wins if provided.
    cmd.env("PATH", enhanced_path(None));
    // Commit-identity `GIT_*` vars resolved from the exec's cwd repository
    // (intent-hq/intent#4142) — same config chain `git.commit` uses; nothing
    // is set when no identity resolves, a var already in the daemon's own env
    // is inherited untouched, and the caller's `env` (below) wins.
    for (k, v) in intent_git::identity::commit_identity_env(cwd_resolved) {
        cmd.env(k, v);
    }
    // Strip macOS launchd's `XPC_FLAGS` before applying caller overrides so
    // inherited launchd state does not break child DNS resolution.
    cmd.env_remove(intent_acp::spawn::LAUNCHD_XPC_FLAGS_ENV);
    for (k, v) in &args.env {
        cmd.env(k, v);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    cmd
}

/// Select which captured login-shell credential vars to apply to a spawn:
/// only those absent from BOTH the caller's `env` map and the daemon's own
/// process env (probed via `daemon_env_has`). Pure so tests can drive the
/// precedence contract without a real shell or process-env mutation.
/// SECRET SAFETY: values are credentials — never log or serialize them.
fn captured_env_to_apply<'a>(
    captured: &'a BTreeMap<String, String>,
    caller_env: &BTreeMap<String, String>,
    daemon_env_has: impl Fn(&str) -> bool,
) -> Vec<(&'a str, &'a str)> {
    captured
        .iter()
        .filter(|(k, _)| !caller_env.contains_key(k.as_str()) && !daemon_env_has(k))
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect()
}

/// Signal a whole process group by its leader pid (pgid == pid via
/// `process_group`). Mirrors `mcp_servers::kill_group`.
#[cfg(unix)]
fn kill_group(pid: u32, sig: nix::sys::signal::Signal) {
    use nix::sys::signal::killpg;
    use nix::unistd::Pid;
    let _ = killpg(Pid::from_raw(pid.cast_signed()), sig);
}

/// Whether no process remains in process group `pid` (`killpg(pgid, 0)`
/// returns `ESRCH`).
#[cfg(unix)]
fn process_group_empty(pid: u32) -> bool {
    use nix::errno::Errno;
    use nix::sys::signal::killpg;
    use nix::unistd::Pid;
    matches!(
        killpg(Pid::from_raw(pid.cast_signed()), None),
        Err(Errno::ESRCH)
    )
}

/// Execute one `host.exec` request end-to-end: validate policy + `cwd`, spawn,
/// wait (with `timeoutMs`), reap the process group on timeout, and collect
/// stdout/stderr. Returns the `{ stdout, stderr, exitCode, timedOut? }` JSON.
///
/// # Errors
///
/// Returns an internal `HostExecError` if the policy rejects the command, `cwd` cannot be resolved, or spawning/waiting on the process fails.
pub async fn run(
    api: &dyn WorkspaceApi,
    args: HostExecArgs,
    policy: &dyn ExecPolicy,
) -> Result<Value, HostExecError> {
    let cwd_resolved = prepare(api, &args, policy).await?;
    run_prepared(args, cwd_resolved, std::future::pending()).await
}

async fn prepare(
    api: &dyn WorkspaceApi,
    args: &HostExecArgs,
    policy: &dyn ExecPolicy,
) -> Result<Option<PathBuf>, HostExecError> {
    // Every local `host.exec` (wire, agent binding, hooks) prepares here,
    // after any route to a machine home: a cloud tenant runs nothing on the
    // server host, and a self-hosted orchestrator refuses pod-local execution
    // unless `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1` is set.
    if api.tenant_kind().is_cloud() {
        return Err(HostExecError::cloud_managed("host.exec"));
    }
    if !api.host_isolation_policy().allow_head_execution {
        return Err(HostExecError::orchestrator_mode("host.exec"));
    }
    policy
        .evaluate(&args.command, &args.args)
        .map_err(HostExecError::internal)?;

    let cwd_resolved = match (args.cwd.as_deref(), args.workspace_id.as_deref()) {
        (Some(cwd), Some(ws_id)) => {
            Some(resolve_cwd_within_workspace(api, ws_id, cwd, None).await?)
        }
        // No explicit `cwd` but a workspace caller: default to the workspace
        // root (monorepo#3231) instead of inheriting the daemon's cwd.
        (None, Some(ws_id)) => default_cwd_for_workspace(api, ws_id).await,
        _ => None,
    };

    Ok(cwd_resolved)
}

async fn run_prepared(
    args: HostExecArgs,
    cwd_resolved: Option<PathBuf>,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<Value, HostExecError> {
    let mut cmd = build_command(&args, cwd_resolved.as_deref());
    let leaf = host_exec_workload().apply_tokio(&mut cmd);
    let mut child = cmd
        .spawn()
        .map_err(|e| HostExecError::internal(format!("spawn failed: {}: {e}", args.command)))?;
    let pid = child.id();
    let mut stdout_reader = child.stdout.take();
    let mut stderr_reader = child.stderr.take();

    let mut stdout_buf = Vec::new();
    let mut stderr_buf = Vec::new();
    // Drain stdout and stderr to EOF before reaping the direct child so its
    // pid/pgid stays kernel-pinned if the leader exits early while a same-group
    // subprocess still holds the pipes open.
    let wait_fut = async {
        let stdout_task = async {
            if let Some(r) = stdout_reader.as_mut() {
                let _ = r.read_to_end(&mut stdout_buf).await;
            }
        };
        let stderr_task = async {
            if let Some(r) = stderr_reader.as_mut() {
                let _ = r.read_to_end(&mut stderr_buf).await;
            }
        };
        tokio::join!(stdout_task, stderr_task);
        child.wait().await
    };

    let deadline = async {
        match args.timeout_ms {
            Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
            None => std::future::pending().await,
        }
    };
    let mut shutting_down = false;
    let completed = tokio::select! {
        biased;
        () = shutdown => { shutting_down = true; None },
        result = wait_fut => Some(result),
        () = deadline => None,
    };
    let (wait_result, timed_out) = if let Some(status) = completed {
        (Some(status), false)
    } else {
        // Reap the whole process group: SIGTERM → grace → SIGKILL,
        // plus a snapshot-before-kill descendant sweep for anything
        // that escaped into its own process group
        // (`intent_acp::descendant_sweep`). Because `wait_fut` does not reap
        // `child` until both pipes close, `pid` stays pinned as our process
        // group even when the direct leader already exited while a same-group
        // subprocess held stdout/stderr open. On non-Unix explicitly kill the
        // direct child before awaiting it: kill_on_drop cannot help while this
        // scope is still waiting for that child to exit.
        #[cfg(unix)]
        let reaped: Option<std::io::Result<std::process::ExitStatus>> = {
            let mut waited = None;
            if let Some(pid) = pid {
                let descendants = intent_acp::descendant_pids(pid).await;
                kill_group(pid, nix::sys::signal::Signal::SIGTERM);
                let grace_deadline = tokio::time::Instant::now() + TERM_GRACE;
                if let Ok(status) = tokio::time::timeout_at(grace_deadline, child.wait()).await {
                    waited = Some(status);
                    // The leader exited (or was already a zombie), so wait out
                    // any remaining grace only while other same-group members
                    // are still alive, then SIGKILL survivors in the group.
                    let mut empty = process_group_empty(pid);
                    while !empty && tokio::time::Instant::now() < grace_deadline {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        empty = process_group_empty(pid);
                    }
                    if !empty {
                        kill_group(pid, nix::sys::signal::Signal::SIGKILL);
                    }
                } else {
                    kill_group(pid, nix::sys::signal::Signal::SIGKILL);
                    if let Ok(status) =
                        tokio::time::timeout(Duration::from_millis(50), child.wait()).await
                    {
                        waited = Some(status);
                    }
                }
                if let Some(leaf) = &leaf {
                    leaf.kill();
                }
                intent_acp::sweep_escaped_descendants(&descendants).await;
            } else if let Some(leaf) = &leaf {
                leaf.kill();
            }
            waited
        };
        #[cfg(not(unix))]
        let reaped: Option<std::io::Result<std::process::ExitStatus>> =
            if let Ok(Some(status)) = child.try_wait() {
                if let Some(leaf) = &leaf {
                    leaf.kill();
                }
                Some(Ok(status))
            } else {
                let _ = pid;
                child.start_kill().map_err(|error| {
                    HostExecError::internal(format!("command cancellation failed: {error}"))
                })?;
                if let Some(leaf) = &leaf {
                    leaf.kill();
                }
                None
            };
        // On shutdown / home-call stop, keep owning the child until its exit
        // is observed (re-killing every `REAP_WAIT`) so a stopped home call is
        // never counted as cleaned up while its command still runs. On an
        // ordinary timeout, bound the wait to `REAP_WAIT` so a stuck child
        // cannot push cleanup past the caller's eval budget.
        let status = if let Some(status) = reaped {
            Some(status)
        } else {
            loop {
                if let Ok(status) = tokio::time::timeout(REAP_WAIT, child.wait()).await {
                    break Some(status);
                }
                tracing::warn!(pid = ?pid, command = %args.command, "host.exec: a killed command has not exited yet");
                #[cfg(unix)]
                if let Some(pid) = pid {
                    kill_group(pid, nix::sys::signal::Signal::SIGKILL);
                }
                let _ = child.start_kill();
                if !shutting_down {
                    break None;
                }
            }
        };
        // Best-effort concurrent drain of whatever the child produced before
        // the kill, bounded: a pipe an escaped process still holds open never
        // keeps the reap past [`PIPE_DRAIN_WAIT`].
        let _ = tokio::time::timeout(PIPE_DRAIN_WAIT, async {
            let out_drain = async {
                if let Some(mut r) = stdout_reader.take() {
                    let _ = r.read_to_end(&mut stdout_buf).await;
                }
            };
            let err_drain = async {
                if let Some(mut r) = stderr_reader.take() {
                    let _ = r.read_to_end(&mut stderr_buf).await;
                }
            };
            tokio::join!(out_drain, err_drain);
        })
        .await;
        (status, true)
    };
    if shutting_down {
        return Err(HostExecError::shutting_down("daemon shutting down"));
    }

    let status = wait_result
        .transpose()
        .map_err(|e| HostExecError::internal(format!("wait failed: {e}")))?;
    let exit_code = status.and_then(|s| s.code()).unwrap_or(-1);
    let mut result = json!({
        "stdout": String::from_utf8_lossy(&stdout_buf),
        "stderr": String::from_utf8_lossy(&stderr_buf),
        "exitCode": exit_code,
    });
    if timed_out {
        result["timedOut"] = json!(true);
    }
    if let Some(reason) = memory_limit_reason(status.is_some_and(|s| s.success()), leaf.as_ref()) {
        result["exitReason"] = json!(reason);
    }
    Ok(result)
}

/// The workload every `host.exec` / `host.execStream` child runs as
/// (intent-hq/intent#9809). The label carries no argv: it can hold secrets.
pub(crate) fn host_exec_workload() -> intent_core::workload::Workload {
    intent_core::workload::Workload::new(intent_core::workload::WorkloadKind::HostExec, "host.exec")
}

/// `exitReason: memoryLimit` for a failed command whose leaf cgroup saw an
/// OOM kill.
pub(crate) fn memory_limit_reason(
    success: bool,
    leaf: Option<&intent_core::workload::Leaf>,
) -> Option<intent_core::ExitReason> {
    (!success && leaf.is_some_and(|leaf| leaf.oom_kills() > 0))
        .then_some(intent_core::ExitReason::MemoryLimit)
}

/// Owns one-shot command completion even if the requesting task is cancelled.
/// Shutdown interrupts external command waits, reaps their owned process trees,
/// and joins cleanup before the daemon closes its store.
#[derive(Default)]
pub struct HostExecRuntime {
    tasks: std::sync::Arc<crate::delivery_tasks::DeliveryTasks>,
}

impl HostExecRuntime {
    /// Cancel external waits without aborting process-tree cleanup.
    pub fn begin_shutdown(&self) {
        self.tasks.close();
    }

    /// Wait until every admitted command has completed its owned cleanup.
    pub async fn shutdown(&self) {
        self.tasks.shutdown().await;
    }

    /// Execute using the ordinary host.exec policy with daemon shutdown ownership.
    ///
    /// # Errors
    /// Returns validation/execution errors, or an internal shutdown error.
    pub async fn run(
        &self,
        api: &dyn WorkspaceApi,
        args: HostExecArgs,
    ) -> Result<Value, HostExecError> {
        self.run_until(api, args, std::future::pending()).await
    }

    /// [`Self::run`], ended early when `stop` resolves: the command's
    /// process tree is reaped as at shutdown, and the call returns only
    /// after that cleanup.
    ///
    /// # Errors
    /// Returns validation/execution errors, or an internal error when
    /// stopped or shutting down.
    pub async fn run_until(
        &self,
        api: &dyn WorkspaceApi,
        args: HostExecArgs,
        stop: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Result<Value, HostExecError> {
        let cwd = prepare(api, &args, &AllowAllPolicy).await?;
        let tasks = self.tasks.clone();
        let (result, done) = tokio::sync::oneshot::channel();
        let Some(_handle) = self.tasks.spawn_draining(async move {
            let stopped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let ended = {
                let stopped = stopped.clone();
                async move {
                    tokio::select! {
                        () = tasks.closed() => {}
                        () = stop => stopped.store(true, std::sync::atomic::Ordering::SeqCst),
                    }
                }
            };
            let outcome = run_prepared(args, cwd, ended).await;
            // A stop reaps the command as shutdown does; it is reported as
            // what it is.
            let outcome = match outcome {
                Err(_) if stopped.load(std::sync::atomic::Ordering::SeqCst) => {
                    Err(HostExecError::internal("host.exec stopped"))
                }
                outcome => outcome,
            };
            let _ = result.send(outcome);
        }) else {
            return Err(HostExecError::shutting_down("daemon shutting down"));
        };
        done.await
            .map_err(|_| HostExecError::internal("host.exec worker failed"))?
    }

    /// Execute an agent request with its workspace fixed as the containment root.
    ///
    /// # Errors
    /// Returns validation, execution or shutdown errors.
    pub async fn run_for_workspace(
        &self,
        api: &dyn WorkspaceApi,
        workspace_id: WorkspaceId,
        params: Value,
    ) -> intent_core::Result<Value> {
        let args = workspace_args(&workspace_id, params)?;
        self.run(api, args).await.map_err(domain_err)
    }
}

/// Convenience for the transport layer: run with the default v1 policy.
///
/// # Errors
///
/// Returns an internal `HostExecError` if `cwd` cannot be resolved or spawning/waiting on the process fails.
pub async fn run_default(
    api: &dyn WorkspaceApi,
    args: HostExecArgs,
) -> Result<Value, HostExecError> {
    static POLICY: AllowAllPolicy = AllowAllPolicy;
    run(api, args, &POLICY).await
}

/// `WorkspaceApi::host_exec` seam for the `ws.host.exec` binding: parse the
/// raw JS args object, pin the containment root to the calling workspace (any
/// caller-supplied `workspaceId` is overwritten before parsing), run with the
/// default policy, and fold [`HostExecError`] codes onto the domain error enum
/// (`-32602` → `InvalidParams`, else `Internal`).
///
/// # Errors
///
/// Returns `Error::InvalidParams` when `params` is not an object or fails validation; execution failures surface as `Error::Internal`.
pub async fn run_for_workspace(
    api: &dyn WorkspaceApi,
    workspace_id: WorkspaceId,
    params: Value,
) -> intent_core::Result<Value> {
    let args = workspace_args(&workspace_id, params)?;
    run_default(api, args).await.map_err(domain_err)
}

fn workspace_args(workspace_id: &WorkspaceId, params: Value) -> intent_core::Result<HostExecArgs> {
    let mut map = match params {
        Value::Object(m) => m,
        Value::Null => Map::new(),
        _ => {
            return Err(intent_core::Error::InvalidParams(
                "host.exec args must be an object".to_string(),
            ))
        }
    };
    map.insert(
        "workspaceId".to_string(),
        Value::String(workspace_id.as_str().to_string()),
    );
    parse_args(&map).map_err(domain_err)
}

/// Fold a [`HostExecError`] onto the domain error enum for the trait seam.
pub(crate) fn domain_err(e: HostExecError) -> intent_core::Error {
    match e.kind {
        HostExecErrorKind::ShuttingDown => return intent_core::Error::ShuttingDown,
        HostExecErrorKind::CloudManaged => {
            let detail = e
                .data
                .as_ref()
                .and_then(|data| data.get("detail"))
                .and_then(Value::as_str)
                .map_or_else(|| e.message.clone(), str::to_owned);
            return intent_core::Error::CloudManaged(detail);
        }
        HostExecErrorKind::OrchestratorMode => {
            let detail = e
                .data
                .as_ref()
                .and_then(|data| data.get("detail"))
                .and_then(Value::as_str)
                .map_or_else(|| e.message.clone(), str::to_owned);
            return intent_core::Error::OrchestratorMode(detail);
        }
        HostExecErrorKind::Failure => {}
    }
    match e.code {
        INVALID_PARAMS => intent_core::Error::InvalidParams(e.message),
        _ => intent_core::Error::Internal(e.message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn domain_err_maps_only_the_shutdown_kind_to_shutting_down() {
        assert!(matches!(
            domain_err(HostExecError::shutting_down("daemon shutting down")),
            intent_core::Error::ShuttingDown
        ));
        assert!(matches!(
            domain_err(HostExecError::internal("daemon shutting down")),
            intent_core::Error::Internal(_)
        ));
        assert!(matches!(
            domain_err(HostExecError::invalid("bad")),
            intent_core::Error::InvalidParams(_)
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_reaps_a_command_without_timeout_after_its_caller_is_cancelled() {
        let tmp = crate::test_support::test_tempdir("intentd-exec-shutdown-");
        let store = intent_store::Store::open(&tmp.path().join("store.db"))
            .await
            .unwrap();
        let services = crate::Services::new_isolated(store.clone());
        let runtime = services.host_exec_runtime();
        let pid_file = tmp.path().join("pid");
        let fifo = tmp.path().join("gate");
        let args = parse_args(&map(&json!({
            "command": "sh",
            "args": ["-c", "mkfifo \"$2\"; echo $$ > \"$1\"; read line < \"$2\"", "shutdown-child", pid_file, fifo]
        }))).unwrap();
        let caller_runtime = runtime.clone();
        let caller = tokio::spawn(async move { caller_runtime.run(&services, args).await });
        let pid = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            async {
                loop {
                    if let Ok(pid) = std::fs::read_to_string(&pid_file) {
                        if let Ok(pid) = pid.trim().parse::<i32>() {
                            break pid;
                        }
                    }
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .unwrap();
        // The caller disappearing must not detach the command from shutdown.
        caller.abort();
        let _ = caller.await;
        runtime.begin_shutdown();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            runtime.shutdown(),
        )
        .await
        .unwrap();
        assert!(nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_err());
        store.close().await;
    }

    /// A stopped command whose output pipe an escaped process (its own
    /// session, no longer a descendant) still holds open: the reap gives up
    /// on the drain after its bound instead of waiting for that process,
    /// which outlives the test's hang guard.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_stopped_commands_reap_is_bounded_by_an_escaped_pipe_holder() {
        let tmp = crate::test_support::test_tempdir("intentd-exec-reap-");
        let store = intent_store::Store::open(&tmp.path().join("store.db"))
            .await
            .unwrap();
        let services = crate::Services::new_isolated(store.clone());
        let runtime = services.host_exec_runtime();
        let pid_file = tmp.path().join("escaped");
        let args = parse_args(&map(&json!({
            "command": "sh",
            "args": ["-c", "(setsid sh -c 'echo $$ > \"$1\"; exec sleep 600' escaped \"$1\" &); exec sleep 60", "reap-child", pid_file]
        })))
        .unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let call = {
            let runtime = runtime.clone();
            tokio::spawn(async move {
                runtime
                    .run_until(&services, args, async move {
                        let _ = stopped.await;
                    })
                    .await
            })
        };
        let escaped = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            async {
                loop {
                    if let Ok(pid) = std::fs::read_to_string(&pid_file) {
                        if let Ok(pid) = pid.trim().parse::<i32>() {
                            break pid;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
        )
        .await
        .unwrap();
        stop.send(()).unwrap();
        let ended = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(30)),
            call,
        )
        .await
        .expect("the reap waited on the escaped process")
        .unwrap();
        let escaped = nix::unistd::Pid::from_raw(escaped);
        let _ = nix::sys::signal::kill(escaped, nix::sys::signal::Signal::SIGKILL);
        assert_eq!(ended.unwrap_err().message, "host.exec stopped");
        store.close().await;
    }

    fn map(v: &Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap_or_default()
    }

    #[test]
    fn parse_args_requires_command() {
        let err = parse_args(&map(&json!({}))).unwrap_err();
        assert_eq!(err.code, INVALID_PARAMS);
        assert!(err.message.contains("command"));
    }

    #[test]
    fn parse_args_rejects_non_string_args() {
        let err = parse_args(&map(&json!({ "command": "echo", "args": [1, 2] }))).unwrap_err();
        assert_eq!(err.code, INVALID_PARAMS);
    }

    #[test]
    fn parse_args_caps_timeout() {
        let a = parse_args(&map(&json!({
            "command": "echo",
            "timeoutMs": MAX_TIMEOUT_MS + 1_000,
        })))
        .unwrap();
        assert_eq!(a.timeout_ms, Some(MAX_TIMEOUT_MS));
    }

    #[test]
    fn parse_args_cwd_requires_workspace_id() {
        let err = parse_args(&map(&json!({ "command": "echo", "cwd": "/tmp" }))).unwrap_err();
        assert_eq!(err.code, INVALID_PARAMS);
        assert!(err.message.contains("workspaceId"));
    }

    #[test]
    fn parse_args_defaults_are_empty() {
        let a = parse_args(&map(&json!({ "command": "echo" }))).unwrap();
        assert!(a.args.is_empty());
        assert!(a.env.is_empty());
        assert!(a.cwd.is_none());
        assert!(a.timeout_ms.is_none());
    }

    #[test]
    fn allow_all_policy_never_rejects() {
        let p = AllowAllPolicy;
        assert!(p.evaluate("rm", &["-rf".into(), "/".into()]).is_ok());
    }

    #[test]
    fn cwd_within_root_rejects_sibling_prefix() {
        // Raw-string `starts_with` would wrongly admit `/tmp/ws2` when the
        // root is `/tmp/ws`; the component-aware guard must reject it while
        // still admitting genuine subdirectories.
        let root = Path::new("/tmp/ws");
        assert!(!cwd_within_root(root, Path::new("/tmp/ws2")));
        assert!(!cwd_within_root(root, Path::new("/tmp/ws-other")));
        assert!(cwd_within_root(root, Path::new("/tmp/ws")));
        assert!(cwd_within_root(root, Path::new("/tmp/ws/sub")));
        assert!(cwd_within_root(root, Path::new("/tmp/ws/sub/nested")));
    }

    #[test]
    fn node_resolve_rejects_empty_base() {
        let err = node_resolve("", "sub").unwrap_err();
        assert_eq!(err.code, INTERNAL_ERROR);
        assert!(err.message.contains("absolute workspace root"));
    }

    #[test]
    fn node_resolve_rejects_relative_base() {
        let err = node_resolve("relative/base", "sub").unwrap_err();
        assert_eq!(err.code, INTERNAL_ERROR);
        assert!(err.message.contains("absolute workspace root"));
    }

    #[test]
    fn node_resolve_joins_absolute_base() {
        let full = node_resolve("/tmp/ws", "sub/nested").unwrap();
        assert_eq!(full, PathBuf::from("/tmp/ws/sub/nested"));
    }

    #[test]
    fn node_resolve_absolute_rel_wins() {
        let full = node_resolve("/tmp/ws", "/other/abs").unwrap();
        assert_eq!(full, PathBuf::from("/other/abs"));
    }

    fn btree(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn captured_env_fills_gap_when_absent_everywhere() {
        let captured = btree(&[("CODEX_TEST_FAKE", "from-shell")]);
        let caller = BTreeMap::new();
        let applied = captured_env_to_apply(&captured, &caller, |_| false);
        assert_eq!(applied, vec![("CODEX_TEST_FAKE", "from-shell")]);
    }

    #[test]
    fn captured_env_never_overrides_daemon_env() {
        let captured = btree(&[
            ("CODEX_TEST_FAKE", "from-shell"),
            ("CODEX_TEST_OTHER", "fills-gap"),
        ]);
        let caller = BTreeMap::new();
        let applied = captured_env_to_apply(&captured, &caller, |k| k == "CODEX_TEST_FAKE");
        assert_eq!(applied, vec![("CODEX_TEST_OTHER", "fills-gap")]);
    }

    #[test]
    fn caller_env_suppresses_captured_var() {
        let captured = btree(&[("CODEX_TEST_FAKE", "from-shell")]);
        let caller = btree(&[("CODEX_TEST_FAKE", "caller-wins")]);
        let applied = captured_env_to_apply(&captured, &caller, |_| false);
        assert!(applied.is_empty(), "caller env suppresses captured var");
    }

    /// Collect the explicitly-set env of a built command for assertions.
    fn cmd_envs(cmd: &Command) -> BTreeMap<String, String> {
        cmd.as_std()
            .get_envs()
            .filter_map(|(k, v)| {
                Some((
                    k.to_str()?.to_string(),
                    v?.to_str().unwrap_or_default().to_string(),
                ))
            })
            .collect()
    }

    #[test]
    fn build_command_applies_captured_under_caller_env() {
        // Var names chosen to be absent from any real process env so the
        // std::env probe inside the builder sees a genuine gap.
        let args = HostExecArgs {
            command: "echo".to_string(),
            args: vec![],
            cwd: None,
            env: btree(&[("INTENT_TEST_OVERRIDDEN", "caller-wins")]),
            timeout_ms: None,
            workspace_id: None,
        };
        let captured = btree(&[
            ("INTENT_TEST_CAPTURED", "from-shell"),
            ("INTENT_TEST_OVERRIDDEN", "from-shell"),
        ]);
        let cmd = build_command_with_captured(&args, None, &captured);
        let envs = cmd_envs(&cmd);
        assert_eq!(
            envs.get("INTENT_TEST_CAPTURED").map(String::as_str),
            Some("from-shell")
        );
        assert_eq!(
            envs.get("INTENT_TEST_OVERRIDDEN").map(String::as_str),
            Some("caller-wins"),
            "caller env wins over captured"
        );
    }

    #[test]
    fn build_command_scrubs_launchd_xpc_flags_unless_caller_overrides() {
        let mut captured = BTreeMap::new();
        captured.insert(
            intent_acp::spawn::LAUNCHD_XPC_FLAGS_ENV.to_string(),
            "0x2".to_string(),
        );
        let args = HostExecArgs {
            command: "echo".to_string(),
            args: vec![],
            cwd: None,
            env: BTreeMap::new(),
            timeout_ms: None,
            workspace_id: None,
        };
        let cmd = build_command_with_captured(&args, None, &captured);
        assert!(cmd
            .as_std()
            .get_envs()
            .any(|(k, v)| k == intent_acp::spawn::LAUNCHD_XPC_FLAGS_ENV && v.is_none()));

        let override_args = HostExecArgs {
            env: btree(&[(intent_acp::spawn::LAUNCHD_XPC_FLAGS_ENV, "explicit")]),
            ..args
        };
        let override_cmd = build_command_with_captured(&override_args, None, &captured);
        assert_eq!(
            cmd_envs(&override_cmd)
                .get(intent_acp::spawn::LAUNCHD_XPC_FLAGS_ENV)
                .map(String::as_str),
            Some("explicit")
        );
    }

    /// intent-hq/intent#4142: an exec resolved into a repository cwd carries
    /// the commit-identity `GIT_*` vars; a caller-set key still wins, and no
    /// cwd means no identity vars. The four vars are unset for the test's
    /// lifetime: the harness itself may inherit them (agent-spawned shells
    /// do, post-#4142), and `commit_identity_env` correctly gap-fills nothing
    /// then (intent-hq/monorepo#4191).
    #[test]
    fn build_command_injects_commit_identity_caller_wins() {
        let _env = crate::agent_manager::tests::EnvGuard::apply(&[
            ("GIT_AUTHOR_NAME", None),
            ("GIT_AUTHOR_EMAIL", None),
            ("GIT_COMMITTER_NAME", None),
            ("GIT_COMMITTER_EMAIL", None),
        ]);
        let dir = std::env::temp_dir().join(format!(
            "intentd-hostexec-identity-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let repo = git2::Repository::init(&dir).unwrap();
        let mut cfg = repo.config().unwrap();
        cfg.set_str("user.name", "Exec Test").unwrap();
        cfg.set_str("user.email", "exec@example.com").unwrap();
        drop(cfg);

        let args = HostExecArgs {
            command: "echo".to_string(),
            args: vec![],
            cwd: None,
            env: btree(&[("GIT_AUTHOR_NAME", "caller-wins")]),
            timeout_ms: None,
            workspace_id: None,
        };
        let cmd = build_command_with_captured(&args, Some(&dir), &BTreeMap::new());
        let envs = cmd_envs(&cmd);
        assert_eq!(
            envs.get("GIT_AUTHOR_EMAIL").map(String::as_str),
            Some("exec@example.com")
        );
        assert_eq!(
            envs.get("GIT_COMMITTER_NAME").map(String::as_str),
            Some("Exec Test")
        );
        assert_eq!(
            envs.get("GIT_AUTHOR_NAME").map(String::as_str),
            Some("caller-wins"),
            "caller env wins over injected identity"
        );

        let no_cwd = build_command_with_captured(&args, None, &BTreeMap::new());
        assert!(
            !cmd_envs(&no_cwd).contains_key("GIT_AUTHOR_EMAIL"),
            "no cwd must inject no identity vars"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_command_captured_path_never_clobbers_enhanced_path() {
        // PATH is always present in the daemon's process env (and cargo
        // test's), so a captured PATH is filtered out and the enhanced PATH
        // set by the builder survives.
        assert!(std::env::var_os("PATH").is_some(), "test env has PATH");
        let args = HostExecArgs {
            command: "echo".to_string(),
            args: vec![],
            cwd: None,
            env: BTreeMap::new(),
            timeout_ms: None,
            workspace_id: None,
        };
        let captured = btree(&[("PATH", "/captured/only")]);
        let cmd = build_command_with_captured(&args, None, &captured);
        let envs = cmd_envs(&cmd);
        assert_ne!(
            envs.get("PATH").map(String::as_str),
            Some("/captured/only"),
            "captured PATH must not clobber the enhanced PATH"
        );
    }

    /// Canonicalized tempdir root for the symlink-gate tests (the OS temp
    /// dir may itself be a symlink, e.g. macOS `/var` → `/private/var`).
    #[cfg(unix)]
    fn canon_tempdir(prefix: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("{prefix}{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        intent_core::canonicalize(&path).unwrap()
    }

    /// HIGH-severity regression (intent-hq/intent#3847, Finding 3): a symlink
    /// inside the workspace pointing outside it passes the lexical
    /// `cwd_within_root` guard, but the spawned child chdir's through it and
    /// runs OUTSIDE the root — the symlink-aware gate must reject it with the
    /// existing containment message. In-root symlinks and plain subdirs keep
    /// resolving, and a missing cwd fails closed.
    #[cfg(unix)]
    #[test]
    fn cwd_symlink_escape_rejected_in_root_links_allowed() {
        use std::os::unix::fs::symlink;
        let outside = canon_tempdir("intentd-hostexec-outside-");
        let root_path = canon_tempdir("intentd-hostexec-root-");
        let root = root_path.to_string_lossy().into_owned();

        symlink(&outside, root_path.join("escape")).unwrap();
        std::fs::create_dir_all(root_path.join("sub")).unwrap();
        symlink(root_path.join("sub"), root_path.join("alias")).unwrap();

        // Lexical guard passes for the escaping link…
        let full = node_resolve(&root, "escape").unwrap();
        assert!(cwd_within_root(Path::new(&root), &full));
        // …but the symlink-aware gate rejects it.
        let err = enforce_cwd_symlink_containment(&root, &full).unwrap_err();
        assert_eq!(err.code, INTERNAL_ERROR);
        assert!(err.message.contains("cwd outside workspace"), "{err:?}");

        // In-root symlink and plain subdir still pass.
        let alias = node_resolve(&root, "alias").unwrap();
        assert!(enforce_cwd_symlink_containment(&root, &alias).is_ok());
        let sub = node_resolve(&root, "sub").unwrap();
        assert!(enforce_cwd_symlink_containment(&root, &sub).is_ok());

        // Non-existent cwd fails closed (canonicalize error path).
        let missing = node_resolve(&root, "missing").unwrap();
        let err = enforce_cwd_symlink_containment(&root, &missing).unwrap_err();
        assert!(err.message.contains("cwd outside workspace"), "{err:?}");

        let _ = std::fs::remove_dir_all(&root_path);
        let _ = std::fs::remove_dir_all(&outside);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timed_out_term_trapping_command_reaps_and_preserves_partial_output() {
        let tmp = crate::test_support::test_tempdir("intentd-exec-term-trap-");
        let store = intent_store::Store::open(&tmp.path().join("store.db"))
            .await
            .unwrap();
        let services = crate::Services::new_isolated(store.clone());
        let args = parse_args(&map(&json!({
            "command": "sh",
            "args": ["-c", "trap '' TERM; printf 'before-timeout\\n'; sleep 60"],
            "timeoutMs": 500,
        })))
        .unwrap();
        let result = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            run_default(&services, args),
        )
        .await
        .expect("timed-out TERM-trapping command must finish reaping promptly")
        .unwrap();
        assert_eq!(result["timedOut"], json!(true), "{result}");
        assert!(
            result["stdout"]
                .as_str()
                .unwrap_or("")
                .contains("before-timeout"),
            "partial stdout before timeout must survive: {result}"
        );
        store.close().await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn timed_out_command_with_escaped_pipe_holder_returns_within_bounded_cleanup() {
        let tmp = crate::test_support::test_tempdir("intentd-exec-timeout-pipe-");
        let store = intent_store::Store::open(&tmp.path().join("store.db"))
            .await
            .unwrap();
        let services = crate::Services::new_isolated(store.clone());
        let pid_file = tmp.path().join("escaped");
        let args = parse_args(&map(&json!({
            "command": "sh",
            "args": [
                "-c",
                "trap '' TERM; printf 'partial-out\\n'; (setsid sh -c 'echo $$ > \"$1\"; exec sleep 600' escaped \"$1\" &); sleep 60",
                "timeout-pipe",
                pid_file,
            ],
            "timeoutMs": 500,
        })))
        .unwrap();
        let result = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            run_default(&services, args),
        )
        .await
        .expect("escaped pipe holder must not stall post-timeout cleanup")
        .unwrap();
        if let Ok(raw) = std::fs::read_to_string(&pid_file) {
            if let Ok(pid) = raw.trim().parse::<i32>() {
                let _ = nix::sys::signal::kill(
                    nix::unistd::Pid::from_raw(pid),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
        }
        assert_eq!(result["timedOut"], json!(true), "{result}");
        assert!(
            result["stdout"]
                .as_str()
                .unwrap_or("")
                .contains("partial-out"),
            "partial stdout before timeout must survive: {result}"
        );
        store.close().await;
    }

    /// Regression: when the direct child exits early while a background
    /// subprocess in the same process group still holds stdout/stderr open
    /// (and traps SIGTERM), timeout cleanup must still signal the process
    /// group through SIGTERM -> SIGKILL so the subprocess does not survive
    /// orphaned on platforms without cgroup containment (e.g. macOS).
    #[cfg(unix)]
    #[tokio::test]
    async fn timed_out_already_exited_leader_still_reaps_same_group_subprocess() {
        let tmp = crate::test_support::test_tempdir("intentd-exec-exited-leader-");
        let store = intent_store::Store::open(&tmp.path().join("store.db"))
            .await
            .unwrap();
        let services = crate::Services::new_isolated(store.clone());
        let pid_file = tmp.path().join("sub.pid");
        let args = parse_args(&map(&json!({
            "command": "sh",
            "args": [
                "-c",
                "sh -c 'trap \"\" TERM; echo $$ > \"$1\"; exec sleep 60' sub \"$1\" & exit 0",
                "exited-leader",
                pid_file,
            ],
            "timeoutMs": 1_000,
        })))
        .unwrap();
        let result = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            run_default(&services, args),
        )
        .await
        .expect("timed-out exited-leader command must finish reaping promptly")
        .unwrap();
        assert_eq!(result["timedOut"], json!(true), "{result}");
        let sub_pid: i32 = std::fs::read_to_string(&pid_file)
            .expect("subprocess must have written its pid before timeout")
            .trim()
            .parse()
            .expect("valid subprocess pid");
        let nix_pid = nix::unistd::Pid::from_raw(sub_pid);
        let dead = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            async {
                loop {
                    if nix::sys::signal::kill(nix_pid, None).is_err() {
                        break true;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            },
        )
        .await
        .unwrap_or(false);
        if !dead {
            let _ = nix::sys::signal::kill(nix_pid, nix::sys::signal::Signal::SIGKILL);
        }
        assert!(
            dead,
            "same-group subprocess {sub_pid} must be reaped even when the leader already exited"
        );
        store.close().await;
    }
}
