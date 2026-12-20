//! `app.exec.run` (PROTOCOL §5.60 M3): one command run by intentd for an
//! app, inside the granted command list.
//!
//! No shell unless `allowShell` is granted and `shell: true` is asked: the
//! program is spawned directly with its args (like `execFile`). The child
//! gets a sanitized environment, never the daemon's, runs in its own
//! process group (on Windows a Job Object, [`job`]), and the whole group is
//! killed on timeout, on session end, and when the call is dropped (the
//! daemon stops). Output is capped per stream, and every provided secret
//! value of the app is redacted from it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use intent_core::apps::{app_invalid_params, AppError};
use intent_core::Error;
use serde_json::{json, Map, Value};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _};

use super::scopes::{effective_binding, is_command_entry, is_program_name, Scopes, SHELL_BINDING};

#[cfg(windows)]
#[path = "exec/job_windows.rs"]
mod job;

/// How a prompt shows a shell call.
#[cfg(unix)]
pub(crate) const SHELL_PREFIX: &str = "sh -c";
#[cfg(windows)]
pub(crate) const SHELL_PREFIX: &str = "cmd.exe /d /s /c";

pub(crate) const MAX_OUTPUT_BYTES: usize = 1024 * 1024;
const MAX_ARGS: usize = 1024;
const MAX_ARG_BYTES: usize = 32 * 1024;
const MAX_ENV: usize = 128;
const MAX_SECRET_ENV: usize = 16;
const MAX_STDIN_BYTES: usize = 1024 * 1024;
const DEFAULT_TIMEOUT_MS: u64 = 30_000;
const KILL_GRACE: Duration = Duration::from_secs(2);
/// Extra bytes kept past the cap so a secret that starts before the cap is
/// redacted whole before the output is cut (secret values are ≤ 8192 bytes).
const REDACT_SLACK: usize = 8192;

/// Daemon variables the child inherits (§5.60 "Environment").
#[cfg(unix)]
const INHERITED: &[&str] = &[
    "PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "TZ", "TMPDIR",
];
#[cfg(windows)]
const INHERITED: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "LANG",
    "TZ",
    "TMPDIR",
    "SystemRoot",
    "ComSpec",
    "PATHEXT",
    "USERPROFILE",
    "TEMP",
    "TMP",
];

/// Names never accepted in `env` / `secretEnv` and never set from the
/// daemon.
pub(crate) fn is_forbidden_env(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "LD_PRELOAD" | "LD_LIBRARY_PATH" | "LD_AUDIT" | "NODE_OPTIONS" | "ELECTRON_RUN_AS_NODE"
    ) || upper.starts_with("DYLD_")
        || upper.starts_with("INTENTD_")
        || upper.starts_with("INTENT_")
}

fn is_env_name(name: &str) -> bool {
    let mut b = name.bytes();
    name.len() <= 128
        && b.next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
        && b.all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

/// The sanitized base environment (§5.60 "Environment"), before `env` and
/// `secretEnv`.
pub(crate) fn base_env(
    daemon: impl IntoIterator<Item = (String, String)>,
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (k, v) in daemon {
        let k = env_key(&k);
        let inherit = INHERITED.iter().any(|i| env_key(i) == k) || k.starts_with("LC_");
        if inherit && !is_forbidden_env(&k) {
            out.insert(k, v);
        }
    }
    out.insert("TERM".into(), "dumb".into());
    out
}

/// The key an environment name is stored under. Windows names are
/// case-insensitive (`Path` is `PATH`), so they are kept in upper case and
/// a later `env` entry replaces the inherited one; Unix names are exact.
pub(crate) fn env_key(name: &str) -> String {
    if cfg!(windows) {
        name.to_ascii_uppercase()
    } else {
        name.to_owned()
    }
}

fn command_not_found(command: &str) -> Error {
    AppError::params(
        "command-not-found",
        format!("command not found: {command}"),
        json!({ "command": command }),
    )
    .into_error()
}

fn process_killed() -> Error {
    AppError::service(
        "process-killed",
        "the process was killed because the app session ended",
        json!({}),
    )
    .into_error()
}

/// A validated run request.
pub(crate) struct ExecRequest {
    pub(crate) command: String,
    pub(crate) args: Vec<String>,
    pub(crate) shell: bool,
    pub(crate) cwd: Option<String>,
    env: Vec<(String, String)>,
    /// `(env name, secret name)`.
    pub(crate) secret_env: Vec<(String, String)>,
    stdin: Option<String>,
    pub(crate) timeout_ms: u64,
    max_output: usize,
}

fn string_map(params: &Map<String, Value>, key: &str) -> Result<Vec<(String, String)>, Error> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Object(m)) => m
            .iter()
            .map(|(k, v)| {
                v.as_str()
                    .map(|v| (k.clone(), v.to_owned()))
                    .ok_or_else(|| app_invalid_params(format!("{key} values must be strings")))
            })
            .collect(),
        Some(_) => Err(app_invalid_params(format!("{key} must be an object"))),
    }
}

pub(crate) fn parse_request(params: &Map<String, Value>) -> Result<ExecRequest, Error> {
    let command = match params.get("command") {
        Some(Value::String(c)) if !c.is_empty() && !c.contains('\0') => c.clone(),
        None | Some(Value::Null) => return Err(app_invalid_params("command is required")),
        Some(_) => {
            return Err(app_invalid_params(
                "command must be a non-empty string without NUL",
            ))
        }
    };
    let shell = super::opt_bool(params, "shell")?;
    let args = match params.get("args") {
        None | Some(Value::Null) => None,
        Some(Value::Array(items)) => {
            if items.len() > MAX_ARGS {
                return Err(app_invalid_params("args has more than 1024 entries"));
            }
            Some(
                items
                    .iter()
                    .map(|a| match a.as_str() {
                        Some(s) if s.len() <= MAX_ARG_BYTES && !s.contains('\0') => {
                            Ok(s.to_owned())
                        }
                        _ => Err(app_invalid_params(
                            "args must be strings of at most 32 KiB without NUL",
                        )),
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            )
        }
        Some(_) => return Err(app_invalid_params("args must be an array")),
    };
    if shell && args.is_some() {
        return Err(app_invalid_params("a shell call has no args"));
    }
    if !shell && !is_command_entry(&command) {
        return Err(app_invalid_params(
            "command must be a program name or an absolute path",
        ));
    }
    let cwd = super::opt_str(params, "cwd")?.map(str::to_owned);
    let env = string_map(params, "env")?;
    if env.len() > MAX_ENV {
        return Err(app_invalid_params("env has more than 128 entries"));
    }
    for (k, v) in &env {
        if !is_env_name(k) || is_forbidden_env(k) {
            return Err(app_invalid_params(format!("env name {k:?} is not allowed")));
        }
        if v.len() > MAX_ARG_BYTES || v.contains('\0') {
            return Err(app_invalid_params(
                "env values must be at most 32 KiB without NUL",
            ));
        }
    }
    let secret_env = string_map(params, "secretEnv")?;
    if secret_env.len() > MAX_SECRET_ENV {
        return Err(app_invalid_params("secretEnv has more than 16 entries"));
    }
    for (k, _) in &secret_env {
        if !is_env_name(k) || is_forbidden_env(k) {
            return Err(app_invalid_params(format!(
                "secretEnv name {k:?} is not allowed"
            )));
        }
    }
    let stdin = super::opt_str(params, "stdin")?.map(str::to_owned);
    if stdin.as_ref().is_some_and(|s| s.len() > MAX_STDIN_BYTES) {
        return Err(app_invalid_params("stdin is larger than 1 MiB"));
    }
    let timeout_ms = super::opt_u64(params, "timeoutMs")?.unwrap_or(DEFAULT_TIMEOUT_MS);
    if !(1000..=120_000).contains(&timeout_ms) {
        return Err(app_invalid_params("timeoutMs must be 1000–120000"));
    }
    let max_output = super::opt_u64(params, "maxOutputBytes")?.unwrap_or(MAX_OUTPUT_BYTES as u64);
    if !(1..=MAX_OUTPUT_BYTES as u64).contains(&max_output) {
        return Err(app_invalid_params("maxOutputBytes must be 1–1048576"));
    }
    Ok(ExecRequest {
        command,
        args: args.unwrap_or_default(),
        shell,
        cwd,
        env,
        secret_env,
        stdin,
        timeout_ms,
        max_output: usize::try_from(max_output).unwrap_or(MAX_OUTPUT_BYTES),
    })
}

/// The `commands` entry this call matches (`"*"`, the command itself, or
/// `"$SHELL"`), after the scope check.
pub(crate) fn check_scope(grant: &Scopes, req: &ExecRequest) -> Result<String, Error> {
    let Some(exec) = grant.exec.as_ref() else {
        return Err(super::network::scope_denied("no exec scope is granted"));
    };
    if req.shell {
        if !exec.allow_shell {
            return Err(super::network::scope_denied("shell calls are not granted"));
        }
        return Ok(SHELL_BINDING.to_owned());
    }
    if exec.commands == ["*"] {
        return Ok("*".to_owned());
    }
    if exec.commands.contains(&req.command) {
        Ok(req.command.clone())
    } else {
        Err(super::network::scope_denied(format!(
            "command {} is not granted",
            req.command
        )))
    }
}

/// The secret env of a call: each secret granted, bound to `entry`, and
/// provided.
pub(crate) fn secret_env_values(
    grant: &Scopes,
    entry: &str,
    pairs: &[(String, String)],
    secrets: &BTreeMap<String, zeroize::Zeroizing<String>>,
) -> Result<Vec<(String, String)>, Error> {
    let granted = grant
        .secrets
        .as_ref()
        .map(|s| s.names.clone())
        .unwrap_or_default();
    let mut out = Vec::with_capacity(pairs.len());
    for (env_name, secret) in pairs {
        let bound = granted.contains(secret)
            && effective_binding(grant, secret)
                .commands
                .iter()
                .any(|c| c == entry);
        if !bound {
            return Err(super::network::secret_not_bound(secret));
        }
        let value = secrets
            .get(secret)
            .ok_or_else(|| super::network::secret_missing(secret))?;
        out.push((env_name.clone(), value.as_str().to_owned()));
    }
    Ok(out)
}

fn is_executable_file(p: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(p) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(windows)]
    {
        // Windows runs a file by its extension.
        p.extension().is_some_and(|e| {
            ["exe", "com", "cmd", "bat"]
                .iter()
                .any(|x| e.eq_ignore_ascii_case(x))
        })
    }
}

/// A spawn failure: `invalid-params` for an argument Windows cannot pass
/// to a `.cmd` / `.bat` program unchanged, else `command-not-found`.
fn spawn_error(e: &std::io::Error, command: &str) -> Error {
    if cfg!(windows) && e.kind() == std::io::ErrorKind::InvalidInput {
        return app_invalid_params("an argument cannot be passed to a batch file unchanged");
    }
    command_not_found(command)
}

/// Resolve the program: a name on the sanitized `PATH`, or an absolute path
/// to an executable regular file.
pub(crate) fn resolve_program(command: &str, path_var: Option<&str>) -> Result<PathBuf, Error> {
    let p = Path::new(command);
    if p.is_absolute() {
        return if is_executable_file(p) {
            Ok(p.to_path_buf())
        } else {
            Err(command_not_found(command))
        };
    }
    if !is_program_name(command) {
        return Err(command_not_found(command));
    }
    for dir in std::env::split_paths(path_var.unwrap_or("")) {
        if !dir.is_absolute() {
            continue;
        }
        let candidate = dir.join(command);
        if is_executable_file(&candidate) {
            return Ok(candidate);
        }
        #[cfg(windows)]
        for ext in [".exe", ".cmd", ".bat", ".com"] {
            let c = dir.join(format!("{command}{ext}"));
            if is_executable_file(&c) {
                return Ok(c);
            }
        }
    }
    Err(command_not_found(command))
}

/// Replace every provided secret value with `[REDACTED:<NAME>]`, longest
/// value first so a value that contains another is redacted whole.
pub(crate) fn redact(text: &str, secrets: &BTreeMap<String, zeroize::Zeroizing<String>>) -> String {
    let mut pairs: Vec<(&String, &zeroize::Zeroizing<String>)> =
        secrets.iter().filter(|(_, v)| !v.is_empty()).collect();
    pairs.sort_by_key(|(_, v)| std::cmp::Reverse(v.len()));
    let mut out = text.to_owned();
    for (name, value) in pairs {
        if out.contains(value.as_str()) {
            out = out.replace(value.as_str(), &format!("[REDACTED:{name}]"));
        }
    }
    out
}

/// Cut `s` to at most `max` bytes at a char boundary.
fn cut(mut s: String, max: usize) -> (String, bool) {
    if s.len() <= max {
        return (s, false);
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s.truncate(end);
    (s, true)
}

async fn read_capped(mut r: impl AsyncRead + Unpin, keep: usize) -> (Vec<u8>, bool) {
    let mut buf = Vec::new();
    let mut more = false;
    let mut chunk = vec![0u8; 64 * 1024];
    loop {
        match r.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let room = keep.saturating_sub(buf.len());
                if n > room {
                    more = true;
                }
                buf.extend_from_slice(&chunk[..n.min(room)]);
            }
        }
    }
    (buf, more)
}

/// Kills the child's process group when dropped before the child was
/// reaped (the call was cancelled or the daemon stops).
#[cfg(unix)]
struct GroupGuard {
    pid: Option<u32>,
}

#[cfg(unix)]
impl GroupGuard {
    fn signal(&self, kill: bool) {
        if let Some(pid) = self.pid.and_then(|p| i32::try_from(p).ok()) {
            let sig = if kill {
                nix::sys::signal::Signal::SIGKILL
            } else {
                nix::sys::signal::Signal::SIGTERM
            };
            let _ = nix::sys::signal::killpg(nix::unistd::Pid::from_raw(pid), sig);
        }
    }

    /// The group is gone (or about to be): a later drop does nothing.
    fn disarm(&mut self) {
        self.pid = None;
    }
}

#[cfg(unix)]
impl Drop for GroupGuard {
    fn drop(&mut self) {
        if self.pid.is_some() {
            self.signal(true);
        }
    }
}

/// The call's Job Object. Windows has no `SIGTERM`: every signal
/// terminates the job at once. Dropping the guard closes the job handle,
/// and `KILL_ON_JOB_CLOSE` kills what is left.
#[cfg(windows)]
struct GroupGuard {
    job: Option<job::Job>,
}

#[cfg(windows)]
impl GroupGuard {
    fn signal(&self, _kill: bool) {
        if let Some(job) = &self.job {
            job.terminate();
        }
    }

    fn disarm(&mut self) {
        self.job = None;
    }
}

#[cfg(unix)]
fn signal_name(status: std::process::ExitStatus) -> Option<String> {
    use std::os::unix::process::ExitStatusExt as _;
    status.signal().map(|n| {
        nix::sys::signal::Signal::try_from(n)
            .map_or_else(|_| format!("SIG{n}"), |s| s.as_str().to_owned())
    })
}

#[cfg(windows)]
fn signal_name(_status: std::process::ExitStatus) -> Option<String> {
    None
}

/// Where a call runs and what it sees.
pub(crate) struct Prepared {
    pub(crate) program: PathBuf,
    pub(crate) argv: Vec<String>,
    /// Appended to the command line as is, after `argv` (the quoted
    /// script of a Windows shell call; `cmd.exe` does not parse MSVC
    /// escapes).
    #[cfg(windows)]
    pub(crate) raw_arg: Option<String>,
    pub(crate) cwd: PathBuf,
    pub(crate) env: BTreeMap<String, String>,
}

/// Build the program, argv and environment of a scoped call.
pub(crate) fn prepare(
    req: &ExecRequest,
    cwd: PathBuf,
    secret_env: Vec<(String, String)>,
) -> Result<Prepared, Error> {
    let mut env = base_env(std::env::vars());
    for (k, v) in &req.env {
        env.insert(env_key(k), v.clone());
    }
    for (k, v) in secret_env {
        env.insert(env_key(&k), v);
    }
    let (program, argv, raw_arg) = if req.shell {
        #[cfg(unix)]
        {
            (
                PathBuf::from("/bin/sh"),
                vec!["-c".to_owned(), req.command.clone()],
                None,
            )
        }
        #[cfg(windows)]
        {
            // `/s` strips the outer quotes and runs the rest verbatim.
            (
                windows_cmd(),
                vec!["/d".into(), "/s".into(), "/c".into()],
                Some(format!("\"{}\"", req.command)),
            )
        }
    } else {
        (
            resolve_program(&req.command, env.get("PATH").map(String::as_str))?,
            req.args.clone(),
            None,
        )
    };
    #[cfg(unix)]
    let _: Option<String> = raw_arg;
    Ok(Prepared {
        program,
        argv,
        #[cfg(windows)]
        raw_arg,
        cwd,
        env,
    })
}

/// The absolute `cmd.exe` of the system (never one found on `PATH` or in
/// the daemon's directory).
#[cfg(windows)]
fn windows_cmd() -> PathBuf {
    std::env::var_os("SystemRoot")
        .map_or_else(|| PathBuf::from(r"C:\Windows"), PathBuf::from)
        .join(r"System32\cmd.exe")
}

/// Spawn and wait. `ended` resolves when the session ends.
pub(crate) async fn run(
    req: &ExecRequest,
    prepared: Prepared,
    secrets: &BTreeMap<String, zeroize::Zeroizing<String>>,
    ended: impl std::future::Future<Output = ()>,
) -> Result<Value, Error> {
    let mut cmd = tokio::process::Command::new(&prepared.program);
    cmd.args(&prepared.argv)
        .env_clear()
        .envs(&prepared.env)
        .current_dir(&prepared.cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    // App commands run user code: a workload, contained like `host.exec`
    // (intent-hq/intent#9809). The label carries no argv (it may hold
    // secrets).
    let workload = intent_core::workload::Workload::new(
        intent_core::workload::WorkloadKind::HostExec,
        "app.exec.run",
    );
    workload.apply_pinned(&mut cmd);
    #[cfg(windows)]
    {
        if let Some(raw) = &prepared.raw_arg {
            cmd.raw_arg(raw);
        }
        // After `apply_pinned`: its priority class flag would replace these.
        cmd.creation_flags(job::CREATION_FLAGS | workload.priority_class_flags());
    }
    #[cfg(windows)]
    let job = job::Job::new()
        .map_err(|e| Error::Internal(format!("app.exec.run job object failed: {e}")))?;
    let started = Instant::now();
    let mut child = cmd.spawn().map_err(|e| spawn_error(&e, &req.command))?;
    #[cfg(unix)]
    let mut guard = GroupGuard { pid: child.id() };
    #[cfg(windows)]
    let mut guard = {
        // The child is suspended until it is in the job; on an error it has
        // run no code and `kill_on_drop` removes it.
        job.adopt(&child).map_err(|e| {
            Error::Internal(format!("app.exec.run could not contain the process: {e}"))
        })?;
        GroupGuard { job: Some(job) }
    };
    let stdin_bytes = req.stdin.clone().unwrap_or_default();
    if let Some(mut stdin) = child.stdin.take() {
        // caller-binding: allow — child pipe I/O only; never reaches a capability gate
        intent_core::spawn_detached(async move {
            let _ = stdin.write_all(stdin_bytes.as_bytes()).await;
            let _ = stdin.shutdown().await;
        });
    }
    let keep = req.max_output + REDACT_SLACK;
    let out = child
        .stdout
        .take()
        // caller-binding: allow — child pipe I/O only; never reaches a capability gate
        .map(|s| intent_core::spawn_detached(read_capped(s, keep)));
    let err = child
        .stderr
        .take()
        // caller-binding: allow — child pipe I/O only; never reaches a capability gate
        .map(|s| intent_core::spawn_detached(read_capped(s, keep)));
    let deadline = tokio::time::sleep(Duration::from_millis(req.timeout_ms));
    tokio::pin!(deadline);
    tokio::pin!(ended);
    let mut timed_out = false;
    let status = tokio::select! {
        s = child.wait() => s.ok(),
        () = &mut deadline => {
            timed_out = true;
            None
        }
        () = &mut ended => {
            guard.signal(false);
            if tokio::time::timeout(KILL_GRACE, child.wait()).await.is_err() {
                guard.signal(true);
                let _ = child.wait().await;
            }
            // The direct child is gone; the rest of its group goes too.
            guard.signal(true);
            guard.disarm();
            return Err(process_killed());
        }
    };
    let status = if let Some(s) = status {
        Some(s)
    } else {
        guard.signal(false);
        if let Ok(s) = tokio::time::timeout(KILL_GRACE, child.wait()).await {
            s.ok()
        } else {
            guard.signal(true);
            child.wait().await.ok()
        }
    };
    // Reap the rest of the group too: a backgrounded grandchild must not
    // outlive the call.
    guard.signal(true);
    guard.disarm();
    let collect = |h: Option<tokio::task::JoinHandle<(Vec<u8>, bool)>>| async move {
        match h {
            Some(h) => h.await.unwrap_or_default(),
            None => (Vec::new(), false),
        }
    };
    let (out, out_more) = collect(out).await;
    let (err, err_more) = collect(err).await;
    let finish = |bytes: Vec<u8>, more: bool| {
        let over = more || bytes.len() > req.max_output;
        let text = redact(&String::from_utf8_lossy(&bytes), secrets);
        let (text, cut_now) = cut(text, req.max_output);
        (text, over || cut_now)
    };
    let (stdout, t1) = finish(out, out_more);
    let (stderr, t2) = finish(err, err_more);
    let signal = status.and_then(signal_name);
    // Windows: a process the daemon terminated has the job's exit code, not
    // its own; like a signal, it has none (§5.60 "Limits").
    let exit_code = if cfg!(windows) && timed_out {
        None
    } else {
        status.and_then(|s| s.code())
    };
    Ok(json!({
        "exitCode": exit_code,
        "signal": signal,
        "stdout": stdout,
        "stderr": stderr,
        "timedOut": timed_out,
        "truncated": t1 || t2,
        "durationMs": u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secrets(pairs: &[(&str, &str)]) -> BTreeMap<String, zeroize::Zeroizing<String>> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), zeroize::Zeroizing::new((*v).to_owned())))
            .collect()
    }

    #[test]
    fn the_environment_is_sanitized() {
        let daemon = [
            ("PATH", "/usr/bin:/bin"),
            ("HOME", "/home/u"),
            ("LC_ALL", "C"),
            ("LD_PRELOAD", "/evil.so"),
            ("DYLD_INSERT_LIBRARIES", "/evil.dylib"),
            ("INTENTD_DATA_DIR", "/data"),
            ("INTENT_TOKEN", "t"),
            ("NODE_OPTIONS", "--require x"),
            ("AWS_SECRET_ACCESS_KEY", "k"),
            ("GITHUB_TOKEN", "g"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()));
        let env = base_env(daemon);
        let keys: Vec<&str> = env.keys().map(String::as_str).collect();
        assert_eq!(keys, ["HOME", "LC_ALL", "PATH", "TERM"]);
        assert_eq!(env["TERM"], "dumb");
        for bad in [
            "LD_PRELOAD",
            "DYLD_X",
            "INTENTD_X",
            "INTENT_X",
            "NODE_OPTIONS",
            "ELECTRON_RUN_AS_NODE",
            "LD_AUDIT",
            "LD_LIBRARY_PATH",
        ] {
            assert!(is_forbidden_env(bad), "{bad}");
            let p = json!({ "command": "true", "env": { bad: "1" } });
            assert!(parse_request(p.as_object().unwrap()).is_err(), "{bad}");
            let p = json!({ "command": "true", "secretEnv": { bad: "S" } });
            assert!(parse_request(p.as_object().unwrap()).is_err(), "{bad}");
        }
    }

    #[test]
    fn secrets_are_redacted_longest_first() {
        let s = secrets(&[("A", "abc"), ("B", "abcdef")]);
        assert_eq!(
            redact("x abcdef y abc", &s),
            "x [REDACTED:B] y [REDACTED:A]"
        );
    }

    #[test]
    fn shell_and_command_scope() {
        let grant: Scopes = serde_json::from_value(json!({
            "exec": { "commands": ["git"], "allowShell": false, "cwdMode": "temp" }
        }))
        .unwrap();
        let r = |v: Value| parse_request(v.as_object().unwrap()).unwrap();
        assert_eq!(
            check_scope(&grant, &r(json!({ "command": "git" }))).unwrap(),
            "git"
        );
        assert!(check_scope(&grant, &r(json!({ "command": "rm" }))).is_err());
        assert!(check_scope(
            &grant,
            &r(json!({ "command": "git status", "shell": true }))
        )
        .is_err());
        assert!(parse_request(
            json!({ "command": "ls", "shell": true, "args": [] })
                .as_object()
                .unwrap()
        )
        .is_err());
        assert!(parse_request(json!({ "command": "a b" }).as_object().unwrap()).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn output_is_capped_redacted_and_the_group_dies_on_timeout() {
        let s = secrets(&[("TOKEN", "hunter2")]);
        let req = parse_request(
            json!({ "command": "printf 'pw=hunter2\\n'; printf err >&2", "shell": true })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let prepared = prepare(&req, dir.path().to_path_buf(), Vec::new()).unwrap();
        let out = run(&req, prepared, &s, std::future::pending())
            .await
            .unwrap();
        assert_eq!(out["stdout"], "pw=[REDACTED:TOKEN]\n");
        assert_eq!(out["stderr"], "err");
        assert_eq!(out["exitCode"], 0);
        assert_eq!(out["timedOut"], false);

        let req = parse_request(
            json!({ "command": "yes x | head -c 5000", "shell": true, "maxOutputBytes": 10 })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let prepared = prepare(&req, dir.path().to_path_buf(), Vec::new()).unwrap();
        let out = run(&req, prepared, &s, std::future::pending())
            .await
            .unwrap();
        assert_eq!(out["stdout"].as_str().unwrap().len(), 10);
        assert_eq!(out["truncated"], true);

        let marker = dir.path().join("grandchild-alive");
        let script = format!("(sleep 3; touch {}) & sleep 30", marker.display());
        let req = parse_request(
            json!({ "command": script, "shell": true, "timeoutMs": 1000 })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let prepared = prepare(&req, dir.path().to_path_buf(), Vec::new()).unwrap();
        let out = run(&req, prepared, &s, std::future::pending())
            .await
            .unwrap();
        assert_eq!(out["timedOut"], true);
        assert!(out["exitCode"].is_null());
        assert_eq!(out["signal"], "SIGTERM");
        tokio::time::sleep(Duration::from_millis(3500)).await;
        assert!(!marker.exists(), "the process group must be killed");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn session_end_kills_the_call() {
        let req = parse_request(
            json!({ "command": "sleep 30", "shell": true })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let prepared = prepare(&req, dir.path().to_path_buf(), Vec::new()).unwrap();
        let e = run(
            &req,
            prepared,
            &BTreeMap::new(),
            tokio::time::sleep(Duration::from_millis(200)),
        )
        .await
        .unwrap_err();
        assert!(e.to_string().contains("killed"), "{e}");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_shell_output_and_the_job_dies_on_timeout() {
        let s = secrets(&[("TOKEN", "hunter2")]);
        // The script reaches cmd.exe verbatim, quotes included.
        let req = parse_request(
            json!({ "command": "echo pw=hunter2& echo \"q a\">&2", "shell": true })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let prepared = prepare(&req, dir.path().to_path_buf(), Vec::new()).unwrap();
        let out = run(&req, prepared, &s, std::future::pending())
            .await
            .unwrap();
        assert_eq!(out["stdout"], "pw=[REDACTED:TOKEN]\r\n", "{out}");
        assert_eq!(out["stderr"], "\"q a\"\r\n", "{out}");
        assert_eq!(out["exitCode"], 0);
        assert!(out["signal"].is_null());

        // A grandchild started in the background is in the job and dies
        // with it.
        let marker = dir.path().join("grandchild-alive");
        let script = format!(
            "start /b cmd.exe /d /c \"ping -n 4 127.0.0.1 >nul & type nul > {}\" & ping -n 30 127.0.0.1 >nul",
            marker.display()
        );
        let req = parse_request(
            json!({ "command": script, "shell": true, "timeoutMs": 1000 })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let prepared = prepare(&req, dir.path().to_path_buf(), Vec::new()).unwrap();
        let out = run(&req, prepared, &s, std::future::pending())
            .await
            .unwrap();
        assert_eq!(out["timedOut"], true);
        assert!(out["exitCode"].is_null(), "{out}");
        assert!(out["signal"].is_null(), "{out}");
        tokio::time::sleep(Duration::from_millis(4500)).await;
        assert!(!marker.exists(), "the job must be terminated");
    }

    #[cfg(windows)]
    #[test]
    fn windows_environment_names_ignore_case() {
        let daemon = [
            ("Path", r"C:\Windows\System32"),
            ("SystemRoot", r"C:\Windows"),
            ("windir", r"C:\Windows"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()));
        let env = base_env(daemon);
        assert_eq!(env["PATH"], r"C:\Windows\System32");
        assert_eq!(env["SYSTEMROOT"], r"C:\Windows");
        assert!(!env.contains_key("WINDIR"));
        let req = parse_request(
            json!({ "command": "cmd", "env": { "path": r"C:\Windows\System32" } })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let prepared = prepare(&req, dir.path().to_path_buf(), Vec::new()).unwrap();
        assert_eq!(prepared.env.keys().filter(|k| *k == "PATH").count(), 1);
        assert!(!prepared.env.contains_key("path"));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_session_end_kills_the_call() {
        let req = parse_request(
            json!({ "command": "ping -n 30 127.0.0.1 >nul", "shell": true })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let prepared = prepare(&req, dir.path().to_path_buf(), Vec::new()).unwrap();
        let e = run(
            &req,
            prepared,
            &BTreeMap::new(),
            tokio::time::sleep(Duration::from_millis(200)),
        )
        .await
        .unwrap_err();
        assert!(e.to_string().contains("killed"), "{e}");
    }

    #[cfg(windows)]
    #[test]
    fn windows_program_names_resolve_by_extension() {
        let system32 = windows_cmd().parent().unwrap().to_path_buf();
        let path = system32.to_string_lossy().into_owned();
        let cmd = resolve_program("cmd", Some(&path)).unwrap();
        assert!(cmd
            .to_string_lossy()
            .to_ascii_lowercase()
            .ends_with("cmd.exe"));
        assert!(resolve_program("cmd", Some("")).is_err());
        assert!(resolve_program(&windows_cmd().to_string_lossy(), None).is_ok());
        let dir = tempfile::tempdir().unwrap();
        let text = dir.path().join("notes.txt");
        std::fs::write(&text, b"x").unwrap();
        assert!(resolve_program(&text.to_string_lossy(), None).is_err());
        let e = spawn_error(
            &std::io::Error::from(std::io::ErrorKind::InvalidInput),
            "x.cmd",
        );
        assert!(e.to_string().contains("batch"), "{e}");
    }

    #[cfg(unix)]
    #[test]
    fn program_names_resolve_on_path_only() {
        assert!(resolve_program("sh", Some("/bin:/usr/bin")).is_ok());
        assert!(resolve_program("sh", Some("")).is_err());
        assert!(resolve_program("/bin/sh", None).is_ok());
        assert!(resolve_program("/etc/hosts", None).is_err());
        assert!(resolve_program("../sh", Some("/bin")).is_err());
    }
}
