//! Shared PATH enrichment utilities for packaged app environments.
//!
//! When launched via Finder/launchd, macOS apps inherit a minimal PATH
//! (/usr/bin:/bin:/usr/sbin:/sbin). This module provides utilities to
//! enrich PATH with common development tool directories (node, nvm, homebrew,
//! volta, asdf, etc.) so that tools and their dependencies can be discovered.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::process::{Command, Stdio};
use std::sync::OnceLock;
#[cfg(unix)]
use std::time::Duration;

use crate::cli_env::CodexEnvNames;
use directories::BaseDirs;

fn home_dir() -> Option<PathBuf> {
    BaseDirs::new().map(|b| b.home_dir().to_path_buf())
}

/// Result of the one-shot login-shell capture: PATH directories plus the
/// allow-listed credential env vars, collected in the same shell invocation.
///
/// Deliberately does NOT derive `Debug`/`Display`: `credential_env` holds
/// secret values that must never be logged or formatted.
struct LoginShellCapture {
    dirs: Vec<PathBuf>,
    credential_env: BTreeMap<String, String>,
    codex_env_names: CodexEnvNames,
}

impl LoginShellCapture {
    fn empty() -> Self {
        Self {
            dirs: Vec::new(),
            credential_env: BTreeMap::new(),
            codex_env_names: CodexEnvNames::default(),
        }
    }
}

/// Cached login-shell capture (PATH dirs + allow-listed credential env).
/// Runs at most once, with a 5s timeout.
static LOGIN_SHELL_CAPTURE: OnceLock<LoginShellCapture> = OnceLock::new();

/// Sentinels for extracting PATH from potentially noisy shell output.
#[cfg(unix)]
const PATH_START_SENTINEL: &str = "__INTENT_PATH_S__";
#[cfg(unix)]
const PATH_END_SENTINEL: &str = "__INTENT_PATH_E__";

/// Sentinels for extracting the NUL-separated `env -0` payload from the same
/// shell invocation as the PATH capture.
#[cfg(unix)]
const ENV_START_SENTINEL: &str = "__INTENT_ENV_S__";
#[cfg(unix)]
const ENV_END_SENTINEL: &str = "__INTENT_ENV_E__";

/// Credential env vars captured by exact name.
///
/// Inclusion criterion (both lists): a var is listed when a shipped provider
/// CLI (or its backing SDK) reads it for authentication/configuration —
/// exact names for cross-provider credentials (Anthropic/OpenAI/xAI keys,
/// AWS credentials for Bedrock, Hugging Face tokens), one prefix per
/// provider CLI's own env namespace. Codex/Claude namespace and shared inputs
/// are defined in `cli_env`, excluding Intent-owned controls. Keep in sync with the provider
/// catalog (`intent-providers`) as providers are added or removed.
#[cfg(unix)]
const CREDENTIAL_ENV_EXACT: &[&str] = &[
    "ANTHROPIC_API_KEY",
    "OPENAI_API_KEY",
    "XAI_API_KEY",
    // Cursor CLI API key. Exact name only: `CURSOR_CONFIG_DIR` /
    // `CURSOR_DATA_DIR` select config and state folders, not credentials.
    "CURSOR_API_KEY",
    // DeepSeek Harness (`dsh`) API key for its `deepseek-official` route.
    "DEEPSEEK_API_KEY",
    "AWS_PROFILE",
    "AWS_REGION",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "HF_TOKEN",
    "HUGGING_FACE_HUB_TOKEN",
];

/// Credential env vars captured by name prefix. See the inclusion criterion
/// on [`CREDENTIAL_ENV_EXACT`].
#[cfg(unix)]
const CREDENTIAL_ENV_PREFIXES: &[&str] = &[
    "AUGGIE_",
    "OPENCODE_",
    "DROID_",
    "CORTEX_",
    "GROK_",
    "PI_",
    "DSH_",
];

/// Whether an env var name is on the credential allow-list.
#[cfg(unix)]
fn is_credential_env_allow_listed(name: &str) -> bool {
    crate::cli_env::is_installed_cli_env(name)
        || CREDENTIAL_ENV_EXACT.contains(&name)
        || CREDENTIAL_ENV_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

/// Parse a NUL-separated `env -0` payload into the allow-listed credential
/// vars. NUL separation tolerates values containing newlines. Non-allow-listed
/// vars are discarded here and never leave this function.
#[cfg(all(unix, test))]
fn parse_credential_env(payload: &str) -> BTreeMap<String, String> {
    parse_credential_env_with_names(payload, &CodexEnvNames::default())
}

#[cfg(unix)]
fn parse_credential_env_with_names(
    payload: &str,
    names: &CodexEnvNames,
) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for entry in payload.split('\0') {
        if let Some((name, value)) = entry.split_once('=') {
            if is_credential_env_allow_listed(name) || names.contains(name) {
                map.insert(name.to_string(), value.to_string());
            }
        }
    }
    map
}

/// Capture PATH and allow-listed credential env vars from the user's login
/// shell (unix only, cached, short timeout). On failure (timeout, spawn error,
/// no shell, non-unix), returns an empty capture.
/// Exposed for testing via an injectable shell path.
#[cfg(unix)]
fn capture_login_shell_with(shell: Option<&str>) -> LoginShellCapture {
    let shell = match shell {
        Some(explicit) => match (!explicit.is_empty()).then(|| explicit.to_string()) {
            Some(shell) => shell,
            None => return LoginShellCapture::empty(),
        },
        None => match login_shell() {
            Some(shell) => shell,
            None => return LoginShellCapture::empty(),
        },
    };

    // Try interactive login shell first (-ilc), fall back to login shell (-lc)
    // Interactive shells source ~/.zshrc and similar rc files that may add PATH entries
    if let Some(capture) = try_capture_with_flags(&shell, &["-ilc"]) {
        return capture;
    }

    // Fallback to non-interactive login shell
    try_capture_with_flags(&shell, &["-lc"]).unwrap_or_else(LoginShellCapture::empty)
}

/// Resolve the user's login shell: the `SHELL` env var, else the user
/// database (`getpwuid`, unix only), else `/bin/zsh` on macOS (Finder/launchd
/// omit `SHELL`, and the user-db lookup can still fail), else `None`.
///
/// This is the single source of truth for login-shell resolution: both the
/// login-shell PATH capture in this module and the `host.env` probe consume
/// it, so the reported shell and the enrichment shell always agree.
#[must_use]
pub fn login_shell() -> Option<String> {
    let env_shell = std::env::var_os("SHELL");
    let env_shell = env_shell.as_deref().filter(|shell| !shell.is_empty());
    // Only pay for the user-db lookup (a potential NSS/LDAP round-trip) when
    // the env var is missing or empty.
    let user_db = if env_shell.is_some() {
        None
    } else {
        user_db_shell()
    };
    resolve_login_shell(env_shell, user_db.as_deref())
}

/// Pure resolution core for [`login_shell`], injectable for tests.
fn resolve_login_shell(
    env_shell: Option<&std::ffi::OsStr>,
    user_db_shell: Option<&str>,
) -> Option<String> {
    if let Some(shell) = env_shell.filter(|shell| !shell.is_empty()) {
        return Some(shell.to_string_lossy().into_owned());
    }
    if let Some(shell) = user_db_shell.filter(|shell| !shell.is_empty()) {
        return Some(shell.to_string());
    }
    cfg!(target_os = "macos").then(|| "/bin/zsh".to_string())
}

/// Look up the current user's login shell in the user database via
/// `getpwuid_r`. Returns `None` on lookup failure or a null, empty, or
/// non-UTF-8 `pw_shell`.
#[cfg(unix)]
fn user_db_shell() -> Option<String> {
    user_db_field(|pwd| pwd.pw_shell)
}

#[cfg(not(unix))]
fn user_db_shell() -> Option<String> {
    None
}

/// The current user's home directory from the user database (`pw_dir` via
/// `getpwuid_r`), independent of `$HOME`. `None` on lookup failure, a null,
/// empty or non-UTF-8 entry, and on non-unix targets.
#[cfg(unix)]
#[must_use]
pub fn user_db_home() -> Option<std::path::PathBuf> {
    user_db_field(|pwd| pwd.pw_dir).map(std::path::PathBuf::from)
}

#[cfg(not(unix))]
#[must_use]
pub fn user_db_home() -> Option<std::path::PathBuf> {
    None
}

/// Read one string field of the current user's `getpwuid_r` entry. Returns
/// `None` on lookup failure or a null, empty, or non-UTF-8 field.
#[cfg(unix)]
fn user_db_field(field: fn(&libc::passwd) -> *mut libc::c_char) -> Option<String> {
    use std::ffi::CStr;

    let mut pwd: libc::passwd = unsafe { std::mem::zeroed() };
    let mut result: *mut libc::passwd = std::ptr::null_mut();
    let mut buf = vec![0 as libc::c_char; 1024];
    loop {
        let rc = unsafe {
            libc::getpwuid_r(
                libc::getuid(),
                &raw mut pwd,
                buf.as_mut_ptr(),
                buf.len(),
                &raw mut result,
            )
        };
        if rc == libc::ERANGE && buf.len() < (1 << 20) {
            let doubled = buf.len() * 2;
            buf.resize(doubled, 0);
            continue;
        }
        if rc != 0 || result.is_null() {
            return None;
        }
        // On success `result` points at `pwd`, which getpwuid_r filled in, so
        // read the field from `pwd` rather than dereferencing the raw pointer.
        let value = field(&pwd);
        if value.is_null() {
            return None;
        }
        let value = unsafe { CStr::from_ptr(value) };
        return value
            .to_str()
            .ok()
            .filter(|value| !value.is_empty())
            .map(str::to_string);
    }
}

/// Helper to attempt the login-shell capture with specific shell flags.
/// Returns Some(capture) on success, None on any failure (spawn, timeout,
/// non-zero exit, missing PATH sentinels). The env payload is optional: if its
/// sentinels are missing, the capture still succeeds with an empty env map.
#[cfg(unix)]
fn try_capture_with_flags(shell: &str, flags: &[&str]) -> Option<LoginShellCapture> {
    use std::io::Read;
    use std::os::unix::process::CommandExt;
    use std::sync::{Arc, Mutex};

    // Build command with sentinel-wrapped printf for PATH, plus a second
    // sentinel pair wrapping a NUL-separated env dump in the SAME invocation.
    // `env -0` is present on GNU coreutils and modern macOS (FreeBSD-derived
    // env); where it is missing, fall back to POSIX awk's ENVIRON, which
    // emits the same NUL-separated shape (`%c`, 0). `|| true` keeps an env
    // dump failure from failing the whole capture — the env payload is
    // optional and degrades to an empty map.
    let cmd = format!(
        r#"printf '{PATH_START_SENTINEL}%s{PATH_END_SENTINEL}'  "$PATH"; printf '{ENV_START_SENTINEL}'; /usr/bin/env -0 2>/dev/null || /usr/bin/awk 'BEGIN{{for(k in ENVIRON)printf "%s=%s%c",k,ENVIRON[k],0}}' 2>/dev/null || true; printf '{ENV_END_SENTINEL}'"#
    );
    let mut args = flags.to_vec();
    args.push(&cmd);

    let mut command = Command::new(shell);
    command
        .args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    // Detach the shell from the daemon's controlling terminal and process
    // group. An interactive shell (`-i`) that starts in a *background*
    // process group of its controlling tty runs job-control initialisation,
    // which sends SIGTTIN to its whole process group — `kill(0, SIGTTIN)` —
    // until it is foregrounded. That stops every group member with the
    // default disposition (a backgrounded `intentd serve` in a real terminal,
    // or the node fixtures a PTY-backed nextest test spawned before the
    // daemon), and the shell then stalls until the 5s timeout. A new session
    // has no controlling tty, so bash/zsh skip job-control init entirely
    // while still sourcing the rc files this capture exists to read.
    // `process_group(0)` alone is not enough: the shell would still stop
    // itself and burn the timeout before the `-lc` fallback runs.
    // SAFETY: `setsid` is async-signal-safe and touches no locks or heap
    // state, so it is safe to call between fork and exec.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut child = command.spawn().ok()?;

    // Drain stdout concurrently to avoid pipe-buffer deadlock when rc files print >64KB of noise
    let stdout = child.stdout.take()?;
    let output_buffer = Arc::new(Mutex::new(Vec::new()));
    let output_clone = output_buffer.clone();
    let reader_thread = std::thread::spawn(move || {
        let mut stdout = stdout;
        let mut buf = Vec::new();
        let _ = stdout.read_to_end(&mut buf);
        let mut out = output_clone.lock().unwrap();
        *out = buf;
    });

    // Poll for completion with 5s timeout (interactive shells with nvm can take ~1.9s)
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let exit_status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) => {
                // Still running
                if std::time::Instant::now() >= deadline {
                    // Timeout - kill and return None
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                // Sleep a bit before polling again
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(_) => break None,
        }
    };

    // Wait for reader thread to finish
    let _ = reader_thread.join();

    // Check exit status
    let status = exit_status?;
    if !status.success() {
        return None;
    }

    // Extract output from buffer
    let output = output_buffer.lock().unwrap();
    let output_str = String::from_utf8_lossy(&output);

    // Extract PATH between sentinels (last complete pair wins if sentinels
    // appear multiple times — rc-file noise prints before our payload).
    // Search only the prefix before the env payload: the env dump prints
    // after the PATH pair, so an env *value* containing a literal PATH
    // sentinel must not re-anchor the extraction.
    let path_region_end = output_str
        .rfind(ENV_START_SENTINEL)
        .unwrap_or(output_str.len());
    let path_str = extract_between_sentinels(
        &output_str[..path_region_end],
        PATH_START_SENTINEL,
        PATH_END_SENTINEL,
    )?;

    // Filter to absolute paths only to avoid unsafe relative entries like "." or "bin"
    let dirs = std::env::split_paths(path_str)
        .filter(|p| p.is_absolute())
        .collect::<Vec<_>>();

    // Extract the env payload from the same output; missing env sentinels
    // degrade to an empty map (PATH capture still succeeds). Only allow-listed
    // vars survive parsing — the raw payload never leaves this function.
    let payload = extract_between_sentinels(&output_str, ENV_START_SENTINEL, ENV_END_SENTINEL)
        .unwrap_or_default();
    let (credential_env, codex_env_names) = capture_credential_env(payload);

    Some(LoginShellCapture {
        dirs,
        credential_env,
        codex_env_names,
    })
}

/// Add non-prefixed names referenced by the user's Codex configuration before
/// discarding the raw shell payload. Existing provider namespaces are captured
/// independently of configuration. The config is never executed or logged.
#[cfg(unix)]
fn capture_credential_env(payload: &str) -> (BTreeMap<String, String>, CodexEnvNames) {
    // Unit tests inject homes directly below; never inspect the developer's
    // actual Codex config as a side effect of a fake-shell fixture.
    #[cfg(not(test))]
    let (inherited_home, default_home) = (std::env::var_os("CODEX_HOME"), home_dir());
    #[cfg(test)]
    let (inherited_home, default_home): (Option<std::ffi::OsString>, Option<PathBuf>) =
        (None, None);
    capture_credential_env_for(payload, inherited_home.as_deref(), default_home.as_deref())
}

#[cfg(unix)]
fn capture_credential_env_for(
    payload: &str,
    inherited_home: Option<&std::ffi::OsStr>,
    default_home: Option<&Path>,
) -> (BTreeMap<String, String>, CodexEnvNames) {
    let shell_home = payload
        .split('\0')
        .filter_map(|entry| entry.split_once('='))
        .find_map(|(name, value)| (name == "CODEX_HOME").then_some(value));
    // Select the value the child inherits first. An empty or non-Unicode
    // inherited value still shadows the shell, but Codex uses its default home.
    let home = inherited_home
        .or_else(|| shell_home.map(std::ffi::OsStr::new))
        .and_then(std::ffi::OsStr::to_str)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| default_home.map(|home| home.join(".codex")));
    let names = home
        .map(|home| CodexEnvNames::from_home(&home).unwrap_or_else(|_| {
            tracing::warn!("could not read Codex config credential references; additional non-prefixed shell credentials unavailable");
            CodexEnvNames::default()
        })).unwrap_or_default();
    (parse_credential_env_with_names(payload, &names), names)
}

/// Extract the value between a sentinel pair in shell output.
/// Returns Some(value) if both sentinels found, None otherwise.
/// If sentinels appear multiple times, uses the last complete pair (last END, then last START before it).
#[cfg(unix)]
fn extract_between_sentinels<'a>(output: &'a str, start: &str, end: &str) -> Option<&'a str> {
    // Find the last END sentinel
    let end_idx = output.rfind(end)?;
    // Find the last START sentinel before that END
    let start_pos = output[..end_idx].rfind(start)? + start.len();
    Some(&output[start_pos..end_idx])
}

#[cfg(not(unix))]
fn capture_login_shell_with(_shell: Option<&str>) -> LoginShellCapture {
    LoginShellCapture::empty()
}

/// Returns the cached login-shell capture, running the shell at most once.
fn login_shell_capture() -> &'static LoginShellCapture {
    LOGIN_SHELL_CAPTURE.get_or_init(|| capture_login_shell_with(None))
}

/// Returns cached login-shell PATH directories (unix only).
/// Runs the shell at most once, with a 5s timeout, and degrades silently on failure.
pub(crate) fn login_shell_dirs() -> &'static [PathBuf] {
    &login_shell_capture().dirs
}

/// Returns the allow-listed credential env vars captured from the login shell
/// (unix only, cached, same single shell invocation as [`login_shell_dirs`]).
/// Empty on any capture failure or on non-unix platforms.
///
/// SECURITY: values are secrets — callers must never log, trace, or serialize
/// them; keys-only if any logging is needed at all.
#[must_use]
pub fn login_shell_credential_env() -> &'static BTreeMap<String, String> {
    &login_shell_capture().credential_env
}

/// Custom Codex credential names selected in the same capture as
/// [`login_shell_credential_env`]. Carry these into the provider environment
/// overlay, including when a probe subsequently isolates `CODEX_HOME`.
/// Like the captured shell values, this selection is cached until restart.
/// CODEX_/CLAUDE_ values are retained independently of these selected names.
#[must_use]
pub fn login_shell_codex_env_names() -> &'static CodexEnvNames {
    &login_shell_capture().codex_env_names
}

/// Force the login-shell PATH capture (`$SHELL -ilc`, falling back to `-lc`;
/// up to ~5s per attempt) to run now instead of on the first caller. Intended
/// to be spawned off the async runtime (e.g. via `tokio::task::spawn_blocking`)
/// at daemon startup so the first `host.providerDiscovery` / `host.findBinary`
/// / `host.toolAvailability` RPC does not pay the cold-shell cost. Idempotent
/// — the underlying `OnceLock` runs the shell probe at most once per process,
/// so a redundant call (or one racing an on-demand caller) is a no-op.
pub fn prewarm_login_shell_path() {
    login_shell_dirs();
}

/// Helper to push a directory to the list if it's not empty and not already seen.
/// Push a directory onto `dirs` if non-empty and not already present in `seen`.
///
/// On Windows, strips any verbatim prefix (`\\?\C:\...` -> `C:\...`,
/// `\\?\UNC\server\share` -> `\\server\share`) when a plain form names the
/// same path so child processes (`cmd.exe`, `npx.cmd`, Node.js) never receive
/// verbatim `PATH` entries and verbatim/plain duplicates collapse to one entry.
pub fn push_dir<S: std::hash::BuildHasher>(
    dirs: &mut Vec<PathBuf>,
    seen: &mut HashSet<PathBuf, S>,
    dir: PathBuf,
) {
    push_dir_for(dirs, seen, dir, cfg!(windows));
}

/// [`push_dir`] parametrized on the platform (test seam — Windows CI is
/// disabled, so the Windows verbatim-stripping arm is unit-tested on POSIX).
pub fn push_dir_for<S: std::hash::BuildHasher>(
    dirs: &mut Vec<PathBuf>,
    seen: &mut HashSet<PathBuf, S>,
    dir: PathBuf,
    is_windows: bool,
) {
    if dir.as_os_str().is_empty() {
        return;
    }
    let dir = simplify_path_for(dir, is_windows);
    if seen.insert(dir.clone()) {
        dirs.push(dir);
    }
}

/// Returns an ordered, de-duplicated list of directories commonly containing
/// development tools (node, npm, homebrew, volta, asdf, nvm, etc.), PLUS the
/// inherited PATH directories.
///
/// The list starts with the current PATH environment variable, then adds
/// platform-specific common tool directories. This ensures tools and their
/// dependencies (e.g., #!/usr/bin/env node scripts) can be found even when
/// running in packaged app environments with minimal inherited PATH.
///
/// Note: Callers that need custom precedence (e.g., provider-binary dir first,
/// then ~/.augment/bin for auggie, then enriched dirs, then inherited PATH) should
/// use `enriched_tool_dirs()` + `split_paths` to build the order themselves.
#[must_use]
pub fn enhanced_path_dirs() -> Vec<PathBuf> {
    enhanced_path_dirs_with_home(home_dir().as_deref())
}

/// Variant of [`enhanced_path_dirs`] with the home directory injected instead
/// of resolved from the environment. Inherited PATH precedence is unchanged.
#[must_use]
pub fn enhanced_path_dirs_with_home(home: Option<&std::path::Path>) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = Vec::new();
    let mut seen: HashSet<PathBuf> = HashSet::new();

    // Start with current PATH
    if let Some(path) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path) {
            push_dir(&mut dirs, &mut seen, dir);
        }
    }

    // Add enriched tool directories
    for dir in enriched_tool_dirs_with_home(home) {
        push_dir(&mut dirs, &mut seen, dir);
    }

    dirs
}

/// Returns platform-specific directories commonly containing development tools
/// (node, npm, homebrew, volta, asdf, nvm, etc.), WITHOUT the inherited PATH.
///
/// Use this when you need to control precedence explicitly (e.g., prepend
/// provider-binary dir and ~/.augment/bin for auggie, then these enriched dirs,
/// then inherited PATH last).
#[must_use]
pub fn enriched_tool_dirs() -> Vec<PathBuf> {
    enriched_tool_dirs_with_home(home_dir().as_deref())
}

/// Variant of [`enriched_tool_dirs`] with the home directory injected instead
/// of resolved from the environment. Lets tests point the user-local tool
/// directories (`~/.local/bin`, `~/.nvm`, …) at a scratch home without
/// mutating process-global `HOME`, which races parallel tests.
pub fn enriched_tool_dirs_with_home(home: Option<&std::path::Path>) -> Vec<PathBuf> {
    enriched_tool_dirs_impl(home, login_shell_dirs)
}

#[expect(clippy::similar_names)] // path vs the semver patch component - both domain terms
fn nvm_node_version(path: &Path) -> Option<(u64, u64, u64, bool)> {
    let version = path.file_name()?.to_str()?.strip_prefix('v')?;
    let core = version.split(['-', '+']).next()?;
    let mut parts = core.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.parse().ok()?;
    let is_stable = !version.contains('-');
    (parts.next().is_none()).then_some((major, minor, patch, is_stable))
}

/// The inherited `PATH` split into directories, in order (empty when `PATH`
/// is unset). The first tier of [`enhanced_path_dirs`] and of the
/// `host.checkNode` resolver's Node lookup.
#[must_use]
pub fn inherited_path_dirs() -> Vec<PathBuf> {
    std::env::var_os("PATH")
        .map(|path| std::env::split_paths(&path).collect())
        .unwrap_or_default()
}

/// Whether `path` is an nvm Node installation's bin directory
/// (`<…>/.nvm/versions/node/<version>/bin`). Shared by the `host.checkNode`
/// resolver and provider discovery so both apply the same "newest nvm Node
/// before other enriched directories" fallback when the inherited PATH
/// carries no `node`.
#[must_use]
#[expect(clippy::similar_names)] // nvm's literal directory layout (versions/<version>)
pub fn is_nvm_node_bin_dir(path: &Path) -> bool {
    let Some(version_dir) = path.parent() else {
        return false;
    };
    let Some(node_dir) = version_dir.parent() else {
        return false;
    };
    let Some(versions_dir) = node_dir.parent() else {
        return false;
    };
    let Some(nvm_dir) = versions_dir.parent() else {
        return false;
    };
    path.file_name() == Some(std::ffi::OsStr::new("bin"))
        && node_dir.file_name() == Some(std::ffi::OsStr::new("node"))
        && versions_dir.file_name() == Some(std::ffi::OsStr::new("versions"))
        && nvm_dir.file_name() == Some(std::ffi::OsStr::new(".nvm"))
}

/// Injectable core - accepts the home directory and a function that returns
/// login-shell dirs, so tests can avoid spawning the real shell.
fn enriched_tool_dirs_impl<F>(home: Option<&std::path::Path>, login_dirs_fn: F) -> Vec<PathBuf>
where
    F: FnOnce() -> &'static [PathBuf],
{
    enriched_tool_dirs_for(home, login_dirs_fn, cfg!(windows), &|key| {
        std::env::var_os(key).or_else(|| {
            (key == "VOLTA_HOME")
                .then(|| login_shell_credential_env().get(key).map(Into::into))
                .flatten()
        })
    })
}

fn enriched_tool_dirs_for<F>(
    home: Option<&std::path::Path>,
    login_dirs_fn: F,
    is_windows: bool,
    env: &dyn Fn(&str) -> Option<std::ffi::OsString>,
) -> Vec<PathBuf>
where
    F: FnOnce() -> &'static [PathBuf],
{
    let mut dirs: Vec<PathBuf> = Vec::new();
    let mut seen: HashSet<PathBuf> = HashSet::new();
    // Volta documents a distinct Windows default. Keep its configurable home
    // consistent with the environment inherited by installed CLI shims.
    let volta_home = env("VOLTA_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            if is_windows {
                env("LOCALAPPDATA")
                    .filter(|value| !value.is_empty())
                    .map(|local| PathBuf::from(local).join("Volta"))
            } else {
                home.map(|home| home.join(".volta"))
            }
        });

    if is_windows {
        if let Some(appdata) = env("APPDATA") {
            push_dir(&mut dirs, &mut seen, PathBuf::from(&appdata).join("npm"));
        }
        if let Some(home) = home {
            push_dir(&mut dirs, &mut seen, home.join(".npm-global"));
            // Claude's native Windows installer.
            push_dir(&mut dirs, &mut seen, home.join(".local").join("bin"));
        }
        if let Some(volta_home) = volta_home {
            push_dir(&mut dirs, &mut seen, volta_home.join("bin"));
        }
    } else {
        // Add common Unix/macOS bin directories
        for p in [
            "/usr/local/bin",
            "/usr/bin",
            "/bin",
            "/usr/sbin",
            "/sbin",
            "/opt/homebrew/bin",
            "/opt/homebrew/sbin",
            "/usr/local/opt/node/bin",
        ] {
            push_dir(&mut dirs, &mut seen, PathBuf::from(p));
        }

        // Add user-local tool directories
        if let Some(home) = home {
            for sub in [
                [".npm-global", "bin"],
                [".npm-packages", "bin"],
                [".local", "bin"],
            ] {
                push_dir(&mut dirs, &mut seen, home.join(sub[0]).join(sub[1]));
            }
        }
        if let Some(volta_home) = volta_home {
            push_dir(&mut dirs, &mut seen, volta_home.join("bin"));
        }
        if let Some(home) = home {
            push_dir(&mut dirs, &mut seen, home.join(".asdf").join("shims"));
        }
    }

    // Prefer the newest installed nvm Node. read_dir order is unspecified and
    // often put an older installation first, which made first-match discovery
    // report an obsolete Node even when a current version was installed.
    if let Some(home) = home {
        let nvm_dir = home.join(".nvm").join("versions").join("node");
        if let Ok(entries) = std::fs::read_dir(&nvm_dir) {
            let mut version_dirs: Vec<PathBuf> =
                entries.flatten().map(|entry| entry.path()).collect();
            version_dirs.sort_by(|a, b| {
                nvm_node_version(b)
                    .cmp(&nvm_node_version(a))
                    .then_with(|| b.file_name().cmp(&a.file_name()))
            });
            for version_dir in version_dirs {
                push_dir(&mut dirs, &mut seen, version_dir.join("bin"));
            }
        }
    }

    // Add login-shell PATH directories (unix only, cached, silent degradation)
    for dir in login_dirs_fn() {
        push_dir(&mut dirs, &mut seen, dir.clone());
    }

    dirs
}

/// Extensions Windows can actually run for a discovered entry point
/// (`CreateProcess` / `cmd.exe`-runnable), in resolution-preference order.
///
/// This is the single Windows runnable-extension policy shared by every
/// binary-discovery site: provider discovery in `intent-providers`, auggie
/// discovery in `intent-context`, and `host.findBinary` in `intent-transport`.
pub const WINDOWS_EXEC_EXTENSIONS: [&str; 3] = ["exe", "cmd", "bat"];

/// True when `path` carries a Windows-runnable executable extension
/// (`.exe`/`.cmd`/`.bat`, case-insensitive).
#[must_use]
pub fn has_windows_exec_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| {
            WINDOWS_EXEC_EXTENSIONS
                .iter()
                .any(|e| ext.eq_ignore_ascii_case(e))
        })
}

/// True when `p` is a file that is executable (unix checks the exec bit;
/// Windows requires a runnable executable extension — `CreateProcess` cannot
/// run a bare extensionless file, so its mere existence is not enough).
#[must_use]
pub fn is_executable_file(p: &Path) -> bool {
    is_executable_file_for(p, cfg!(windows))
}

/// [`is_executable_file`] parametrized on the platform (test seam — Windows
/// CI is disabled, so the Windows arm is unit-tested on POSIX).
#[must_use]
pub fn is_executable_file_for(p: &Path, is_windows: bool) -> bool {
    if !p.is_file() {
        return false;
    }
    if is_windows {
        return has_windows_exec_extension(p);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(p).is_ok_and(|m| m.permissions().mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Canonicalize `path` (resolving symlinks and relative segments), returning a
/// plain non-verbatim path (`C:\...` rather than `\\?\C:\...`) on Windows
/// whenever that form names the same path.
///
/// Raw `std::fs::canonicalize`, `Path::canonicalize`, and
/// `tokio::fs::canonicalize` are disallowed workspace-wide via `clippy.toml`
/// because Windows verbatim prefixes break Node.js (`fs.realpathSync`) and
/// `SQLite` WAL locking (intentd#4190, intentd#4221).
///
/// # Errors
///
/// Propagates any `std::io::Error` from canonicalizing `path` (for example,
/// when `path` does not exist or a component is not a directory).
pub fn canonicalize(path: impl AsRef<Path>) -> std::io::Result<PathBuf> {
    dunce::canonicalize(path)
}

/// Async counterpart to [`canonicalize`], running on Tokio's blocking pool so
/// async callers do not fall back to raw `tokio::fs::canonicalize` (which
/// returns Windows `\\?\` verbatim paths).
///
/// # Errors
///
/// Propagates any `std::io::Error` from canonicalizing `path` or if the
/// blocking task fails to join.
pub async fn canonicalize_async(path: impl AsRef<Path>) -> std::io::Result<PathBuf> {
    let path = path.as_ref().to_path_buf();
    tokio::task::spawn_blocking(move || canonicalize(&path))
        .await
        .map_err(std::io::Error::other)?
}

/// Strip a Windows verbatim prefix (`\\?\C:\...` -> `C:\...`) when a plain
/// form names the same path (via `dunce::simplified`). Unchanged off Windows
/// and for paths that require the verbatim prefix (e.g. >260 chars or reserved
/// names).
///
/// Use at external boundaries when an internal containment gate intentionally
/// kept verbatim paths for uniform `starts_with` / `strip_prefix` comparison.
#[must_use]
pub fn simplify_path(path: &Path) -> &Path {
    dunce::simplified(path)
}

/// Owned, platform-parametrized counterpart to [`simplify_path`] (test seam —
/// lets POSIX tests exercise Windows `\\?\` stripping on synthetic paths).
/// On Windows, drive paths delegate to `dunce::simplified` and safe
/// `\\?\UNC\server\share\...` paths simplify to `\\server\share\...`
/// (`dunce 1.0` leaves `Prefix::VerbatimUNC` untouched).
#[must_use]
pub fn simplify_path_for(path: PathBuf, is_windows: bool) -> PathBuf {
    if !is_windows {
        return path;
    }
    #[cfg(windows)]
    {
        let simplified = dunce::simplified(&path).to_path_buf();
        simplify_windows_verbatim_unc(simplified)
    }
    #[cfg(not(windows))]
    {
        simplify_windows_verbatim_str(path)
    }
}

const WINDOWS_MAX_PATH: usize = 260;

fn is_windows_reserved_device_name(segment: &str) -> bool {
    let stem = segment.split('.').next().unwrap_or(segment);
    let upper = stem.to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

fn windows_segments_safe(rest: &str) -> bool {
    if rest.contains('/') {
        return false;
    }
    for seg in rest.split('\\') {
        if seg.is_empty() {
            continue;
        }
        if seg == "." || seg == ".." || seg.ends_with('.') || seg.ends_with(' ') {
            return false;
        }
        if is_windows_reserved_device_name(seg) {
            return false;
        }
    }
    true
}

fn simplify_windows_verbatim_unc(path: PathBuf) -> PathBuf {
    let Some(raw) = path.to_str() else {
        return path;
    };
    let Some(unc) = raw.strip_prefix(r"\\?\UNC\") else {
        return path;
    };
    let mut parts = unc.split('\\');
    let has_server_and_share =
        parts.next().is_some_and(|s| !s.is_empty()) && parts.next().is_some_and(|s| !s.is_empty());
    if has_server_and_share && unc.len() + 2 <= WINDOWS_MAX_PATH && windows_segments_safe(unc) {
        return PathBuf::from(format!(r"\\{unc}"));
    }
    path
}

#[cfg(not(windows))]
fn simplify_windows_verbatim_str(path: PathBuf) -> PathBuf {
    let path = simplify_windows_verbatim_unc(path);
    let Some(raw) = path.to_str() else {
        return path;
    };
    if let Some(rest) = raw.strip_prefix(r"\\?\") {
        let bytes = rest.as_bytes();
        let is_drive = bytes.len() >= 3
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && bytes[2] == b'\\';
        if is_drive && rest.len() <= WINDOWS_MAX_PATH && windows_segments_safe(&rest[3..]) {
            return PathBuf::from(rest);
        }
    }
    path
}

/// Compare two Windows `Component::Prefix` values treating verbatim disk/UNC
/// prefixes (`\\?\C:`, `\\?\UNC\server\share`) as equivalent to their plain
/// counterparts (`C:`, `\\server\share`).
#[cfg(windows)]
fn windows_prefix_matches(a: std::path::Prefix<'_>, b: std::path::Prefix<'_>) -> bool {
    use std::path::Prefix;
    match (a, b) {
        (
            Prefix::Disk(da) | Prefix::VerbatimDisk(da),
            Prefix::Disk(db) | Prefix::VerbatimDisk(db),
        ) => da.eq_ignore_ascii_case(&db),
        (
            Prefix::UNC(sa, ha) | Prefix::VerbatimUNC(sa, ha),
            Prefix::UNC(sb, hb) | Prefix::VerbatimUNC(sb, hb),
        ) => sa.eq_ignore_ascii_case(sb) && ha.eq_ignore_ascii_case(hb),
        _ => a == b,
    }
}

/// Strip `root` from `path` component-wise, tolerating Windows mixed plain
/// (`C:\...`, `\\server\share\...`) vs. verbatim (`\\?\C:\...`,
/// `\\?\UNC\server\share\...`) prefixes produced by [`canonicalize`].
///
/// `dunce::canonicalize` simplifies short paths to `C:\...` while keeping
/// `\\?\C:\...` for descendants past `MAX_PATH` or with reserved names; plain
/// `Path::strip_prefix` would treat `Prefix::VerbatimDisk` and `Prefix::Disk`
/// as unequal and reject valid in-root descendants.
///
/// Returns `Some(relative)` (empty when `path` and `root` match) or `None`
/// when `path` is not under `root`.
#[must_use]
pub fn strip_canonical_prefix<'a>(path: &'a Path, root: &Path) -> Option<&'a Path> {
    #[cfg(not(windows))]
    {
        path.strip_prefix(root).ok()
    }
    #[cfg(windows)]
    {
        let mut path_comps = path.components();
        let mut root_comps = root.components();
        let Some(first_root) = root_comps.next() else {
            return Some(path);
        };
        let first_path = path_comps.next()?;
        let first_matches = match (first_path, first_root) {
            (std::path::Component::Prefix(pa), std::path::Component::Prefix(pb)) => {
                windows_prefix_matches(pa.kind(), pb.kind())
            }
            (a, b) => a == b,
        };
        if !first_matches {
            return None;
        }
        for rc in root_comps {
            if path_comps.next() != Some(rc) {
                return None;
            }
        }
        Some(path_comps.as_path())
    }
}

/// Whether `path` equals or lies inside `root`, tolerating Windows mixed plain
/// vs. verbatim prefixes produced by [`canonicalize`]. See
/// [`strip_canonical_prefix`].
#[must_use]
pub fn canonical_path_starts_with(path: &Path, root: &Path) -> bool {
    strip_canonical_prefix(path, root).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    fn write_fake_shell(path: &std::path::Path, content: &str) {
        use std::fs;
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;

        // Use File::create + write_all + sync_all + drop + set_permissions
        // to ensure file is fully written and flushed before execution (avoids TOCTOU flakes)
        let mut file = fs::File::create(path).unwrap();
        file.write_all(content.as_bytes()).unwrap();
        file.sync_all().unwrap();
        drop(file); // Ensure file is closed before setting permissions
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    /// Serializes every fake-shell test's script write + shell spawn.
    ///
    /// Under parallel test runs, a sibling test's `fork` can inherit the
    /// still-open write fd of another test's script (CLOEXEC only closes it
    /// at `exec`), so exec'ing that just-written script intermittently fails
    /// with ETXTBSY and the capture silently degrades to empty
    /// (intent-hq/monorepo#1968).
    #[cfg(unix)]
    static FAKE_SHELL_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[cfg(unix)]
    fn lock_fake_shell() -> std::sync::MutexGuard<'static, ()> {
        FAKE_SHELL_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Write the fake shell script and run the capture under the shared
    /// lock, so no other test's fork can race this script's write + exec.
    #[cfg(unix)]
    fn write_and_capture(path: &std::path::Path, content: &str) -> LoginShellCapture {
        let _guard = lock_fake_shell();
        write_fake_shell(path, content);
        capture_login_shell_with(Some(path.to_str().unwrap()))
    }

    #[test]
    fn enhanced_path_dirs_includes_current_path() {
        // Hold the fake-shell lock: this can be the first caller of the
        // LOGIN_SHELL_CAPTURE OnceLock, whose lazy init forks the real
        // login shell and must not overlap a sibling's script write.
        #[cfg(unix)]
        let _guard = lock_fake_shell();
        let dirs = enhanced_path_dirs();
        // Should at least include the directories from current PATH
        assert!(!dirs.is_empty());
    }

    #[test]
    fn enhanced_path_dirs_deduplicates() {
        // Hold the fake-shell lock: may lazily init LOGIN_SHELL_CAPTURE (forks)
        #[cfg(unix)]
        let _guard = lock_fake_shell();
        let dirs = enhanced_path_dirs();
        let mut seen = HashSet::new();
        for dir in &dirs {
            assert!(seen.insert(dir), "Directory {dir:?} appears multiple times");
        }
    }

    #[test]
    #[cfg(not(windows))]
    fn enhanced_path_dirs_includes_common_unix_dirs() {
        // Hold the fake-shell lock: may lazily init LOGIN_SHELL_CAPTURE (forks)
        #[cfg(unix)]
        let _guard = lock_fake_shell();
        let dirs = enhanced_path_dirs();
        let dir_strs: Vec<String> = dirs
            .iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect();

        // Should include at least some common Unix directories
        let has_usr_bin = dir_strs.iter().any(|d| d.contains("/usr/bin"));
        let has_bin = dir_strs.iter().any(|d| d.ends_with("/bin"));

        assert!(
            has_usr_bin || has_bin,
            "Should include common Unix bin directories"
        );
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_path_with_fake_shell() {
        // Create a fake shell script that outputs a known PATH with sentinel markers
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_test_{pid}_{nanos}.sh"));

        // Script responds to -ilc with sentinel-wrapped PATH
        let capture = write_and_capture(
            &fake_shell,
            "#!/bin/sh\nif [ \"$1\" = \"-ilc\" ]; then\n  printf '__INTENT_PATH_S__/custom/bin:/other/bin__INTENT_PATH_E__'\nfi\n",
        );
        fs::remove_file(&fake_shell).ok();

        let dirs = capture.dirs;
        assert_eq!(dirs.len(), 2);
        assert_eq!(dirs[0], PathBuf::from("/custom/bin"));
        assert_eq!(dirs[1], PathBuf::from("/other/bin"));
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_path_with_invalid_shell_degrades_silently() {
        // Locked too: this spawn's fork must not overlap a sibling's script write
        let _guard = lock_fake_shell();
        let capture = capture_login_shell_with(Some("/nonexistent/shell"));
        assert!(capture.dirs.is_empty());
        assert!(capture.credential_env.is_empty());
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_path_with_empty_shell_string_degrades_silently() {
        let capture = capture_login_shell_with(Some(""));
        assert!(capture.dirs.is_empty());
        assert!(capture.credential_env.is_empty());
    }

    #[test]
    fn resolve_login_shell_prefers_env_shell() {
        assert_eq!(
            resolve_login_shell(Some(std::ffi::OsStr::new("/bin/fish")), Some("/bin/bash"))
                .as_deref(),
            Some("/bin/fish")
        );
    }

    #[test]
    fn resolve_login_shell_uses_user_db_when_env_missing() {
        assert_eq!(
            resolve_login_shell(None, Some("/usr/local/bin/fish")).as_deref(),
            Some("/usr/local/bin/fish")
        );
    }

    #[test]
    fn resolve_login_shell_skips_empty_env_shell() {
        assert_eq!(
            resolve_login_shell(Some(std::ffi::OsStr::new("")), Some("/bin/bash")).as_deref(),
            Some("/bin/bash")
        );
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn resolve_login_shell_empty_user_db_falls_back_to_zsh_on_macos() {
        assert_eq!(
            resolve_login_shell(None, Some("")).as_deref(),
            Some("/bin/zsh")
        );
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn missing_shell_falls_back_to_macos_login_shell() {
        assert_eq!(resolve_login_shell(None, None).as_deref(), Some("/bin/zsh"));
    }

    #[test]
    #[cfg(not(target_os = "macos"))]
    fn missing_shell_fails_open_on_non_macos() {
        assert_eq!(resolve_login_shell(None, None), None);
        assert_eq!(resolve_login_shell(None, Some("")), None);
    }

    #[test]
    #[cfg(unix)]
    fn user_db_shell_never_returns_empty() {
        // The lookup itself may legitimately fail (e.g. minimal containers),
        // but a successful lookup must never yield an empty shell.
        if let Some(shell) = user_db_shell() {
            assert!(!shell.is_empty());
        }
    }

    #[test]
    fn enriched_tool_dirs_includes_login_shell_dirs() {
        use std::sync::LazyLock;

        // Use the injectable variant with known fake login-shell dirs
        // to verify that login-shell dirs are actually included
        static FAKE_LOGIN_DIRS: LazyLock<Vec<PathBuf>> = LazyLock::new(|| {
            vec![
                PathBuf::from("/fake/login/bin"),
                PathBuf::from("/another/fake/bin"),
            ]
        });

        let dirs = enriched_tool_dirs_impl(home_dir().as_deref(), || &FAKE_LOGIN_DIRS);

        // Verify the fake login-shell dirs actually appear in the result
        assert!(
            dirs.contains(&PathBuf::from("/fake/login/bin")),
            "Login-shell dir /fake/login/bin should be included"
        );
        assert!(
            dirs.contains(&PathBuf::from("/another/fake/bin")),
            "Login-shell dir /another/fake/bin should be included"
        );
        // Should also include the hardcoded dirs
        assert!(!dirs.is_empty());
    }

    #[test]
    fn installed_cli_known_user_directories_include_windows_native_installs() {
        let home = unique_temp_dir("cli-tool-dirs");
        for windows in [false, true] {
            let dirs = enriched_tool_dirs_for(Some(home.path()), || &[], windows, &|_| None);
            assert!(dirs.contains(&home.path().join(".local").join("bin")));
            if !windows {
                assert!(dirs.contains(&home.path().join(".volta").join("bin")));
            }
        }
    }

    #[test]
    fn review_regression_windows_volta_uses_local_appdata_and_custom_home() {
        let home = unique_temp_dir("volta-home");
        let local = home.path().join("Local AppData");
        let custom = home.path().join("Custom Volta");
        let dirs = enriched_tool_dirs_for(Some(home.path()), || &[], true, &|key| {
            (key == "LOCALAPPDATA").then(|| local.as_os_str().to_owned())
        });
        assert!(
            dirs.contains(&local.join("Volta").join("bin")),
            "missing documented Windows Volta default"
        );
        assert!(
            !dirs.contains(&home.path().join(".volta").join("bin")),
            "must not use Unix default on Windows"
        );
        let dirs = enriched_tool_dirs_for(Some(home.path()), || &[], true, &|key| match key {
            "LOCALAPPDATA" => Some(local.as_os_str().to_owned()),
            "VOLTA_HOME" => Some(custom.as_os_str().to_owned()),
            _ => None,
        });
        assert!(dirs.contains(&custom.join("bin")));
        assert!(!dirs.contains(&local.join("Volta").join("bin")));
        for name in ["codex.exe", "claude.cmd"] {
            std::fs::create_dir_all(custom.join("bin")).unwrap();
            let fixture = custom.join("bin").join(name);
            std::fs::write(&fixture, "synthetic wrapper").unwrap();
            assert!(dirs
                .iter()
                .map(|dir| dir.join(name))
                .any(|path| is_executable_file_for(&path, true)));
        }
    }
    #[test]
    #[cfg(not(windows))]
    fn enriched_tool_dirs_scans_every_nvm_node_version_newest_first() {
        let unique = format!(
            "intent-path-utils-nvm-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let home = std::env::temp_dir().join(unique);
        let v20_bin = home.join(".nvm/versions/node/v20.19.0/bin");
        let v24_rc_bin = home.join(".nvm/versions/node/v24.5.0-rc.1/bin");
        let v24_bin = home.join(".nvm/versions/node/v24.5.0/bin");
        std::fs::create_dir_all(&v20_bin).unwrap();
        std::fs::create_dir_all(&v24_rc_bin).unwrap();
        std::fs::create_dir_all(&v24_bin).unwrap();

        let dirs = enriched_tool_dirs_impl(Some(&home), || &[]);

        assert!(dirs.contains(&v20_bin));
        assert!(dirs.contains(&v24_rc_bin));
        assert!(dirs.contains(&v24_bin));
        let v20_position = dirs.iter().position(|dir| dir == &v20_bin).unwrap();
        let v24_rc_position = dirs.iter().position(|dir| dir == &v24_rc_bin).unwrap();
        let v24_position = dirs.iter().position(|dir| dir == &v24_bin).unwrap();
        assert!(v24_position < v20_position, "newest nvm Node must be first");
        assert!(
            v24_position < v24_rc_position,
            "stable nvm Node must sort ahead of a matching prerelease"
        );
        assert!(dirs.contains(&home.join(".local/bin")));
        assert!(dirs.contains(&PathBuf::from("/opt/homebrew/bin")));
        std::fs::remove_dir_all(&home).unwrap();
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_path_extracts_sentinels_amid_noise() {
        // Test that sentinel extraction works even when rc files print noise to stdout
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_noise_{pid}_{nanos}.sh"));

        // Script prints noise before and after the sentinel-wrapped PATH
        let dirs = write_and_capture(
            &fake_shell,
            "#!/bin/sh\nif [ \"$1\" = \"-ilc\" ]; then\n  echo 'Loading nvm...'\n  echo 'nvm initialized'\n  printf '__INTENT_PATH_S__/noise/bin:/test/bin__INTENT_PATH_E__'\n  echo 'Shell ready'\nfi\n",
        )
        .dirs;
        fs::remove_file(&fake_shell).ok();

        assert_eq!(dirs.len(), 2);
        assert_eq!(dirs[0], PathBuf::from("/noise/bin"));
        assert_eq!(dirs[1], PathBuf::from("/test/bin"));
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_path_missing_sentinels_degrades_to_empty() {
        // Test that missing sentinels result in empty vec (not a panic or crash)
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_no_sentinel_{pid}_{nanos}.sh"));

        // Script outputs PATH without sentinels
        let dirs = write_and_capture(
            &fake_shell,
            "#!/bin/sh\nif [ \"$1\" = \"-ilc\" ]; then\n  printf '/missing/bin:/sentinels/bin'\nfi\n",
        )
        .dirs;
        fs::remove_file(&fake_shell).ok();

        assert!(
            dirs.is_empty(),
            "Should degrade to empty vec when sentinels are missing"
        );
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_path_falls_back_to_lc_when_ilc_fails() {
        // Test that -ilc failure triggers -lc fallback
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_fallback_{pid}_{nanos}.sh"));

        // Script fails on -ilc but succeeds on -lc
        let dirs = write_and_capture(
            &fake_shell,
            "#!/bin/sh\nif [ \"$1\" = \"-ilc\" ]; then\n  exit 1\nelif [ \"$1\" = \"-lc\" ]; then\n  printf '__INTENT_PATH_S__/fallback/bin:/backup/bin__INTENT_PATH_E__'\nfi\n",
        )
        .dirs;
        fs::remove_file(&fake_shell).ok();

        assert_eq!(dirs.len(), 2, "Should fall back to -lc when -ilc fails");
        assert_eq!(dirs[0], PathBuf::from("/fallback/bin"));
        assert_eq!(dirs[1], PathBuf::from("/backup/bin"));
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_path_uses_last_sentinel_occurrence() {
        // Test that when sentinels appear multiple times, we use the last occurrence
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_multi_{pid}_{nanos}.sh"));

        // Script outputs sentinels multiple times
        let dirs = write_and_capture(
            &fake_shell,
            "#!/bin/sh\nif [ \"$1\" = \"-ilc\" ]; then\n  printf '__INTENT_PATH_S__/first/bin__INTENT_PATH_E__'\n  printf '__INTENT_PATH_S__/last/bin:/final/bin__INTENT_PATH_E__'\nfi\n",
        )
        .dirs;
        fs::remove_file(&fake_shell).ok();

        assert_eq!(dirs.len(), 2, "Should use last sentinel occurrence");
        assert_eq!(dirs[0], PathBuf::from("/last/bin"));
        assert_eq!(dirs[1], PathBuf::from("/final/bin"));
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_path_handles_trailing_incomplete_sentinel() {
        // Test that a trailing incomplete start sentinel after a complete pair is handled correctly
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_trailing_{pid}_{nanos}.sh"));

        // Script outputs a complete pair followed by a bare start sentinel
        let dirs = write_and_capture(
            &fake_shell,
            "#!/bin/sh\nif [ \"$1\" = \"-ilc\" ]; then\n  printf '__INTENT_PATH_S__/valid/bin__INTENT_PATH_E__'\n  printf '__INTENT_PATH_S__'\nfi\n",
        )
        .dirs;
        fs::remove_file(&fake_shell).ok();

        assert_eq!(
            dirs.len(),
            1,
            "Should extract from the complete pair, ignoring trailing bare start"
        );
        assert_eq!(dirs[0], PathBuf::from("/valid/bin"));
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_path_handles_large_output_without_deadlock() {
        // Test that output >64KB doesn't cause pipe-buffer deadlock
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_large_{pid}_{nanos}.sh"));

        // Script prints >64KB of noise before the sentinel pair
        // 70,000 'X' characters = 70KB, well over typical pipe buffer size
        let noise = "X".repeat(70_000);
        let script = format!(
            "#!/bin/sh\nif [ \"$1\" = \"-ilc\" ]; then\n  printf '{noise}'\n  printf '__INTENT_PATH_S__/large/bin__INTENT_PATH_E__'\nfi\n"
        );
        // The sentinel pair follows the noise, so it is read only if the
        // pipe is drained while the shell runs: a deadlocked capture is cut
        // off by its timeout before the sentinels and extracts nothing.
        let dirs = write_and_capture(&fake_shell, &script).dirs;
        fs::remove_file(&fake_shell).ok();

        assert_eq!(
            dirs.len(),
            1,
            "Should extract PATH even with >64KB of noise"
        );
        assert_eq!(dirs[0], PathBuf::from("/large/bin"));
    }

    #[test]
    #[cfg(unix)]
    fn credential_env_allow_list_matches_exact_and_prefix_names() {
        assert!(is_credential_env_allow_listed("ANTHROPIC_API_KEY"));
        assert!(is_credential_env_allow_listed("HUGGING_FACE_HUB_TOKEN"));
        assert!(is_credential_env_allow_listed("XAI_API_KEY"));
        assert!(is_credential_env_allow_listed("AUGGIE_API_TOKEN"));
        assert!(is_credential_env_allow_listed("CLAUDE_CODE_OAUTH_TOKEN"));
        assert!(is_credential_env_allow_listed("CORTEX_ANY_SUFFIX"));
        assert!(is_credential_env_allow_listed("GROK_API_KEY"));
        assert!(is_credential_env_allow_listed("PI_API_KEY"));
        // Prefix requires the trailing underscore
        assert!(!is_credential_env_allow_listed("CLAUDEX_TOKEN"));
        assert!(!is_credential_env_allow_listed("AUGGIE"));
        assert!(!is_credential_env_allow_listed("PIN"));
        assert!(!is_credential_env_allow_listed("HOME"));
        assert!(is_credential_env_allow_listed("CURSOR_API_KEY"));
        assert!(!is_credential_env_allow_listed("CURSOR_CONFIG_DIR"));
        assert!(!is_credential_env_allow_listed("CURSOR_DATA_DIR"));
        assert!(!is_credential_env_allow_listed("PATH"));
    }

    #[test]
    #[cfg(unix)]
    fn installed_cli_environment_capture_includes_config_endpoints_and_network() {
        for key in [
            "CODEX_HOME",
            "CODEX_CA_CERTIFICATE",
            "OPENAI_BASE_URL",
            "ANTHROPIC_BASE_URL",
            "ANTHROPIC_AUTH_TOKEN",
            "CLAUDE_CONFIG_DIR",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "AWS_CONFIG_FILE",
            "GOOGLE_APPLICATION_CREDENTIALS",
            "HTTPS_PROXY",
            "https_proxy",
            "NO_PROXY",
            "SSL_CERT_FILE",
            "NODE_EXTRA_CA_CERTS",
        ] {
            assert!(is_credential_env_allow_listed(key), "missing {key}");
        }
        for key in [
            "CODEX_PATH",
            "CLAUDE_CODE_EXECUTABLE",
            "CODEX_CONFIG",
            "NODE_OPTIONS",
            "UNRELATED_SECRET",
        ] {
            assert!(
                !is_credential_env_allow_listed(key),
                "must not capture {key}"
            );
        }
    }

    #[test]
    #[cfg(unix)]
    fn review_regression_claude_auth_refresh_and_network_optouts() {
        let captured = parse_credential_env(concat!(
            "CLAUDE_CODE_API_KEY_HELPER_TTL_MS=30000\0",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1\0",
            "DISABLE_TELEMETRY=1\0DISABLE_ERROR_REPORTING=1\0",
        ));
        for name in [
            "CLAUDE_CODE_API_KEY_HELPER_TTL_MS",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC",
            "DISABLE_TELEMETRY",
            "DISABLE_ERROR_REPORTING",
        ] {
            assert!(captured.contains_key(name), "lost supported setting {name}");
        }
    }

    #[test]
    // APFS rejects file names that are not UTF-8.
    #[cfg(all(unix, not(target_os = "macos")))]
    fn compatibility_regression_empty_or_non_unicode_home_uses_default() {
        use std::os::unix::ffi::OsStrExt;
        let root = unique_temp_dir("effective-codex-home");
        let default = root.path().join(".codex");
        let shell = root.path().join("shell-home");
        let opaque = root
            .path()
            .join(std::ffi::OsStr::from_bytes(b"opaque-\xff"));
        for (home, name) in [
            (&default, "DEFAULT_TOKEN"),
            (&shell, "SHELL_TOKEN"),
            (&opaque, "OPAQUE_TOKEN"),
        ] {
            std::fs::create_dir_all(home).unwrap();
            std::fs::write(
                home.join("config.toml"),
                format!("[model_providers.gateway]\nenv_key=\"{name}\"\n"),
            )
            .unwrap();
        }
        for (inherited, shell_home) in [
            (None, ""),
            (Some(std::ffi::OsStr::new("")), shell.to_str().unwrap()),
            (Some(opaque.as_os_str()), shell.to_str().unwrap()),
        ] {
            let payload = format!("CODEX_HOME={shell_home}\0DEFAULT_TOKEN=synthetic\0SHELL_TOKEN=synthetic\0OPAQUE_TOKEN=synthetic\0");
            let (captured, names) =
                capture_credential_env_for(&payload, inherited, Some(root.path()));
            assert!(
                names.contains("DEFAULT_TOKEN"),
                "effective home must fall back to default"
            );
            assert!(captured.contains_key("DEFAULT_TOKEN"));
            assert!(!names.contains("SHELL_TOKEN"));
            assert!(!names.contains("OPAQUE_TOKEN"));
        }
    }

    #[test]
    #[cfg(unix)]
    fn compatibility_regression_namespace_capture_is_independent_of_config_selection() {
        let root = unique_temp_dir("namespace-capture");
        let config = root.path().join("config.toml");
        let payload = concat!(
            "CODEX_FIRST_TOKEN=first\0CODEX_SECOND_TOKEN=second\0",
            "CODEX_SYSTEM_TOKEN=system\0CODEX_SYSTEM_HEADER=header\0",
            "CLAUDE_CUSTOM_TOKEN=claude\0UNRELATED_SECRET=excluded\0",
            "CODEX_PATH=/wrong\0CODEX_CONFIG=unsafe\0CLAUDE_CODE_EXECUTABLE=/wrong\0",
        );
        // Missing, malformed, or a first-selected user config must not prune
        // the namespace snapshot needed by other layers or later selections.
        for contents in [
            None,
            Some("malformed = ["),
            Some("[model_providers.gateway]\nenv_key=\"CODEX_FIRST_TOKEN\""),
        ] {
            if let Some(contents) = contents {
                std::fs::write(&config, contents).unwrap();
            }
            let (captured, _) =
                capture_credential_env_for(payload, Some(root.path().as_os_str()), None);
            for key in [
                "CODEX_FIRST_TOKEN",
                "CODEX_SECOND_TOKEN",
                "CODEX_SYSTEM_TOKEN",
                "CODEX_SYSTEM_HEADER",
                "CLAUDE_CUSTOM_TOKEN",
            ] {
                assert!(captured.contains_key(key), "namespace snapshot lost {key}");
            }
            for key in [
                "UNRELATED_SECRET",
                "CODEX_PATH",
                "CODEX_CONFIG",
                "CLAUDE_CODE_EXECUTABLE",
            ] {
                assert!(!captured.contains_key(key));
            }
        }
    }

    #[test]
    #[cfg(unix)]
    fn configured_codex_credentials_survive_shell_capture_with_home_precedence() {
        let root = unique_temp_dir("codex-config-env");
        let shell_home = root.path().join("shell home");
        let daemon_home = root.path().join("daemon home");
        for (home, key) in [
            (&shell_home, "GATEWAY_TOKEN"),
            (&daemon_home, "DAEMON_TOKEN"),
        ] {
            std::fs::create_dir_all(home).unwrap();
            std::fs::write(home.join("config.toml"), format!(
                "[model_providers.gateway]\nenv_key = \"{key}\"\nenv_http_headers = {{Auth = \"GATEWAY_HEADER_TOKEN\"}}"
            )).unwrap();
        }
        let payload = format!("CODEX_HOME={}\0GATEWAY_TOKEN=synthetic\0DAEMON_TOKEN=other\0GATEWAY_HEADER_TOKEN=header\0UNRELATED_SECRET=excluded\0CODEX_PATH=/wrong\0", shell_home.display());
        let (captured, names) = capture_credential_env_for(&payload, None, Some(root.path()));
        assert!(captured.contains_key("GATEWAY_TOKEN"));
        assert!(captured.contains_key("GATEWAY_HEADER_TOKEN"));
        assert!(names.contains("GATEWAY_TOKEN"));
        assert!(!captured.contains_key("DAEMON_TOKEN"));
        assert!(!captured.contains_key("UNRELATED_SECRET"));
        assert!(!captured.contains_key("CODEX_PATH"));
        let (captured, names) =
            capture_credential_env_for(&payload, Some(daemon_home.as_os_str()), Some(root.path()));
        assert!(captured.contains_key("DAEMON_TOKEN"));
        assert!(captured.contains_key("GATEWAY_HEADER_TOKEN"));
        assert!(!captured.contains_key("GATEWAY_TOKEN"));
        assert!(names.contains("DAEMON_TOKEN"));
        let default_home = root.path().join(".codex");
        std::fs::create_dir(&default_home).unwrap();
        std::fs::write(
            default_home.join("config.toml"),
            "[model_providers.gateway]\nenv_key=\"DEFAULT_TOKEN\"",
        )
        .unwrap();
        let (captured, _) =
            capture_credential_env_for("DEFAULT_TOKEN=synthetic\0", None, Some(root.path()));
        assert!(captured.contains_key("DEFAULT_TOKEN"));
    }

    #[test]
    #[cfg(unix)]
    fn parse_credential_env_filters_and_tolerates_newlines() {
        let payload = "ANTHROPIC_API_KEY=exact-value\0AUGGIE_SESSION=prefix-value\0RANDOM_SECRET=dropped\0MULTI=a\nb\0OPENAI_API_KEY=line1\nline2\0";
        let map = parse_credential_env(payload);
        assert_eq!(map.len(), 3);
        assert_eq!(
            map.get("ANTHROPIC_API_KEY").map(String::as_str),
            Some("exact-value")
        );
        assert_eq!(
            map.get("AUGGIE_SESSION").map(String::as_str),
            Some("prefix-value")
        );
        assert_eq!(
            map.get("OPENAI_API_KEY").map(String::as_str),
            Some("line1\nline2")
        );
        assert!(!map.contains_key("RANDOM_SECRET"));
        assert!(!map.contains_key("MULTI"));
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_env_captures_allow_listed_vars_only() {
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_env_{pid}_{nanos}.sh"));

        // Script emits PATH sentinels plus a NUL-separated env payload with
        // an exact-name var, a prefix var, and a non-allow-listed var
        let capture = write_and_capture(
            &fake_shell,
            "#!/bin/sh\nif [ \"$1\" = \"-ilc\" ]; then\n  printf '__INTENT_PATH_S__/env/bin__INTENT_PATH_E__'\n  printf '__INTENT_ENV_S__'\n  printf 'ANTHROPIC_API_KEY=test-exact\\0AUGGIE_TOKEN=test-prefix\\0NOT_ALLOWED=dropped\\0'\n  printf '__INTENT_ENV_E__'\nfi\n",
        );
        fs::remove_file(&fake_shell).ok();

        assert_eq!(capture.dirs, vec![PathBuf::from("/env/bin")]);
        assert_eq!(capture.credential_env.len(), 2);
        assert_eq!(
            capture
                .credential_env
                .get("ANTHROPIC_API_KEY")
                .map(String::as_str),
            Some("test-exact")
        );
        assert_eq!(
            capture
                .credential_env
                .get("AUGGIE_TOKEN")
                .map(String::as_str),
            Some("test-prefix")
        );
        assert!(!capture.credential_env.contains_key("NOT_ALLOWED"));
    }

    #[test]
    #[cfg(unix)]
    fn capture_env_value_containing_path_sentinel_does_not_corrupt_path() {
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_env_sentinel_{pid}_{nanos}.sh"));

        // An env *value* containing the literal PATH end sentinel must not
        // re-anchor the PATH extraction into the env payload.
        let capture = write_and_capture(
            &fake_shell,
            "#!/bin/sh\nif [ \"$1\" = \"-ilc\" ]; then\n  printf '__INTENT_PATH_S__/real/bin__INTENT_PATH_E__'\n  printf '__INTENT_ENV_S__'\n  printf 'OPENAI_BASE_URL=/fake/bin__INTENT_PATH_E__\\0'\n  printf '__INTENT_ENV_E__'\nfi\n",
        );
        fs::remove_file(&fake_shell).ok();

        assert_eq!(capture.dirs, vec![PathBuf::from("/real/bin")]);
        assert_eq!(
            capture
                .credential_env
                .get("OPENAI_BASE_URL")
                .map(String::as_str),
            Some("/fake/bin__INTENT_PATH_E__")
        );
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_env_value_with_newline_survives() {
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_env_nl_{pid}_{nanos}.sh"));

        // Value contains a newline; NUL separation must keep it intact
        let capture = write_and_capture(
            &fake_shell,
            "#!/bin/sh\nif [ \"$1\" = \"-ilc\" ]; then\n  printf '__INTENT_PATH_S__/env/bin__INTENT_PATH_E__'\n  printf '__INTENT_ENV_S__'\n  printf 'OPENAI_API_KEY=line1\\nline2\\0HF_TOKEN=test-hf\\0'\n  printf '__INTENT_ENV_E__'\nfi\n",
        );
        fs::remove_file(&fake_shell).ok();

        assert_eq!(
            capture
                .credential_env
                .get("OPENAI_API_KEY")
                .map(String::as_str),
            Some("line1\nline2")
        );
        assert_eq!(
            capture.credential_env.get("HF_TOKEN").map(String::as_str),
            Some("test-hf")
        );
    }

    #[test]
    #[cfg(unix)]
    fn capture_login_shell_env_missing_sentinels_degrades_to_empty_map() {
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_env_none_{pid}_{nanos}.sh"));

        // PATH sentinels only — env sentinels absent
        let capture = write_and_capture(
            &fake_shell,
            "#!/bin/sh\nif [ \"$1\" = \"-ilc\" ]; then\n  printf '__INTENT_PATH_S__/only/bin__INTENT_PATH_E__'\nfi\n",
        );
        fs::remove_file(&fake_shell).ok();

        assert_eq!(capture.dirs, vec![PathBuf::from("/only/bin")]);
        assert!(
            capture.credential_env.is_empty(),
            "Missing env sentinels should degrade to an empty map"
        );
    }

    /// The capture shell must run detached from the daemon's controlling
    /// terminal: an interactive shell started in a background process group
    /// of a tty runs job-control init and `kill(0, SIGTTIN)`s its own group,
    /// stopping every default-disposition sibling (e.g. node fixtures spawned
    /// by `e2e_wss_mcp_oauth_refresh` under a PTY-backed nextest run). The
    /// fake shell only emits the sentinels when it is a session leader with
    /// no controlling tty, which is exactly what `setsid` guarantees.
    #[test]
    #[cfg(target_os = "linux")]
    fn capture_login_shell_runs_in_its_own_session_without_controlling_tty() {
        use std::fs;

        let temp_dir = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let fake_shell = temp_dir.join(format!("fake_shell_setsid_{pid}_{nanos}.sh"));

        // /proc/<pid>/stat fields after the `(comm)` token: state ppid pgrp
        // session tty_nr … — `$$` is the script interpreter itself, i.e. the
        // process the capture spawned.
        let capture = write_and_capture(
            &fake_shell,
            concat!(
                "#!/bin/sh\n",
                "stat=$(cat /proc/$$/stat)\n",
                "set -- ${stat##*) }\n",
                "if [ \"$4\" = \"$$\" ] && [ \"$5\" = \"0\" ]; then\n",
                "  printf '__INTENT_PATH_S__/own/session/bin__INTENT_PATH_E__'\n",
                "fi\n",
            ),
        );
        fs::remove_file(&fake_shell).ok();

        assert_eq!(
            capture.dirs,
            vec![PathBuf::from("/own/session/bin")],
            "capture shell must be a session leader with no controlling tty"
        );
    }

    /// A fresh RAII temp directory for `tag` under the system temp root. The
    /// returned guard removes the dir on drop (including on panic); set
    /// `INTENTD_TEST_KEEP_TMP` (non-empty) to keep it around for debugging.
    fn unique_temp_dir(tag: &str) -> tempfile::TempDir {
        let mut dir = tempfile::Builder::new()
            .prefix(&format!("intent-core-{tag}-"))
            .tempdir()
            .expect("create test temp dir");
        if std::env::var_os("INTENTD_TEST_KEEP_TMP").is_some_and(|v| !v.is_empty()) {
            dir.disable_cleanup(true);
        }
        dir
    }

    #[test]
    fn has_windows_exec_extension_only_matches_runnable_exts() {
        assert!(has_windows_exec_extension(Path::new("tool.exe")));
        assert!(has_windows_exec_extension(Path::new("tool.cmd")));
        assert!(has_windows_exec_extension(Path::new("tool.bat")));
        // Case-insensitive, matching Windows filename semantics.
        assert!(has_windows_exec_extension(Path::new("tool.EXE")));
        assert!(has_windows_exec_extension(Path::new("tool.Cmd")));
        assert!(!has_windows_exec_extension(Path::new("tool")));
        assert!(!has_windows_exec_extension(Path::new("tool.ps1")));
        assert!(!has_windows_exec_extension(Path::new("tool.txt")));
    }

    #[test]
    fn is_executable_file_windows_requires_runnable_extension() {
        let dir = unique_temp_dir("win-exec");
        let bare = dir.path().join("tool");
        let cmd = dir.path().join("tool.cmd");
        let exe_upper = dir.path().join("tool.EXE");
        std::fs::write(&bare, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::write(&cmd, "@echo off\r\n").unwrap();
        std::fs::write(&exe_upper, "MZ").unwrap();
        assert!(
            !is_executable_file_for(&bare, true),
            "an extensionless file is not runnable on Windows"
        );
        assert!(is_executable_file_for(&cmd, true));
        assert!(
            is_executable_file_for(&exe_upper, true),
            "extension matching must be case-insensitive"
        );
        assert!(!is_executable_file_for(
            &dir.path().join("missing.exe"),
            true
        ));
        assert!(
            !is_executable_file_for(dir.path(), true),
            "directories never resolve"
        );
    }

    #[cfg(unix)]
    #[test]
    fn is_executable_file_posix_requires_exec_bit() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir("posix-exec");
        let plain = dir.path().join("tool");
        std::fs::write(&plain, "#!/bin/sh\nexit 0\n").unwrap();
        assert!(
            !is_executable_file_for(&plain, false),
            "a file without the exec bit is not executable on POSIX"
        );
        std::fs::set_permissions(&plain, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(is_executable_file_for(&plain, false));
        assert!(!is_executable_file_for(&dir.path().join("missing"), false));
        assert!(
            !is_executable_file_for(dir.path(), false),
            "directories never resolve"
        );
    }

    #[test]
    fn canonicalize_resolves_existing_paths_and_rejects_missing() {
        let dir = unique_temp_dir("canon");
        let nested = dir.path().join("sub");
        std::fs::create_dir_all(&nested).unwrap();
        let dotted = nested.join("..").join("sub");
        let resolved = canonicalize(&dotted).unwrap();
        assert_eq!(resolved, canonicalize(&nested).unwrap());
        assert!(resolved.is_absolute());
        assert!(
            !resolved.to_string_lossy().starts_with(r"\\?\"),
            "canonicalize must return a plain non-verbatim path when representable: {}",
            resolved.display()
        );
        assert!(canonicalize(dir.path().join("does-not-exist")).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn canonicalize_follows_symlinks() {
        let dir = unique_temp_dir("canon-link");
        let real = dir.path().join("real");
        std::fs::create_dir_all(&real).unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert_eq!(canonicalize(&link).unwrap(), canonicalize(&real).unwrap());
    }

    #[tokio::test]
    async fn canonicalize_async_matches_sync_helper() {
        let dir = unique_temp_dir("canon-async");
        let nested = dir.path().join("sub");
        std::fs::create_dir_all(&nested).unwrap();
        let dotted = nested.join("..").join("sub");
        assert_eq!(
            canonicalize_async(&dotted).await.unwrap(),
            canonicalize(&nested).unwrap()
        );
        assert!(canonicalize_async(dir.path().join("missing"))
            .await
            .is_err());
    }

    #[test]
    fn strip_canonical_prefix_respects_component_boundaries() {
        let dir = unique_temp_dir("canon-prefix");
        let root = canonicalize(dir.path()).unwrap();
        let child = root.join("sub").join("file.txt");
        assert_eq!(
            strip_canonical_prefix(&child, &root),
            Some(Path::new("sub").join("file.txt").as_path())
        );
        assert_eq!(strip_canonical_prefix(&root, &root), Some(Path::new("")));
        assert!(canonical_path_starts_with(&child, &root));
        let sibling = root.with_file_name(format!(
            "{}-sibling",
            root.file_name().unwrap().to_string_lossy()
        ));
        assert_eq!(strip_canonical_prefix(&sibling, &root), None);
        assert!(!canonical_path_starts_with(&sibling, &root));
    }

    #[cfg(windows)]
    #[test]
    fn strip_canonical_prefix_matches_mixed_windows_verbatim_and_plain() {
        let plain_root = Path::new(r"C:\repo");
        let verbatim_child = Path::new(r"\\?\C:\repo\a\b\file.txt");
        let verbatim_sibling = Path::new(r"\\?\C:\repo2\file.txt");
        assert_eq!(
            strip_canonical_prefix(verbatim_child, plain_root),
            Some(Path::new(r"a\b\file.txt"))
        );
        assert_eq!(strip_canonical_prefix(verbatim_sibling, plain_root), None);
        assert_eq!(
            strip_canonical_prefix(Path::new(r"C:\repo\sub"), Path::new(r"\\?\C:\repo")),
            Some(Path::new("sub"))
        );
        assert_eq!(
            strip_canonical_prefix(
                Path::new(r"\\?\UNC\server\share\repo\sub"),
                Path::new(r"\\server\share\repo")
            ),
            Some(Path::new("sub"))
        );
        assert_eq!(
            simplify_path(Path::new(r"\\?\C:\repo\sub")),
            Path::new(r"C:\repo\sub")
        );
    }

    #[test]
    fn push_dir_strips_windows_verbatim_prefix_and_deduplicates() {
        let mut dirs = Vec::new();
        let mut seen = HashSet::new();

        push_dir_for(
            &mut dirs,
            &mut seen,
            PathBuf::from(r"\\?\C:\Program Files\nodejs"),
            true,
        );
        push_dir_for(
            &mut dirs,
            &mut seen,
            PathBuf::from(r"C:\Program Files\nodejs"),
            true,
        );
        push_dir_for(
            &mut dirs,
            &mut seen,
            PathBuf::from(r"\\?\UNC\server\share\nodejs"),
            true,
        );
        push_dir_for(
            &mut dirs,
            &mut seen,
            PathBuf::from(r"\\server\share\nodejs"),
            true,
        );

        assert_eq!(
            dirs,
            vec![
                PathBuf::from(r"C:\Program Files\nodejs"),
                PathBuf::from(r"\\server\share\nodejs"),
            ],
            "verbatim drive and UNC paths must simplify and deduplicate against plain entries"
        );
    }

    #[test]
    fn push_dir_preserves_windows_verbatim_when_required_and_noop_on_posix() {
        let mut dirs = Vec::new();
        let mut seen = HashSet::new();

        let long_path = format!(r"\\?\C:\{}\nodejs", "a".repeat(260));
        let reserved = r"\\?\C:\tools\NUL\bin";
        let volume_guid = r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\nodejs";
        let malformed_unc_missing_server = r"\\?\UNC\\share\nodejs";
        let malformed_unc_missing_share = r"\\?\UNC\server\";

        for raw in [
            long_path.as_str(),
            reserved,
            volume_guid,
            malformed_unc_missing_server,
            malformed_unc_missing_share,
        ] {
            push_dir_for(&mut dirs, &mut seen, PathBuf::from(raw), true);
        }
        assert_eq!(
            dirs,
            vec![
                PathBuf::from(&long_path),
                PathBuf::from(reserved),
                PathBuf::from(volume_guid),
                PathBuf::from(malformed_unc_missing_server),
                PathBuf::from(malformed_unc_missing_share),
            ],
            "paths requiring verbatim syntax or malformed UNC paths must remain intact"
        );

        // On POSIX (`is_windows = false`), paths pass through unchanged.
        let mut posix_dirs = Vec::new();
        let mut posix_seen = HashSet::new();
        push_dir_for(
            &mut posix_dirs,
            &mut posix_seen,
            PathBuf::from("/usr/local/bin"),
            false,
        );
        assert_eq!(posix_dirs, vec![PathBuf::from("/usr/local/bin")]);
    }
}
