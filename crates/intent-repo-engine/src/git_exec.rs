//! Safe git subprocess execution on untrusted repository content.
//!
//! Every git process runs with:
//! - ambient `GIT_*` environment variables stripped,
//! - `GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_GLOBAL=/dev/null`, `GIT_TERMINAL_PROMPT=0`,
//! - `core.hooksPath` pinned to an engine-owned empty directory (no repository hooks),
//! - `protocol.allow=never` by default (forge operations opt into `https` only;
//!   `file` is allowed only when `allow_file_protocol_for_tests` is explicitly enabled),
//! - `transfer.fsckObjects=true` on receive/fetch,
//! - tokens passed exclusively via `INTENT_GIT_GITHUB_TOKEN` + env-backed credential
//!   helper, never logged or leaked into error strings.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::process::Command;
use zeroize::Zeroizing;

use crate::error::{EngineError, Result};

/// Ensure the engine-owned empty hooks directory exists (no repository hooks
/// can ever execute when `core.hooksPath` points here).
///
/// # Errors
/// Returns [`EngineError::Io`] if the directory cannot be created.
pub fn ensure_empty_hooks_dir(root: &Path) -> Result<PathBuf> {
    let dir = root.join(".empty-hooks");
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

/// Build a sanitized `git` command with `protocol.allow=never` and
/// `core.hooksPath` pointing to `empty_hooks_dir`.
#[must_use]
pub fn sanitized_git(empty_hooks_dir: &Path) -> Command {
    let mut cmd = intent_git::git_command_tokio();
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            cmd.env_remove(key);
        }
    }
    cmd.env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_LFS_SKIP_SMUDGE", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ASKPASS", "")
        .arg("-c")
        .arg(format!("core.hooksPath={}", empty_hooks_dir.display()))
        .args(["-c", "protocol.allow=never"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    cmd
}

/// Build a sanitized `git` command for forge network operations (`clone`,
/// `fetch`, `push`). Allows `https` only in production (`file` only when
/// `allow_file_protocol` is enabled for tests), enables object fsck and
/// `unpackLimit=1`, and injects `token` via the env-backed credential helper.
#[must_use]
pub fn forge_git(
    empty_hooks_dir: &Path,
    allow_file_protocol: bool,
    token: Option<&Zeroizing<String>>,
) -> Command {
    let mut cmd = sanitized_git(empty_hooks_dir);
    cmd.args([
        "-c",
        "protocol.https.allow=always",
        "-c",
        "http.followRedirects=false",
        "-c",
        "transfer.fsckObjects=true",
        "-c",
        "fetch.fsckObjects=true",
        "-c",
        "transfer.unpackLimit=1",
        "-c",
        "fetch.unpackLimit=1",
    ]);
    if allow_file_protocol {
        cmd.args(["-c", "protocol.file.allow=always"]);
    }
    if let Some(usable) = token.and_then(|t| intent_git::auth::usable_token(Some(t.as_str()))) {
        cmd.args(["-c", "credential.https://github.com.helper="])
            .arg("-c")
            .arg(intent_git::auth::token_helper_config())
            .env(intent_git::auth::TOKEN_ENV, usable);
    }
    cmd
}

/// Scrub `token` from any diagnostic string before surfacing it in an error or log.
#[must_use]
pub fn redact_token(text: &str, token: Option<&Zeroizing<String>>) -> String {
    let Some(tok) = token.map(|t| t.as_str()).filter(|s| !s.is_empty()) else {
        return text.to_owned();
    };
    text.replace(tok, "[REDACTED]")
}

/// Execute `cmd`, returning trimmed stdout or a token-redacted [`EngineError::GitFailed`].
///
/// # Errors
/// Returns [`EngineError::Io`] on spawn failure or [`EngineError::GitFailed`] on non-zero exit.
pub async fn run_git_output(mut cmd: Command, token: Option<&Zeroizing<String>>) -> Result<String> {
    let output = cmd.output().await?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let redacted = redact_token(stderr.trim(), token);
        return Err(EngineError::GitFailed(redacted));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// Execute `cmd` under `timeout`, mapping timeout expiry with `on_timeout`.
///
/// # Errors
/// Returns the timeout error, [`EngineError::Io`], or [`EngineError::GitFailed`].
pub async fn run_git_with_timeout(
    cmd: Command,
    timeout: Duration,
    token: Option<&Zeroizing<String>>,
    on_timeout: impl FnOnce() -> EngineError,
) -> Result<String> {
    tokio::time::timeout(timeout, run_git_output(cmd, token))
        .await
        .map_err(|_| on_timeout())?
}

/// Validate a remote URL before passing it to `git` (no leading `-` option
/// injection, no control characters, and `https://` unless `allow_file_protocol`
/// is enabled for tests).
///
/// # Errors
/// Returns [`EngineError::InvalidInput`] on disallowed URLs.
pub fn validate_remote_url(url: &str, allow_file_protocol: bool) -> Result<()> {
    if url.is_empty() || url.starts_with('-') || url.chars().any(char::is_control) {
        return Err(EngineError::InvalidInput(format!(
            "invalid remote URL: {url:?}"
        )));
    }
    if url.starts_with("https://") {
        return Ok(());
    }
    if allow_file_protocol && url.starts_with("file://") {
        return Ok(());
    }
    Err(EngineError::InvalidInput(format!(
        "disallowed remote URL scheme: {url:?}"
    )))
}
