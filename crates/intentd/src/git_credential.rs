//! `intentd git-credential` — daemon-backed git credential helper
//! (monorepo#884 Phase 2).
//!
//! Speaks the line-oriented git-credential protocol on stdin/stdout: git
//! writes `key=value` attribute lines terminated by a blank line (or EOF), and
//! a `get` operation answers with `username=`/`password=` lines. Only `get`
//! for GitHub or a path-qualified GitLab HTTPS request is forwarded; the daemon
//! validates its original full instance and current child policy. Everything else
//! (including `store`/`erase`, a daemon that is not running, the
//! gate being off, or no token) prints nothing and exits 0 so git falls
//! through to its remaining helpers/prompt rules. The credential comes from
//! the running daemon over the UDS `system.gitCredential` control RPC
//! (UDS-only by design; never exposed over WSS). The token value is never
//! logged and never appears on argv.

use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::path::Path;
use std::time::Duration;

use serde_json::{json, Value};

use crate::client::rpc_call;

/// Ceiling on the daemon round-trip for one `get`. A daemon that accepts the
/// connection but never answers (wedged event loop, stalled token resolution)
/// must not wedge the user's fetch/push with it — expiry is a silent miss so
/// git falls through to its remaining helpers.
const DAEMON_RPC_TIMEOUT: Duration = Duration::from_secs(5);

/// Run the helper for `operation` against the daemon at `socket`. Always
/// returns `Ok(())`: every failure mode is silent by design (git treats a
/// zero-exit helper with no output as "no credential, keep going").
pub async fn run(operation: &str, socket: &Path) -> anyhow::Result<()> {
    let stdin = std::io::stdin();
    let attrs = parse_attributes(stdin.lock());
    if let Some((username, password)) =
        credential_for(operation, &attrs, socket, DAEMON_RPC_TIMEOUT).await
    {
        let mut stdout = std::io::stdout().lock();
        // A write failure (closed pipe) is as silent as every other miss.
        let _ = writeln!(stdout, "username={username}\npassword={password}");
        let _ = stdout.flush();
    }
    Ok(())
}

/// Decide whether to answer, and fetch the credential from the daemon if so.
/// `protocol`/`host` are forwarded so the daemon re-checks the scope gate
/// server-side; the round-trip is bounded by `rpc_timeout` (expiry is a
/// silent miss, like every other failure).
async fn credential_for(
    operation: &str,
    attrs: &BTreeMap<String, String>,
    socket: &Path,
    rpc_timeout: Duration,
) -> Option<(String, String)> {
    if !should_answer(operation, attrs) {
        return None;
    }
    let params = json!({
        "pid": std::process::id(),
        "protocol": attrs.get("protocol"),
        "host": attrs.get("host"),
        "path": attrs.get("path"),
        "username": attrs.get("username"),
    });
    let response = tokio::time::timeout(
        rpc_timeout,
        rpc_call(socket, "system.gitCredential", params),
    )
    .await
    .ok()?
    .ok()?;
    extract_credential(&response)
}

/// Parse git-credential attribute lines (`key=value`, one per line) up to the
/// first blank line or EOF. Later occurrences of a key override earlier ones
/// (matching git's own behavior). Unreadable lines end the parse — the helper
/// then simply fails the gate and stays silent.
pub(crate) fn parse_attributes(reader: impl BufRead) -> BTreeMap<String, String> {
    let mut attrs = BTreeMap::new();
    for line in reader.lines() {
        let Ok(line) = line else { break };
        if line.is_empty() {
            break;
        }
        if let Some((key, value)) = line.split_once('=') {
            attrs.insert(key.to_string(), value.to_string());
        }
    }
    attrs
}

/// The preliminary answer gate: GitHub retains its exact host rules; other
/// HTTPS requests require a repository path and daemon-side instance admission.
/// `store`/`erase` and other protocols remain no-ops.
/// A git-supplied `username` (an explicit identity in the remote URL, e.g.
/// `https://alice@github.com/...`) must match the daemon's fixed helper
/// identity — otherwise stay silent so the user's own credentials/prompt win.
pub(crate) fn should_answer(operation: &str, attrs: &BTreeMap<String, String>) -> bool {
    if operation != "get" {
        return false;
    }
    let protocol_ok = attrs
        .get("protocol")
        .is_some_and(|p| p.eq_ignore_ascii_case("https"));
    let host_ok = attrs
        .get("host")
        .is_some_and(|h| h.eq_ignore_ascii_case("github.com"));
    let username_ok = attrs
        .get("username")
        .is_none_or(|u| u == intent_git::auth::TOKEN_USERNAME);
    if protocol_ok && host_ok {
        return username_ok;
    }
    // GitLab's identity and grant are selected only by the daemon. The helper
    // forwards a path-bearing HTTPS request, never a token or alternate source.
    let Some(host) = attrs.get("host") else {
        return false;
    };
    let Some(path) = attrs.get("path") else {
        return false;
    };
    protocol_ok
        && !host.is_empty()
        && !path.is_empty()
        && !host.contains(['/', '@', '?', '#', '\\'])
        && !path.starts_with('/')
        && !path.contains(['?', '#', '\\'])
        && ![host, path]
            .iter()
            .any(|value| value.chars().any(char::is_control))
        && attrs.get("username").is_none_or(|user| user == "oauth2")
}

/// Pull `(username, password)` out of a `system.gitCredential` response
/// envelope; `None` for `credential: null`, errors, or malformed shapes.
/// Values containing control characters are rejected — they would corrupt the
/// line-oriented credential protocol.
pub(crate) fn extract_credential(response: &Value) -> Option<(String, String)> {
    let credential = response.get("result")?.get("credential")?;
    let username = credential.get("username")?.as_str()?;
    let password = credential.get("password")?.as_str()?;
    if username.is_empty() || password.is_empty() {
        return None;
    }
    if [username, password]
        .iter()
        .any(|s| s.chars().any(char::is_control))
    {
        return None;
    }
    Some((username.to_string(), password.to_string()))
}

/// The longest token the machine hands out (node-link.md § Forge token on
/// the machine, rule 6), plus its status byte and newline.
const MAX_NODE_REPLY: u64 = 16 * 1024 + 2;

/// `intentd git-credential --node` (nodeProtocol 15), for a top-level remote
/// agent's git: answers `get` for HTTPS github.com with the backend's live
/// token from the machine's intentd at `socket`; `$GH_TOKEN` only when that
/// intentd cannot be reached. With `gitlab_root` (nodeProtocol 24: the
/// GitLab instance root the helper was configured for) it answers `get`
/// for that root's host with the machine's GitLab token as user `oauth2`,
/// only while the machine holds it for exactly that root, else
/// `$GITLAB_TOKEN` when the machine cannot be reached. Silent when the
/// machine holds no token and on everything else, like [`run`]. The token
/// is never logged.
pub async fn run_node(operation: &str, socket: &Path, gitlab_root: Option<&str>) {
    let attrs = parse_attributes(std::io::stdin().lock());
    let Some((username, token)) =
        node_credential(operation, &attrs, socket, gitlab_root, DAEMON_RPC_TIMEOUT).await
    else {
        return;
    };
    let mut stdout = std::io::stdout().lock();
    let _ = writeln!(stdout, "username={username}\npassword={}", token.as_str());
    let _ = stdout.flush();
}

/// The username git sends with the GitLab token.
const GITLAB_USERNAME: &str = "oauth2";

/// The username and token for a `get`: for github.com the machine's live
/// GitHub token, else `$GH_TOKEN`; for the host of `gitlab_root` the
/// machine's live GitLab token for exactly that root, else `$GITLAB_TOKEN`
/// when `$GITLAB_HOST` is that root. The machine's answer wins, also when
/// it holds none or holds another root's.
pub(crate) async fn node_credential(
    operation: &str,
    attrs: &BTreeMap<String, String>,
    socket: &Path,
    gitlab_root: Option<&str>,
    wait: Duration,
) -> Option<(&'static str, zeroize::Zeroizing<String>)> {
    let https = operation == "get"
        && attrs
            .get("protocol")
            .is_some_and(|p| p.eq_ignore_ascii_case("https"));
    let host = attrs.get("host").filter(|host| {
        !host.is_empty()
            && host.len() <= 2048
            && !host.contains(['/', '@', '?', '#', '\\', ' '])
            && !host.chars().any(char::is_control)
    })?;
    if !https {
        return None;
    }
    let github = host.eq_ignore_ascii_case("github.com");
    // The lookup names what the helper was configured for: github.com, or
    // the full GitLab root whose host git asks about.
    let request = if github {
        "github.com".to_owned()
    } else {
        let root = gitlab_root
            .filter(|root| intent_core::node_link::gitlab_root_valid(root))
            .filter(|root| {
                intent_core::node_link::gitlab_root_authority(root).eq_ignore_ascii_case(host)
            })?;
        root.to_owned()
    };
    let username = if github {
        intent_git::auth::TOKEN_USERNAME
    } else {
        GITLAB_USERNAME
    };
    if attrs.get("username").is_some_and(|u| u != username) {
        return None;
    }
    // The machine's answer wins, also "none" (revoked, gate off, dropped);
    // the spawn-time variable covers only a machine that cannot be reached.
    let token = match tokio::time::timeout(wait, machine_token(socket, &request)).await {
        Ok(Some(answer)) => answer,
        Ok(None) | Err(_) if github => std::env::var("GH_TOKEN").ok().map(zeroize::Zeroizing::new),
        Ok(None) | Err(_) => spawned_gitlab_token(&request),
    };
    token
        .filter(|token| usable(token))
        .map(|token| (username, token))
}

/// `$GITLAB_TOKEN` when the agent was spawned for GitLab instance `root`
/// (`$GITLAB_HOST` is `https://<root>`).
fn spawned_gitlab_token(root: &str) -> Option<zeroize::Zeroizing<String>> {
    if std::env::var("GITLAB_HOST").ok().as_deref() != Some(&format!("https://{root}")) {
        return None;
    }
    std::env::var("GITLAB_TOKEN")
        .ok()
        .map(zeroize::Zeroizing::new)
}

/// The machine's answer: `Some(None)` when it holds no token, `None` when
/// it cannot be reached or answers nothing usable.
type MachineAnswer = Option<Option<zeroize::Zeroizing<String>>>;

/// Ask the machine's intentd for the held token.
#[cfg(not(unix))]
#[expect(clippy::unused_async, reason = "matches the unix signature")]
async fn machine_token(_socket: &Path, _request: &str) -> MachineAnswer {
    None
}

/// Ask the machine's intentd for the token it holds for `request`
/// (`github.com` or a GitLab root).
#[cfg(unix)]
async fn machine_token(socket: &Path, request: &str) -> MachineAnswer {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let mut stream = tokio::net::UnixStream::connect(socket).await.ok()?;
    let request = format!(
        "{} {}\n",
        intent_transport::node_link::CREDENTIAL_REQUEST,
        request
    );
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut reply = zeroize::Zeroizing::new(Vec::new());
    (&mut stream)
        .take(MAX_NODE_REPLY + 1)
        .read_to_end(&mut reply)
        .await
        .ok()?;
    if reply.first() == Some(&1) {
        return Some(None);
    }
    let token = reply.strip_prefix(&[0])?.strip_suffix(b"\n")?;
    let token = std::str::from_utf8(token).ok()?;
    Some(Some(zeroize::Zeroizing::new(token.to_owned())))
}

/// Whether `token` can go on a git-credential line.
fn usable(token: &str) -> bool {
    !token.is_empty()
        && token.len() as u64 <= MAX_NODE_REPLY
        && !token.chars().any(|c| c.is_control() || c.is_whitespace())
}

#[cfg(test)]
mod tests;
