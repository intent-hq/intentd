//! WSS e2e for npx startup isolation (intent-hq/intent#5738): an npx-only
//! provider (claude-code) launched inside a Bun/pnpm workspace whose
//! `package.json` uses `catalog:` specifiers must still come up, because the
//! daemon runs `npx -y <pinned adapter>` in a neutral directory rather than
//! the workspace — while the ACP `session/new` still names the real
//! workspace (a path containing a space) as its `cwd`. The daemon data dir
//! (an ancestor of the `agent-configs` launch root) carries a `catalog:`
//! manifest whose `workspaces` glob matches every launch dir plus a `.npmrc`
//! with a nonexistent `script-shell`, so the launch must both hold its own
//! project root and disable npm's ancestor workspace-root adoption.
//!
//! Hermetic setup: the daemon child's `PATH` starts with a scratch `bin/`
//! holding a fake `node` (a shim onto the host's node) and, beside it, a
//! fake `npx`, plus a version-only canonical `claude` CLI. The daemon pairs
//! npx with the `node` it detects
//! (intent-hq/intent#5725), so the fake pair is what a shim-only `bin/`
//! would not be: the selected toolchain. The fake `npx` answers the
//! spawn-time `--version` probe like npm ≥ 7 and otherwise behaves like
//! npm's project-root discovery — it records its cwd + argv, walks up from
//! its cwd to the nearest `package.json` (and on to an ancestor declaring
//! `workspaces` unless `--workspaces=false` is on its argv), fails with
//! `EUNSUPPORTEDPROTOCOL` when that root's manifest uses `catalog:` or with
//! `ENOENT` when its `.npmrc` names a missing `script-shell`, and otherwise
//! hands off to a fake npm process under `node` that, like npm, adds its own
//! `npm_config_*` settings before running the deterministic mock ACP fixture
//! as an `npx` lifecycle script. Nothing is downloaded. The fixture's `MOCK_AGENT_SESSION_LOG` seam records the
//! `session/new` `cwd` param and the child's actual process cwd.
//!
//! Gated on `node` + the mock script; skips cleanly otherwise.

#![cfg(unix)]

use crate::common;

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use intentd_test_support::GuardedChild;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::net::{TcpStream, UnixStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

/// Fixed 64-hex token, adopted by the daemon via the `INTENTD_AUTH_TOKEN` seam.
const TOKEN: &str = "efefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef";

/// Live `intentd serve` process; killed (whole process group) on drop, with
/// the daemon log echoed for post-mortems.
struct Daemon {
    child: GuardedChild,
    data_dir: tempfile::TempDir,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let log_path = self.data_dir.path().join("daemon.log");
        if let Ok(log) = std::fs::read_to_string(&log_path) {
            eprintln!("=== DAEMON LOG ===\n{log}\n=== END LOG ===");
        }
    }
}

fn temp_data_dir() -> tempfile::TempDir {
    common::test_tempdir_in("/tmp", "itd-wss-npxiso-")
}

/// The hermetic workspaces root — deliberately containing a space so the ACP
/// session cwd shape with whitespace is exercised end to end.
fn workspaces_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("work spaces")
}

fn spawn_serve(data_dir: &Path, env: &[(&str, &str)]) -> GuardedChild {
    let log = std::fs::File::create(data_dir.join("daemon.log")).expect("create daemon log");
    let workspaces_dir = workspaces_dir(data_dir);
    std::fs::create_dir_all(&workspaces_dir).expect("mkdir hermetic workspaces dir");
    common::enable_ws_api(data_dir);
    let mut cmd = common::hermetic_serve_command(data_dir);
    cmd.env("INTENTD_DATA_DIR", data_dir)
        .env("INTENTD_WORKSPACES_DIR", &workspaces_dir)
        .env("INTENTD_ASSERT_HERMETIC_ROOT", "1")
        // The mock is a Node child of the daemon; host-injected Node
        // instrumentation would slow every start (intent-hq/intent#5649).
        .env_remove("NODE_OPTIONS")
        .env("DD_TRACE_ENABLED", "false")
        .stdout(Stdio::null())
        .stderr(Stdio::from(log));
    // npm variables exported by the shell running the tests (an agent shell
    // started through npx carries several) are not the fixture's.
    for (key, _) in std::env::vars_os() {
        if is_npm_var(&key.to_string_lossy()) {
            cmd.env_remove(key);
        }
    }
    for (k, v) in env {
        cmd.env(k, v);
    }
    common::hermetic_fixture_identity(&mut cmd, data_dir);
    GuardedChild::spawn(&mut cmd).expect("spawn intentd serve")
}

/// A variable npm sets for the package it runs: `npm_*` in any case (its
/// settings and run metadata), `INIT_CWD` and `NODE`.
fn is_npm_var(key: &str) -> bool {
    key.get(..4).is_some_and(|p| p.eq_ignore_ascii_case("npm_"))
        || key == "INIT_CWD"
        || key == "NODE"
}

async fn await_uds(socket: &Path) -> bool {
    timeout(common::daemon_startup_timeout(), async {
        loop {
            if UnixStream::connect(socket).await.is_ok() {
                return;
            }
            // timing-guard: poll interval
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .is_ok()
}

/// Pin the server's SHA-256 fingerprint (colon-UPPER hex over the DER cert).
#[derive(Debug)]
struct PinnedVerifier {
    fingerprint: String,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for PinnedVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let fp = Sha256::digest(end_entity.as_ref())
            .iter()
            .map(|b| format!("{b:02X}"))
            .collect::<Vec<_>>()
            .join(":");
        if fp == self.fingerprint {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::General("fingerprint mismatch".into()))
        }
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

fn client_config(fingerprint: &str) -> Arc<ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(PinnedVerifier {
            fingerprint: fingerprint.to_string(),
            provider,
        }))
        .with_no_client_auth();
    Arc::new(config)
}

/// Open an authenticated WSS connection (token in the query string).
async fn connect_ws(
    port: u16,
    cfg: Arc<ClientConfig>,
) -> WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>> {
    let url = format!("wss://localhost:{port}/ws?token={TOKEN}");
    common::wss_connect_with_retry(port, cfg, &url).await
}

/// Send one JSON-RPC frame and return the result whose id matches; any
/// out-of-band notifications (`events.event`) are ignored.
async fn wss_rpc<S>(ws: &mut WebSocketStream<S>, id: i64, method: &str, params: Value) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let frame = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
    ws.send(Message::Text(frame.to_string().into()))
        .await
        .expect("send rpc frame");
    loop {
        let next = timeout(common::rpc_read_timeout(), ws.next())
            .await
            .expect("wss rpc timed out");
        match next {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                if v["id"] == json!(id) {
                    assert!(v.get("error").is_none(), "rpc {method} errored: {v}");
                    return v["result"].clone();
                }
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Some(Ok(_)) => {}
            other => panic!("expected text frame, got {other:?}"),
        }
    }
}

/// Read one `events.event` notification from a subscriber connection (bounded).
async fn wss_event<S>(ws: &mut WebSocketStream<S>, secs: u64) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        let next = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(secs)),
            ws.next(),
        )
        .await
        .expect("wss event timed out");
        match next {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                if v["method"] == "events.event" {
                    return v;
                }
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Some(Ok(_)) => {}
            other => panic!("expected text frame, got {other:?}"),
        }
    }
}

/// Drain subscriber events until the turn settles for `agent_id`: returns the
/// terminal event type (`agent:stream:end` on success, `agent:failed` when
/// every spawn attempt died — the pre-fix outcome in a `catalog:` workspace).
async fn await_turn_settled<S>(sub: &mut WebSocketStream<S>, agent_id: &str) -> String
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    for _ in 0..200 {
        let frame = wss_event(sub, 60).await;
        let ev = &frame["params"]["event"];
        if ev["data"]["agentId"].as_str() != Some(agent_id) {
            continue;
        }
        let ty = ev["type"].as_str().unwrap_or_default();
        if ty == "agent:stream:end" || ty == "agent:failed" {
            return ty.to_string();
        }
    }
    panic!("turn never settled for {agent_id}");
}

/// Mock-agent gate (parity with the WSS lifecycle suite).
fn gate(test: &str) -> Option<String> {
    let script = std::env::var("MOCK_AGENT_SCRIPT_PATH").unwrap_or_else(|_| {
        format!(
            "{}/tests/fixtures/mock-acp-agent.mjs",
            env!("CARGO_MANIFEST_DIR")
        )
    });
    if intent_providers::resolve_on_path("node").is_none() {
        eprintln!("skipping {test}: node not on PATH");
        return None;
    }
    if !Path::new(&script).exists() {
        eprintln!("skipping {test}: mock script missing at {script}");
        return None;
    }
    if intent_providers::resolve_on_path("git").is_none() {
        eprintln!("skipping {test}: git not on PATH");
        return None;
    }
    Some(script)
}

#[track_caller]
fn run_git(args: &[&str], cwd: &Path) -> String {
    let out = std::process::Command::new("git")
        .args(args)
        .env("GIT_AUTHOR_NAME", "e2e")
        .env("GIT_AUTHOR_EMAIL", "e2e@example.com")
        .env("GIT_COMMITTER_NAME", "e2e")
        .env("GIT_COMMITTER_EMAIL", "e2e@example.com")
        .current_dir(cwd)
        .stderr(Stdio::null())
        .output()
        .expect("run git");
    assert!(out.status.success(), "git {args:?} failed");
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// A one-commit source repository the workspace is checked out from: a
/// workspace needs a real checkout (`path` / `worktreePath`) to be the
/// agent's cwd — a repository-less workspace spawns its agent in the temp dir.
fn make_source_repo(dir: &Path) -> PathBuf {
    let repo = dir.join("source-repo");
    std::fs::create_dir_all(&repo).expect("mkdir source repo");
    run_git(&["init", "-q", "-b", "main"], &repo);
    std::fs::write(repo.join("README.md"), "hello\n").unwrap();
    run_git(&["add", "README.md"], &repo);
    run_git(&["commit", "-q", "-m", "init"], &repo);
    repo
}

/// The fake `npx` body after the shared argv check
/// ([`intent_acp::fake_npx::FakeNpx`]); `__REPORT__`, `__NODE__` and
/// `__SCRIPT__` are substituted. `npx --version` (the daemon's spawn-time
/// stale-npx probe, intent-hq/intent#5725) prints an npm ≥ 7 version and exits
/// without recording anything, like the real npx. A launch appends its cwd to
/// `<report>.cwd` and its argv to `<report>.args`, then picks npm's project
/// root the way `@npmcli/config` `loadLocalPrefix` does: the nearest
/// `package.json` above its cwd, unless an ancestor further up declares
/// `workspaces` (real npm adopts it only when a glob matches the cwd; the
/// fake treats any `workspaces` field as matching) and `--workspaces=false` /
/// `--no-workspaces` is absent from the argv. It fails like npm when that
/// root's manifest uses `catalog:` (`EUNSUPPORTEDPROTOCOL`) or its `.npmrc`
/// names a `script-shell` that does not exist (`ENOENT`, exit 254), and
/// otherwise execs [`FAKE_NPM_SCRIPT`] under `node`. The shared argv check
/// already rejects a launch without `--workspaces=false`, so the walk always
/// sees the switch; it stays to prove the launch dir's sentinel manifest is
/// the root npm picks.
const FAKE_NPX_SCRIPT: &str = r#"printf '%s\n' "$PWD" >> '__REPORT__.cwd'
printf '%s\n' "$*" >> '__REPORT__.args'
printf '%s\n' "$CLAUDE_CODE_EXECUTABLE" >> '__REPORT__.runtime'
no_ws=0
for a in "$@"; do
  case "$a" in
    --) break ;;
    --workspaces=false|--no-workspaces) no_ws=1 ;;
    -*) ;;
    *) break ;;
  esac
done
root=""
d="$PWD"
while :; do
  if [ -e "$d/package.json" ]; then
    if [ -z "$root" ]; then
      root="$d"
      [ "$no_ws" = 1 ] && break
    elif grep -q '"workspaces"' "$d/package.json"; then
      root="$d"
      break
    fi
  fi
  [ "$d" = / ] && break
  d=$(dirname "$d")
done
if [ -n "$root" ]; then
  if grep -q 'catalog:' "$root/package.json"; then
    echo 'npm error code EUNSUPPORTEDPROTOCOL' >&2
    echo 'npm error Unsupported URL Type "catalog:": catalog:' >&2
    exit 1
  fi
  shell=$(sed -n 's/^script-shell=//p' "$root/.npmrc" 2>/dev/null)
  if [ -n "$shell" ] && [ ! -x "$shell" ]; then
    echo 'npm error code ENOENT' >&2
    echo "npm error enoent spawn $shell ENOENT" >&2
    exit 254
  fi
fi
exec '__NODE__' '__NPM__' '__SCRIPT__' "$@"
"#;

/// npm's own Node process under the fake `npx` (argv: the mock script, then
/// the npx argv). Like `@npmcli/config` `setEnvs` it exports its settings —
/// `--yes`, the project root, `--allow-scripts` and, overriding a value the
/// user set, `--ignore-scripts=false` — plus its run variables. Like
/// `@npmcli/run-script` it puts the package's bin folder (a fake npx cache
/// holding a `claude-agent-acp` that execs the mock), a `node_modules/.bin`
/// for every ancestor of its cwd and its `node-gyp-bin` ahead of PATH, then
/// runs `sh -c "'claude-agent-acp'"` (npm quotes the bin) as the `npx`
/// lifecycle event with an
/// explicit env, as `@npmcli/promise-spawn` does.
const FAKE_NPM_SCRIPT: &str = r#"const { spawn } = require('node:child_process');
const [script, ...npxArgs] = process.argv.slice(2);
const allowFlag = '__ALLOW_SCRIPTS__=';
const allow = npxArgs.find((a) => a.startsWith(allowFlag));
Object.assign(process.env, {
  npm_config_yes: 'true',
  npm_config_local_prefix: process.cwd(),
  npm_config_ignore_scripts: 'false',
  npm_config_user_agent: `npm/10.9.2 node/${process.version}`,
  npm_command: 'exec',
  npm_execpath: __filename,
  npm_node_execpath: process.execPath,
  NODE: process.execPath,
  INIT_CWD: process.cwd(),
  ...(allow ? { npm_config_allow_scripts: allow.slice(allowFlag.length) } : {}),
});
const fs = require('node:fs');
const path = require('node:path');
const cacheBin = path.join(__dirname, 'npx-cache', 'node_modules', '.bin');
fs.mkdirSync(cacheBin, { recursive: true });
const adapter = path.join(cacheBin, 'claude-agent-acp');
const quote = (s) => `'${s.replace(/'/g, `'\\''`)}'`;
fs.writeFileSync(adapter, `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(script)} "$@"\n`, { mode: 0o755 });
const binDirs = [cacheBin];
for (let p = process.cwd(), pp; p !== pp; pp = p, p = path.dirname(p)) binDirs.push(path.join(p, 'node_modules', '.bin'));
binDirs.push(path.join(path.dirname(__filename), 'node-gyp-bin'));
const env = {
  ...process.env,
  PATH: [...binDirs, process.env.PATH].join(path.delimiter),
  npm_lifecycle_event: 'npx',
  npm_lifecycle_script: "'claude-agent-acp'",
  npm_package_json: `${process.cwd()}/package.json`,
};
const child = spawn('sh', ['-c', "'claude-agent-acp'"], { stdio: 'inherit', env });
child.on('exit', (code) => process.exit(code ?? 1));
"#;

/// Write [`FAKE_NPX_SCRIPT`] as an executable `npx` into `bin_dir`, beside
/// a fake `node` that execs the host's node: `find_npx` follows the detected
/// `node` to its sibling `npx` (intent-hq/intent#5725), so a lone `npx` shim
/// on PATH would lose to the real node's own npx — the fake pair together is
/// the toolchain the daemon selects.
fn write_fake_npx(bin_dir: &Path, report: &Path, script: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let node = intent_providers::resolve_on_path("node").expect("node on PATH (gated)");
    let cli = bin_dir.join("claude");
    std::fs::write(
        &cli,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}.cli'\n[ \"$#\" = 1 ] && [ \"$1\" = --version ] || exit 91\nprintf '%s\\n' '{}'\n",
            report.display(),
            intent_providers::test_support::current_cli_version(
                intent_providers::installed_cli::InstalledCli::Claude
            )
        ),
    )
    .expect("write canonical Claude CLI");
    std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o755)).expect("chmod CLI");
    let fake_node = bin_dir.join("node");
    std::fs::write(
        &fake_node,
        format!("#!/bin/sh\nexec '{}' \"$@\"\n", node.display()),
    )
    .expect("write fake node");
    std::fs::set_permissions(&fake_node, std::fs::Permissions::from_mode(0o755))
        .expect("chmod node");
    let npm = bin_dir.join("fake-npm.cjs");
    std::fs::write(
        &npm,
        FAKE_NPM_SCRIPT.replace("__ALLOW_SCRIPTS__", intent_providers::NPM_ALLOW_SCRIPTS_ARG),
    )
    .expect("write fake npm");
    let npx = bin_dir.join("npx");
    intent_acp::fake_npx::FakeNpx::new(intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE)
        .version("10.9.2")
        .then(
            &FAKE_NPX_SCRIPT
                .replace("__REPORT__", &report.display().to_string())
                .replace("__NODE__", &node.display().to_string())
                .replace("__NPM__", &npm.display().to_string())
                .replace("__SCRIPT__", script),
        )
        .write(&npx)
        .expect("write fake npx");
    npx
}

/// Turn `dir` into the failing fixture: a pnpm/Bun workspace whose manifest
/// uses `catalog:` specifiers (what npm rejects with `EUNSUPPORTEDPROTOCOL`
/// when it picks `dir` as its project root), plus a project `.npmrc`.
fn seed_catalog_workspace(dir: &Path) {
    std::fs::write(
        dir.join("package.json"),
        r#"{"name":"catalog-workspace","private":true,"dependencies":{"zod":"catalog:"}}"#,
    )
    .expect("write package.json");
    std::fs::write(
        dir.join("pnpm-workspace.yaml"),
        "packages:\n  - packages/*\ncatalog:\n  zod: ^3.23.0\n",
    )
    .expect("write pnpm-workspace.yaml");
    std::fs::write(dir.join(".npmrc"), "registry=http://127.0.0.1:9/\n").expect("write .npmrc");
}

/// Turn the daemon data dir — the ancestor of its `agent-configs` npx launch
/// root — into the verifier's fixture: a `catalog:` manifest whose
/// `workspaces` glob matches every launch dir, plus a `.npmrc` naming a
/// `script-shell` that does not exist. npm that adopts this root as its
/// project dies with `ENOENT` before the adapter starts.
fn seed_matching_workspace_ancestor(data_dir: &Path) {
    std::fs::write(
        data_dir.join("package.json"),
        r#"{"name":"catalog-parent","private":true,"workspaces":["agent-configs/*"],"dependencies":{"zod":"catalog:"}}"#,
    )
    .expect("write ancestor package.json");
    std::fs::write(
        data_dir.join(".npmrc"),
        "script-shell=/intentd-e2e-nonexistent-shell\nregistry=http://127.0.0.1:9/\n",
    )
    .expect("write ancestor .npmrc");
}

/// Parse the fixture's session log into `(method, cwd, processCwd)` rows.
fn read_session_log(path: &Path) -> Vec<(String, Value, Value)> {
    let raw = std::fs::read_to_string(path).unwrap_or_default();
    raw.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            let v: Value = serde_json::from_str(l).expect("session log line json");
            (
                v["method"].as_str().expect("method").to_string(),
                v["cwd"].clone(),
                v["processCwd"].clone(),
            )
        })
        .collect()
}

/// NPX LAUNCH ISOLATION (intent-hq/intent#5738): a claude-code agent in a
/// `catalog:` workspace comes up — npx runs in a neutral directory, never the
/// workspace, and unaffected by the matching-workspaces `catalog:` manifest
/// and broken `.npmrc` sitting above its `<data_dir>/agent-configs` launch
/// root — and its `session/new` still names the workspace as the ACP cwd,
/// spaces included.
#[tokio::test]
async fn npx_launch_runs_outside_the_workspace_while_session_cwd_is_the_workspace() {
    let Some(script) = gate("WSS npx launch isolation E2E") else {
        return;
    };

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let bin_dir = data_dir.join("bin");
    let home_dir = data_dir.join("home");
    std::fs::create_dir_all(&bin_dir).unwrap();
    std::fs::create_dir_all(&home_dir).unwrap();
    // The data dir is an ancestor of the `agent-configs` npx launch root: an
    // npx that walked up out of the launch dir, or adopted this manifest's
    // matching `workspaces` glob, would load its `.npmrc`.
    seed_matching_workspace_ancestor(&data_dir);
    let report = data_dir.join("npx-report");
    write_fake_npx(&bin_dir, &report, &script);
    let source_repo = make_source_repo(&data_dir);
    let session_log = data_dir.join("sessions.txt");
    let session_log_s = session_log.to_string_lossy().into_owned();
    // `bin/` first: `find_npx` resolves `node` from the inherited PATH ahead
    // of the enriched tool dirs and takes the npx beside it, so the fake
    // node/npx pair wins over any real install on the host.
    let path = format!("{}:/usr/bin:/bin", bin_dir.display());
    let behavior = json!({ "response": "NPX_ISOLATION_E2E_REPLY" }).to_string();
    let env: [(&str, &str); 8] = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("PATH", path.as_str()),
        ("HOME", home_dir.to_str().unwrap()),
        ("SHELL", "/bin/sh"),
        ("MOCK_AGENT_SCRIPT_PATH", &script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
        ("MOCK_AGENT_SESSION_LOG", &session_log_s),
        ("CLAUDE_CODE_EXECUTABLE", "/must-not-be-used/claude"),
    ];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon {
        child,
        data_dir: data_dir_guard,
    };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let cfg = client_config(
        status["result"]["fingerprint"]
            .as_str()
            .expect("fingerprint"),
    );

    // SUBSCRIBER conn — events.subscribe BEFORE the turn so we miss nothing.
    // The workspace is a real checkout of `source_repo` under the hermetic
    // root, so it (not the temp dir) is the agent's cwd.
    let mut sub = connect_ws(port, cfg.clone()).await;
    let created = wss_rpc(
        &mut sub,
        1,
        "workspace.create",
        json!({
            "title": "Npx Isolation E2E",
            "repositoryPath": source_repo.to_string_lossy(),
            "repositoryName": "source-repo",
            "baseRef": "main",
            "noPrompt": true,
        }),
    )
    .await;
    let ws_id = created["workspace"]["id"]
        .as_str()
        .expect("workspace id")
        .to_string();
    let workspace = PathBuf::from(
        created["workspace"]["path"]
            .as_str()
            .or_else(|| created["workspace"]["worktreePath"].as_str())
            .unwrap_or_else(|| panic!("workspace checkout path: {created}")),
    );
    assert!(
        workspace.starts_with(workspaces_dir(&data_dir)),
        "workspace {} lives under the hermetic root",
        workspace.display()
    );
    assert!(
        workspace.to_string_lossy().contains(' '),
        "workspace path must contain a space: {}",
        workspace.display()
    );
    seed_catalog_workspace(&workspace);
    let sub_resp = wss_rpc(
        &mut sub,
        2,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    assert!(
        sub_resp["subscriptionId"].is_string(),
        "subscribed: {sub_resp}"
    );

    // RPC conn — create the agent on the npx-only claude-code provider.
    let mut rpc = connect_ws(port, cfg.clone()).await;
    let created = wss_rpc(
        &mut rpc,
        10,
        "agent.create",
        json!({
            "workspaceId": ws_id,
            "name": "Npx Isolation E2E",
            "model": "mock-model", "provider": "claude-code",
        }),
    )
    .await;
    let agent_id = created["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();
    let sent = wss_rpc(
        &mut rpc,
        11,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "first turn" }),
    )
    .await;
    assert_eq!(sent["success"], true, "sendMessage accepted: {sent}");
    let terminal = await_turn_settled(&mut sub, &agent_id).await;

    // The fake npx ran — with the pinned argv — and never inside the workspace.
    let args = std::fs::read_to_string(format!("{}.args", report.display()))
        .expect("fake npx recorded its argv");
    let first_args = args.lines().next().expect("at least one npx launch");
    let runtime = std::fs::read_to_string(format!("{}.runtime", report.display()))
        .expect("fake npx recorded its selected CLI");
    let selected_cli = bin_dir.join("claude");
    assert_eq!(
        runtime.lines().collect::<Vec<_>>(),
        vec![selected_cli.to_str().expect("fixture CLI path"); args.lines().count()],
        "every adapter launch must use the canonical CLI, not the inherited override"
    );
    let cli_calls = std::fs::read_to_string(format!("{}.cli", report.display()))
        .expect("canonical CLI was checked before launch");
    assert!(
        !cli_calls.is_empty() && cli_calls.lines().all(|call| call == "--version"),
        "canonical CLI fixture only serves bounded version checks: {cli_calls}"
    );
    assert_eq!(
        first_args,
        intent_acp::fake_npx::FakeNpx::new(intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE)
            .command_line(),
        "claude-code npx argv is the pinned package with ancestor workspaces disabled"
    );
    let cwds = std::fs::read_to_string(format!("{}.cwd", report.display()))
        .expect("fake npx recorded its cwd");
    let npx_cwds: Vec<PathBuf> = cwds.lines().map(PathBuf::from).collect();
    assert!(!npx_cwds.is_empty(), "fake npx recorded at least one cwd");
    let canonical_workspace = intent_core::canonicalize(&workspace).expect("workspace exists");
    for npx_cwd in &npx_cwds {
        let canonical = intent_core::canonicalize(npx_cwd).unwrap_or_else(|_| npx_cwd.clone());
        assert!(
            !canonical.starts_with(&canonical_workspace),
            "npx ran inside the workspace ({}): launches {npx_cwds:?}",
            npx_cwd.display()
        );
    }
    assert_eq!(
        terminal, "agent:stream:end",
        "the turn must complete — a spawn dying on `catalog:` ends in agent:failed"
    );

    // The ACP session still targets the real workspace: `session/new.cwd` is
    // the workspace path, while the child's own process cwd is the neutral
    // npx launch directory.
    let log = read_session_log(&session_log);
    assert_eq!(log.len(), 1, "exactly one session opened: {log:?}");
    let (method, cwd, process_cwd) = &log[0];
    assert_eq!(method, "session/new");
    let session_cwd = PathBuf::from(cwd.as_str().expect("session/new carries cwd"));
    assert_eq!(
        intent_core::canonicalize(&session_cwd).unwrap_or(session_cwd.clone()),
        canonical_workspace,
        "session/new cwd must be the workspace (spaces included): {cwd}"
    );
    let process_cwd = PathBuf::from(process_cwd.as_str().expect("processCwd"));
    assert_ne!(
        intent_core::canonicalize(&process_cwd).unwrap_or(process_cwd.clone()),
        canonical_workspace,
        "the adapter process must not run inside the workspace"
    );
}

/// NPX SETTINGS STAY OUT OF AGENT SHELLS: npm exports its own `npm_config_*`
/// settings (`yes`, `allow-scripts`, the npx project root, …) into the adapter
/// it runs, and a shell or tool the agent starts would inherit them — an
/// `npm install` there failed with `EALLOWSCRIPTS` and npx prompts were
/// silently accepted (intent-hq/intentd#3840). A shell the npx-launched
/// agent starts sees only the npm variables the daemon had before launch,
/// with the user's values (`ignore-scripts=true` even though npx ran with
/// `--ignore-scripts=false`), none of npm's run variables (`INIT_CWD`,
/// `npm_lifecycle_event`, …), and none of Intent's own launch plumbing.
#[tokio::test]
async fn npx_launch_keeps_npx_settings_out_of_agent_shells() {
    let Some(script) = gate("WSS npx settings scrub E2E") else {
        return;
    };

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let bin_dir = data_dir.join("bin");
    let home_dir = data_dir.join("home");
    std::fs::create_dir_all(&bin_dir).unwrap();
    std::fs::create_dir_all(&home_dir).unwrap();
    let report = data_dir.join("npx-report");
    write_fake_npx(&bin_dir, &report, &script);
    let source_repo = make_source_repo(&data_dir);
    let session_log = data_dir.join("sessions.txt");
    let session_log_s = session_log.to_string_lossy().into_owned();
    let path = format!("{}:/usr/bin:/bin", bin_dir.display());
    let behavior = json!({ "response": "NPX_SETTINGS_E2E_REPLY" }).to_string();
    let user_npm = [
        ("npm_config_ignore_scripts", "true"),
        ("npm_config_registry", "http://127.0.0.1:9/"),
        ("NPM_CONFIG_FUND", "false"),
    ];
    let mut env = vec![
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("PATH", path.as_str()),
        ("HOME", home_dir.to_str().unwrap()),
        ("SHELL", "/bin/sh"),
        ("MOCK_AGENT_SCRIPT_PATH", &script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
        ("MOCK_AGENT_SESSION_LOG", &session_log_s),
        ("MOCK_AGENT_LOG_NPM_ENV", "1"),
    ];
    env.extend(user_npm);
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon {
        child,
        data_dir: data_dir_guard,
    };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let cfg = client_config(
        status["result"]["fingerprint"]
            .as_str()
            .expect("fingerprint"),
    );

    let mut sub = connect_ws(port, cfg.clone()).await;
    let created = wss_rpc(
        &mut sub,
        1,
        "workspace.create",
        json!({
            "title": "Npx Settings E2E",
            "repositoryPath": source_repo.to_string_lossy(),
            "repositoryName": "source-repo",
            "baseRef": "main",
            "noPrompt": true,
        }),
    )
    .await;
    let ws_id = created["workspace"]["id"]
        .as_str()
        .expect("workspace id")
        .to_string();
    wss_rpc(
        &mut sub,
        2,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;

    let mut rpc = connect_ws(port, cfg.clone()).await;
    let created = wss_rpc(
        &mut rpc,
        10,
        "agent.create",
        json!({
            "workspaceId": ws_id,
            "name": "Npx Settings E2E",
            "model": "mock-model", "provider": "claude-code",
        }),
    )
    .await;
    let agent_id = created["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();
    let sent = wss_rpc(
        &mut rpc,
        11,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "first turn" }),
    )
    .await;
    assert_eq!(sent["success"], true, "sendMessage accepted: {sent}");
    assert_eq!(
        await_turn_settled(&mut sub, &agent_id).await,
        "agent:stream:end",
        "the npx-launched agent must complete its turn"
    );
    assert!(
        std::fs::read_to_string(format!("{}.args", report.display())).is_ok(),
        "the agent must have been launched through the fake npx"
    );

    let raw = std::fs::read_to_string(&session_log).expect("session log");
    let line = raw.lines().next().expect("one session/new");
    let shell_env: serde_json::Map<String, Value> = serde_json::from_str::<Value>(line)
        .expect("session log json")["shellNpmEnv"]
        .as_object()
        .cloned()
        .expect("agent reported its shell's npm env");
    let npm_vars: std::collections::BTreeMap<&str, &str> = shell_env
        .iter()
        .filter(|(k, _)| is_npm_var(k))
        .map(|(k, v)| (k.as_str(), v.as_str().unwrap_or_default()))
        .collect();
    assert_eq!(
        npm_vars,
        user_npm.into_iter().collect(),
        "agent shells see exactly the user's npm variables, none added by npx"
    );
    let launch_vars: Vec<&String> = shell_env
        .keys()
        .filter(|k| k.starts_with("INTENTD_NPX_"))
        .collect();
    assert!(
        launch_vars.is_empty(),
        "Intent's npx plumbing leaked: {launch_vars:?}"
    );
    // npm's PATH additions: only the package's bin folder may remain, after
    // every launch PATH entry; no ancestor node_modules/.bin, no node-gyp-bin.
    let shell_path: Vec<PathBuf> = std::env::split_paths(
        shell_env
            .get("PATH")
            .and_then(Value::as_str)
            .expect("agent reported its shell's PATH"),
    )
    .collect();
    let cache_bin = bin_dir.join("npx-cache").join("node_modules").join(".bin");
    let npm_dirs: Vec<&PathBuf> = shell_path
        .iter()
        .filter(|d| d.ends_with("node_modules/.bin") || d.ends_with("node-gyp-bin"))
        .collect();
    assert_eq!(
        npm_dirs,
        vec![&cache_bin],
        "agent shells keep only the package's bin folder from npm's PATH: {shell_path:?}"
    );
    assert_eq!(
        shell_path.last(),
        Some(&cache_bin),
        "the package's bin folder comes after the launch PATH: {shell_path:?}"
    );
    let node_options = shell_env
        .get("NODE_OPTIONS")
        .and_then(Value::as_str)
        .unwrap_or_default();
    assert!(
        !node_options.contains("--require"),
        "agent shells must not preload Intent's npx scrub: {node_options:?}"
    );
}
