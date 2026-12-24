//! WSS e2e for agent steer (PROTOCOL §5.5 "Steering a running turn").
//!
//! A claude-code agent whose (mock) adapter advertises
//! `_meta.steering.supported` is `steerable`; a `priority: "steer"` send
//! during a running turn is injected through `_session/steering`, persists a
//! user row with `messageMetadata.delivery: "steer"`, and the turn stays one
//! turn (one `agent:stream:end`). An adapter that does not advertise it is
//! refused with `steer-unsupported`, and a queued entry stays queued. A
//! background task that a steer caused keeps the implicit turn that follows
//! the prompt open across a silent gap until the task ends; any other
//! background task does not.
//!
//! Hermetic setup as in `e2e_wss_agent_workers`: fake `node` / `npx` /
//! `claude` on `PATH` exec the deterministic mock ACP fixture. Gated on
//! `node`, `git` and the mock script.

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
const TOKEN: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";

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
    common::test_tempdir_in("/tmp", "itd-wss-steer-")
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
    for (k, v) in env {
        cmd.env(k, v);
    }
    common::hermetic_fixture_identity(&mut cmd, data_dir);
    GuardedChild::spawn(&mut cmd).expect("spawn intentd serve")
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
    let provider = Arc::new(intent_transport::ring_crypto_provider());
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

/// A fake `npx`: answers the spawn-time `--version` probe like npm ≥ 7 and
/// otherwise execs the mock fixture under the host's node.
const FAKE_NPX_SCRIPT: &str = "#!/bin/sh\nif [ \"$1\" = --version ]; then\n  echo '10.9.2'\n  exit 0\nfi\nexec '__NODE__' '__SCRIPT__'\n";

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
    let npx = bin_dir.join("npx");
    std::fs::write(
        &npx,
        FAKE_NPX_SCRIPT
            .replace("__NODE__", &node.display().to_string())
            .replace("__SCRIPT__", script),
    )
    .expect("write fake npx");
    std::fs::set_permissions(&npx, std::fs::Permissions::from_mode(0o755)).expect("chmod npx");
    npx
}

/// Send one JSON-RPC frame and return the whole response frame (success or
/// error) whose id matches; notifications and pushes are skipped.
async fn wss_call<S>(ws: &mut WebSocketStream<S>, id: i64, method: &str, params: Value) -> Value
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
            .expect("wss call timed out");
        match next {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                if v["id"] == json!(id) {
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

/// Collect this agent's events until its turn settles.
async fn turn_events<S>(sub: &mut WebSocketStream<S>, agent_id: &str) -> Vec<Value>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let mut events = Vec::new();
    for _ in 0..400 {
        let frame = wss_event(sub, 60).await;
        let ev = frame["params"]["event"].clone();
        if ev["data"]["agentId"].as_str() != Some(agent_id) {
            continue;
        }
        let ty = ev["type"].as_str().unwrap_or_default().to_owned();
        events.push(ev);
        if ty == "agent:stream:end" || ty == "agent:failed" {
            assert_eq!(ty, "agent:stream:end", "turn failed: {events:?}");
            return events;
        }
    }
    panic!("turn never settled for {agent_id}");
}

/// Every `events.event` for `agent_id` that arrives within `window`.
async fn events_within<S>(
    sub: &mut WebSocketStream<S>,
    agent_id: &str,
    window: Duration,
) -> Vec<Value>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let deadline = tokio::time::Instant::now() + window;
    let mut events = Vec::new();
    while let Ok(next) = tokio::time::timeout_at(deadline, sub.next()).await {
        match next {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                let ev = &v["params"]["event"];
                if v["method"] == "events.event" && ev["data"]["agentId"].as_str() == Some(agent_id)
                {
                    events.push(ev.clone());
                }
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = sub.send(Message::Pong(p)).await;
            }
            Some(Ok(_)) => {}
            other => panic!("expected text frame, got {other:?}"),
        }
    }
    events
}

fn read_jsonl(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("jsonl line"))
        .collect()
}

fn assert_error(frame: &Value, code: i64, data_code: &str) {
    assert!(frame.get("result").is_none(), "expected an error: {frame}");
    assert_eq!(frame["jsonrpc"], "2.0", "{frame}");
    assert_eq!(frame["error"]["code"], json!(code), "{frame}");
    assert_eq!(frame["error"]["data"]["code"], json!(data_code), "{frame}");
}

/// A running daemon with one claude-code agent in a fresh workspace.
struct Rig {
    _daemon: Daemon,
    sub: WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>,
    rpc: WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>,
    ws_id: String,
    agent_id: String,
    steer_log: PathBuf,
    port: u16,
    cfg: Arc<ClientConfig>,
}

async fn start_rig(script: &str, behavior: &Value) -> Rig {
    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let bin_dir = data_dir.join("bin");
    let home_dir = data_dir.join("home");
    std::fs::create_dir_all(&bin_dir).unwrap();
    std::fs::create_dir_all(&home_dir).unwrap();
    write_fake_npx(&bin_dir, &data_dir.join("npx-report"), script);
    let source_repo = make_source_repo(&data_dir);
    let steer_log = data_dir.join("steer.jsonl");
    let path = format!("{}:/usr/bin:/bin", bin_dir.display());
    let behavior = behavior.to_string();
    let steer_log_s = steer_log.to_string_lossy().into_owned();
    let env: [(&str, &str); 7] = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("PATH", path.as_str()),
        ("HOME", home_dir.to_str().unwrap()),
        ("SHELL", "/bin/sh"),
        ("MOCK_AGENT_SCRIPT_PATH", script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
        ("MOCK_AGENT_STEER_LOG", &steer_log_s),
    ];
    let child = spawn_serve(&data_dir, &env);
    let daemon = Daemon {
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
            "title": "Agent Steer E2E",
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
    let subscribed = wss_rpc(
        &mut sub,
        2,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    assert!(subscribed["subscriptionId"].is_string(), "{subscribed}");
    let mut rpc = connect_ws(port, cfg.clone()).await;
    let hello = wss_rpc(
        &mut rpc,
        9,
        "client.hello",
        json!({ "clientName": "steer-e2e" }),
    )
    .await;
    assert_eq!(
        hello["server"]["capabilities"]["agentSteer"],
        json!(1),
        "{hello}"
    );
    let agent = wss_rpc(
        &mut rpc,
        10,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Steer E2E", "model": "mock-model", "provider": "claude-code" }),
    )
    .await;
    let agent_id = agent["agent"]["id"].as_str().expect("agent id").to_string();
    Rig {
        _daemon: daemon,
        sub,
        rpc,
        ws_id,
        agent_id,
        steer_log,
        port,
        cfg,
    }
}

fn claude_info() -> Value {
    json!({
        "name": "@agentclientprotocol/claude-agent-acp",
        "version": intent_providers::CLAUDE_AGENT_ACP_VERSION,
    })
}

/// Wait until this agent's turn is visibly running (its first chunk streamed).
async fn await_first_chunk<S>(sub: &mut WebSocketStream<S>, agent_id: &str) -> Vec<Value>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let mut events = Vec::new();
    for _ in 0..400 {
        let frame = wss_event(sub, 60).await;
        let ev = frame["params"]["event"].clone();
        if ev["data"]["agentId"].as_str() != Some(agent_id) {
            continue;
        }
        let chunk = ev["type"] == "agent:stream:activity";
        events.push(ev);
        if chunk {
            return events;
        }
    }
    panic!("turn never streamed for {agent_id}");
}

async fn await_tool_completed<S>(sub: &mut WebSocketStream<S>, agent_id: &str) -> Vec<Value>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let mut events = Vec::new();
    for _ in 0..400 {
        let frame = wss_event(sub, 60).await;
        let ev = frame["params"]["event"].clone();
        if ev["data"]["agentId"].as_str() != Some(agent_id) {
            continue;
        }
        let done = ev["type"] == "agent:tool:call" && ev["data"]["status"] == "completed";
        events.push(ev);
        if done {
            return events;
        }
    }
    panic!("pre-steer tool never completed for {agent_id}");
}

async fn agent_row<S>(rpc: &mut WebSocketStream<S>, id: i64, ws_id: &str, agent_id: &str) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let listed = wss_rpc(rpc, id, "agent.list", json!({ "workspaceId": ws_id })).await;
    listed["agents"]
        .as_array()
        .expect("agents")
        .iter()
        .find(|a| a["id"] == json!(agent_id))
        .cloned()
        .expect("agent row")
}

async fn conversation<S>(
    rpc: &mut WebSocketStream<S>,
    id: i64,
    ws_id: &str,
    agent_id: &str,
) -> Vec<Value>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let conv = wss_rpc(
        rpc,
        id,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    conv["messages"].as_array().expect("messages").clone()
}

fn row_text(row: &Value) -> String {
    row["contentBlocks"]
        .as_array()
        .map(|blocks| {
            blocks
                .iter()
                .filter_map(|b| b["text"].as_str())
                .collect::<Vec<_>>()
                .join("")
        })
        .unwrap_or_default()
}

/// PROTOCOL §5.5 end to end: a steer during a running turn is injected
/// through `_session/steering`, persists one `delivery: "steer"` user row,
/// and the turn ends exactly once with the steered output in it.
#[tokio::test]
async fn steer_mid_turn_keeps_one_turn_over_wss() {
    let Some(script) = gate("WSS agent steer E2E") else {
        return;
    };
    let behavior = json!({
        "response": "STEER_E2E_REPLY",
        "agentInfo": claude_info(),
        "steering": { "advertise": true, "holdOn": "HOLD_FOR_STEER", "closeBeforeSteer": true },
    });
    let mut rig = start_rig(&script, &behavior).await;
    let (ws_id, agent_id) = (rig.ws_id.clone(), rig.agent_id.clone());

    // Idle: a steer is an ordinary send that starts the turn.
    let first = wss_rpc(
        &mut rig.rpc,
        20,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "please HOLD_FOR_STEER", "priority": "steer" }),
    )
    .await;
    assert_eq!(first["queued"], json!(false), "{first}");
    let turn_id = first["turnId"].as_str().expect("turnId").to_string();
    let mut events = await_tool_completed(&mut rig.sub, &agent_id).await;
    let row = agent_row(&mut rig.rpc, 21, &ws_id, &agent_id).await;
    assert_eq!(row["steerable"], json!(true), "{row}");

    let steered = wss_rpc(
        &mut rig.rpc,
        22,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "ALSO_PINEAPPLE", "priority": "steer" }),
    )
    .await;
    assert_eq!(steered["success"], json!(true), "{steered}");
    assert_eq!(steered["queued"], json!(false), "{steered}");
    assert_eq!(
        steered["turnId"],
        json!(turn_id),
        "the running turn's id: {steered}"
    );
    let steer_row_id = steered["messageId"]
        .as_str()
        .expect("messageId")
        .to_string();

    events.extend(turn_events(&mut rig.sub, &agent_id).await);
    // Nothing else may follow: no second turn for the steer.
    events.extend(events_within(&mut rig.sub, &agent_id, Duration::from_secs(3)).await);
    let ends: Vec<&Value> = events
        .iter()
        .filter(|e| e["type"] == "agent:stream:end")
        .collect();
    assert_eq!(ends.len(), 1, "exactly one turn end: {events:?}");
    assert_eq!(ends[0]["data"]["turnId"], json!(turn_id), "{events:?}");
    let starts = events
        .iter()
        .filter(|e| e["type"] == "agent:stream:start")
        .count();
    assert!(starts <= 1, "no new turn starts for the steer: {events:?}");
    assert!(
        events.iter().any(|e| e["type"] == "agent:message"
            && e["data"]["role"] == "user"
            && e["data"]["messageId"].as_str().or(e["data"]["id"].as_str())
                == Some(steer_row_id.as_str())
            && e["data"]["submissionIds"] == json!([steer_row_id])),
        "the steered row is echoed with submissionIds: {events:?}"
    );

    let steers = read_jsonl(&rig.steer_log);
    assert_eq!(steers.len(), 1, "{steers:?}");
    assert_eq!(steers[0]["method"], "_session/steering");
    assert!(
        steers[0]["text"]
            .as_str()
            .unwrap()
            .contains("ALSO_PINEAPPLE"),
        "{steers:?}"
    );

    let messages = conversation(&mut rig.rpc, 23, &ws_id, &agent_id).await;
    let steer_row = messages
        .iter()
        .find(|m| m["id"] == json!(steer_row_id))
        .expect("steer row persisted");
    assert_eq!(steer_row["role"], "user");
    assert_eq!(steer_row["metadata"]["delivery"], "steer", "{steer_row}");
    assert_eq!(
        steer_row["metadata"]["submissionIds"],
        json!([steer_row_id]),
        "steered row must carry submissionIds for FE correlation: {steer_row}"
    );
    // The steer split the turn's reply: the output before it, the steered
    // row, then the output after it.
    assert_eq!(
        row_shapes(&messages),
        [
            ("user", "please HOLD_FOR_STEER".to_string()),
            ("assistant", "working-before-steer\n".to_string()),
            ("user", "ALSO_PINEAPPLE".to_string()),
            ("assistant", "STEERED:ALSO_PINEAPPLE\n".to_string()),
        ],
        "{messages:?}"
    );
}

/// A queued entry steered mid-turn via `agent.sendQueuedMessageNow { mode: "steer" }`
/// stamps its full `submissionIds` (including merged aliases) onto the persisted
/// user row, `agent:message` echo, and RPC reply so the renderer retires every
/// contributing submission.
#[tokio::test]
async fn steer_queued_message_persists_submission_ids_over_wss() {
    let Some(script) = gate("WSS queued steer correlation E2E") else {
        return;
    };
    let behavior = json!({
        "response": "STEER_QUEUED_REPLY",
        "agentInfo": claude_info(),
        "steering": { "advertise": true, "holdOn": "HOLD_FOR_STEER" },
    });
    let mut rig = start_rig(&script, &behavior).await;
    let (ws_id, agent_id) = (rig.ws_id.clone(), rig.agent_id.clone());

    let first = wss_rpc(
        &mut rig.rpc,
        20,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "please HOLD_FOR_STEER" }),
    )
    .await;
    assert_eq!(first["queued"], json!(false), "{first}");
    let _ = await_first_chunk(&mut rig.sub, &agent_id).await;

    let q1 = wss_rpc(
        &mut rig.rpc,
        21,
        "agent.queueMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "messageId": "sub-queued-1", "content": "FIRST_PART" }),
    )
    .await;
    assert_eq!(q1["success"], json!(true), "{q1}");
    let q2 = wss_rpc(
        &mut rig.rpc,
        22,
        "agent.queueMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "messageId": "sub-queued-2", "content": "ALSO_PINEAPPLE" }),
    )
    .await;
    assert_eq!(q2["success"], json!(true), "{q2}");
    let entry_id = q2["queuedMessage"]["id"]
        .as_str()
        .expect("merged queued entry id")
        .to_string();

    let steered = wss_rpc(
        &mut rig.rpc,
        23,
        "agent.sendQueuedMessageNow",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "messageId": entry_id, "mode": "steer" }),
    )
    .await;
    assert_eq!(steered["success"], json!(true), "{steered}");
    assert_eq!(steered["queued"], json!(false), "{steered}");
    let reply_ids: Vec<&str> = steered["submissionIds"]
        .as_array()
        .expect("submissionIds in steer reply")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        reply_ids.contains(&"sub-queued-1") && reply_ids.contains(&"sub-queued-2"),
        "steer reply must include all merged submissionIds: {steered}"
    );

    let events = turn_events(&mut rig.sub, &agent_id).await;
    let echoed = events
        .iter()
        .find(|e| {
            e["type"] == "agent:message"
                && e["data"]["role"] == "user"
                && e["data"]["messageId"].as_str().or(e["data"]["id"].as_str())
                    == Some(entry_id.as_str())
        })
        .expect("agent:message echo for steered queued entry");
    let echoed_ids: Vec<&str> = echoed["data"]["submissionIds"]
        .as_array()
        .expect("submissionIds in agent:message")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        echoed_ids.contains(&"sub-queued-1") && echoed_ids.contains(&"sub-queued-2"),
        "agent:message echo must carry merged submissionIds: {echoed}"
    );

    let messages = conversation(&mut rig.rpc, 24, &ws_id, &agent_id).await;
    let steer_row = messages
        .iter()
        .find(|m| m["id"] == json!(entry_id))
        .expect("persisted steered queued row");
    assert_eq!(steer_row["metadata"]["delivery"], "steer", "{steer_row}");
    let persisted_ids: Vec<&str> = steer_row["metadata"]["submissionIds"]
        .as_array()
        .expect("persisted submissionIds")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        persisted_ids.contains(&"sub-queued-1") && persisted_ids.contains(&"sub-queued-2"),
        "persisted steered row must carry merged submissionIds: {steer_row}"
    );
}

/// `(role, text)` of each row, in order.
fn row_shapes(messages: &[Value]) -> Vec<(&str, String)> {
    messages
        .iter()
        .map(|m| (m["role"].as_str().unwrap_or_default(), row_text(m)))
        .collect()
}

/// Read one `subscription.push` frame, answering pings.
async fn chat_push<S>(ws: &mut WebSocketStream<S>, deadline: tokio::time::Instant) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        let remaining = deadline
            .checked_duration_since(tokio::time::Instant::now())
            .filter(|d| !d.is_zero())
            .expect("subscription.push deadline elapsed");
        match timeout(remaining, ws.next())
            .await
            .expect("subscription.push timed out")
        {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                if v["method"] == "subscription.push" {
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

/// Apply one chat delta the way the desktop client does: upsert each block by
/// id into its row (creating the row at the end), adopt the row's `seq`,
/// remove `removedIds`, then order rows by `seq` with unsequenced (streaming)
/// rows last.
fn apply_chat_delta(messages: &mut Vec<Value>, delta: &Value) {
    for key in ["added", "updated"] {
        for entity in delta[key].as_array().into_iter().flatten() {
            let id = entity["messageId"].as_str().expect("messageId");
            let index = messages
                .iter()
                .position(|m| m["id"] == json!(id))
                .unwrap_or_else(|| {
                    messages.push(json!({ "id": id, "role": entity["role"], "contentBlocks": [] }));
                    messages.len() - 1
                });
            let row = &mut messages[index];
            if let Some(seq) = entity.get("messageSeq") {
                row["seq"] = seq.clone();
            }
            let block = entity["block"].clone();
            let blocks = row["contentBlocks"].as_array_mut().expect("blocks");
            match blocks.iter().position(|b| b["id"] == block["id"]) {
                Some(i) => blocks[i] = block,
                None => blocks.push(block),
            }
        }
    }
    for removed in delta["removedIds"].as_array().into_iter().flatten() {
        for row in messages.iter_mut() {
            if let Some(blocks) = row["contentBlocks"].as_array_mut() {
                blocks.retain(|b| &b["id"] != removed);
            }
        }
    }
    messages.retain(|m| m["contentBlocks"].as_array().is_some_and(|b| !b.is_empty()));
    messages.sort_by_key(|m| m["seq"].as_u64().unwrap_or(u64::MAX));
}

/// Open a chat subscription for the rig's agent and return it with the
/// seq-0 snapshot's rows.
async fn open_chat(
    rig: &Rig,
) -> (
    WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>,
    Vec<Value>,
) {
    let mut chat = connect_ws(rig.port, rig.cfg.clone()).await;
    let sub = wss_rpc(
        &mut chat,
        1,
        "chat.subscribe",
        json!({ "agentId": rig.agent_id }),
    )
    .await;
    assert!(sub["subscriptionId"].is_string(), "{sub}");
    let deadline =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(30));
    let snap = chat_push(&mut chat, deadline).await;
    assert_eq!(snap["params"]["kind"], "snapshot", "{snap}");
    let rows = snap["params"]["snapshot"]["messages"]
        .as_array()
        .cloned()
        .expect("snapshot messages");
    (chat, rows)
}

/// The steered row is shown where it was sent, on every surface: between the
/// output before and after it while the turn runs, after the turn ends, and
/// after a reload (a fresh snapshot and `agent.getConversation`).
#[tokio::test]
async fn steered_row_stays_between_the_output_before_and_after_it_over_wss() {
    let Some(script) = gate("WSS agent steer row order E2E") else {
        return;
    };
    let behavior = json!({
        "response": "STEER_E2E_REPLY",
        "agentInfo": claude_info(),
        "steering": { "advertise": true, "holdOn": "HOLD_FOR_STEER", "closeBeforeSteer": true },
    });
    let mut rig = start_rig(&script, &behavior).await;
    let (ws_id, agent_id) = (rig.ws_id.clone(), rig.agent_id.clone());
    let (mut chat, mut rows) = open_chat(&rig).await;
    let deadline =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(60));

    let first = wss_rpc(
        &mut rig.rpc,
        20,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "please HOLD_FOR_STEER" }),
    )
    .await;
    assert_eq!(first["queued"], json!(false), "{first}");
    await_tool_completed(&mut rig.sub, &agent_id).await;
    while !rows.iter().any(|row| {
        row["contentBlocks"]
            .as_array()
            .is_some_and(|blocks| blocks.iter().any(|b| b["type"] == "tool_result"))
    }) {
        let frame = chat_push(&mut chat, deadline).await;
        apply_chat_delta(&mut rows, &frame["params"]["delta"]);
    }

    let steered = wss_rpc(
        &mut rig.rpc,
        21,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "ALSO_PINEAPPLE", "priority": "steer" }),
    )
    .await;
    assert_eq!(steered["queued"], json!(false), "{steered}");

    // During the turn: the steered row follows the output before it.
    while !row_shapes(&rows)
        .iter()
        .any(|(_, text)| text == "ALSO_PINEAPPLE")
    {
        let frame = chat_push(&mut chat, deadline).await;
        apply_chat_delta(&mut rows, &frame["params"]["delta"]);
    }
    let during = row_shapes(&rows);
    assert_eq!(
        during[..3],
        [
            ("user", "please HOLD_FOR_STEER".to_string()),
            ("assistant", "working-before-steer\n".to_string()),
            ("user", "ALSO_PINEAPPLE".to_string()),
        ],
        "during the turn: {rows:?}"
    );

    // After the turn: the output after the steer follows the steered row.
    let expected = [
        ("user", "please HOLD_FOR_STEER".to_string()),
        ("assistant", "working-before-steer\n".to_string()),
        ("user", "ALSO_PINEAPPLE".to_string()),
        ("assistant", "STEERED:ALSO_PINEAPPLE\n".to_string()),
    ];
    turn_events(&mut rig.sub, &agent_id).await;
    while row_shapes(&rows) != expected || rows.iter().any(|m| m["seq"].is_null()) {
        let frame = chat_push(&mut chat, deadline).await;
        apply_chat_delta(&mut rows, &frame["params"]["delta"]);
    }

    // After a reload: a fresh snapshot and the conversation read agree.
    let (_reloaded, snapshot) = open_chat(&rig).await;
    assert_eq!(row_shapes(&snapshot), expected, "{snapshot:?}");
    let messages = conversation(&mut rig.rpc, 22, &ws_id, &agent_id).await;
    assert_eq!(row_shapes(&messages), expected, "{messages:?}");
}

/// Regression: steering while an assistant text block is mid-flight places the
/// steered user row before that open block rather than slicing it across two
/// assistant rows, keeping finished prior blocks above the steer and the open
/// block intact below it on both live `chat.subscribe` and reload.
#[tokio::test]
async fn steer_mid_text_block_places_steer_before_intact_block_over_wss() {
    let Some(script) = gate("WSS steer mid-text-block E2E") else {
        return;
    };
    let behavior = json!({
        "response": "STEER_E2E_REPLY",
        "agentInfo": claude_info(),
        "steering": {
            "advertise": true,
            "holdOn": "HOLD_FOR_STEER",
            "closeBeforeSteer": true,
            "beforeText": "1. **PR #404 (`LUL",
            "afterText": "-111`):** merging now.\n",
        },
    });
    let mut rig = start_rig(&script, &behavior).await;
    let (ws_id, agent_id) = (rig.ws_id.clone(), rig.agent_id.clone());
    let (mut chat, mut rows) = open_chat(&rig).await;
    let deadline =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(60));

    let first = wss_rpc(
        &mut rig.rpc,
        20,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "please HOLD_FOR_STEER" }),
    )
    .await;
    assert_eq!(first["queued"], json!(false), "{first}");
    await_tool_completed(&mut rig.sub, &agent_id).await;
    while !row_shapes(&rows)
        .iter()
        .any(|(_, text)| text.contains("1. **PR #404 (`LUL"))
    {
        let frame = chat_push(&mut chat, deadline).await;
        apply_chat_delta(&mut rows, &frame["params"]["delta"]);
    }

    let steered = wss_rpc(
        &mut rig.rpc,
        21,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "already done", "priority": "steer" }),
    )
    .await;
    assert_eq!(steered["queued"], json!(false), "{steered}");

    let expected = [
        ("user", "please HOLD_FOR_STEER".to_string()),
        ("assistant", "working-before-steer\n".to_string()),
        ("user", "already done".to_string()),
        (
            "assistant",
            "1. **PR #404 (`LUL-111`):** merging now.\n".to_string(),
        ),
    ];
    turn_events(&mut rig.sub, &agent_id).await;
    while row_shapes(&rows) != expected || rows.iter().any(|m| m["seq"].is_null()) {
        let frame = chat_push(&mut chat, deadline).await;
        apply_chat_delta(&mut rows, &frame["params"]["delta"]);
    }

    let (_reloaded, snapshot) = open_chat(&rig).await;
    assert_eq!(row_shapes(&snapshot), expected, "{snapshot:?}");
    let messages = conversation(&mut rig.rpc, 22, &ws_id, &agent_id).await;
    assert_eq!(row_shapes(&messages), expected, "{messages:?}");
}

/// A busy agent whose adapter does not advertise steering refuses a steer
/// with `steer-unsupported` and changes nothing; a queued entry stays queued.
#[tokio::test]
async fn steer_is_refused_for_an_agent_that_cannot_steer_over_wss() {
    let Some(script) = gate("WSS agent steer-unsupported E2E") else {
        return;
    };
    let behavior = json!({
        "response": "NO_STEER_REPLY",
        "agentInfo": claude_info(),
        "blockUntilCancel": true,
    });
    let mut rig = start_rig(&script, &behavior).await;
    let (ws_id, agent_id) = (rig.ws_id.clone(), rig.agent_id.clone());
    let first = wss_rpc(
        &mut rig.rpc,
        20,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "work" }),
    )
    .await;
    assert_eq!(first["queued"], json!(false), "{first}");
    await_first_chunk(&mut rig.sub, &agent_id).await;
    let row = agent_row(&mut rig.rpc, 21, &ws_id, &agent_id).await;
    assert_eq!(row["steerable"], json!(false), "{row}");
    let before = conversation(&mut rig.rpc, 22, &ws_id, &agent_id)
        .await
        .len();

    let refused = wss_call(
        &mut rig.rpc,
        23,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "steer me", "priority": "steer" }),
    )
    .await;
    assert_error(&refused, -32602, "steer-unsupported");
    assert_eq!(
        refused["error"]["data"]["agentId"],
        json!(agent_id),
        "{refused}"
    );
    assert_eq!(
        conversation(&mut rig.rpc, 24, &ws_id, &agent_id)
            .await
            .len(),
        before
    );
    let queue = wss_rpc(
        &mut rig.rpc,
        25,
        "agent.getQueue",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    assert_eq!(queue["queue"], json!([]), "no queue entry: {queue}");

    // A queued entry under `mode: "steer"`: refused, and it stays queued.
    let queued = wss_rpc(
        &mut rig.rpc,
        26,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "later" }),
    )
    .await;
    assert_eq!(queued["queued"], json!(true), "{queued}");
    let entry_id = queued["queuedMessage"]["id"]
        .as_str()
        .expect("entry id")
        .to_string();
    let refused = wss_call(
        &mut rig.rpc,
        27,
        "agent.sendQueuedMessageNow",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "messageId": entry_id, "mode": "steer" }),
    )
    .await;
    assert_error(&refused, -32602, "steer-unsupported");
    let queue = wss_rpc(
        &mut rig.rpc,
        28,
        "agent.getQueue",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    assert_eq!(
        queue["queue"][0]["id"],
        json!(entry_id),
        "entry stays: {queue}"
    );
    let bad = wss_call(
        &mut rig.rpc,
        29,
        "agent.sendQueuedMessageNow",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "messageId": entry_id, "mode": "sideways" }),
    )
    .await;
    assert_eq!(bad["error"]["code"], json!(-32602), "{bad}");
    assert!(
        read_jsonl(&rig.steer_log).is_empty(),
        "nothing reached the adapter"
    );
}

/// The implicit-turn events after a prompt turn, and the assistant rows
/// that carry the tail markers.
async fn tail_turns(rig: &mut Rig, id: i64) -> (Vec<Value>, Vec<String>) {
    let tail = events_within(
        &mut rig.sub,
        &rig.agent_id,
        intentd_test_support::test_timeout(Duration::from_secs(20)),
    )
    .await;
    let (ws_id, agent_id) = (rig.ws_id.clone(), rig.agent_id.clone());
    let rows = conversation(&mut rig.rpc, id, &ws_id, &agent_id)
        .await
        .iter()
        .filter(|m| m["role"] == "assistant")
        .map(row_text)
        .filter(|t| t.contains("TAIL_"))
        .collect();
    (tail, rows)
}

fn wake_starts(events: &[Value]) -> usize {
    events
        .iter()
        .filter(|e| e["type"] == "agent:stream:start" && e["data"]["reason"] == "harness-wake")
        .count()
}

/// Fix (b): when a steer makes the (mock) Claude adapter move the running
/// command to the background and end the prompt early, the trailing work is
/// ONE implicit turn, kept open across an 8 s silent gap until the task ends
/// and the final reply arrives.
#[tokio::test]
async fn steer_backgrounded_task_keeps_one_implicit_turn_open_over_wss() {
    let Some(script) = gate("WSS steer background-task E2E") else {
        return;
    };
    assert_steer_background_holds_one_turn(&script, None).await;
}

/// The adapter reports the backgrounded task before it answers the steer
/// (worker reports reach the daemon on their own path, so they can win that
/// race): the task still counts as caused by the steer and holds the turn.
#[tokio::test]
async fn steer_background_reported_before_the_steer_reply_still_holds_the_turn_over_wss() {
    let Some(script) = gate("WSS steer background-before-ack E2E") else {
        return;
    };
    assert_steer_background_holds_one_turn(&script, Some(300)).await;
}

async fn assert_steer_background_holds_one_turn(
    script: &str,
    background_before_ack_ms: Option<u64>,
) {
    let mut steering = json!({
        "advertise": true, "holdOn": "HOLD_FOR_STEER",
        "backgroundOnSteer": {
            "command": "npm run build", "completeAfterMs": 10000,
            "tailText": "TAIL_START moved to the background. ", "tailDelayMs": 1500,
            "tailAfterText": "TAIL_END all done.",
        },
    });
    if let Some(ms) = background_before_ack_ms {
        steering["backgroundBeforeAckMs"] = json!(ms);
    }
    let behavior = json!({
        "response": "BG_TURN_REPLY",
        "agentInfo": claude_info(),
        "steering": steering,
    });
    let mut rig = start_rig(script, &behavior).await;
    let (ws_id, agent_id) = (rig.ws_id.clone(), rig.agent_id.clone());
    let sent = wss_rpc(
        &mut rig.rpc,
        20,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "please HOLD_FOR_STEER" }),
    )
    .await;
    assert_eq!(sent["queued"], json!(false), "{sent}");
    await_first_chunk(&mut rig.sub, &agent_id).await;
    let steered = wss_rpc(
        &mut rig.rpc,
        21,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "ALSO_PINEAPPLE", "priority": "steer" }),
    )
    .await;
    assert_eq!(steered["queued"], json!(false), "{steered}");
    turn_events(&mut rig.sub, &agent_id).await;
    let (tail, rows) = tail_turns(&mut rig, 22).await;
    let ends = tail
        .iter()
        .filter(|e| e["type"] == "agent:stream:end")
        .count();
    assert_eq!(wake_starts(&tail), 1, "one implicit turn: {tail:?}");
    assert_eq!(ends, 1, "the implicit turn ends once: {tail:?}");
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(
        rows[0].contains("TAIL_START") && rows[0].contains("TAIL_END"),
        "both halves in one row: {rows:?}"
    );
}

/// A task already running when the steer is sent stays outside the hold: the
/// silent gap still splits its tail into two turns.
#[tokio::test]
async fn task_running_before_the_steer_does_not_hold_the_implicit_turn_over_wss() {
    let Some(script) = gate("WSS steer pre-existing task E2E") else {
        return;
    };
    let behavior = json!({
        "response": "BG_TURN_REPLY",
        "agentInfo": claude_info(),
        "asyncTasks": {
            "spawnOn": "RUN_BG", "command": "npm run dev",
            "autoCompleteOn": "AUTO_DONE", "completeAfterMs": 14000,
            "tailText": "TAIL_START serving. ", "tailDelayMs": 6000,
            "tailAfterText": "TAIL_END stopped.",
        },
        "steering": {
            "advertise": true, "holdOn": "HOLD_FOR_STEER", "backgroundBeforeAckMs": 300,
        },
    });
    let mut rig = start_rig(&script, &behavior).await;
    let (ws_id, agent_id) = (rig.ws_id.clone(), rig.agent_id.clone());
    let sent = wss_rpc(
        &mut rig.rpc,
        20,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "HOLD_FOR_STEER RUN_BG then AUTO_DONE" }),
    )
    .await;
    assert_eq!(sent["queued"], json!(false), "{sent}");
    await_running_worker(&mut rig.sub, &agent_id, "bg-1").await;
    let steered = wss_rpc(
        &mut rig.rpc,
        21,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "ALSO_PINEAPPLE", "priority": "steer" }),
    )
    .await;
    assert_eq!(steered["queued"], json!(false), "{steered}");
    turn_events(&mut rig.sub, &agent_id).await;
    let (tail, rows) = tail_turns(&mut rig, 22).await;
    assert_eq!(
        wake_starts(&tail),
        2,
        "a task from before the steer holds nothing: {tail:?}"
    );
    assert_eq!(rows.len(), 2, "{rows:?}");
}

/// Wait until `agent:workers-changed` reports `task_id` running for the agent.
async fn await_running_worker<S>(sub: &mut WebSocketStream<S>, agent_id: &str, task_id: &str)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    for _ in 0..400 {
        let frame = wss_event(sub, 60).await;
        let ev = &frame["params"]["event"];
        if ev["type"] != "agent:workers-changed" || ev["data"]["agentId"].as_str() != Some(agent_id)
        {
            continue;
        }
        let running = ev["data"]["workers"].as_array().is_some_and(|workers| {
            workers.iter().any(|w| {
                w["identity"]["asyncTaskId"] == json!(task_id) && w["providerState"] == "running"
            })
        });
        if running {
            return;
        }
    }
    panic!("{task_id} never reported running for {agent_id}");
}

/// A background task no steer caused (a dev server, say) does not hold the
/// implicit turn: the same silent gap splits the tail into two turns.
#[tokio::test]
async fn unsteered_background_task_does_not_hold_the_implicit_turn_over_wss() {
    let Some(script) = gate("WSS unsteered background-task E2E") else {
        return;
    };
    let behavior = json!({
        "response": "BG_TURN_REPLY",
        "agentInfo": claude_info(),
        "asyncTasks": {
            "spawnOn": "RUN_BG", "command": "npm run dev",
            "autoCompleteOn": "AUTO_DONE", "completeAfterMs": 10000,
            "tailText": "TAIL_START serving. ", "tailDelayMs": 1500,
            "tailAfterText": "TAIL_END stopped.",
        },
    });
    let mut rig = start_rig(&script, &behavior).await;
    let (ws_id, agent_id) = (rig.ws_id.clone(), rig.agent_id.clone());
    let sent = wss_rpc(
        &mut rig.rpc,
        20,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "RUN_BG then AUTO_DONE" }),
    )
    .await;
    assert_eq!(sent["queued"], json!(false), "{sent}");
    turn_events(&mut rig.sub, &agent_id).await;
    let (tail, rows) = tail_turns(&mut rig, 21).await;
    assert_eq!(
        wake_starts(&tail),
        2,
        "the gap settles the first tail: {tail:?}"
    );
    assert_eq!(rows.len(), 2, "{rows:?}");
}
