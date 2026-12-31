//! WSS end-to-end `mcp.servers.*` remote-probe slice (PROTOCOL §5.22): the UDS
//! analogue in `uds_mcp_servers.rs` ported to the production WebSocket
//! transport (TLS + fingerprint pinning + bearer auth). Boots a real
//! `intentd serve`, points an `http` MCP config at the mock streamable-HTTP
//! fixture, and proves over the wire: create (headers redacted) → toggle
//! enable (daemon-host probe → `running`, no pid, toolCount) → getStatus →
//! `mcp.servers:status-changed` events → update to a dead URL re-probes the
//! NEW config (error-state fix) → update back to the live URL recovers →
//! delete. Also proves the redaction round-trip: an update echoing the
//! `********` placeholder keeps the stored env/headers secrets (secret store +
//! re-probe header), and create rejects the placeholder with `-32602`.
//! Gated on `node` + the mock fixture; skips cleanly otherwise.

#![cfg(unix)]

use crate::common;

use intentd_test_support::GuardedChild;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, BufReader, Lines};
use tokio::net::{TcpStream, UnixStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

/// Fixed 64-hex token, adopted by the daemon via the `INTENTD_AUTH_TOKEN` seam.
const TOKEN: &str = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd";
/// Sensitive header value that must never appear on the wire un-redacted.
const SECRET: &str = "supersecret_header_value_0123456789";
/// Sensitive env value for the redaction round-trip test.
const ENV_SECRET: &str = "supersecret_env_value_9876543210";
/// The §5.22 redaction placeholder returned in place of env/headers values.
const PLACEHOLDER: &str = "********";

/// Live `intentd serve` process; killed on drop.
struct Daemon {
    child: GuardedChild,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill_tree();
    }
}

fn temp_data_dir() -> tempfile::TempDir {
    common::test_tempdir_in("/tmp", "itd-wss-mcp-")
}

fn spawn_serve(data_dir: &Path, env: &[(&str, &str)]) -> GuardedChild {
    let log = std::fs::File::create(data_dir.join("daemon.log")).expect("create daemon log");
    let workspaces_dir = data_dir.join("workspaces");
    std::fs::create_dir_all(&workspaces_dir).expect("mkdir hermetic workspaces dir");
    common::enable_ws_api(data_dir);
    let mut cmd = common::hermetic_serve_command(data_dir);
    cmd.env("INTENTD_DATA_DIR", data_dir)
        .env("INTENTD_WORKSPACES_DIR", &workspaces_dir)
        .env("INTENTD_ASSERT_HERMETIC_ROOT", "1")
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

/// Send one JSON-RPC frame and return the `result` whose id matches; any
/// out-of-band notifications (`events.event`) are ignored. Asserts the §1
/// response envelope (jsonrpc/id, no error).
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
                    assert_eq!(v["jsonrpc"], json!("2.0"), "envelope jsonrpc");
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

/// Read `mcp.servers:status-changed` events off a subscriber connection until
/// one for `server_id` reports `state`, returning its status payload.
async fn wait_for_state<S>(ws: &mut WebSocketStream<S>, server_id: &str, state: &str) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    for _ in 0..20 {
        let next = timeout(common::rpc_read_timeout(), ws.next())
            .await
            .expect("wss event timed out");
        match next {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                if v["method"] != "events.event" {
                    continue;
                }
                let event = &v["params"]["event"];
                assert_eq!(event["type"], "mcp.servers:status-changed");
                if event["data"]["serverId"] == server_id
                    && event["data"]["status"]["state"] == state
                {
                    return event["data"]["status"].clone();
                }
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Some(Ok(_)) => {}
            other => panic!("expected text frame, got {other:?}"),
        }
    }
    panic!("never observed mcp status-changed serverId={server_id} state={state}");
}

fn node_available() -> bool {
    Command::new("node")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Spawn the mock MCP server in `--http` mode and return (child, base url).
/// The fixture announces its ephemeral port as `PORT=<n>` on stdout.
async fn spawn_http_fixture(script: &str) -> (tokio::process::Child, String) {
    spawn_http_fixture_with_auth(script, None).await
}

/// Spawn the HTTP fixture with an optional exact Authorization requirement.
async fn spawn_http_fixture_with_auth(
    script: &str,
    required_auth: Option<&str>,
) -> (tokio::process::Child, String) {
    let mut command = tokio::process::Command::new("node");
    command.arg(script).arg("--http");
    if let Some(required_auth) = required_auth {
        command.env("MOCK_MCP_REQUIRED_AUTH", required_auth);
    }
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn mock http mcp server");
    let stdout = child.stdout.take().expect("fixture stdout");
    let mut lines = BufReader::new(stdout).lines();
    let line = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        lines.next_line(),
    )
    .await
    .expect("timed out waiting for fixture PORT line")
    .expect("read fixture stdout")
    .expect("fixture exited before announcing PORT");
    let port = line
        .strip_prefix("PORT=")
        .expect("fixture PORT line")
        .trim()
        .to_string();
    (child, format!("http://127.0.0.1:{port}"))
}

/// Remote `http` MCP lifecycle over the production WSS transport: probe →
/// status/events → error-state update re-probes the new config → recovery.
#[tokio::test]
async fn mcp_servers_remote_probe_over_wss() {
    if !node_available() {
        eprintln!("skipping mcp.servers WSS E2E: node not on PATH");
        return;
    }
    let script = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/mock-mcp-server.mjs"
    );
    if !PathBuf::from(script).exists() {
        eprintln!("skipping mcp.servers WSS E2E: fixture not found at {script}");
        return;
    }
    let (_fixture, base_url) = spawn_http_fixture(script).await;

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let env: [(&str, &str); 1] = [("INTENTD_AUTH_TOKEN", TOKEN)];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon { child };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);

    // SUBSCRIBER conn — events.subscribe BEFORE any lifecycle action.
    let mut sub = connect_ws(port, cfg.clone()).await;
    let sub_resp = wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["mcp.servers:status-changed"] }),
    )
    .await;
    assert!(
        sub_resp["subscriptionId"].is_string(),
        "subscriptionId in subscribe result: {sub_resp}"
    );

    // RPC conn.
    let mut rpc = connect_ws(port, cfg.clone()).await;

    // list — empty catalog.
    let list = wss_rpc(&mut rpc, 2, "mcp.servers.list", json!({})).await;
    assert_eq!(list["servers"].as_array().expect("servers array").len(), 0);

    // create — http transport with a sensitive header; response redacts it.
    let created = wss_rpc(
        &mut rpc,
        3,
        "mcp.servers.create",
        json!({ "config": {
            "name": "Mock HTTP",
            "transport": "http",
            "url": base_url,
            "headers": { "Authorization": SECRET },
            "enabled": false,
        } }),
    )
    .await;
    let server_id = created["server"]["id"].as_str().expect("id").to_string();
    assert_eq!(created["server"]["transport"], "http");
    assert!(
        !serde_json::to_string(&created).unwrap().contains(SECRET),
        "secret leaked in create result"
    );

    // toggle enable → daemon-host probe; running, no pid, toolCount 2.
    let toggled = wss_rpc(
        &mut rpc,
        4,
        "mcp.servers.toggle",
        json!({ "serverId": server_id, "enabled": true }),
    )
    .await;
    assert_eq!(toggled["status"]["state"], "running");
    assert!(
        toggled["status"]["pid"].is_null(),
        "remote servers have no pid"
    );
    assert_eq!(toggled["status"]["toolCount"], json!(2));
    let ev = wait_for_state(&mut sub, &server_id, "running").await;
    assert_eq!(ev["toolCount"], json!(2));

    // getStatus → live running snapshot.
    let got = wss_rpc(
        &mut rpc,
        5,
        "mcp.servers.getStatus",
        json!({ "serverId": server_id }),
    )
    .await;
    assert_eq!(got["status"]["state"], "running");

    // update to a dead URL: the error-state fix — an update must re-probe the
    // NEW config immediately (running → error), not wait for a health tick.
    let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_url = format!("http://{}", dead.local_addr().unwrap());
    drop(dead);
    let updated = wss_rpc(
        &mut rpc,
        6,
        "mcp.servers.update",
        json!({ "serverId": server_id, "config": {
            "name": "Mock HTTP",
            "transport": "http",
            "url": dead_url,
            "enabled": true,
        } }),
    )
    .await;
    assert_eq!(updated["server"]["id"], json!(server_id));
    let ev = wait_for_state(&mut sub, &server_id, "error").await;
    assert!(
        ev["lastError"]
            .as_str()
            .expect("lastError")
            .contains("unreachable from daemon host"),
        "got: {}",
        ev["lastError"]
    );
    let got = wss_rpc(
        &mut rpc,
        7,
        "mcp.servers.getStatus",
        json!({ "serverId": server_id }),
    )
    .await;
    assert_eq!(got["status"]["state"], "error");

    // update back to the live URL: an error-state server must also re-probe
    // (the reviewer-reported bug) and recover to running.
    let _ = wss_rpc(
        &mut rpc,
        8,
        "mcp.servers.update",
        json!({ "serverId": server_id, "config": {
            "name": "Mock HTTP",
            "transport": "http",
            "url": base_url,
            "enabled": true,
        } }),
    )
    .await;
    let _ = wait_for_state(&mut sub, &server_id, "running").await;
    let got = wss_rpc(
        &mut rpc,
        9,
        "mcp.servers.getStatus",
        json!({ "serverId": server_id }),
    )
    .await;
    assert_eq!(got["status"]["state"], "running");
    assert_eq!(got["status"]["toolCount"], json!(2));

    // delete — removes the definition; list empty again.
    let deleted = wss_rpc(
        &mut rpc,
        10,
        "mcp.servers.delete",
        json!({ "serverId": server_id }),
    )
    .await;
    assert_eq!(deleted["success"], json!(true));
    let list = wss_rpc(&mut rpc, 11, "mcp.servers.list", json!({})).await;
    assert_eq!(list["servers"].as_array().expect("servers array").len(), 0);
}

/// OAuth-aware remote lifecycle over production WSS: the unauthenticated
/// probe reports `auth_required`; a presence-only token write followed by
/// `mcp.servers.restart` performs a real re-probe with the daemon-owned token
/// and recovers the server to `running` without exposing token material.
#[tokio::test]
async fn mcp_servers_oauth_auth_required_and_restart_recovery_over_wss() {
    const OAUTH_TOKEN: &str = "wss-lifecycle-oauth-token";
    let Some(script) = node_available().then_some(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/mock-mcp-server.mjs"
    )) else {
        eprintln!("skipping mcp oauth lifecycle WSS E2E: node not on PATH");
        return;
    };
    if !PathBuf::from(script).exists() {
        eprintln!("skipping mcp oauth lifecycle WSS E2E: fixture missing");
        return;
    }
    let (_fixture, base_url) =
        spawn_http_fixture_with_auth(script, Some(&format!("Bearer {OAUTH_TOKEN}"))).await;

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let env: [(&str, &str); 1] = [("INTENTD_AUTH_TOKEN", TOKEN)];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon { child };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("u16 port");
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint");
    let cfg = client_config(fingerprint);

    let mut sub = connect_ws(port, cfg.clone()).await;
    let _ = wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["mcp.servers:status-changed"] }),
    )
    .await;
    let mut rpc = connect_ws(port, cfg).await;
    let created = wss_rpc(
        &mut rpc,
        2,
        "mcp.servers.create",
        json!({ "config": {
            "name": "OAuth HTTP",
            "transport": "http",
            "url": base_url,
            "enabled": false,
        } }),
    )
    .await;
    let server_id = created["server"]["id"].as_str().expect("id").to_string();

    let enabled = wss_rpc(
        &mut rpc,
        3,
        "mcp.servers.toggle",
        json!({ "serverId": server_id, "enabled": true }),
    )
    .await;
    assert_eq!(enabled["status"]["state"], json!("auth_required"));
    assert!(!enabled.to_string().contains(OAUTH_TOKEN));
    let auth_event = wait_for_state(&mut sub, &server_id, "auth_required").await;
    assert!(!auth_event.to_string().contains(OAUTH_TOKEN));

    let stored = wss_rpc(
        &mut rpc,
        4,
        "mcp.oauth.set",
        json!({ "serverId": server_id, "tokenBag": {
            "access_token": OAUTH_TOKEN,
            "token_type": "bearer",
        } }),
    )
    .await;
    assert_eq!(stored["value"], json!(PLACEHOLDER));
    assert!(!stored.to_string().contains(OAUTH_TOKEN));

    let restarted = wss_rpc(
        &mut rpc,
        5,
        "mcp.servers.restart",
        json!({ "serverId": server_id }),
    )
    .await;
    assert_eq!(restarted["status"]["state"], json!("running"));
    assert_eq!(restarted["status"]["toolCount"], json!(2));
    assert!(!restarted.to_string().contains(OAUTH_TOKEN));
    let _ = wait_for_state(&mut sub, &server_id, "running").await;

    let got = wss_rpc(
        &mut rpc,
        6,
        "mcp.servers.getStatus",
        json!({ "serverId": server_id }),
    )
    .await;
    assert_eq!(got["status"]["state"], json!("running"));
}

/// Spawn the mock MCP server in `--http --log-auth` mode: (child, stdout line
/// reader, base url). After the `PORT=` line the fixture prints one
/// `AUTH=<authorization|none>` line per POST it receives.
async fn spawn_logging_http_fixture(
    script: &str,
) -> (
    tokio::process::Child,
    Lines<BufReader<tokio::process::ChildStdout>>,
    String,
) {
    let mut child = tokio::process::Command::new("node")
        .arg(script)
        .args(["--http", "--log-auth"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn mock http mcp server");
    let stdout = child.stdout.take().expect("fixture stdout");
    let mut lines = BufReader::new(stdout).lines();
    let line = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        lines.next_line(),
    )
    .await
    .expect("timed out waiting for fixture PORT line")
    .expect("read fixture stdout")
    .expect("fixture exited before announcing PORT");
    let port = line
        .strip_prefix("PORT=")
        .expect("fixture PORT line")
        .trim()
        .to_string();
    (child, lines, format!("http://127.0.0.1:{port}"))
}

/// Drain every `AUTH=` line the fixture has logged so far; returns once the
/// fixture has been quiet for `idle`.
async fn drain_auth_lines(
    lines: &mut Lines<BufReader<tokio::process::ChildStdout>>,
    idle: Duration,
) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(Ok(Some(line))) = timeout(idle, lines.next_line()).await {
        out.push(line);
    }
    out
}

/// The stored `mcp.servers` config for `server_id`, read straight from the
/// daemon's file-backed secret store (the un-redacted source of truth).
fn stored_server_config(data_dir: &Path, server_id: &str) -> Value {
    let store = intent_core::FileSecretStore::with_path(data_dir.join("secrets.json"));
    let raw = store
        .load("mcp.servers")
        .expect("read secret store")
        .expect("mcp.servers secret present");
    let map: Value = serde_json::from_str(&raw).expect("mcp.servers json");
    map[server_id].clone()
}

/// Redaction round-trip (intent-hq/intent#1181) over the production WSS
/// transport: create with real env/headers secrets → list/create responses
/// redact them to `********` → update echoing that redacted body with a
/// changed non-secret field keeps the stored secrets intact (secret store) and
/// the re-probe still sends the REAL header (fixture `AUTH=` log), while a
/// literal value replaces and an omitted key deletes.
#[tokio::test]
async fn mcp_servers_update_preserves_redacted_secrets_over_wss() {
    if !node_available() {
        eprintln!("skipping mcp.servers redaction WSS E2E: node not on PATH");
        return;
    }
    let script = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/mock-mcp-server.mjs"
    );
    if !PathBuf::from(script).exists() {
        eprintln!("skipping mcp.servers redaction WSS E2E: fixture not found at {script}");
        return;
    }
    let (_fixture, mut auth_lines, base_url) = spawn_logging_http_fixture(script).await;

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let env: [(&str, &str); 1] = [("INTENTD_AUTH_TOKEN", TOKEN)];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon { child };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);

    let mut sub = connect_ws(port, cfg.clone()).await;
    let sub_resp = wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["mcp.servers:status-changed"] }),
    )
    .await;
    assert!(sub_resp["subscriptionId"].is_string(), "got: {sub_resp}");
    let mut rpc = connect_ws(port, cfg).await;

    // create with real secrets; the response redacts them.
    let created = wss_rpc(
        &mut rpc,
        2,
        "mcp.servers.create",
        json!({ "config": {
            "name": "Redacted",
            "transport": "http",
            "url": base_url,
            "headers": { "Authorization": SECRET, "X-Keep": "keep-me" },
            "env": { "API_KEY": ENV_SECRET, "DROP_ME": "gone" },
            "enabled": false,
        } }),
    )
    .await;
    let server_id = created["server"]["id"].as_str().expect("id").to_string();
    assert_eq!(
        created["server"]["headers"]["Authorization"],
        json!(PLACEHOLDER)
    );
    assert_eq!(created["server"]["env"]["API_KEY"], json!(PLACEHOLDER));

    // toggle enable → the daemon probes the fixture with the REAL header.
    let toggled = wss_rpc(
        &mut rpc,
        3,
        "mcp.servers.toggle",
        json!({ "serverId": server_id, "enabled": true }),
    )
    .await;
    assert_eq!(toggled["status"]["state"], "running");
    let _ = wait_for_state(&mut sub, &server_id, "running").await;
    let first_probe = drain_auth_lines(&mut auth_lines, Duration::from_millis(500)).await;
    assert!(
        !first_probe.is_empty() && first_probe.iter().all(|l| l == &format!("AUTH={SECRET}")),
        "initial probe headers: {first_probe:?}"
    );

    // list — every env/headers value crosses the wire as the placeholder.
    let list = wss_rpc(&mut rpc, 4, "mcp.servers.list", json!({})).await;
    let listed = &list["servers"].as_array().expect("servers")[0];
    assert_eq!(listed["id"], json!(server_id));
    assert_eq!(listed["enabled"], json!(true));
    assert_eq!(listed["headers"]["Authorization"], json!(PLACEHOLDER));
    assert_eq!(listed["headers"]["X-Keep"], json!(PLACEHOLDER));
    assert_eq!(listed["env"]["API_KEY"], json!(PLACEHOLDER));
    assert!(
        !serde_json::to_string(&list).unwrap().contains(SECRET),
        "secret leaked in list result"
    );

    // update — echo the redacted body as a client would, changing only the
    // name; additionally replace X-Keep with a literal and omit DROP_ME.
    let mut echoed = listed.clone();
    echoed["name"] = json!("Redacted v2");
    echoed["headers"]["X-Keep"] = json!("literal-new-value");
    echoed["env"]
        .as_object_mut()
        .expect("env object")
        .remove("DROP_ME");
    let updated = wss_rpc(
        &mut rpc,
        5,
        "mcp.servers.update",
        json!({ "serverId": server_id, "config": echoed }),
    )
    .await;
    assert_eq!(updated["server"]["name"], json!("Redacted v2"));
    assert_eq!(
        updated["server"]["headers"]["Authorization"],
        json!(PLACEHOLDER)
    );
    assert_eq!(updated["server"]["env"]["API_KEY"], json!(PLACEHOLDER));
    assert!(
        !serde_json::to_string(&updated).unwrap().contains(SECRET),
        "secret leaked in update result"
    );

    // Daemon-side seam #1: the stored config kept the real secrets, applied
    // the literal, and dropped the omitted key.
    let stored = stored_server_config(&data_dir, &server_id);
    assert_eq!(stored["name"], json!("Redacted v2"));
    assert_eq!(stored["headers"]["Authorization"], json!(SECRET));
    assert_eq!(stored["headers"]["X-Keep"], json!("literal-new-value"));
    assert_eq!(stored["env"]["API_KEY"], json!(ENV_SECRET));
    assert!(stored["env"].get("DROP_ME").is_none(), "got: {stored}");
    assert!(
        !serde_json::to_string(&stored)
            .unwrap()
            .contains(PLACEHOLDER),
        "placeholder persisted: {stored}"
    );

    // Daemon-side seam #2: the post-update re-probe reached the fixture with
    // the REAL Authorization header, never the placeholder.
    let _ = wait_for_state(&mut sub, &server_id, "running").await;
    let reprobe = drain_auth_lines(&mut auth_lines, Duration::from_millis(500)).await;
    assert!(
        !reprobe.is_empty() && reprobe.iter().all(|l| l == &format!("AUTH={SECRET}")),
        "re-probe headers after redacted update: {reprobe:?}"
    );
    let got = wss_rpc(
        &mut rpc,
        6,
        "mcp.servers.getStatus",
        json!({ "serverId": server_id }),
    )
    .await;
    assert_eq!(got["status"]["state"], "running");
    assert_eq!(got["status"]["toolCount"], json!(2));
}

/// `mcp.servers.create` refuses env/headers values equal to the redaction
/// placeholder with the §9 `-32602` envelope, and nothing is persisted.
#[tokio::test]
async fn mcp_servers_create_rejects_redaction_placeholder_over_wss() {
    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let env: [(&str, &str); 1] = [("INTENTD_AUTH_TOKEN", TOKEN)];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon { child };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let mut rpc = connect_ws(port, client_config(&fingerprint)).await;

    for (id, config) in [
        (
            1,
            json!({
                "name": "Bad env",
                "transport": "stdio",
                "command": "/does/not/exist-mcp-cmd",
                "env": { "API_KEY": PLACEHOLDER },
                "enabled": false,
            }),
        ),
        (
            2,
            json!({
                "name": "Bad header",
                "transport": "http",
                "url": "http://127.0.0.1:9/",
                "headers": { "Authorization": PLACEHOLDER },
                "enabled": false,
            }),
        ),
    ] {
        let e = wss_rpc_expect_error(
            &mut rpc,
            id,
            "mcp.servers.create",
            json!({ "config": config }),
        )
        .await;
        assert_eq!(e["code"], json!(-32602), "got: {e}");
        assert_eq!(e["data"]["code"], json!("invalid-params"), "got: {e}");
        assert!(
            e["message"]
                .as_str()
                .expect("message")
                .contains("redaction placeholder"),
            "got: {e}"
        );
    }

    let list = wss_rpc(&mut rpc, 3, "mcp.servers.list", json!({})).await;
    assert_eq!(list["servers"].as_array().expect("servers array").len(), 0);
}

/// Send one JSON-RPC frame and return the raw `error` object whose id
/// matches (the §9 error-envelope counterpart of [`wss_rpc`]).
async fn wss_rpc_expect_error<S>(
    ws: &mut WebSocketStream<S>,
    id: i64,
    method: &str,
    params: Value,
) -> Value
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
                    assert_eq!(v["jsonrpc"], json!("2.0"), "envelope jsonrpc");
                    assert!(v.get("result").is_none(), "rpc {method} succeeded: {v}");
                    return v["error"].clone();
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

/// `mcp.testConnection` (§5.22.2) over the production WSS transport:
/// connected against the live mock fixture, error (no statusCode) against a
/// dead port, and the `-32602` caller error for a missing `url`.
#[tokio::test]
async fn mcp_test_connection_over_wss() {
    if !node_available() {
        eprintln!("skipping mcp.testConnection WSS E2E: node not on PATH");
        return;
    }
    let script = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/mock-mcp-server.mjs"
    );
    if !PathBuf::from(script).exists() {
        eprintln!("skipping mcp.testConnection WSS E2E: fixture not found at {script}");
        return;
    }
    let (_fixture, base_url) = spawn_http_fixture(script).await;

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let env: [(&str, &str); 1] = [("INTENTD_AUTH_TOKEN", TOKEN)];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon { child };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);
    let mut rpc = connect_ws(port, cfg).await;

    // Live MCP endpoint → connected with the HTTP status.
    let ok = wss_rpc(
        &mut rpc,
        1,
        "mcp.testConnection",
        json!({ "url": base_url, "headers": { "X-Test": "1" } }),
    )
    .await;
    assert_eq!(ok["status"], json!("connected"));
    assert_eq!(ok["statusCode"], json!(200));
    assert!(ok.get("errorMessage").is_none(), "got: {ok}");

    // Dead port → error, no statusCode, actionable message.
    let dead = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        drop(listener);
        url
    };
    let err = wss_rpc(&mut rpc, 2, "mcp.testConnection", json!({ "url": dead })).await;
    assert_eq!(err["status"], json!("error"));
    assert!(err.get("statusCode").is_none(), "got: {err}");
    assert!(
        err["errorMessage"]
            .as_str()
            .expect("errorMessage")
            .contains("unreachable from daemon host"),
        "got: {err}"
    );

    // Missing url → -32602 caller error.
    let e = wss_rpc_expect_error(&mut rpc, 3, "mcp.testConnection", json!({})).await;
    assert_eq!(e["code"], json!(-32602));
}

/// Seed one workspace row into the daemon DB before boot and return its id.
async fn seed_workspace_only(data_dir: &Path) -> String {
    use intent_core::{now_iso, WorkspaceId};
    use intent_store::Store;
    let db_path = data_dir.join("intentd.db");
    let store = Store::open(&db_path).await.expect("open store");
    let mut ws = intent_core::chief_workspace();
    ws.id = WorkspaceId::new();
    ws.title = "WSS-MCP-WS-E2E".to_string();
    let ts = now_iso();
    ws.created_at = ts.clone();
    ws.updated_at = ts;
    store.insert_workspace(&ws).await.expect("insert ws");
    ws.id.0
}

/// Per-workspace disable layer (PROTOCOL §5.22) over the production WSS
/// transport: workspace-scoped `mcp.servers.toggle` returns
/// `{ status, workspaceDisabled }` and leaves the global config untouched;
/// the scoped list carries `workspaceDisabled`; the unscoped list does not;
/// an unknown workspaceId on the write path is the `-32602`/not-found
/// envelope while the scoped read stays lenient.
#[tokio::test]
async fn mcp_servers_workspace_scoped_toggle_over_wss() {
    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let ws_id = seed_workspace_only(&data_dir).await;
    let env: [(&str, &str); 1] = [("INTENTD_AUTH_TOKEN", TOKEN)];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon { child };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);

    // SUBSCRIBER conn — `workspace:updated` BEFORE any toggle so the
    // `mcpServerToggled` delta (§6.5) is observable.
    let mut sub = connect_ws(port, cfg.clone()).await;
    let sub_resp = wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["workspace:updated"], "workspaceId": ws_id }),
    )
    .await;
    assert!(
        sub_resp["subscriptionId"].is_string(),
        "subscriptionId in subscribe result: {sub_resp}"
    );

    let mut rpc = connect_ws(port, cfg).await;

    // create — stays enabled globally throughout; the bogus command never
    // spawns, only persisted state matters here.
    let created = wss_rpc(
        &mut rpc,
        1,
        "mcp.servers.create",
        json!({ "config": {
            "name": "WS Scoped",
            "transport": "stdio",
            "command": "/does/not/exist-mcp-cmd",
            "enabled": true,
        } }),
    )
    .await;
    let server_id = created["server"]["id"].as_str().expect("id").to_string();

    // Workspace-scoped disable → { status, workspaceDisabled: true }.
    let toggled = wss_rpc(
        &mut rpc,
        2,
        "mcp.servers.toggle",
        json!({ "serverId": server_id, "enabled": false, "workspaceId": ws_id }),
    )
    .await;
    assert_eq!(toggled["workspaceDisabled"], json!(true));
    assert!(toggled["status"].is_object(), "got: {toggled}");

    // The scoped toggle emits a self-sufficient `workspace:updated` delta
    // (§6.5) carrying { mcpServerToggled: { serverId, workspaceDisabled } }.
    let changes = wait_for_workspace_updated(&mut sub, &ws_id).await;
    assert_eq!(
        changes["mcpServerToggled"]["serverId"],
        json!(server_id),
        "got: {changes}"
    );
    assert_eq!(
        changes["mcpServerToggled"]["workspaceDisabled"],
        json!(true)
    );

    // Scoped list: flag set, global enabled untouched.
    let list = wss_rpc(
        &mut rpc,
        3,
        "mcp.servers.list",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    let entry = &list["servers"].as_array().expect("servers")[0];
    assert_eq!(entry["id"], json!(server_id));
    assert_eq!(entry["enabled"], json!(true), "global flag untouched");
    assert_eq!(entry["workspaceDisabled"], json!(true));

    // Unscoped list: no workspaceDisabled key.
    let list = wss_rpc(&mut rpc, 4, "mcp.servers.list", json!({})).await;
    assert!(list["servers"][0].get("workspaceDisabled").is_none());

    // Re-enable clears the marker.
    let toggled = wss_rpc(
        &mut rpc,
        5,
        "mcp.servers.toggle",
        json!({ "serverId": server_id, "enabled": true, "workspaceId": ws_id }),
    )
    .await;
    assert_eq!(toggled["workspaceDisabled"], json!(false));
    let list = wss_rpc(
        &mut rpc,
        6,
        "mcp.servers.list",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    assert_eq!(list["servers"][0]["workspaceDisabled"], json!(false));

    // Unknown workspaceId on the write path → not-found error envelope.
    let e = wss_rpc_expect_error(
        &mut rpc,
        7,
        "mcp.servers.toggle",
        json!({ "serverId": server_id, "enabled": false, "workspaceId": "ws-ghost" }),
    )
    .await;
    assert_eq!(e["code"], json!(-32602));
    assert_eq!(e["data"]["code"], json!("not-found"));

    // Unknown workspaceId on the read path stays lenient.
    let list = wss_rpc(
        &mut rpc,
        8,
        "mcp.servers.list",
        json!({ "workspaceId": "ws-ghost" }),
    )
    .await;
    assert_eq!(list["servers"][0]["workspaceDisabled"], json!(false));

    // Malformed (non-string / empty) workspaceId on the write path is a
    // strict -32602 — it must NOT fall through to a global toggle.
    for (id, bad_ws) in [(9, json!(0)), (10, json!(""))] {
        let e = wss_rpc_expect_error(
            &mut rpc,
            id,
            "mcp.servers.toggle",
            json!({ "serverId": server_id, "enabled": false, "workspaceId": bad_ws }),
        )
        .await;
        assert_eq!(e["code"], json!(-32602), "got: {e}");
    }
    // …and the global config is untouched by the rejected calls.
    let list = wss_rpc(&mut rpc, 11, "mcp.servers.list", json!({})).await;
    assert_eq!(list["servers"][0]["enabled"], json!(true));
}

/// Read frames on `ws` until a `workspace:updated` event for `ws_id` arrives;
/// return its `changes` delta.
async fn wait_for_workspace_updated<S>(ws: &mut WebSocketStream<S>, ws_id: &str) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    for _ in 0..20 {
        let next = timeout(common::rpc_read_timeout(), ws.next())
            .await
            .expect("wss event timed out");
        match next {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                if v["method"] != "events.event" {
                    continue;
                }
                let event = &v["params"]["event"];
                if event["type"] == "workspace:updated" && event["data"]["workspaceId"] == ws_id {
                    return event["data"]["changes"].clone();
                }
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Some(Ok(_)) => {}
            other => panic!("expected text frame, got {other:?}"),
        }
    }
    panic!("never observed workspace:updated for {ws_id}");
}

/// Spawn the mock MCP server in `--http --modern` (2026-07-28) mode.
async fn spawn_modern_http_fixture(script: &str) -> (tokio::process::Child, String) {
    let mut command = tokio::process::Command::new("node");
    command.arg(script).arg("--http").arg("--modern");
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn modern mock http mcp server");
    let stdout = child.stdout.take().expect("fixture stdout");
    let mut lines = BufReader::new(stdout).lines();
    let line = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        lines.next_line(),
    )
    .await
    .expect("timed out waiting for fixture PORT line")
    .expect("read fixture stdout")
    .expect("fixture exited before announcing PORT");
    let port = line
        .strip_prefix("PORT=")
        .expect("fixture PORT line")
        .trim()
        .to_string();
    (child, format!("http://127.0.0.1:{port}"))
}

/// Dual-era MCP 2026-07-28 over WSS: both modern Streamable HTTP and modern
/// stdio servers negotiate `2026-07-28` via `server/discover`, paginate across
/// the empty-string cursor `""`, and report `protocolVersion: "2026-07-28"`.
#[tokio::test]
async fn mcp_servers_modern_2026_07_28_http_and_stdio_over_wss() {
    if !node_available() {
        eprintln!("skipping modern MCP WSS E2E: node not on PATH");
        return;
    }
    let script = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/mock-mcp-server.mjs"
    );
    if !PathBuf::from(script).exists() {
        eprintln!("skipping modern MCP WSS E2E: fixture not found at {script}");
        return;
    }
    let (_fixture, modern_url) = spawn_modern_http_fixture(script).await;

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let env: [(&str, &str); 1] = [("INTENTD_AUTH_TOKEN", TOKEN)];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon { child };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);
    let mut rpc = connect_ws(port, cfg).await;

    // 1. mcp.testConnection succeeds against a 2026-07-28 HTTP server.
    let tested = wss_rpc(
        &mut rpc,
        1,
        "mcp.testConnection",
        json!({ "url": modern_url }),
    )
    .await;
    assert_eq!(tested["status"], json!("connected"), "got: {tested}");
    assert_eq!(tested["statusCode"], json!(200));

    // 2. Modern HTTP server create + toggle enable → protocolVersion 2026-07-28, toolCount 2.
    let created_http = wss_rpc(
        &mut rpc,
        2,
        "mcp.servers.create",
        json!({ "config": {
            "name": "Modern HTTP",
            "transport": "http",
            "url": modern_url,
            "enabled": false,
        } }),
    )
    .await;
    let http_id = created_http["server"]["id"]
        .as_str()
        .expect("http id")
        .to_string();
    let toggled_http = wss_rpc(
        &mut rpc,
        3,
        "mcp.servers.toggle",
        json!({ "serverId": http_id, "enabled": true }),
    )
    .await;
    assert_eq!(toggled_http["status"]["state"], json!("running"));
    assert_eq!(
        toggled_http["status"]["protocolVersion"],
        json!("2026-07-28")
    );
    assert_eq!(toggled_http["status"]["toolCount"], json!(2));

    // 3. Modern stdio server create + toggle enable → protocolVersion 2026-07-28, toolCount 2.
    let created_stdio = wss_rpc(
        &mut rpc,
        4,
        "mcp.servers.create",
        json!({ "config": {
            "name": "Modern Stdio",
            "transport": "stdio",
            "command": "node",
            "args": [script, "--modern"],
            "enabled": false,
        } }),
    )
    .await;
    let stdio_id = created_stdio["server"]["id"]
        .as_str()
        .expect("stdio id")
        .to_string();
    let toggled_stdio = wss_rpc(
        &mut rpc,
        5,
        "mcp.servers.toggle",
        json!({ "serverId": stdio_id, "enabled": true }),
    )
    .await;
    assert_eq!(toggled_stdio["status"]["state"], json!("running"));
    assert_eq!(
        toggled_stdio["status"]["protocolVersion"],
        json!("2026-07-28")
    );
    assert_eq!(toggled_stdio["status"]["toolCount"], json!(2));

    // Clean teardown.
    let _ = wss_rpc(
        &mut rpc,
        6,
        "mcp.servers.delete",
        json!({ "serverId": http_id }),
    )
    .await;
    let _ = wss_rpc(
        &mut rpc,
        7,
        "mcp.servers.delete",
        json!({ "serverId": stdio_id }),
    )
    .await;
}

/// Wire `mcp.events.list` and `mcp.events.cancel` over WSS (§5.22.3).
#[tokio::test]
async fn mcp_events_list_and_cancel_over_wss() {
    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let ws_id = seed_workspace_only(&data_dir).await;
    let env: [(&str, &str); 1] = [("INTENTD_AUTH_TOKEN", TOKEN)];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon { child };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);
    let mut rpc = connect_ws(port, cfg).await;

    let listed = wss_rpc(&mut rpc, 1, "mcp.events.list", json!({})).await;
    assert_eq!(listed["subscriptions"], json!([]));

    let scoped = wss_rpc(
        &mut rpc,
        2,
        "mcp.events.list",
        json!({ "workspaceId": ws_id, "includeInactive": true }),
    )
    .await;
    assert_eq!(scoped["subscriptions"], json!([]));

    let missing = wss_rpc_expect_error(
        &mut rpc,
        3,
        "mcp.events.cancel",
        json!({ "subscriptionId": "mcpevt-missing" }),
    )
    .await;
    assert_eq!(missing["code"], json!(-32602));
    assert_eq!(missing["data"]["code"], json!("not-found"));
}

/// Wire `mcp.elicitation.list` and `mcp.elicitation.respond` over WSS (§5.22.4).
#[tokio::test]
async fn mcp_elicitation_list_and_respond_over_wss() {
    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let ws_id = seed_workspace_only(&data_dir).await;
    let env: [(&str, &str); 1] = [("INTENTD_AUTH_TOKEN", TOKEN)];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon { child };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);
    let mut rpc = connect_ws(port, cfg).await;

    let listed = wss_rpc(&mut rpc, 1, "mcp.elicitation.list", json!({})).await;
    assert_eq!(listed["elicitations"], json!([]));

    let scoped = wss_rpc(
        &mut rpc,
        2,
        "mcp.elicitation.list",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    assert_eq!(scoped["elicitations"], json!([]));

    let bad_action = wss_rpc_expect_error(
        &mut rpc,
        3,
        "mcp.elicitation.respond",
        json!({
            "workspaceId": ws_id,
            "requestId": "req-missing",
            "action": "invalid",
        }),
    )
    .await;
    assert_eq!(bad_action["code"], json!(-32602));

    let missing = wss_rpc_expect_error(
        &mut rpc,
        4,
        "mcp.elicitation.respond",
        json!({
            "workspaceId": ws_id,
            "requestId": "req-missing",
            "action": "cancel",
        }),
    )
    .await;
    assert_eq!(missing["code"], json!(-32602));
    assert_eq!(missing["data"]["code"], json!("not-found"));
}
