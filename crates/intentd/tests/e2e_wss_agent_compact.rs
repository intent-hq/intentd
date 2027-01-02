//! WSS e2e for `agent.compact` (PROTOCOL §5.5 "Resume cost: context usage,
//! compaction and hand-off", intent-hq/intent#10787).
//!
//! A mock agent advertises a `compact` command (`available_commands_update`)
//! and reports its context size (`usage_update`). `agent.compact` with a
//! `thenMessage` must, for every audited adapter shape:
//! - send a **bare** `/compact` prompt (no harness envelope, even for a
//!   specialist agent whose ordinary turns carry a Role Reminder);
//! - persist no user row for it, no assistant row, and emit no `agent:idle`
//!   or `agent:failed` for it (not a completion);
//! - record one `context_compaction` notice row, rewritten in place with the
//!   terminal status (and `usedAfter` once a smaller size is reported);
//! - deliver `thenMessage` exactly once, after the compaction, also when the
//!   compaction fails.
//!
//! Adapter shapes (provider audit): claude-code reports a "Compact
//! conversation" tool call with a random id (completed or failed) and a
//! `usage_update` in the turn; pi ends with "Compaction completed." and
//! reports no size until the next turn; antigravity just ends the turn and
//! reports the size right after the prompt response.
//!
//! Gated on `node` + the mock script; skips cleanly otherwise.

#![cfg(unix)]

use crate::common;

use intentd_test_support::GuardedChild;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::Connection;
use tokio::net::{TcpStream, UnixStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

const TOKEN: &str = "c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0";
pub(crate) const WARMUP: &str = "warmup turn: read the repository";
pub(crate) const THEN: &str = "then-message after compaction: amber-otter-10787";
pub(crate) const USED_BEFORE: u64 = 300_000;
pub(crate) const USED_AFTER: u64 = 8_122;
const THEN_USED: u64 = 9_500;

pub(crate) type Ws = WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>;

pub(crate) struct Daemon {
    pub(crate) child: GuardedChild,
    data_dir: tempfile::TempDir,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill_tree();
        let log_path = self.data_dir.path().join("daemon.log");
        if let Ok(log) = std::fs::read_to_string(&log_path) {
            eprintln!("=== DAEMON LOG ===\n{log}\n=== END LOG ===");
        }
    }
}

fn spawn_serve(data_dir: &Path, env: &[(String, String)]) -> GuardedChild {
    // Appended, so a restarted daemon's log follows the first one's.
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(data_dir.join("daemon.log"))
        .expect("open daemon log");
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
            // timing-guard: poll interval
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .is_ok()
}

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

async fn connect_ws(port: u16, cfg: Arc<ClientConfig>) -> Ws {
    let url = format!("wss://localhost:{port}/ws?token={TOKEN}");
    common::wss_connect_with_retry(port, cfg, &url).await
}

/// One JSON-RPC call; returns the whole response frame (`result` or `error`).
async fn rpc_frame(ws: &mut Ws, id: i64, method: &str, params: Value) -> Value {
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

pub(crate) async fn wss_rpc(ws: &mut Ws, id: i64, method: &str, params: Value) -> Value {
    let frame = rpc_frame(ws, id, method, params).await;
    assert!(
        frame.get("error").is_none(),
        "rpc {method} errored: {frame}"
    );
    frame["result"].clone()
}

/// The next `events.event` payload for `agent` (bounded).
async fn next_agent_event(ws: &mut Ws, agent: &str) -> Value {
    loop {
        let next = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(60)),
            ws.next(),
        )
        .await
        .expect("wss event timed out");
        match next {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                if v["method"] == "events.event" && v["params"]["event"]["data"]["agentId"] == agent
                {
                    return v["params"]["event"].clone();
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
    Some(script)
}

async fn seed_workspace_only(data_dir: &Path) -> String {
    use intent_core::{now_iso, Workspace, WorkspaceId};
    let store = intent_store::Store::open(&data_dir.join("intentd.db"))
        .await
        .expect("open store");
    let id = WorkspaceId::new();
    let ts = now_iso();
    store
        .insert_workspace(&Workspace {
            id: id.clone(),
            title: "WSS-COMPACT-E2E".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts,
            ..Default::default()
        })
        .await
        .expect("insert ws");
    id.0
}

/// One persisted transcript row.
#[derive(Debug)]
pub(crate) struct Row {
    id: String,
    role: String,
    content: Value,
    pub(crate) metadata: Value,
}

pub(crate) async fn transcript(data_dir: &Path, agent: &str) -> Vec<Row> {
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(data_dir.join("intentd.db"))
        .read_only(true);
    let mut connection = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    let rows: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
        "SELECT id, role, content, metadata FROM agent_message WHERE agent_id = ? ORDER BY seq",
    )
    .bind(agent)
    .fetch_all(&mut connection)
    .await
    .unwrap();
    connection.close().await.unwrap();
    rows.into_iter()
        .map(|(id, role, content, metadata)| Row {
            id,
            role,
            content: serde_json::from_str(&content).unwrap_or(Value::Null),
            metadata: metadata
                .and_then(|m| serde_json::from_str(&m).ok())
                .unwrap_or(Value::Null),
        })
        .collect()
}

pub(crate) fn prompts(log: &Path) -> Vec<Value> {
    std::fs::read_to_string(log)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// The adapter's commands, `compact` included (claude-agent-acp shape).
pub(crate) fn commands() -> Value {
    json!([
        { "name": "compact", "description": "Clear conversation history but keep a summary in context" },
        { "name": "review", "description": "Review a pull request" }
    ])
}

/// A behavior whose warmup turn reports `USED_BEFORE`, whose then-message
/// turn reports `THEN_USED`, and whose `/compact` turn follows `compact`.
fn behavior(compact: Value, advertise: bool) -> Value {
    let mut compact = compact;
    compact["ifPromptContains"] = json!("/compact");
    let mut behavior = json!({
        "response": "plain turn",
        "rules": [
            compact,
            {
                "ifPromptContains": WARMUP,
                "response": "warmed up",
                "rawUpdates": [{ "sessionUpdate": "usage_update", "used": USED_BEFORE, "size": 1_000_000 }],
            },
            {
                "ifPromptContains": THEN,
                "response": "then turn answered",
                "rawUpdates": [{ "sessionUpdate": "usage_update", "used": THEN_USED, "size": 1_000_000 }],
            },
        ],
    });
    if advertise {
        behavior["availableCommands"] = commands();
    }
    behavior
}

fn claude_tool_call(status: &str) -> Value {
    // claude-agent-acp mints a random id; only the title identifies it.
    let id = format!("toolu_{}", uuid::Uuid::new_v4().simple());
    json!({
        "omitResponse": true,
        "rawUpdates": [
            { "sessionUpdate": "tool_call", "toolCallId": id, "kind": "think",
              "title": "Compact conversation", "status": "in_progress" },
            { "sessionUpdate": "tool_call_update", "toolCallId": id, "status": status },
            { "sessionUpdate": "usage_update", "used": USED_AFTER, "size": 1_000_000 },
        ],
    })
}

pub(crate) struct Fixture {
    pub(crate) daemon: Daemon,
    pub(crate) data_dir: PathBuf,
    pub(crate) workspace: String,
    pub(crate) agent: String,
    pub(crate) rpc: Ws,
    sub: Ws,
    pub(crate) env: Vec<(String, String)>,
}

/// How [`Fixture::start_with`] sets up the daemon and the agent.
pub(crate) struct Setup<'a> {
    pub(crate) specialist: bool,
    /// The agent's model (`default` unless a test needs another cache
    /// lifetime).
    pub(crate) model: &'a str,
    /// Extra daemon environment.
    pub(crate) env: Vec<(String, String)>,
}

impl Default for Setup<'_> {
    fn default() -> Self {
        Self {
            specialist: false,
            model: "default",
            env: Vec::new(),
        }
    }
}

/// A socket subscribed to the workspace's `workspace:attention-changed`
/// events (the turn-end Unread mark is published there).
async fn attention_socket(data_dir: &Path, workspace: &str) -> Ws {
    let socket = data_dir.join("intentd.sock");
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().expect("port")).unwrap();
    let cfg = client_config(status["result"]["fingerprint"].as_str().expect("fp"));
    let mut ws = connect_ws(port, cfg).await;
    let subscribed = wss_rpc(
        &mut ws,
        1,
        "events.subscribe",
        json!({ "workspaceId": workspace, "eventTypes": ["workspace:attention-changed"] }),
    )
    .await;
    assert!(subscribed["subscriptionId"].is_string(), "{subscribed}");
    ws
}

/// The next `workspace:attention-changed` level on an [`attention_socket`].
async fn next_attention(ws: &mut Ws) -> Value {
    loop {
        let next = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(60)),
            ws.next(),
        )
        .await
        .expect("attention event timed out");
        match next {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                if v["method"] == "events.event"
                    && v["params"]["event"]["type"] == "workspace:attention-changed"
                {
                    return v["params"]["event"]["data"]["attention"].clone();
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

/// Connect the subscriber and RPC sockets of a daemon on `data_dir`.
async fn connect(data_dir: &Path, workspace: &str) -> (Ws, Ws) {
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().expect("port")).unwrap();
    let cfg = client_config(status["result"]["fingerprint"].as_str().expect("fp"));
    let mut sub = connect_ws(port, cfg.clone()).await;
    let subscribed = wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "workspaceId": workspace, "eventTypes": ["agent:*"] }),
    )
    .await;
    assert!(subscribed["subscriptionId"].is_string(), "{subscribed}");
    let rpc = connect_ws(port, cfg).await;
    (sub, rpc)
}

impl Fixture {
    async fn start(test: &str, behavior: &Value, specialist: bool) -> Option<Self> {
        Self::start_with(
            test,
            behavior,
            Setup {
                specialist,
                ..Setup::default()
            },
        )
        .await
    }

    pub(crate) async fn start_with(test: &str, behavior: &Value, setup: Setup<'_>) -> Option<Self> {
        let script = gate(test)?;
        let guard = common::test_tempdir_in("/tmp", "itd-wss-compact-");
        let data_dir = guard.path().to_path_buf();
        let workspace = seed_workspace_only(&data_dir).await;
        let behavior = behavior.to_string();
        let prompt_log = data_dir.join("prompts.jsonl");
        let prompt_log = prompt_log.to_string_lossy().into_owned();
        let session_log = data_dir
            .join("sessions.jsonl")
            .to_string_lossy()
            .into_owned();
        let mut env: Vec<(String, String)> = [
            ("MOCK_AGENT_SESSION_LOG", session_log.as_str()),
            ("INTENTD_AUTH_TOKEN", TOKEN),
            ("MOCK_AGENT_SCRIPT_PATH", script.as_str()),
            ("MOCK_AGENT_BEHAVIOR", behavior.as_str()),
            ("MOCK_AGENT_PROMPT_LOG", prompt_log.as_str()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        env.extend(setup.env);
        let child = spawn_serve(&data_dir, &env);
        let daemon = Daemon {
            child,
            data_dir: guard,
        };
        let (sub, mut rpc) = connect(&data_dir, &workspace).await;
        let mut create = json!({ "workspaceId": workspace, "name": "Compactor",
            "model": setup.model, "provider": "mock" });
        if setup.specialist {
            create["specialistId"] = json!("developer");
        }
        let created = wss_rpc(&mut rpc, 2, "agent.create", create).await;
        let agent = created["agent"]["id"]
            .as_str()
            .expect("agent id")
            .to_string();
        Some(Self {
            daemon,
            data_dir,
            workspace,
            agent,
            rpc,
            sub,
            env,
        })
    }

    /// Stop the daemon (no graceful shutdown) and start it again on the
    /// same data directory, reconnecting both sockets.
    pub(crate) async fn restart(&mut self) {
        let _ = self.daemon.child.kill_tree();
        let _ = std::fs::remove_file(self.data_dir.join("intentd.sock"));
        self.daemon.child = spawn_serve(&self.data_dir, &self.env);
        let (sub, rpc) = connect(&self.data_dir, &self.workspace).await;
        self.sub = sub;
        self.rpc = rpc;
    }

    /// Events for the agent until (and including) its next `agent:idle`.
    pub(crate) async fn until_idle(&mut self) -> Vec<Value> {
        let mut events = Vec::new();
        loop {
            let event = next_agent_event(&mut self.sub, &self.agent).await;
            let idle = event["type"] == "agent:idle";
            events.push(event);
            if idle {
                return events;
            }
        }
    }

    /// The agent row, once its slot is free (an `agent:idle` is published
    /// while the worker still holds it).
    pub(crate) async fn idle_row(&mut self) -> Value {
        let mut id = 1000;
        timeout(common::rpc_read_timeout(), async {
            loop {
                id += 1;
                let got = wss_rpc(
                    &mut self.rpc,
                    id,
                    "agent.get",
                    json!({ "workspaceId": self.workspace, "agentId": self.agent }),
                )
                .await;
                let row = if got.get("agent").is_some() {
                    got["agent"].clone()
                } else {
                    got
                };
                if row["turnInFlight"] != true {
                    return row;
                }
                // timing-guard: poll the row until the worker released its slot
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("agent becomes idle")
    }

    async fn warm_up(&mut self) -> Vec<Value> {
        let sent = wss_rpc(
            &mut self.rpc,
            3,
            "agent.sendMessage",
            json!({ "workspaceId": self.workspace, "agentId": self.agent, "content": WARMUP }),
        )
        .await;
        assert_eq!(sent["success"], true, "{sent}");
        self.until_idle().await
    }

    /// `agent.compact`, retried while the previous turn's worker still holds
    /// its slot: `agent.get` reports the turn settled a moment before the
    /// end-of-turn drain releases the slot, and a compaction needs it free.
    async fn compact(&mut self) -> Value {
        let mut id = 4000;
        timeout(common::rpc_read_timeout(), async {
            loop {
                id += 1;
                let frame = rpc_frame(
                    &mut self.rpc,
                    id,
                    "agent.compact",
                    json!({ "workspaceId": self.workspace, "agentId": self.agent,
                        "thenMessage": { "content": THEN } }),
                )
                .await;
                let busy = frame["error"]["data"]["code"] == "agent_busy";
                if !busy {
                    assert!(
                        frame.get("error").is_none(),
                        "rpc agent.compact errored: {frame}"
                    );
                    return frame["result"].clone();
                }
                // timing-guard: wait for the previous worker to release its slot
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("agent.compact accepted once the slot is free")
    }

    /// Wait for `/compact` to reach the provider, check a second compaction
    /// is refused as `agent_busy`, then `agent.stop`.
    /// Wait for the warm-up provider process to exit.
    async fn wait_provider_exit(&self) {
        let pid = self.sessions()[0]["pid"].as_i64().expect("provider pid");
        timeout(common::rpc_read_timeout(), async {
            loop {
                let alive = std::process::Command::new("kill")
                    .args(["-0", &pid.to_string()])
                    .stderr(Stdio::null())
                    .status()
                    .is_ok_and(|s| s.success());
                if !alive {
                    return;
                }
                // timing-guard: poll until the mock process has exited
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the provider process exits after the warm-up");
    }

    async fn stop_parked_compaction(&mut self) {
        timeout(common::rpc_read_timeout(), async {
            while !self.prompts().iter().any(|p| p["text"] == "/compact") {
                // timing-guard: poll the prompt log until the turn is parked
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("/compact reaches the provider");
        let busy = rpc_frame(
            &mut self.rpc,
            6,
            "agent.compact",
            json!({ "workspaceId": self.workspace, "agentId": self.agent }),
        )
        .await;
        assert_eq!(busy["error"]["code"], -32602, "{busy}");
        assert_eq!(busy["error"]["data"]["code"], "agent_busy", "{busy}");
        let stopped = wss_rpc(
            &mut self.rpc,
            7,
            "agent.stop",
            json!({ "workspaceId": self.workspace, "agentId": self.agent }),
        )
        .await;
        assert_eq!(stopped["success"], true, "{stopped}");
    }

    /// The mock's `session/new` / `session/load` calls, in order.
    pub(crate) fn sessions(&self) -> Vec<Value> {
        prompts(&self.data_dir.join("sessions.jsonl"))
    }

    /// `agent.compact` with no `thenMessage`.
    async fn compact_alone(&mut self) -> Value {
        wss_rpc(
            &mut self.rpc,
            40,
            "agent.compact",
            json!({ "workspaceId": self.workspace, "agentId": self.agent }),
        )
        .await
    }

    /// Every event for the agent within `window`.
    async fn agent_events_for(&mut self, window: Duration) -> Vec<Value> {
        let mut events = Vec::new();
        let deadline = tokio::time::Instant::now() + window;
        while let Ok(event) =
            tokio::time::timeout_at(deadline, next_agent_event(&mut self.sub, &self.agent)).await
        {
            events.push(event);
        }
        events
    }

    /// Poll until `watcher` owns exactly `expected` completion watches on
    /// this agent (`agent.getSubscriptions`).
    async fn await_watch_count(&mut self, watcher: &str, expected: usize) {
        let mut id = 5000;
        let mut last = 0;
        let reached = timeout(common::rpc_read_timeout(), async {
            loop {
                id += 1;
                let subs = wss_rpc(
                    &mut self.rpc,
                    id,
                    "agent.getSubscriptions",
                    json!({ "workspaceId": self.workspace, "agentId": watcher }),
                )
                .await;
                last = subs["subscriptions"]
                    .as_array()
                    .expect("subscriptions array")
                    .iter()
                    .filter(|s| s["actorIds"] == json!([self.agent]))
                    .count();
                if last == expected {
                    return;
                }
                // timing-guard: poll until the watcher's tool call registered
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        assert!(
            reached.is_ok(),
            "watch count never reached {expected} (last {last})"
        );
    }

    pub(crate) fn prompts(&self) -> Vec<Value> {
        prompts(&self.data_dir.join("prompts.jsonl"))
    }
}

/// What a compaction run left behind.
struct Run {
    fixture: Fixture,
    /// Events from the `agent.compact` call to the then-message turn's idle.
    events: Vec<Value>,
    rows: Vec<Row>,
}

/// Warm up, compact with a then-message, and collect until the
/// then-message turn goes idle. Common assertions for every shape.
async fn compact_then_send(test: &str, compact: Value, specialist: bool) -> Option<Run> {
    compact_then_send_with(test, compact, specialist, Mode::Plain).await
}

/// How [`compact_then_send_with`] drives the compaction.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Plain,
    /// `agent.stop` once `/compact` reached the provider (a second
    /// `agent.compact` meanwhile is `agent_busy`).
    Stop,
    /// The provider process exits after the warm-up turn, so the compaction
    /// starts a new one first.
    NotLive,
}

async fn compact_then_send_with(
    test: &str,
    compact: Value,
    specialist: bool,
    mode: Mode,
) -> Option<Run> {
    let mut behavior = behavior(compact, true);
    if mode == Mode::NotLive {
        behavior["rules"][1]["exitAfterResult"] = json!(true);
    }
    let mut fixture = Fixture::start(test, &behavior, specialist).await?;
    let warm = fixture.warm_up().await;
    // The context size and the compact command reach clients on
    // `agent:updated`, with no polling.
    assert!(
        warm.iter().any(|e| e["type"] == "agent:updated"
            && e["data"]["contextUsage"]["used"] == USED_BEFORE
            && e["data"]["contextUsage"]["cacheExpiresAt"].is_string()),
        "contextUsage pushed on agent:updated: {warm:#?}"
    );
    assert!(
        warm.iter()
            .any(|e| e["type"] == "agent:updated" && e["data"]["compactable"] == true),
        "compactable pushed on agent:updated: {warm:#?}"
    );
    let row = fixture.idle_row().await;
    assert_eq!(
        row["compactable"], true,
        "compact command advertised: {row}"
    );
    assert_eq!(row["contextUsage"]["used"], USED_BEFORE, "{row}");

    if mode == Mode::NotLive {
        fixture.wait_provider_exit().await;
    }
    let started = fixture.compact().await;
    assert_eq!(started["success"], true, "{started}");
    let compaction_id = started["compactionId"]
        .as_str()
        .expect("compactionId")
        .to_string();
    if mode == Mode::Stop {
        fixture.stop_parked_compaction().await;
    }
    let events = fixture.until_idle().await;
    let _ = fixture.idle_row().await;
    let rows = transcript(&fixture.data_dir, &fixture.agent).await;

    // Not a completion: the only idle is the then-message turn's, and no
    // turn failed.
    let idles = events.iter().filter(|e| e["type"] == "agent:idle").count();
    assert_eq!(idles, 1, "one idle (the then-message turn): {events:#?}");
    assert!(
        !events.iter().any(|e| e["type"] == "agent:failed"),
        "a compaction never emits agent:failed: {events:#?}"
    );

    // The provider got a bare `/compact`, then the then-message, in order.
    let prompts = fixture.prompts();
    let compact_at = prompts
        .iter()
        .position(|p| p["text"].as_str().is_some_and(|t| t.contains("/compact")))
        .expect("a /compact prompt");
    assert_eq!(
        prompts[compact_at]["text"], "/compact",
        "bare: {:#?}",
        prompts[compact_at]
    );
    assert_eq!(
        prompts[compact_at]["blocks"].as_array().map(Vec::len),
        Some(1)
    );
    let then_prompts: Vec<usize> = prompts
        .iter()
        .enumerate()
        .filter(|(_, p)| p["text"].as_str().is_some_and(|t| t.contains(THEN)))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(
        then_prompts.len(),
        1,
        "then-message prompted once: {prompts:#?}"
    );
    assert!(then_prompts[0] > compact_at, "then-message after /compact");

    // Transcript: one notice row with this compaction's id, no row for the
    // compaction prompt or its output, and the then-message once, after it.
    let notices: Vec<usize> = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| r.role == "system" && r.metadata["type"] == "context_compaction")
        .map(|(i, _)| i)
        .collect();
    assert_eq!(notices.len(), 1, "one notice row: {rows:#?}");
    let notice = &rows[notices[0]];
    assert_eq!(notice.metadata["compactionId"], compaction_id.as_str());
    assert_eq!(notice.metadata["trigger"], "user");
    assert_eq!(notice.metadata["usedBefore"], USED_BEFORE);
    assert!(
        !rows
            .iter()
            .any(|r| r.role == "user" && r.content.to_string().contains("/compact")),
        "no user row for /compact: {rows:#?}"
    );
    let then_rows: Vec<usize> = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| r.role == "user" && r.content.to_string().contains(THEN))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(then_rows.len(), 1, "then-message persisted once: {rows:#?}");
    assert!(then_rows[0] > notices[0], "then-message after the notice");
    assert_eq!(
        rows.iter().filter(|r| r.role == "assistant").count(),
        2,
        "assistant rows: warmup and then-message only: {rows:#?}"
    );
    // The notice reached clients when written and again when settled, under
    // the same id, before the then-message row.
    let notice_events: Vec<usize> = events
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            e["type"] == "agent:message" && e["data"]["messageId"] == notice.id.as_str()
        })
        .map(|(i, _)| i)
        .collect();
    assert!(
        notice_events.len() >= 2,
        "written + settled notice events: {events:#?}"
    );
    let then_event = events
        .iter()
        .position(|e| {
            e["type"] == "agent:message" && e["data"]["messageId"] == rows[then_rows[0]].id.as_str()
        })
        .expect("then-message agent:message");
    assert!(
        notice_events[1] < then_event,
        "settled before the then-message is delivered"
    );
    Some(Run {
        fixture,
        events,
        rows,
    })
}

fn notice(run: &Run) -> &Value {
    &run.rows
        .iter()
        .find(|r| r.metadata["type"] == "context_compaction")
        .expect("notice")
        .metadata
}

/// claude-code: the "Compact conversation" tool call completes and a smaller
/// `usage_update` arrives inside the turn.
#[tokio::test]
async fn claude_code_compaction_completes_then_sends_once() {
    let Some(run) = compact_then_send(
        "compact claude-code completed",
        claude_tool_call("completed"),
        false,
    )
    .await
    else {
        return;
    };
    let notice = notice(&run);
    assert_eq!(notice["status"], "completed", "{notice}");
    assert_eq!(notice["usedAfter"], USED_AFTER, "{notice}");
    let row = run
        .rows
        .iter()
        .find(|r| r.metadata["type"] == "context_compaction")
        .unwrap();
    assert_eq!(row.content[0]["text"], "Context compacted.");
}

/// claude-code: a failed "Compact conversation" tool call fails the
/// compaction, and the then-message is still delivered exactly once.
#[tokio::test]
async fn claude_code_failed_compaction_still_sends_once() {
    let Some(run) = compact_then_send(
        "compact claude-code failed",
        claude_tool_call("failed"),
        false,
    )
    .await
    else {
        return;
    };
    let notice = notice(&run);
    assert_eq!(notice["status"], "failed", "{notice}");
    let row = run
        .rows
        .iter()
        .find(|r| r.metadata["type"] == "context_compaction")
        .unwrap();
    assert_eq!(row.content[0]["text"], "Compaction failed.");
}

/// A prompt error fails the compaction without parking the agent in Error,
/// and the then-message is still delivered exactly once.
#[tokio::test]
async fn prompt_error_fails_compaction_and_still_sends_once() {
    let compact = json!({
        "rpcErrorAfterUpdates": { "code": -32603, "message": "Internal error",
            "data": { "details": "compaction failed: conversation too short" } },
    });
    let Some(mut run) = compact_then_send("compact prompt error", compact, false).await else {
        return;
    };
    assert_eq!(notice(&run)["status"], "failed");
    let row = run.fixture.idle_row().await;
    assert_ne!(
        row["status"], "error",
        "the compaction never parks the agent: {row}"
    );
}

/// pi: the turn ends with "Compaction completed." and no size; the smaller
/// size arrives with the next turn and fills `usedAfter`.
#[tokio::test]
async fn pi_compaction_completes_then_sends_once() {
    let compact = json!({ "response": "Compaction completed." });
    let Some(run) = compact_then_send("compact pi", compact, false).await else {
        return;
    };
    let notice = notice(&run);
    assert_eq!(notice["status"], "completed", "{notice}");
    assert_eq!(
        notice["usedAfter"], THEN_USED,
        "first size after the compaction: {notice}"
    );
    assert!(
        !run.rows
            .iter()
            .any(|r| r.content.to_string().contains("Compaction completed.")),
        "the compaction turn's output is not persisted"
    );
}

/// antigravity: the turn just ends; the size arrives right after the prompt
/// response.
#[tokio::test]
async fn antigravity_compaction_completes_then_sends_once() {
    let compact = json!({
        "omitResponse": true,
        "usageAfterResult": { "used": USED_AFTER, "size": 1_000_000 },
    });
    let Some(run) = compact_then_send("compact antigravity", compact, false).await else {
        return;
    };
    let notice = notice(&run);
    assert_eq!(notice["status"], "completed", "{notice}");
    assert_eq!(notice["usedAfter"], USED_AFTER, "{notice}");
}

/// A specialist agent's turns carry a Role Reminder; its `/compact` does not.
#[tokio::test]
async fn specialist_agent_gets_a_bare_compact() {
    let Some(run) =
        compact_then_send("compact specialist", claude_tool_call("completed"), true).await
    else {
        return;
    };
    let prompts = run.fixture.prompts();
    let warm = prompts
        .iter()
        .find(|p| p["text"].as_str().is_some_and(|t| t.contains(WARMUP)))
        .expect("warmup prompt");
    assert!(
        warm["text"].as_str().unwrap().contains("[Role Reminder:"),
        "a specialist's ordinary turn carries the reminder: {warm}"
    );
    let then = prompts
        .iter()
        .find(|p| p["text"].as_str().is_some_and(|t| t.contains(THEN)))
        .expect("then prompt");
    assert!(then["text"].as_str().unwrap().contains("[Role Reminder:"));
    assert!(prompts.iter().any(|p| p["text"] == "/compact"));
    let _ = &run.events;
}

/// A compaction with no `thenMessage` is not a completion: the agent shows as
/// working and then idle through `agent:status-changed` and stream activity,
/// but no `agent:idle` is emitted and a completion watch on it stays armed,
/// with no wake turn for the watcher.
#[tokio::test]
async fn compaction_without_a_then_message_wakes_no_completion_watch() {
    const DO_WATCH: &str = "COMPACT_DO_WATCH";
    let watch_js = r"
        const agents = await ws.agent.list();
        const t = agents.find(a => a.name === 'Compactor');
        const r = await ws.agent.watch(t.id);
        return 'watched=' + r.ok;
    ";
    // The `/compact` turn holds until the watch is armed: a watch on an
    // already-idle agent is refused.
    let release_dir = common::test_tempdir_in("/tmp", "itd-compact-release-");
    let release = release_dir.path().join("release");
    let mut compact = claude_tool_call("completed");
    compact["releaseFile"] = json!(release.to_string_lossy());
    let mut behavior = behavior(compact, true);
    let rules = behavior["rules"].as_array_mut().expect("rules");
    rules.insert(
        0,
        json!({ "ifPromptContains": "[WORKSPACE EVENTS]", "response": "watcher woke" }),
    );
    rules.insert(
        1,
        json!({
            "ifPromptContains": DO_WATCH,
            "toolCall": {
                "name": "workspace_api",
                "arguments": { "code": watch_js, "summary": "watch the compactor" }
            },
            "response": "watch registered",
        }),
    );
    let Some(mut fixture) = Fixture::start("compact no watch wake", &behavior, false).await else {
        return;
    };
    fixture.warm_up().await;
    let _ = fixture.idle_row().await;
    // Let the warm-up's `agent:idle` reach the completion pipeline before the
    // compaction claims the slot. Processed while the compaction holds it,
    // that idle is deferred as busy and replayed when the compaction ends
    // (the existing post-turn redelivery) — a genuine completion of the
    // warm-up turn, not of the compaction. Real resume-cost compactions run
    // minutes after the last idle.
    // timing-guard: no wire signal marks the warm-up idle as delivered
    tokio::time::sleep(Duration::from_secs(1)).await;
    let started = fixture.compact_alone().await;
    assert_eq!(started["success"], true, "{started}");
    assert!(started.get("thenMessageId").is_none(), "{started}");
    timeout(common::rpc_read_timeout(), async {
        while !fixture.prompts().iter().any(|p| p["text"] == "/compact") {
            // timing-guard: poll the prompt log until the compaction is held
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("/compact reaches the provider");

    // A peer agent watches the compactor while it compacts.
    let created = wss_rpc(
        &mut fixture.rpc,
        20,
        "agent.create",
        json!({ "workspaceId": fixture.workspace, "name": "Watcher",
            "model": "default", "provider": "mock" }),
    )
    .await;
    let watcher = created["agent"]["id"]
        .as_str()
        .expect("watcher id")
        .to_string();
    let sent = wss_rpc(
        &mut fixture.rpc,
        21,
        "agent.sendMessage",
        json!({ "workspaceId": fixture.workspace, "agentId": watcher, "content": DO_WATCH }),
    )
    .await;
    assert_eq!(sent["success"], true, "{sent}");
    fixture.await_watch_count(&watcher, 1).await;
    std::fs::write(&release, "go").expect("release the compaction");

    // Busy-state events, then the settled notice; no `agent:idle`.
    let mut events = Vec::new();
    loop {
        let event = next_agent_event(&mut fixture.sub, &fixture.agent).await;
        let settled = event["type"] == "agent:status-changed" && event["data"]["status"] == "idle";
        events.push(event);
        if settled {
            break;
        }
    }
    // timing-guard: a late idle would follow the status change closely
    events.extend(fixture.agent_events_for(Duration::from_secs(2)).await);
    // The busy-state events every turn emits (status, stream activity).
    assert!(
        events
            .iter()
            .any(|e| e["type"] == "agent:status-changed" && e["data"]["status"] == "active"),
        "shown as working: {events:#?}"
    );
    assert!(
        events.iter().any(|e| e["type"] == "agent:stream:activity"),
        "stream activity for the compaction turn: {events:#?}"
    );
    assert!(
        !events.iter().any(|e| e["type"] == "agent:idle"),
        "a compaction is not a completion: {events:#?}"
    );
    let rows = transcript(&fixture.data_dir, &fixture.agent).await;
    let notice = rows
        .iter()
        .find(|r| r.metadata["type"] == "context_compaction")
        .expect("notice row");
    assert_eq!(notice.metadata["status"], "completed", "{rows:#?}");

    // The watch is still armed and the watcher never woke.
    let _ = fixture.idle_row().await;
    fixture.await_watch_count(&watcher, 1).await;
    assert!(
        !fixture.prompts().iter().any(|p| p["text"]
            .as_str()
            .is_some_and(|t| t.contains("[WORKSPACE EVENTS]"))),
        "no completion wake for the watcher: {:#?}",
        fixture.prompts()
    );
}

/// `agent.stop` during a compaction cancels it (`status: "cancelled"`), and
/// the then-message is still delivered right after, exactly once, with no
/// interrupted assistant row.
#[tokio::test]
async fn stop_cancels_compaction_and_still_sends_once() {
    let compact = json!({
        "rawUpdates": [{
            "sessionUpdate": "tool_call",
            "toolCallId": format!("toolu_{}", uuid::Uuid::new_v4().simple()),
            "title": "Compact conversation",
            "kind": "other",
            "status": "in_progress",
        }],
        "parkUntilCancel": true,
    });
    let Some(run) = compact_then_send_with("compact stop", compact, false, Mode::Stop).await else {
        return;
    };
    let notice = notice(&run);
    assert_eq!(notice["status"], "cancelled", "{notice}");
    let row = run
        .rows
        .iter()
        .find(|r| r.metadata["type"] == "context_compaction")
        .unwrap();
    assert_eq!(row.content[0]["text"], "Compaction cancelled.");
}

/// An agent whose provider process is gone: `agent.compact` starts a new
/// session first, like any turn, then runs the bare `/compact`.
#[tokio::test]
async fn compact_starts_the_provider_when_not_live() {
    let Some(run) = compact_then_send_with(
        "compact not live",
        claude_tool_call("completed"),
        false,
        Mode::NotLive,
    )
    .await
    else {
        return;
    };
    assert_eq!(notice(&run)["status"], "completed");
    let sessions = run.fixture.sessions();
    assert!(
        sessions.len() >= 2,
        "a second provider session: {sessions:#?}"
    );
    assert_ne!(
        sessions[0]["pid"], sessions[1]["pid"],
        "a new process: {sessions:#?}"
    );
}

/// No advertised compact command: `agent.compact` is refused before
/// anything happens.
#[tokio::test]
async fn compact_is_refused_without_a_compact_command() {
    let Some(mut fixture) = Fixture::start(
        "compact refused",
        &behavior(claude_tool_call("completed"), false),
        false,
    )
    .await
    else {
        return;
    };
    fixture.warm_up().await;
    let _ = fixture.idle_row().await;
    let frame = rpc_frame(
        &mut fixture.rpc,
        5,
        "agent.compact",
        json!({ "workspaceId": fixture.workspace, "agentId": fixture.agent,
            "thenMessage": { "content": THEN } }),
    )
    .await;
    assert_eq!(frame["error"]["code"], -32602, "{frame}");
    assert_eq!(
        frame["error"]["data"]["code"], "no_compact_command",
        "{frame}"
    );
    let rows = transcript(&fixture.data_dir, &fixture.agent).await;
    assert!(!rows.iter().any(|r| r.content.to_string().contains(THEN)));
    assert!(!fixture.prompts().iter().any(|p| p["text"] == "/compact"));
    let _ = &fixture.daemon;
}

/// Seconds after the warm-up's usage report that put the scheduler's clock
/// inside the 60-minute cache's last five minutes (minute 57).
const IN_WINDOW_OFFSET_SECS: &str = "3420";

/// Daemon environment for the auto-compaction scheduler: a 100 ms sweep and
/// an injected clock read from `offset_file` (absent = the wall clock).
fn auto_compact_env(offset_file: &Path) -> Vec<(String, String)> {
    vec![
        (
            "INTENTD_AUTO_COMPACT_TICK_MS".to_string(),
            "100".to_string(),
        ),
        (
            "INTENTD_AUTO_COMPACT_CLOCK_OFFSET_FILE".to_string(),
            offset_file.to_string_lossy().into_owned(),
        ),
    ]
}

impl Fixture {
    /// `agents.autoCompactEnabled` on, with the lowest threshold.
    async fn enable_auto_compact(&mut self) {
        let updated = wss_rpc(
            &mut self.rpc,
            30,
            "settings.update",
            json!({ "changes": [
                { "path": "agents.autoCompactEnabled", "value": true },
                { "path": "agents.autoCompactThresholdTokens", "value": 10_000 },
            ] }),
        )
        .await;
        assert!(updated.is_object(), "{updated}");
    }

    /// Wait until the provider received `count` `/compact` prompts.
    async fn await_compact_prompts(&self, count: usize) {
        let reached = timeout(common::rpc_read_timeout(), async {
            loop {
                let seen = self
                    .prompts()
                    .iter()
                    .filter(|p| p["text"] == "/compact")
                    .count();
                if seen >= count {
                    return;
                }
                // timing-guard: poll the prompt log for the scheduler's turn
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(
            reached.is_ok(),
            "{count} /compact prompt(s) expected: {:#?}",
            self.prompts()
        );
    }
}

/// Auto-compaction never revives a parked workspace: once the workspace is
/// archived, the scheduler leaves its large idle agent alone through the
/// whole window, and the workspace stays archived.
#[tokio::test]
async fn auto_compaction_skips_an_archived_workspace() {
    let scratch = common::test_tempdir_in("/tmp", "itd-auto-compact-archived-");
    let offset_file = scratch.path().join("clock-offset");
    let setup = Setup {
        model: intent_providers::MOCK_LONG_CACHE_MODEL,
        env: auto_compact_env(&offset_file),
        ..Setup::default()
    };
    let Some(mut fixture) = Fixture::start_with(
        "auto compaction archived",
        &behavior(claude_tool_call("completed"), true),
        setup,
    )
    .await
    else {
        return;
    };
    fixture.enable_auto_compact().await;
    fixture.warm_up().await;
    let row = fixture.idle_row().await;
    assert_eq!(row["compactable"], true, "{row}");
    let workspace = fixture.workspace.clone();
    let archived = wss_rpc(
        &mut fixture.rpc,
        70,
        "workspace.archive",
        json!({ "workspaceId": workspace }),
    )
    .await;
    assert_eq!(archived["workspace"]["archived"], true, "{archived}");

    std::fs::write(&offset_file, IN_WINDOW_OFFSET_SECS).expect("move the clock");
    // Twenty sweeps inside the window.
    // timing-guard: proving an absence needs a bounded wait
    let _ = fixture.agent_events_for(Duration::from_secs(2)).await;
    assert!(
        !fixture.prompts().iter().any(|p| p["text"] == "/compact"),
        "no compaction in an archived workspace: {:#?}",
        fixture.prompts()
    );
    let got = wss_rpc(
        &mut fixture.rpc,
        71,
        "workspace.get",
        json!({ "workspaceId": workspace }),
    )
    .await;
    assert_eq!(got["workspace"]["archived"], true, "still archived: {got}");
}

/// A compaction-only turn gives the user nothing new to read (PROTOCOL §5.5:
/// "no unread mark"): after the warm-up's turn-end Unread mark is raised and
/// dismissed, a compaction with no `thenMessage` publishes no new Unread
/// mark. Auto-compaction ends through the same worker exit.
#[tokio::test]
async fn compaction_alone_raises_no_unread_mark() {
    let Some(mut fixture) = Fixture::start(
        "compact no unread",
        &behavior(claude_tool_call("completed"), true),
        false,
    )
    .await
    else {
        return;
    };
    let workspace = fixture.workspace.clone();
    let mut marks = attention_socket(&fixture.data_dir, &workspace).await;
    fixture.warm_up().await;
    // The warm-up's worker raises its mark just after it releases the slot.
    assert_eq!(
        next_attention(&mut marks).await,
        "unread",
        "the warm-up raised it"
    );
    let dismissed = wss_rpc(
        &mut fixture.rpc,
        61,
        "workspace.dismissAttention",
        json!({ "workspaceId": workspace }),
    )
    .await;
    assert_eq!(dismissed["workspace"]["attention"], "none", "{dismissed}");
    assert_eq!(next_attention(&mut marks).await, "none", "dismissed");

    let started = fixture.compact_alone().await;
    assert_eq!(started["success"], true, "{started}");
    timeout(common::rpc_read_timeout(), async {
        loop {
            let rows = transcript(&fixture.data_dir, &fixture.agent).await;
            if rows.iter().any(|r| {
                r.metadata["type"] == "context_compaction" && r.metadata["status"] == "completed"
            }) {
                return;
            }
            // timing-guard: poll the transcript until the notice settles
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the compaction completes");
    let _ = fixture.idle_row().await;
    // The worker raises the turn-end mark right after it releases the slot.
    // timing-guard: proving an absence needs a bounded wait
    let deadline =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(2));
    while let Ok(level) = tokio::time::timeout_at(deadline, next_attention(&mut marks)).await {
        assert_ne!(level, "unread", "a compaction raises no unread mark");
    }
}

/// Idle auto-compaction (PROTOCOL §5.5 "Auto-compaction"): once the
/// injected clock reaches the last five minutes of the agent's 60-minute
/// cache, the scheduler runs a bare `/compact` turn with `trigger: "auto"`.
/// Like `agent.compact` it is not a completion: no `agent:idle`, and a
/// completion watch armed meanwhile stays armed with no wake. With no new
/// turn, later sweeps leave the agent alone even though its usage report
/// (so its window) did not move: at most once per idle period.
#[tokio::test]
async fn auto_compaction_before_cache_expiry_is_not_a_completion_and_runs_once() {
    const DO_WATCH: &str = "AUTO_COMPACT_DO_WATCH";
    let watch_js = r"
        const agents = await ws.agent.list();
        const t = agents.find(a => a.name === 'Compactor');
        const r = await ws.agent.watch(t.id);
        return 'watched=' + r.ok;
    ";
    let scratch = common::test_tempdir_in("/tmp", "itd-auto-compact-");
    let release = scratch.path().join("release");
    let offset_file = scratch.path().join("clock-offset");
    // No smaller usage report: the agent stays over the threshold and in
    // its window after the compaction.
    let id = format!("toolu_{}", uuid::Uuid::new_v4().simple());
    let compact = json!({
        "omitResponse": true,
        "releaseFile": release.to_string_lossy(),
        "rawUpdates": [
            { "sessionUpdate": "tool_call", "toolCallId": id, "kind": "think",
              "title": "Compact conversation", "status": "in_progress" },
            { "sessionUpdate": "tool_call_update", "toolCallId": id, "status": "completed" },
        ],
    });
    let mut behavior = behavior(compact, true);
    let rules = behavior["rules"].as_array_mut().expect("rules");
    rules.insert(
        0,
        json!({ "ifPromptContains": "[WORKSPACE EVENTS]", "response": "watcher woke" }),
    );
    rules.insert(
        1,
        json!({
            "ifPromptContains": DO_WATCH,
            "toolCall": {
                "name": "workspace_api",
                "arguments": { "code": watch_js, "summary": "watch the compactor" }
            },
            "response": "watch registered",
        }),
    );
    let setup = Setup {
        model: intent_providers::MOCK_LONG_CACHE_MODEL,
        env: auto_compact_env(&offset_file),
        ..Setup::default()
    };
    let Some(mut fixture) = Fixture::start_with("auto compaction", &behavior, setup).await else {
        return;
    };
    fixture.enable_auto_compact().await;
    fixture.warm_up().await;
    let row = fixture.idle_row().await;
    assert_eq!(row["contextUsage"]["used"], USED_BEFORE, "{row}");
    assert_eq!(row["compactable"], true, "{row}");
    // Let the warm-up's `agent:idle` reach the completion pipeline first
    // (see `compaction_without_a_then_message_wakes_no_completion_watch`).
    // timing-guard: no wire signal marks the warm-up idle as delivered
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !fixture.prompts().iter().any(|p| p["text"] == "/compact"),
        "nothing compacts before the window: {:#?}",
        fixture.prompts()
    );

    std::fs::write(&offset_file, IN_WINDOW_OFFSET_SECS).expect("move the clock");
    fixture.await_compact_prompts(1).await;
    assert_eq!(
        fixture
            .prompts()
            .iter()
            .find(|p| p["text"] == "/compact")
            .expect("compact prompt")["text"],
        "/compact",
        "the auto compaction is bare"
    );

    // A peer agent watches the compactor while it compacts.
    let created = wss_rpc(
        &mut fixture.rpc,
        20,
        "agent.create",
        json!({ "workspaceId": fixture.workspace, "name": "Watcher",
            "model": "default", "provider": "mock" }),
    )
    .await;
    let watcher = created["agent"]["id"]
        .as_str()
        .expect("watcher id")
        .to_string();
    let sent = wss_rpc(
        &mut fixture.rpc,
        21,
        "agent.sendMessage",
        json!({ "workspaceId": fixture.workspace, "agentId": watcher, "content": DO_WATCH }),
    )
    .await;
    assert_eq!(sent["success"], true, "{sent}");
    fixture.await_watch_count(&watcher, 1).await;
    std::fs::write(&release, "go").expect("release the compaction");

    let mut events = Vec::new();
    loop {
        let event = next_agent_event(&mut fixture.sub, &fixture.agent).await;
        let settled = event["type"] == "agent:status-changed" && event["data"]["status"] == "idle";
        events.push(event);
        if settled {
            break;
        }
    }
    // Twenty more sweeps: a second compaction or a late idle would show.
    // timing-guard: proving an absence needs a bounded wait
    events.extend(fixture.agent_events_for(Duration::from_secs(2)).await);
    assert!(
        !events.iter().any(|e| e["type"] == "agent:idle"),
        "an auto compaction is not a completion: {events:#?}"
    );
    let rows = transcript(&fixture.data_dir, &fixture.agent).await;
    let notices: Vec<&Row> = rows
        .iter()
        .filter(|r| r.metadata["type"] == "context_compaction")
        .collect();
    assert_eq!(notices.len(), 1, "once per idle period: {rows:#?}");
    assert_eq!(notices[0].metadata["trigger"], "auto", "{rows:#?}");
    assert_eq!(notices[0].metadata["status"], "completed", "{rows:#?}");
    assert_eq!(notices[0].metadata["usedBefore"], USED_BEFORE, "{rows:#?}");
    assert_eq!(notices[0].role, "system");
    fixture.await_compact_prompts(1).await;
    assert_eq!(
        fixture
            .prompts()
            .iter()
            .filter(|p| p["text"] == "/compact")
            .count(),
        1,
        "once per idle period: {:#?}",
        fixture.prompts()
    );

    // The watch is still armed and the watcher never woke.
    let _ = fixture.idle_row().await;
    fixture.await_watch_count(&watcher, 1).await;
    assert!(
        !fixture.prompts().iter().any(|p| p["text"]
            .as_str()
            .is_some_and(|t| t.contains("[WORKSPACE EVENTS]"))),
        "no completion wake for the watcher: {:#?}",
        fixture.prompts()
    );
}

/// The scheduler runs after the startup hydration: an agent already in its
/// window when the daemon restarts is auto-compacted (its provider started
/// first), and a message sent during the compaction waits in the queue and
/// is delivered right after it, as one ordinary turn whose `agent:idle` is
/// the only one.
#[tokio::test]
async fn auto_compaction_after_restart_delivers_a_message_sent_meanwhile() {
    let scratch = common::test_tempdir_in("/tmp", "itd-auto-compact-restart-");
    let release = scratch.path().join("release");
    let offset_file = scratch.path().join("clock-offset");
    let mut compact = claude_tool_call("completed");
    compact["releaseFile"] = json!(release.to_string_lossy());
    let behavior = behavior(compact, true);
    let setup = Setup {
        model: intent_providers::MOCK_LONG_CACHE_MODEL,
        env: auto_compact_env(&offset_file),
        ..Setup::default()
    };
    let Some(mut fixture) =
        Fixture::start_with("auto compaction after restart", &behavior, setup).await
    else {
        return;
    };
    fixture.enable_auto_compact().await;
    fixture.warm_up().await;
    let _ = fixture.idle_row().await;

    std::fs::write(&offset_file, IN_WINDOW_OFFSET_SECS).expect("move the clock");
    fixture.restart().await;
    fixture.await_compact_prompts(1).await;
    assert_eq!(
        fixture.sessions().len(),
        2,
        "the provider was started again"
    );

    let sent = wss_rpc(
        &mut fixture.rpc,
        50,
        "agent.sendMessage",
        json!({ "workspaceId": fixture.workspace, "agentId": fixture.agent, "content": THEN }),
    )
    .await;
    assert_eq!(sent["success"], true, "{sent}");
    assert!(
        !fixture
            .prompts()
            .iter()
            .any(|p| p["text"].as_str().is_some_and(|t| t.contains(THEN))),
        "the message waits for the compaction"
    );
    std::fs::write(&release, "go").expect("release the compaction");
    let events = fixture.until_idle().await;
    assert_eq!(
        events.iter().filter(|e| e["type"] == "agent:idle").count(),
        1,
        "{events:#?}"
    );

    let texts: Vec<String> = fixture
        .prompts()
        .iter()
        .filter_map(|p| p["text"].as_str().map(str::to_string))
        .collect();
    let compact_at = texts.iter().position(|t| t == "/compact").expect("compact");
    let then_at: Vec<usize> = texts
        .iter()
        .enumerate()
        .filter(|(_, t)| t.contains(THEN))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(then_at.len(), 1, "delivered once: {texts:#?}");
    assert!(then_at[0] > compact_at, "after the compaction: {texts:#?}");

    let rows = transcript(&fixture.data_dir, &fixture.agent).await;
    let notice = rows
        .iter()
        .position(|r| r.metadata["type"] == "context_compaction")
        .expect("notice row");
    assert_eq!(rows[notice].metadata["trigger"], "auto", "{rows:#?}");
    assert_eq!(rows[notice].metadata["status"], "completed", "{rows:#?}");
    assert_eq!(rows[notice].metadata["usedAfter"], USED_AFTER, "{rows:#?}");
    let then_row = rows
        .iter()
        .position(|r| r.role == "user" && r.content.to_string().contains(THEN))
        .expect("then row");
    assert!(then_row > notice, "{rows:#?}");
}
