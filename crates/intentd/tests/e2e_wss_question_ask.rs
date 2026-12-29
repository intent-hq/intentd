//! WSS e2e for the `ws.app.question.ask` Q&A round trip.
//!
//! Drives a NON-chief agent (regular seeded workspace — proving the binding
//! is chief-un-gated, unlike the rest of `ws.app.*`) on the mock ACP provider:
//!
//! * Turn 1: the mock calls `workspace_api` TWICE, each invoking
//!   `ws.app.question.ask` with ONE question. Both must land as trailing
//!   `application/vnd.intent.question+json` resource blocks on the persisted
//!   final assistant message (§7.1 `AtTurnEnd` drain), in call order, with
//!   the canonical payload (header/question/options/multiSelect) and the
//!   minted `attachmentId` echoed in the `intent-question://` URI.
//! * Turn 2: the client sends the flattened plain-text `Q:`/`A:` answers via
//!   `agent.sendMessage`; the daemon must deliver that text to the provider
//!   VERBATIM (asserted via the mock fixture's `MOCK_AGENT_PROMPT_LOG` seam)
//!   — there is no daemon-side answer intake or transformation.
//!
//! A second test proves the SUB-AGENT gate over the same real path: a
//! background agent's per-agent MCP bridge prunes `ws.app.question.*` from
//! its tool description and JS prelude and denies the raw dispatch frame
//! with the top-level-only redirect error, while a top-level agent's bridge
//! on the same daemon keeps the full surface.
//!
//! Gated on `node` + the mock script; skips cleanly otherwise.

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
use tokio::net::{TcpStream, UnixStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

/// Fixed 64-hex token, adopted by the daemon via the `INTENTD_AUTH_TOKEN` seam.
const TOKEN: &str = "efefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef";

/// MIME type the FE renders as `QuestionCards` (PROTOCOL §7.x question resource).
const QUESTION_MIME: &str = "application/vnd.intent.question+json";
const PROPOSAL_MIME: &str = "application/vnd.intent.proposal+json";

/// Turn-1 trigger marker: the mock's `rules` entry matches on this, so the
/// tool-calling behavior fires ONLY on the first user turn (the flattened
/// answers on turn 2 fall through to the plain top-level response).
const ASK_MARKER: &str = "ASK_QUESTIONS_NOW_E2E";

/// The flattened `Q:`/`A:` answers the FE would send after the user fills in
/// the `QuestionCards` — plain text, delivered to the provider verbatim.
const FLATTENED_ANSWERS: &str = "Q: Which authentication method should the new endpoint use?\n\
A: OAuth\n\
\n\
Q: Which database should the service target?\n\
A: (skipped)";

/// Live `intentd serve` process; killed and its data dir removed on drop.
struct Daemon {
    child: GuardedChild,
    data_dir: PathBuf,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill_tree();
        let log_path = self.data_dir.join("daemon.log");
        if let Ok(log) = std::fs::read_to_string(&log_path) {
            eprintln!("=== DAEMON LOG ===\n{log}\n=== END LOG ===");
        }
    }
}

fn temp_data_dir() -> tempfile::TempDir {
    common::test_tempdir_in("/tmp", "itd-qask-")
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
        let next = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(15)),
            ws.next(),
        )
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

/// Mock-agent gate (parity with the other WSS suites).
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
    if !std::path::Path::new(&script).exists() {
        eprintln!("skipping {test}: mock script missing at {script}");
        return None;
    }
    Some(script)
}

/// Drain subscriber events until an `agent:stream:end` for `agent_id` arrives;
/// returns the event's `data` payload so callers can assert its shape.
async fn await_stream_end<S>(sub: &mut WebSocketStream<S>, agent_id: &str) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    for _ in 0..120 {
        let frame = wss_event(sub, 30).await;
        let ev = &frame["params"]["event"];
        if ev["type"] == "agent:stream:end" && ev["data"]["agentId"].as_str() == Some(agent_id) {
            return ev["data"].clone();
        }
    }
    panic!("no agent:stream:end for {agent_id}");
}

/// Parse the mock fixture's prompt log: one `{ turn, text }` JSON per line.
fn read_prompt_log(path: &Path) -> Vec<(u64, String)> {
    let raw = std::fs::read_to_string(path).expect("read prompt log");
    raw.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            let v: Value = serde_json::from_str(l).expect("prompt log line json");
            (
                v["turn"].as_u64().expect("turn"),
                v["text"].as_str().expect("text").to_string(),
            )
        })
        .collect()
}

/// Pre-seed the daemon's `SQLite` store with a regular (NON-chief) workspace —
/// the daemon opens the same data dir on launch.
async fn seed_workspace_only(data_dir: &Path, repository_path: Option<&Path>) -> String {
    use intent_core::{now_iso, Workspace, WorkspaceId};
    use intent_store::Store;
    let db_path = data_dir.join("intentd.db");
    let store = Store::open(&db_path).await.expect("open store");
    let ws = WorkspaceId::new();
    let ts = now_iso();
    store
        .insert_workspace(&Workspace {
            id: ws.clone(),
            title: "QASK-E2E".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts,
            repository_path: repository_path.map(|path| path.to_string_lossy().into_owned()),
            repository_owner: repository_path.map(|_| "intent-hq".to_string()),
            repository_name: repository_path.map(|_| "intentd".to_string()),
            ..Default::default()
        })
        .await
        .expect("insert ws");
    ws.0
}

/// The two questions the mock asks on turn 1 — one `ask` call each.
fn question_one() -> Value {
    json!({
        "header": "Auth method",
        "question": "Which authentication method should the new endpoint use?",
        "explanation": "The endpoint handles third-party callbacks.",
        "options": [
            { "label": "OAuth", "description": "Standard OAuth 2.0 flow" },
            { "label": "API key", "description": "Static key in header" }
        ]
    })
}

fn question_two() -> Value {
    json!({
        "header": "Database",
        "question": "Which database should the service target?",
        "options": [
            { "label": "Postgres" },
            { "label": "SQLite" },
            { "label": "MySQL" }
        ],
        "multiSelect": true
    })
}

/// Q&A round trip over the real WSS transport, on a NON-chief workspace agent
/// (the binding is deliberately un-gated — see `bindings/app/question.rs`):
///
/// 1. Turn 1 drives TWO `ws.app.question.ask` calls (one question per call)
///    through the `workspace_api` MCP tool; the persisted final assistant
///    message must END with two `application/vnd.intent.question+json`
///    resource blocks in call order, each carrying the canonical payload and
///    an `attachmentId` matching its `intent-question://` URI.
/// 2. Turn 2 sends the flattened plain-text `Q:`/`A:` pairs via
///    `agent.sendMessage`; the provider must receive that text VERBATIM (no
///    daemon-side transformation), asserted via `MOCK_AGENT_PROMPT_LOG`.
#[tokio::test]
async fn question_ask_round_trip_over_wss() {
    let Some(script) = gate("WSS question.ask E2E") else {
        return;
    };

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let ws_id = seed_workspace_only(&data_dir, None).await;
    let prompt_log = data_dir.join("prompt-log.jsonl");
    let prompt_log_str = prompt_log.to_string_lossy().into_owned();
    // Two workspace_api invocations, ONE ws.app.question.ask per call — the
    // model-facing contract is one question per ask() call. Rule-gated on the
    // turn-1 marker so the turn-2 answers fall through to the plain response.
    let ask_one = format!(
        "return await ws.app.question.ask({});",
        json!(question_one())
    );
    let ask_two = format!(
        "return await ws.app.question.ask({});",
        json!(question_two())
    );
    let behavior = json!({
        "rules": [{
            "ifPromptContains": ASK_MARKER,
            "toolCalls": [
                {
                    "name": "workspace_api",
                    "arguments": { "code": ask_one, "summary": "ask question 1" },
                },
                {
                    "name": "workspace_api",
                    "arguments": { "code": ask_two, "summary": "ask question 2" },
                },
            ],
            "response": "I have two clarifying questions before I proceed.",
        }],
        "response": "Answers received, proceeding.",
    })
    .to_string();
    let env: [(&str, &str); 4] = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("MOCK_AGENT_SCRIPT_PATH", &script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
        ("MOCK_AGENT_PROMPT_LOG", &prompt_log_str),
    ];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon {
        child,
        data_dir: data_dir.clone(),
    };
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

    // SUBSCRIBER conn — events.subscribe BEFORE the turns so we miss nothing.
    let mut sub = connect_ws(port, cfg.clone()).await;
    let sub_resp = wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    assert!(
        sub_resp["subscriptionId"].is_string(),
        "subscribed: {sub_resp}"
    );

    // RPC conn — a plain agent on the seeded NON-chief workspace.
    let mut rpc = connect_ws(port, cfg.clone()).await;
    let created = wss_rpc(
        &mut rpc,
        10,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "QAsk", "model": "default", "provider": "mock" }),
    )
    .await;
    let agent_id = created["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();

    // ---- Turn 1: the mock asks two questions via ws.app.question.ask ----
    let sent = wss_rpc(
        &mut rpc,
        11,
        "agent.sendMessage",
        json!({
            "workspaceId": ws_id,
            "agentId": agent_id,
            "content": format!("please plan the endpoint {ASK_MARKER}"),
        }),
    )
    .await;
    assert_eq!(sent["success"], true, "sendMessage ok: {sent}");
    let end_data = await_stream_end(&mut sub, &agent_id).await;

    // The persisted final assistant message must END with the two question
    // resource blocks (AtTurnEnd drain order == ask() call order).
    let conv = wss_rpc(
        &mut rpc,
        12,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let messages = conv["messages"].as_array().expect("messages array");
    let assistant = messages
        .iter()
        .rfind(|m| m["role"] == "assistant")
        .expect("final assistant message persisted");
    let blocks = assistant["contentBlocks"]
        .as_array()
        .expect("contentBlocks array");
    assert!(
        blocks.len() >= 2,
        "assistant message has at least the two question blocks: {blocks:?}"
    );
    let trailing = &blocks[blocks.len() - 2..];
    for block in trailing {
        assert_eq!(block["type"], "resource", "trailing block shape: {block}");
        assert_eq!(
            block["resource"]["mimeType"], QUESTION_MIME,
            "trailing block MIME: {block}"
        );
    }
    // No question blocks anywhere BEFORE the trailing pair — AtTurnEnd means
    // trailing, and exactly two were registered.
    let question_blocks: Vec<&Value> = blocks
        .iter()
        .filter(|b| b["type"] == "resource" && b["resource"]["mimeType"] == QUESTION_MIME)
        .collect();
    assert_eq!(
        question_blocks.len(),
        2,
        "exactly two question resource blocks: {blocks:?}"
    );

    // Canonical payloads, in ask() call order, with the minted attachmentId
    // echoed in the intent-question:// URI and the header echoed as `name`.
    let expected = [
        ("Auth method", question_one()),
        ("Database", question_two()),
    ];
    for (block, (header, q)) in trailing.iter().zip(expected.iter()) {
        let resource = &block["resource"];
        assert_eq!(resource["name"].as_str(), Some(*header), "name: {block}");
        let payload: Value = serde_json::from_str(resource["text"].as_str().expect("text"))
            .expect("question payload json");
        assert_eq!(payload["header"], q["header"], "payload header: {payload}");
        assert_eq!(
            payload["question"], q["question"],
            "payload question: {payload}"
        );
        assert_eq!(
            payload["options"], q["options"],
            "payload options: {payload}"
        );
        assert_eq!(
            payload["multiSelect"],
            q.get("multiSelect").cloned().unwrap_or(json!(false)),
            "payload multiSelect: {payload}"
        );
        if let Some(explanation) = q.get("explanation") {
            assert_eq!(
                &payload["explanation"], explanation,
                "payload explanation: {payload}"
            );
        }
        let attachment_id = payload["attachmentId"].as_str().expect("attachmentId");
        assert_eq!(
            resource["uri"].as_str(),
            Some(format!("intent-question://{attachment_id}").as_str()),
            "URI reuses the minted attachment id: {block}"
        );
    }

    // Live delivery (monorepo#732 fix wave): the terminal `agent:stream:end`
    // frame itself must carry the drained trailing blocks as `trailingBlocks`
    // (byte-identical to the persisted blocks, registration order) plus the
    // turn's `messageId` — the FE finalizes the in-flight message from
    // accumulated chunks at stream-end, so blocks appended only after the
    // stream loop would otherwise never reach it live.
    assert_eq!(
        end_data["messageId"], assistant["id"],
        "stream:end carries the turn's messageId: {end_data}"
    );
    let live_trailing = end_data["trailingBlocks"]
        .as_array()
        .expect("stream:end carries trailingBlocks when AtTurnEnd blocks were drained");
    assert_eq!(
        live_trailing.as_slice(),
        trailing,
        "trailingBlocks are byte-identical to the persisted trailing blocks"
    );

    // ---- Turn 2: flattened Q:/A: answers delivered verbatim ----
    let sent2 = wss_rpc(
        &mut rpc,
        13,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": FLATTENED_ANSWERS }),
    )
    .await;
    assert_eq!(sent2["success"], true, "answers sendMessage ok: {sent2}");
    let end_data2 = await_stream_end(&mut sub, &agent_id).await;
    // No attachments were registered on turn 2 — `trailingBlocks` is omitted.
    assert!(
        end_data2.get("trailingBlocks").is_none(),
        "trailingBlocks omitted when no AtTurnEnd blocks were drained: {end_data2}"
    );

    // The mock child logged the exact prompt text it received per turn: the
    // flattened answers must arrive VERBATIM within turn 2 (any per-turn
    // preamble, e.g. a role reminder, precedes the user content; the send may
    // drain via the queue, appending the dequeue-wait system note after it).
    let log = read_prompt_log(&prompt_log);
    assert!(
        log.len() >= 2,
        "expected 2 logged prompts, got {}: {log:?}",
        log.len()
    );
    let (second_turn, second_text) = &log[log.len() - 1];
    assert_eq!(*second_turn, 2, "same child served turn 2 (no respawn)");
    assert!(
        second_text.contains(FLATTENED_ANSWERS),
        "flattened Q:/A: answers delivered verbatim on turn 2: {second_text:?}"
    );
    // Verbatim means UNTRANSFORMED: the multi-line Q:/A: text survives as one
    // contiguous byte sequence — including the blank separator line.
    assert!(
        second_text.contains("A: (skipped)"),
        "skipped-answer marker survives: {second_text:?}"
    );

    // The answers are also persisted as a plain user message (no daemon-side
    // structuring of the Q:/A: text).
    let conv2 = wss_rpc(
        &mut rpc,
        14,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let messages2 = conv2["messages"].as_array().expect("messages array");
    assert!(
        messages2.iter().any(|m| {
            m["role"] == "user"
                && m["contentBlocks"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|b| {
                        b["type"] == "text"
                            && b["text"]
                                .as_str()
                                .is_some_and(|t| t.starts_with(FLATTENED_ANSWERS))
                    })
        }),
        "answers persisted as a plain user text message: {messages2:?}"
    );
}

#[tokio::test]
async fn workspace_sibling_proposal_round_trip_over_wss() {
    let Some(script) = gate("WSS workspace.proposeSibling E2E") else {
        return;
    };

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let repo_path = data_dir.join("source-repository");
    assert!(Command::new("git")
        .args(["init", "-b", "main"])
        .arg(&repo_path)
        .status()
        .expect("run git init")
        .success());
    for (key, value) in [("user.name", "Test"), ("user.email", "test@example.com")] {
        assert!(Command::new("git")
            .arg("-C")
            .arg(&repo_path)
            .args(["config", key, value])
            .status()
            .expect("run git config")
            .success());
    }
    std::fs::write(repo_path.join("README.md"), "WSS proposal test\n").unwrap();
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo_path)
        .args(["add", "README.md"])
        .status()
        .expect("run git add")
        .success());
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo_path)
        .args(["commit", "-m", "initial"])
        .status()
        .expect("run git commit")
        .success());

    let ws_id = seed_workspace_only(&data_dir, Some(&repo_path)).await;
    let marker = "PROPOSE_SIBLING_NOW_E2E";
    let proposal_code = r#"return await ws.workspace.proposeSibling({
        title: "Focused follow-up",
        initialPrompt: "Implement only the focused follow-up and run its tests.",
        specialist: "developer"
    });"#;
    let behavior = json!({
        "rules": [{
            "ifPromptContains": marker,
            "toolCall": {
                "name": "workspace_api",
                "arguments": {
                    "code": proposal_code,
                    "summary": "propose focused sibling workspace"
                }
            },
            "response": "I prepared the focused follow-up workspace proposal.",
            "emitToolBlocks": true
        }],
        "response": "plain response"
    })
    .to_string();
    let env: [(&str, &str); 3] = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("MOCK_AGENT_SCRIPT_PATH", &script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
    ];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon {
        child,
        data_dir: data_dir.clone(),
    };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().expect("port")).unwrap();
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);

    let mut sub = connect_ws(port, cfg.clone()).await;
    wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    let mut rpc = connect_ws(port, cfg).await;
    let created = wss_rpc(
        &mut rpc,
        10,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "SiblingProposer", "model": "default", "provider": "mock" }),
    )
    .await;
    let agent_id = created["agent"]["id"].as_str().unwrap().to_string();
    let sent = wss_rpc(
        &mut rpc,
        11,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": marker }),
    )
    .await;
    assert_eq!(sent["success"], true);
    await_stream_end(&mut sub, &agent_id).await;

    let conversation = wss_rpc(
        &mut rpc,
        12,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let messages = conversation["messages"].as_array().unwrap();
    let block = messages
        .iter()
        .flat_map(|message| message["contentBlocks"].as_array().into_iter().flatten())
        .find(|block| block["type"] == "resource" && block["resource"]["mimeType"] == PROPOSAL_MIME)
        .unwrap_or_else(|| panic!("persisted proposal resource: {conversation:#}"));
    assert!(messages.iter().any(|message| {
        message["contentBlocks"].as_array().is_some_and(|blocks| {
            blocks.iter().any(|block| {
                block["type"] == "tool_result"
                    && block["output"].as_array().is_some_and(|output| {
                        output
                            .iter()
                            .any(|item| item["resource"]["mimeType"] == PROPOSAL_MIME)
                    })
            })
        })
    }));
    let proposal: Value =
        serde_json::from_str(block["resource"]["text"].as_str().unwrap()).unwrap();
    assert_eq!(proposal["kind"], "workspace-create");
    assert_eq!(proposal["preview"]["workspaceCreate"]["mode"], "sibling");
    assert_eq!(
        proposal["preview"]["workspaceCreate"]["title"],
        "Focused follow-up"
    );
    assert_eq!(proposal["preview"]["workspaceCreate"]["branch"], "main");
    assert_eq!(
        proposal["payload"]["params"]["repositoryPath"],
        repo_path.to_string_lossy().as_ref()
    );
    assert!(proposal["payload"]["params"]["idempotencyKey"]
        .as_str()
        .unwrap()
        .starts_with("sibling-workspace-"));
}

/// Agent-side apply over the real WSS transport: turn 1 files a sibling
/// proposal (`ws.workspace.proposeSibling`) and ends so it is recorded
/// pending; turn 2 applies it by proposalId with
/// `ws.workspace.applyProposal(id, { userRequested: true })`. Asserts the
/// tool result shape, that the created workspace is served by
/// `workspace.list` / `workspace.get` under the proposal's title, that its
/// `workspace:created` event carries the proposal `origin`, and that the
/// proposal moved from `pendingProposals` to `proposalResolutions = applied`
/// on both the `agent:updated` event and `agent.get`.
#[tokio::test]
async fn workspace_apply_proposal_round_trip_over_wss() {
    let Some(script) = gate("WSS workspace.applyProposal E2E") else {
        return;
    };

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let repo_path = data_dir.join("source-repository");
    assert!(Command::new("git")
        .args(["init", "-b", "main"])
        .arg(&repo_path)
        .status()
        .expect("run git init")
        .success());
    for (key, value) in [("user.name", "Test"), ("user.email", "test@example.com")] {
        assert!(Command::new("git")
            .arg("-C")
            .arg(&repo_path)
            .args(["config", key, value])
            .status()
            .expect("run git config")
            .success());
    }
    std::fs::write(repo_path.join("README.md"), "applyProposal test\n").unwrap();
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo_path)
        .args(["add", "README.md"])
        .status()
        .expect("run git add")
        .success());
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo_path)
        .args(["commit", "-m", "initial"])
        .status()
        .expect("run git commit")
        .success());

    let ws_id = seed_workspace_only(&data_dir, Some(&repo_path)).await;
    let propose_marker = "PROPOSE_THEN_APPLY_E2E_T1";
    let apply_marker = "APPLY_PROPOSAL_E2E_T2";
    // The agent applies by the card title: follow-up cards carry a unique
    // `applyToolCallId`, and applyProposal still resolves one pending card by
    // its `preview.title`.
    let proposal_title = "Create workspace: Applied follow-up";
    let proposal_code = r#"return await ws.workspace.proposeSibling({
        title: "Applied follow-up",
        initialPrompt: "Implement the applied follow-up end to end."
    });"#;
    let apply_code = format!(
        "return await ws.workspace.applyProposal({proposal_title:?}, {{ userRequested: true }});"
    );
    let behavior = json!({
        "rules": [{
            "ifPromptContains": propose_marker,
            "toolCall": {
                "name": "workspace_api",
                "arguments": { "code": proposal_code, "summary": "propose sibling workspace" }
            },
            "response": "Proposal filed.",
            "emitToolBlocks": true
        }, {
            "ifPromptContains": apply_marker,
            "toolCall": {
                "name": "workspace_api",
                "arguments": { "code": apply_code, "summary": "apply the sibling proposal" }
            },
            "response": "Proposal applied.",
            "emitToolBlocks": true
        }],
        "response": "plain response"
    })
    .to_string();
    let env: [(&str, &str); 3] = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("MOCK_AGENT_SCRIPT_PATH", &script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
    ];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon {
        child,
        data_dir: data_dir.clone(),
    };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().expect("port")).unwrap();
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);

    let mut sub = connect_ws(port, cfg.clone()).await;
    wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    // Global subscriber: the created workspace mints its own id, so its
    // `workspace:created` is outside the proposer-scoped subscription above.
    let mut created_sub = connect_ws(port, cfg.clone()).await;
    wss_rpc(
        &mut created_sub,
        3,
        "events.subscribe",
        json!({ "eventTypes": ["workspace:created"] }),
    )
    .await;
    let mut rpc = connect_ws(port, cfg).await;
    // Plain-JSON tool bodies so the persisted tool_result can be parsed, and
    // the mock as the default provider so the created workspace's initial
    // agent (the proposal names none) plans against an available provider.
    let settings = wss_rpc(
        &mut rpc,
        2,
        "settings.update",
        json!({ "changes": [
            { "path": "workspaceApi.toonOutput", "value": false },
            { "path": "model.defaultProvider", "value": "mock" },
        ] }),
    )
    .await;
    assert_eq!(settings["applied"][0]["value"], json!(false), "{settings}");
    assert_eq!(settings["applied"][1]["value"], json!("mock"), "{settings}");

    let created = wss_rpc(
        &mut rpc,
        10,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "SiblingApplier", "model": "default", "provider": "mock" }),
    )
    .await;
    let agent_id = created["agent"]["id"].as_str().unwrap().to_string();

    // Turn 1: propose; the proposal is recorded pending at turn end.
    let sent = wss_rpc(
        &mut rpc,
        11,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": propose_marker }),
    )
    .await;
    assert_eq!(sent["success"], true);
    let end_data = await_stream_end(&mut sub, &agent_id).await;
    let propose_message_id = end_data["messageId"].as_str().expect("turn messageId");
    let lite = wss_rpc(&mut rpc, 12, "agent.get", json!({ "agentId": agent_id })).await;
    let proposal_id = lite["agent"]["metadata"]["pendingProposals"][0]["proposalId"]
        .as_str()
        .expect("pending proposal id")
        .to_string();
    assert!(
        proposal_id.starts_with("workspace-create-"),
        "follow-up cards carry a unique id: {proposal_id}"
    );
    assert_eq!(
        lite["agent"]["metadata"]["pendingProposals"],
        json!([{ "proposalId": proposal_id, "messageId": propose_message_id }]),
        "proposal pending after turn 1: {lite}"
    );

    // Turn 2: apply by proposalId on the user's instruction.
    let sent = wss_rpc(
        &mut rpc,
        13,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": apply_marker }),
    )
    .await;
    assert_eq!(sent["success"], true);
    let mut resolve_update: Option<Value> = None;
    let end_data = loop {
        let frame = wss_event(&mut sub, 60).await;
        let ev = &frame["params"]["event"];
        if ev["data"]["agentId"].as_str() != Some(agent_id.as_str()) {
            continue;
        }
        if ev["type"] == "agent:updated" && ev["data"].get("proposalResolutions").is_some() {
            resolve_update = Some(ev["data"].clone());
        }
        if ev["type"] == "agent:stream:end" {
            break ev["data"].clone();
        }
    };
    let apply_message_id = end_data["messageId"].as_str().expect("turn-2 messageId");

    // 1. The persisted tool_result carries the documented result shape.
    let conversation = wss_rpc(
        &mut rpc,
        14,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let messages = conversation["messages"].as_array().unwrap();
    let carrier = messages
        .iter()
        .find(|m| m["id"] == apply_message_id)
        .unwrap_or_else(|| panic!("turn-2 message persisted: {conversation:#}"));
    let result_text = carrier["contentBlocks"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "tool_result")
        .flat_map(|block| block["output"].as_array().into_iter().flatten())
        .find_map(|item| item["text"].as_str())
        .unwrap_or_else(|| panic!("applyProposal tool_result text on turn 2: {carrier:#}"));
    let result: Value = serde_json::from_str(result_text)
        .unwrap_or_else(|e| panic!("applyProposal result is JSON ({e}): {result_text}"));
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(result["proposalId"], proposal_id, "{result}");
    assert_eq!(result["outcome"], "applied", "{result}");
    assert!(
        result.get("resolveWarning").is_none(),
        "clean apply carries no resolveWarning: {result}"
    );
    let created_ws_id = result["workspace"]["id"]
        .as_str()
        .unwrap_or_else(|| panic!("workspace.id in result: {result}"))
        .to_string();
    assert_eq!(
        result["workspace"]["title"], "Applied follow-up",
        "{result}"
    );
    assert_ne!(
        created_ws_id, ws_id,
        "a new sibling, not the proposer's workspace"
    );

    // 2. The created workspace is served over WSS under the proposal's title.
    let listed = wss_rpc(&mut rpc, 15, "workspace.list", json!({})).await;
    let row = listed["workspaces"]
        .as_array()
        .expect("workspaces array")
        .iter()
        .find(|w| w["id"] == created_ws_id)
        .unwrap_or_else(|| panic!("created workspace listed: {listed:#}"));
    assert_eq!(row["title"], "Applied follow-up", "{row}");
    let got = wss_rpc(
        &mut rpc,
        16,
        "workspace.get",
        json!({ "workspaceId": created_ws_id }),
    )
    .await;
    assert_eq!(got["workspace"]["id"], created_ws_id, "{got}");
    assert_eq!(got["workspace"]["title"], "Applied follow-up", "{got}");
    assert_eq!(
        got["workspace"]["repositoryPath"],
        repo_path.to_string_lossy().as_ref(),
        "{got}"
    );

    // 3. `workspace:created` names its provenance (§6.5 `data.origin`) so
    //    clients can open the new workspace beside the proposing one.
    let created_event = loop {
        let frame = wss_event(&mut created_sub, 30).await;
        let ev = &frame["params"]["event"];
        if ev["type"] == "workspace:created" && ev["data"]["workspaceId"] == created_ws_id {
            break ev["data"].clone();
        }
    };
    assert_eq!(
        created_event["origin"],
        json!({
            "kind": "proposal",
            "proposalId": proposal_id,
            "agentId": agent_id,
            "sourceWorkspaceId": ws_id,
        }),
        "{created_event}"
    );
    assert!(
        got["workspace"].get("origin").is_none(),
        "origin is event-only, never a workspace field: {got}"
    );

    // 4. The proposal moved from pending to resolved=applied: live event
    //    during turn 2, and the agent.get projection afterwards.
    let update = resolve_update.expect("agent:updated with proposalResolutions during turn 2");
    assert_eq!(update["pendingProposals"], json!([]), "{update}");
    assert_eq!(
        update["proposalResolutions"],
        json!({ proposal_id.as_str(): "applied" }),
        "{update}"
    );
    let lite = wss_rpc(&mut rpc, 17, "agent.get", json!({ "agentId": agent_id })).await;
    assert!(
        lite["agent"]["metadata"].get("pendingProposals").is_none()
            || lite["agent"]["metadata"]["pendingProposals"] == json!([]),
        "pending list emptied: {lite}"
    );
    assert_eq!(
        lite["agent"]["metadata"]["proposalResolutions"],
        json!({ proposal_id.as_str(): "applied" }),
        "resolution served on agent.get: {lite}"
    );
    assert_eq!(
        lite["agent"]["metadata"]["proposalCreatedWorkspaces"],
        json!({ proposal_id.as_str(): created_ws_id }),
        "the applied card links its created workspace: {lite}"
    );
}

/// Pending-proposals wire projection (PROTOCOL §5.5) over the real WSS
/// transport: a proposal-bearing turn (the mock calls
/// `ws.workspace.proposeSibling`) must
///
/// 1. emit `agent:updated` carrying the recorded `pendingProposals` list
///    (proposal identity = `applyToolCallId ?? preview.title`), and
/// 2. surface the same list on `agent.get`'s `AgentLite` projection under
///    `agent.metadata.pendingProposals`, with `messageId` naming the
///    persisted assistant message whose transcript blocks carry the
///    proposal resource — so clients can recover the full proposal.
#[tokio::test]
async fn pending_proposals_projection_over_wss() {
    let Some(script) = gate("WSS pendingProposals E2E") else {
        return;
    };

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let repo_path = data_dir.join("source-repository");
    assert!(Command::new("git")
        .args(["init", "-b", "main"])
        .arg(&repo_path)
        .status()
        .expect("run git init")
        .success());
    for (key, value) in [("user.name", "Test"), ("user.email", "test@example.com")] {
        assert!(Command::new("git")
            .arg("-C")
            .arg(&repo_path)
            .args(["config", key, value])
            .status()
            .expect("run git config")
            .success());
    }
    std::fs::write(repo_path.join("README.md"), "pendingProposals test\n").unwrap();
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo_path)
        .args(["add", "README.md"])
        .status()
        .expect("run git add")
        .success());
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo_path)
        .args(["commit", "-m", "initial"])
        .status()
        .expect("run git commit")
        .success());

    let ws_id = seed_workspace_only(&data_dir, Some(&repo_path)).await;
    let marker = "PROPOSE_FOR_PENDING_E2E";
    let proposal_code = r#"return await ws.workspace.proposeSibling({
        title: "Pending projection",
        initialPrompt: "Verify the pendingProposals projection end to end."
    });"#;
    let behavior = json!({
        "rules": [{
            "ifPromptContains": marker,
            "toolCall": {
                "name": "workspace_api",
                "arguments": {
                    "code": proposal_code,
                    "summary": "propose sibling workspace"
                }
            },
            "response": "Proposal filed.",
            "emitToolBlocks": true
        }],
        "response": "plain response"
    })
    .to_string();
    let env: [(&str, &str); 3] = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("MOCK_AGENT_SCRIPT_PATH", &script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
    ];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon {
        child,
        data_dir: data_dir.clone(),
    };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().expect("port")).unwrap();
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);

    // SUBSCRIBER conn — before the turn so the `agent:updated` carrying the
    // recorded list (emitted during turn-end persist, before `stream:end`)
    // cannot be missed.
    let mut sub = connect_ws(port, cfg.clone()).await;
    wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    let mut rpc = connect_ws(port, cfg).await;
    let created = wss_rpc(
        &mut rpc,
        10,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "PendingProposer", "model": "default", "provider": "mock" }),
    )
    .await;
    let agent_id = created["agent"]["id"].as_str().unwrap().to_string();
    let sent = wss_rpc(
        &mut rpc,
        11,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": marker }),
    )
    .await;
    assert_eq!(sent["success"], true);

    // Drain to stream:end, capturing the `agent:updated` that carries the
    // recorded pendingProposals list along the way.
    let mut pending_update: Option<Value> = None;
    let end_data = loop {
        let frame = wss_event(&mut sub, 30).await;
        let ev = &frame["params"]["event"];
        if ev["data"]["agentId"].as_str() != Some(agent_id.as_str()) {
            continue;
        }
        if ev["type"] == "agent:updated" && ev["data"].get("pendingProposals").is_some() {
            pending_update = Some(ev["data"].clone());
        }
        if ev["type"] == "agent:stream:end" {
            break ev["data"].clone();
        }
    };
    let turn_message_id = end_data["messageId"].as_str().expect("turn messageId");

    // 1. The live event carried the list: one entry, identity from the
    //    proposal's unique `applyToolCallId`, messageId naming this turn's
    //    persisted assistant row.
    let update = pending_update.expect("agent:updated with pendingProposals was emitted");
    let proposal_id = update["pendingProposals"][0]["proposalId"]
        .as_str()
        .expect("pending proposal id")
        .to_string();
    assert!(
        proposal_id.starts_with("workspace-create-"),
        "follow-up cards carry a unique id: {proposal_id}"
    );
    assert_eq!(
        update["pendingProposals"],
        json!([{
            "proposalId": proposal_id,
            "messageId": turn_message_id,
        }]),
        "live event payload: {update}"
    );

    // 2. The `agent.get` AgentLite projection serves the same list.
    let lite = wss_rpc(&mut rpc, 12, "agent.get", json!({ "agentId": agent_id })).await;
    assert_eq!(
        lite["agent"]["metadata"]["pendingProposals"], update["pendingProposals"],
        "agent.get projection matches the event: {lite}"
    );

    // 3. The named message really carries the proposal resource block, so a
    //    client can recover the full proposal from the transcript.
    let conversation = wss_rpc(
        &mut rpc,
        13,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let messages = conversation["messages"].as_array().unwrap();
    let carrier = messages
        .iter()
        .find(|m| m["id"] == turn_message_id)
        .unwrap_or_else(|| panic!("carrier message persisted: {conversation:#}"));
    let block = carrier["contentBlocks"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|block| block["type"] == "resource" && block["resource"]["mimeType"] == PROPOSAL_MIME)
        .unwrap_or_else(|| panic!("proposal resource on the carrier: {carrier:#}"));
    let proposal: Value =
        serde_json::from_str(block["resource"]["text"].as_str().unwrap()).unwrap();
    assert_eq!(
        proposal["applyToolCallId"], proposal_id,
        "recovered proposal identity matches the pending entry"
    );
    assert_eq!(
        proposal["preview"]["title"],
        "Create workspace: Pending projection"
    );

    // 4. `agent.resolveProposal` (dismissed): the response envelope carries
    //    `{ success, proposalId, outcome }`, the pending list empties and
    //    the resolution persists (event + `agent.get` projection), and the
    //    dismissal notice reaches the model as a system-origin user row
    //    carrying the `proposal_resolved` messageMetadata.
    let resolved = wss_rpc(
        &mut rpc,
        14,
        "agent.resolveProposal",
        json!({
            "workspaceId": ws_id,
            "agentId": agent_id,
            "proposalId": proposal_id,
            "outcome": "dismissed",
        }),
    )
    .await;
    assert_eq!(resolved["success"], true, "resolve response: {resolved}");
    assert_eq!(resolved["proposalId"], proposal_id);
    assert_eq!(resolved["outcome"], "dismissed");

    // The resolution's `agent:updated` carries the emptied list and the
    // outcome map.
    let resolve_update = loop {
        let frame = wss_event(&mut sub, 30).await;
        let ev = &frame["params"]["event"];
        if ev["data"]["agentId"].as_str() != Some(agent_id.as_str()) {
            continue;
        }
        if ev["type"] == "agent:updated" && ev["data"].get("proposalResolutions").is_some() {
            break ev["data"].clone();
        }
    };
    assert_eq!(resolve_update["pendingProposals"], json!([]));
    assert_eq!(
        resolve_update["proposalResolutions"],
        json!({ proposal_id.as_str(): "dismissed" })
    );

    // Idempotent re-resolution over the wire: success echoing the persisted
    // outcome even when the caller asks for the other one.
    let again = wss_rpc(
        &mut rpc,
        15,
        "agent.resolveProposal",
        json!({
            "workspaceId": ws_id,
            "agentId": agent_id,
            "proposalId": proposal_id,
            "outcome": "applied",
        }),
    )
    .await;
    assert_eq!(again["success"], true);
    assert_eq!(again["outcome"], "dismissed", "persisted outcome wins");

    // The idle agent got the notice as an immediate turn: drain to its
    // stream:end, then check the transcript for the notice row.
    loop {
        let frame = wss_event(&mut sub, 30).await;
        let ev = &frame["params"]["event"];
        if ev["type"] == "agent:stream:end"
            && ev["data"]["agentId"].as_str() == Some(agent_id.as_str())
        {
            break;
        }
    }
    let lite = wss_rpc(&mut rpc, 16, "agent.get", json!({ "agentId": agent_id })).await;
    assert!(
        lite["agent"]["metadata"].get("pendingProposals").is_none()
            || lite["agent"]["metadata"]["pendingProposals"] == json!([]),
        "pending list emptied in the projection: {lite}"
    );
    assert_eq!(
        lite["agent"]["metadata"]["proposalResolutions"],
        json!({ proposal_id.as_str(): "dismissed" }),
        "resolution served on agent.get: {lite}"
    );
    let conversation = wss_rpc(
        &mut rpc,
        17,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let notice = conversation["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|m| {
            m["role"] == "user"
                && m["metadata"]["type"] == "proposal_resolved"
                && m["metadata"]["outcome"] == "dismissed"
                && m["metadata"]["proposalId"] == proposal_id.as_str()
        })
        .unwrap_or_else(|| panic!("dismissal notice persisted: {conversation:#}"))
        .clone();
    let notice_text = notice["contentBlocks"][0]["text"].as_str().unwrap_or("");
    assert!(
        notice_text.starts_with(
            "User dismissed the proposal 'Create workspace: Pending projection' \
             without applying it."
        ),
        "notice names the proposal: {notice_text}"
    );
}

/// `workspace.create { origin }` over WSS (PROTOCOL §5.1 "Proposal origin",
/// intent-hq/intent#8086): a client applying a `proposeSibling` card passes
/// the card's identity, and the daemon resolves the proposal itself — the
/// response is the ordinary create result, `workspace:created` echoes the
/// provenance with the daemon-derived `sourceWorkspaceId`, `agent:updated`
/// moves the entry to `proposalResolutions`, and the proposing agent gets
/// the `proposal_resolved` notice naming the created workspace, with no
/// client-side `agent.resolveProposal`.
#[tokio::test]
async fn workspace_create_with_proposal_origin_resolves_over_wss() {
    let Some(script) = gate("WSS workspace.create origin E2E") else {
        return;
    };

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let repo_path = data_dir.join("source-repository");
    assert!(Command::new("git")
        .args(["init", "-b", "main"])
        .arg(&repo_path)
        .status()
        .expect("run git init")
        .success());
    for (key, value) in [("user.name", "Test"), ("user.email", "test@example.com")] {
        assert!(Command::new("git")
            .arg("-C")
            .arg(&repo_path)
            .args(["config", key, value])
            .status()
            .expect("run git config")
            .success());
    }
    std::fs::write(repo_path.join("README.md"), "origin test\n").unwrap();
    for args in [&["add", "README.md"][..], &["commit", "-m", "initial"][..]] {
        assert!(Command::new("git")
            .arg("-C")
            .arg(&repo_path)
            .args(args)
            .status()
            .expect("run git")
            .success());
    }

    let ws_id = seed_workspace_only(&data_dir, Some(&repo_path)).await;
    let marker = "PROPOSE_FOR_ORIGIN_E2E";
    let proposal_code = r#"return await ws.workspace.proposeSibling({
        title: "Origin follow-up",
        initialPrompt: "Verify the workspace.create origin end to end."
    });"#;
    let behavior = json!({
        "rules": [{
            "ifPromptContains": marker,
            "toolCall": {
                "name": "workspace_api",
                "arguments": { "code": proposal_code, "summary": "propose sibling workspace" }
            },
            "response": "Proposal filed.",
            "emitToolBlocks": true
        }],
        "response": "plain response"
    })
    .to_string();
    let env: [(&str, &str); 3] = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("MOCK_AGENT_SCRIPT_PATH", &script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
    ];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon {
        child,
        data_dir: data_dir.clone(),
    };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().expect("port")).unwrap();
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);

    let mut sub = connect_ws(port, cfg.clone()).await;
    wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    // The created workspace mints its own id, outside the scoped
    // subscription above.
    let mut created_sub = connect_ws(port, cfg.clone()).await;
    wss_rpc(
        &mut created_sub,
        2,
        "events.subscribe",
        json!({ "eventTypes": ["workspace:created"] }),
    )
    .await;
    let mut rpc = connect_ws(port, cfg).await;
    // The created workspace's initial agent (the proposal names none) plans
    // against the mock provider.
    let settings = wss_rpc(
        &mut rpc,
        3,
        "settings.update",
        json!({ "changes": [{ "path": "model.defaultProvider", "value": "mock" }] }),
    )
    .await;
    assert_eq!(settings["applied"][0]["value"], json!("mock"), "{settings}");

    let created = wss_rpc(
        &mut rpc,
        10,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "OriginProposer", "model": "default", "provider": "mock" }),
    )
    .await;
    let agent_id = created["agent"]["id"].as_str().unwrap().to_string();
    let sent = wss_rpc(
        &mut rpc,
        11,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": marker }),
    )
    .await;
    assert_eq!(sent["success"], true);
    let end_data = await_stream_end(&mut sub, &agent_id).await;
    let turn_message_id = end_data["messageId"].as_str().expect("turn messageId");

    // Recover the card exactly as a client does: from the carrier message.
    let conversation = wss_rpc(
        &mut rpc,
        12,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let carrier = conversation["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|m| m["id"] == turn_message_id)
        .unwrap_or_else(|| panic!("carrier message persisted: {conversation:#}"));
    let block = carrier["contentBlocks"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|b| b["type"] == "resource" && b["resource"]["mimeType"] == PROPOSAL_MIME)
        .unwrap_or_else(|| panic!("proposal resource on the carrier: {carrier:#}"));
    let proposal: Value =
        serde_json::from_str(block["resource"]["text"].as_str().unwrap()).unwrap();
    let proposal_id = proposal["applyToolCallId"].as_str().unwrap().to_string();
    assert!(
        proposal_id.starts_with("workspace-create-"),
        "{proposal_id}"
    );
    assert_eq!(
        proposal["preview"]["title"],
        "Create workspace: Origin follow-up"
    );

    // Card Apply: the proposal's create params plus `origin`.
    let mut params = proposal["payload"]["params"].clone();
    params["origin"] = json!({
        "kind": "proposal",
        "agentId": agent_id,
        "proposalId": proposal_id,
        "sourceWorkspaceId": "ws-forged",
    });
    let result = wss_rpc(&mut rpc, 20, "workspace.create", params).await;
    let created_ws_id = result["workspace"]["id"]
        .as_str()
        .unwrap_or_else(|| panic!("workspace.id in result: {result}"))
        .to_string();
    assert_eq!(result["workspace"]["title"], "Origin follow-up", "{result}");
    assert!(
        result["workspace"].get("origin").is_none(),
        "origin is never a workspace field: {result}"
    );
    // The result tells the client the daemon handled the card, so it must
    // not fall back to its own agent.resolveProposal.
    assert_eq!(
        result["proposalOrigin"],
        json!({ "proposalId": proposal_id, "outcome": "applied" }),
        "{result}"
    );

    // `workspace:created` echoes the provenance; the source is derived.
    let created_event = loop {
        let frame = wss_event(&mut created_sub, 30).await;
        let ev = &frame["params"]["event"];
        if ev["type"] == "workspace:created" && ev["data"]["workspaceId"] == created_ws_id {
            break ev["data"].clone();
        }
    };
    assert_eq!(
        created_event["origin"],
        json!({
            "kind": "proposal",
            "proposalId": proposal_id,
            "agentId": agent_id,
            "sourceWorkspaceId": ws_id,
        }),
        "{created_event}"
    );

    // The daemon resolved the card: `agent:updated` carries the outcome,
    // then the notice turn runs to its stream:end.
    let resolve_update = loop {
        let frame = wss_event(&mut sub, 30).await;
        let ev = &frame["params"]["event"];
        if ev["data"]["agentId"].as_str() == Some(agent_id.as_str())
            && ev["type"] == "agent:updated"
            && ev["data"].get("proposalResolutions").is_some()
        {
            break ev["data"].clone();
        }
    };
    assert_eq!(
        resolve_update["pendingProposals"],
        json!([]),
        "{resolve_update}"
    );
    assert_eq!(
        resolve_update["proposalResolutions"],
        json!({ proposal_id.as_str(): "applied" }),
        "{resolve_update}"
    );
    await_stream_end(&mut sub, &agent_id).await;
    let conversation = wss_rpc(
        &mut rpc,
        21,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let notices: Vec<&str> = conversation["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| m["role"] == "user" && m["metadata"]["type"] == "proposal_resolved")
        .map(|m| m["contentBlocks"][0]["text"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(
        notices,
        vec![format!(
            "User applied the proposal 'Create workspace: Origin follow-up'. Created workspace {created_ws_id}."
        )],
        "exactly one applied notice: {conversation:#}"
    );
}

// ---------------------------------------------------------------------------
// Sub-agent gate: per-agent MCP bridge client (parse the generated
// `intentd-mcp-*.json` and speak newline-delimited JSON-RPC to the loopback
// bridge directly, exactly like a spawned provider child would).
// ---------------------------------------------------------------------------

/// List the generated `intentd-mcp-*.json` config files under
/// `<data_dir>/agent-configs`, sorted for deterministic diffing.
#[expect(clippy::case_sensitive_file_extension_comparisons)] // extensions generated by our own code with fixed case
fn mcp_config_files(data_dir: &Path) -> Vec<PathBuf> {
    let dir = data_dir.join("agent-configs");
    let mut out: Vec<PathBuf> = std::fs::read_dir(&dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("intentd-mcp-") && n.ends_with(".json"))
                })
                .collect()
        })
        .unwrap_or_default();
    out.sort();
    out
}

/// Extract the bridge `--connect <addr>` from a generated MCP config file.
fn bridge_addr_from_config(path: &Path) -> (String, String) {
    let cfg: Value = serde_json::from_str(&std::fs::read_to_string(path).expect("read mcp config"))
        .expect("parse mcp config");
    let args = cfg["mcpServers"]["workspace-mcp"]["args"]
        .as_array()
        .expect("workspace-mcp args");
    let idx = args
        .iter()
        .position(|a| a == "--connect")
        .expect("--connect flag in bridge args");
    let token = cfg["mcpServers"]["workspace-mcp"]["env"]["INTENTD_MCP_BRIDGE_TOKEN"]
        .as_str()
        .expect("bridge secret in workspace-mcp env")
        .to_string();
    (
        args[idx + 1].as_str().expect("bridge addr").to_string(),
        token,
    )
}

struct BridgeClient {
    reader: tokio::io::BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: tokio::net::tcp::OwnedWriteHalf,
    next_id: i64,
}

impl BridgeClient {
    async fn connect((addr, token): &(String, String)) -> Self {
        use tokio::io::BufReader;
        let mut stream = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            TcpStream::connect(addr),
        )
        .await
        .expect("bridge connect timeout")
        .expect("bridge connect");
        tokio::io::AsyncWriteExt::write_all(
            &mut stream,
            format!("intentd-mcp-bridge-auth {token}\n").as_bytes(),
        )
        .await
        .expect("bridge auth");
        let (r, w) = stream.into_split();
        let mut c = BridgeClient {
            reader: BufReader::new(r),
            writer: w,
            next_id: 1,
        };
        let init = c.request("initialize", json!({})).await;
        assert!(
            init["result"]["serverInfo"].is_object(),
            "initialize: {init}"
        );
        c
    }

    async fn request(&mut self, method: &str, params: Value) -> Value {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let id = self.next_id;
        self.next_id += 1;
        let line = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        self.writer
            .write_all(format!("{line}\n").as_bytes())
            .await
            .expect("bridge write");
        let mut buf = String::new();
        loop {
            buf.clear();
            let n = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(30)),
                self.reader.read_line(&mut buf),
            )
            .await
            .expect("bridge read timeout")
            .expect("bridge read");
            assert!(n > 0, "bridge closed while waiting for response");
            let v: Value = match serde_json::from_str(buf.trim()) {
                Ok(v) => v,
                Err(_) => continue,
            };
            if v["id"] == id {
                return v;
            }
        }
    }

    /// `tools/list` → the `workspace_api` tool description.
    async fn workspace_api_description(&mut self) -> String {
        let resp = self.request("tools/list", json!({})).await;
        let tools = resp["result"]["tools"].as_array().expect("tools array");
        tools
            .iter()
            .find(|t| t["name"] == "workspace_api")
            .expect("workspace_api tool listed")["description"]
            .as_str()
            .expect("description string")
            .to_string()
    }

    /// `tools/call workspace_api` with agent JS; returns `(is_error, text)`.
    async fn call_js(&mut self, code: &str) -> (bool, String) {
        let resp = self
            .request(
                "tools/call",
                json!({
                    "name": "workspace_api",
                    "arguments": { "code": code, "summary": "e2e sub-agent gate probe" },
                }),
            )
            .await;
        assert!(
            resp.get("error").is_none(),
            "tools/call transport error: {resp}"
        );
        let result = &resp["result"];
        let is_error = result["isError"].as_bool().unwrap_or(false);
        let text = result["content"][0]["text"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        (is_error, text)
    }
}

/// Sub-agent question gate over the real WSS + bridge path: a background
/// agent's bridge (a sub-agent by the `parent_agent_id.is_some() ||
/// is_background` derivation) prunes `ws.app.question.*` from its tool
/// description and JS prelude and denies the raw `host({...})` frame with
/// the top-level-only redirect error; a top-level agent's bridge on the same
/// daemon keeps the full question surface (with `structuredQuestions` on).
#[tokio::test]
async fn sub_agent_question_ask_denied_over_wss() {
    let Some(script) = gate("WSS sub-agent question gate E2E") else {
        return;
    };

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let ws_id = seed_workspace_only(&data_dir, None).await;
    let behavior = json!({ "response": "done" }).to_string();
    let env: [(&str, &str); 3] = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("MOCK_AGENT_SCRIPT_PATH", &script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
    ];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon {
        child,
        data_dir: data_dir.clone(),
    };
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

    // Subscriber conn — before any agent activity.
    let mut sub = connect_ws(port, cfg.clone()).await;
    let sub_resp = wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    assert!(
        sub_resp["subscriptionId"].is_string(),
        "subscribed: {sub_resp}"
    );

    let mut rpc = connect_ws(port, cfg.clone()).await;

    // ---- Top-level agent: full question surface on its bridge ----
    let created = wss_rpc(
        &mut rpc,
        10,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "TopLevel", "model": "default", "provider": "mock" }),
    )
    .await;
    let top_agent = created["agent"]["id"]
        .as_str()
        .expect("top-level agent id")
        .to_string();
    let sent = wss_rpc(
        &mut rpc,
        11,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": top_agent, "content": "say done" }),
    )
    .await;
    assert_eq!(sent["success"], true, "sendMessage ok: {sent}");
    await_stream_end(&mut sub, &top_agent).await;

    let configs_top = mcp_config_files(&data_dir);
    assert_eq!(
        configs_top.len(),
        1,
        "one agent → one mcp config: {configs_top:?}"
    );
    let mut bridge_top = BridgeClient::connect(&bridge_addr_from_config(&configs_top[0])).await;
    let desc_top = bridge_top.workspace_api_description().await;
    assert!(
        common::lists_method(&desc_top, "app.question.ask"),
        "top-level description must advertise ws.app.question.ask"
    );
    let (err, text) = bridge_top
        .call_js("return typeof ws.app.question.ask;")
        .await;
    assert!(!err, "typeof probe on top-level bridge: {text}");
    assert!(
        text.contains("function"),
        "question installer present on top-level bridge: {text}"
    );

    // ---- Background agent (sub-agent): gated bridge ----
    let created_bg = wss_rpc(
        &mut rpc,
        20,
        "agent.create",
        json!({
            "workspaceId": ws_id,
            "name": "BgWorker",
            "model": "default", "provider": "mock",
            "isBackground": true,
        }),
    )
    .await;
    let bg_agent = created_bg["agent"]["id"]
        .as_str()
        .expect("background agent id")
        .to_string();
    let sent_bg = wss_rpc(
        &mut rpc,
        21,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": bg_agent, "content": "say done" }),
    )
    .await;
    assert_eq!(sent_bg["success"], true, "bg sendMessage ok: {sent_bg}");
    await_stream_end(&mut sub, &bg_agent).await;

    let configs_all = mcp_config_files(&data_dir);
    assert_eq!(
        configs_all.len(),
        2,
        "two agents → two mcp configs: {configs_all:?}"
    );
    let config_bg = configs_all
        .iter()
        .find(|p| !configs_top.contains(p))
        .expect("new mcp config for the background agent");
    let mut bridge_bg = BridgeClient::connect(&bridge_addr_from_config(config_bg)).await;

    // Layer (a): description pruned of ws.app.question.*.
    let desc_bg = bridge_bg.workspace_api_description().await;
    assert!(
        !desc_bg.contains("ws.app.question."),
        "sub-agent description must not advertise ws.app.question.*"
    );
    assert!(
        common::lists_method(&desc_bg, "agent.requestDiscussion"),
        "attention-request docs must survive the sub-agent gate"
    );

    // Layer (b): prelude omits the installer.
    let (err, text) = bridge_bg
        .call_js("return typeof (ws.app && ws.app.question);")
        .await;
    assert!(!err, "typeof probe on sub-agent bridge: {text}");
    assert!(
        text.contains("undefined"),
        "question installer must be absent on the sub-agent bridge: {text}"
    );

    // Layer (c): the raw dispatch frame is denied with the redirect error.
    let (err, text) = bridge_bg
        .call_js(
            "return await host({ method: 'app.question.ask', args: { question: { header: 'h', \
             question: 'q', options: [{label:'a'},{label:'b'}] } } });",
        )
        .await;
    assert!(err, "sub-agent ask must be denied: {text}");
    assert!(
        text.contains("only available to top-level agents")
            && text.contains("ws.agent.requestDiscussion")
            && text.contains("ws.agent.reportToParent"),
        "expected top-level-only redirect denial, got: {text}"
    );
    for guidance in [
        "ordinary conversation with your parent",
        "routine clarification and plan approval",
        "an issue in concrete assigned work",
        "unsure how to proceed without a user/coordinator decision",
    ] {
        assert!(text.contains(guidance), "missing {guidance}: {text}");
    }
    assert!(
        !text.contains("disabled in settings"),
        "sub-agent denial must not masquerade as a settings gate: {text}"
    );
}

async fn run_opencode_propose_turn<S>(
    rpc: &mut WebSocketStream<S>,
    sub: &mut WebSocketStream<S>,
    req_id_base: i64,
    ws_id: &str,
    agent_id: &str,
    prompt: &str,
) -> (String, String, String)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let sent = wss_rpc(
        rpc,
        req_id_base,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": prompt }),
    )
    .await;
    assert_eq!(sent["success"], true, "{sent}");

    let mut completed_tool: Option<Value> = None;
    let mut message_id: Option<String> = None;
    loop {
        let frame = wss_event(sub, 60).await;
        let ev = &frame["params"]["event"];
        if ev["data"]["agentId"].as_str() != Some(agent_id) {
            continue;
        }
        if ev["type"] == "agent:tool:call" && ev["data"]["status"] == "completed" {
            completed_tool = Some(ev["data"].clone());
        }
        if ev["type"] == "agent:stream:end" && message_id.is_none() {
            message_id = ev["data"]["messageId"].as_str().map(str::to_string);
        }
        if ev["type"] == "agent:idle" {
            break;
        }
    }
    let message_id = message_id.expect("turn messageId");

    let tool = completed_tool.expect("completed agent:tool:call event");
    assert_eq!(tool["toolName"], "execute", "{tool}");
    assert_eq!(tool["toolKind"], "other", "{tool}");
    let registered = tool["registeredAttachments"]
        .as_array()
        .unwrap_or_else(|| panic!("expected registeredAttachments array: {tool:#}"));
    assert_eq!(registered.len(), 1, "{tool:#}");
    let block_ids = tool["proposalBlockIds"]
        .as_array()
        .unwrap_or_else(|| panic!("expected proposalBlockIds array: {tool:#}"));
    assert_eq!(block_ids.len(), 1, "{tool:#}");
    let proposal_block_id = block_ids[0].as_str().expect("proposal block id");

    let conversation = wss_rpc(
        rpc,
        req_id_base + 1,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let msg = conversation["messages"]
        .as_array()
        .expect("messages array")
        .iter()
        .find(|m| m["id"].as_str() == Some(message_id.as_str()))
        .unwrap_or_else(|| panic!("turn message persisted: {conversation:#}"));
    let card_block = msg["contentBlocks"]
        .as_array()
        .expect("contentBlocks")
        .iter()
        .find(|b| b["id"].as_str() == Some(proposal_block_id))
        .unwrap_or_else(|| panic!("standalone Apply card persisted: {msg:#}"));
    assert_eq!(card_block["type"], "resource", "{card_block:#}");
    assert_eq!(
        card_block["resource"]["mimeType"], PROPOSAL_MIME,
        "{card_block:#}"
    );
    let proposal: Value = serde_json::from_str(
        card_block["resource"]["text"]
            .as_str()
            .expect("resource text"),
    )
    .expect("parse proposal resource JSON");
    assert_eq!(proposal["kind"], "workspace-create", "{proposal:#}");
    let proposal_id = proposal["applyToolCallId"]
        .as_str()
        .expect("applyToolCallId")
        .to_string();
    assert!(
        proposal_id.starts_with("workspace-create-"),
        "unexpected proposalId: {proposal_id}"
    );
    let idempotency_key = proposal["payload"]["params"]["idempotencyKey"]
        .as_str()
        .expect("idempotencyKey")
        .to_string();
    assert!(
        idempotency_key.starts_with("sibling-workspace-"),
        "unexpected idempotencyKey: {idempotency_key}"
    );
    assert_eq!(
        proposal["payload"]["params"]["baseRef"], "feat/m7-stage2",
        "{proposal:#}"
    );

    let lite = wss_rpc(
        rpc,
        req_id_base + 2,
        "agent.get",
        json!({ "agentId": agent_id }),
    )
    .await;
    let pending = lite["agent"]["metadata"]["pendingProposals"]
        .as_array()
        .unwrap_or_else(|| panic!("pendingProposals array: {lite:#}"));
    assert!(
        pending.iter().any(|entry| {
            entry["proposalId"].as_str() == Some(proposal_id.as_str())
                && entry["messageId"].as_str() == Some(message_id.as_str())
        }),
        "proposal must be pending in agent metadata: {lite:#}"
    );

    (proposal_id, idempotency_key, message_id)
}

async fn run_opencode_apply_turn<S>(
    rpc: &mut WebSocketStream<S>,
    sub: &mut WebSocketStream<S>,
    req_id_base: i64,
    ws_id: &str,
    agent_id: &str,
    target: &str,
) -> String
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let sent = wss_rpc(
        rpc,
        req_id_base,
        "agent.sendMessage",
        json!({
            "workspaceId": ws_id,
            "agentId": agent_id,
            "content": format!("OPENCODE_APPLY:{target}")
        }),
    )
    .await;
    assert_eq!(sent["success"], true, "{sent}");
    // Drain until `agent:idle` so any daemon-queued proposal-resolution notice
    // turn finishes before the next user turn starts, while keeping the first
    // `agent:stream:end` message id belonging to the applyProposal turn itself.
    let mut message_id: Option<String> = None;
    loop {
        let frame = wss_event(sub, 60).await;
        let ev = &frame["params"]["event"];
        if ev["data"]["agentId"].as_str() != Some(agent_id) {
            continue;
        }
        if ev["type"] == "agent:stream:end" && message_id.is_none() {
            message_id = ev["data"]["messageId"].as_str().map(str::to_string);
        }
        if ev["type"] == "agent:idle" {
            break;
        }
    }
    let message_id = message_id.expect("apply messageId");

    let conversation = wss_rpc(
        rpc,
        req_id_base + 1,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    let msg = conversation["messages"]
        .as_array()
        .expect("messages array")
        .iter()
        .find(|m| m["id"].as_str() == Some(message_id.as_str()))
        .unwrap_or_else(|| panic!("apply turn message persisted: {conversation:#}"));
    msg["contentBlocks"]
        .as_array()
        .expect("contentBlocks")
        .iter()
        .find(|b| b["type"] == "text")
        .and_then(|b| b["text"].as_str())
        .unwrap_or_else(|| panic!("assistant response text carrying tool result: {msg:#}"))
        .to_string()
}

/// Regression for intent-hq/intent#12082 (same `OpenCode` Code Mode root cause
/// fixed in intent-hq/intentd#4703 for #11960): an outer `OpenCode` `execute`
/// tool call with `kind: "other"` (`toolKind: "other"`) invokes
/// `workspace-mcp.workspace_api` calling `ws.workspace.proposeSibling` and
/// returns its envelope verbatim. Verifies end-to-end over WSS that:
/// 1. The completed `agent:tool:call` carries `registeredAttachments` and
///    `proposalBlockIds`.
/// 2. The standalone Apply card persists in conversation and populates
///    `pendingProposals`.
/// 3. Later turns apply by `proposalId` and by `idempotencyKey`, each creating
///    one workspace and resolving the card as `applied`.
/// 4. Retrying an already-applied proposal (by `proposalId` or `idempotencyKey`)
///    never creates a duplicate workspace.
#[tokio::test]
async fn opencode_execute_propose_sibling_registers_renders_and_applies_idempotently() {
    let Some(script) = gate("WSS OpenCode execute proposeSibling/applyProposal E2E") else {
        return;
    };

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let repo_path = data_dir.join("source-repository");
    assert!(Command::new("git")
        .args(["init", "-b", "main"])
        .arg(&repo_path)
        .status()
        .expect("run git init")
        .success());
    for (key, value) in [("user.name", "Test"), ("user.email", "test@example.com")] {
        assert!(Command::new("git")
            .arg("-C")
            .arg(&repo_path)
            .args(["config", key, value])
            .status()
            .expect("run git config")
            .success());
    }
    std::fs::write(
        repo_path.join("README.md"),
        "opencode proposeSibling test\n",
    )
    .unwrap();
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo_path)
        .args(["add", "README.md"])
        .status()
        .expect("run git add")
        .success());
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo_path)
        .args(["commit", "-m", "initial"])
        .status()
        .expect("run git commit")
        .success());
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo_path)
        .args(["branch", "feat/m7-stage2"])
        .status()
        .expect("create baseRef branch")
        .success());

    let ws_id = seed_workspace_only(&data_dir, Some(&repo_path)).await;
    let propose_code_1 = r#"return await ws.workspace.proposeSibling({
        title: "M6 server folder sync",
        baseRef: "feat/m7-stage2",
        initialPrompt: "Implement M6 server folder sync."
    });"#;
    let propose_code_2 = r#"return await ws.workspace.proposeSibling({
        title: "M6 server folder sync part 2",
        baseRef: "feat/m7-stage2",
        initialPrompt: "Implement M6 server folder sync part 2."
    });"#;
    let apply_code =
        "return await ws.workspace.applyProposal({{PROMPT_ARG}}, { userRequested: true });";

    let behavior = json!({
        "rules": [
            {
                "ifPromptContains": "OPENCODE_PROPOSE_1",
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": propose_code_1, "summary": "propose sibling workspace 1" }
                },
                "response": "First proposal filed.",
                "emitToolBlocks": true,
                "opencodeExecuteShape": true,
                "opencodeExecuteKind": "other"
            },
            {
                "ifPromptContains": "OPENCODE_PROPOSE_2",
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": propose_code_2, "summary": "propose sibling workspace 2" }
                },
                "response": "Second proposal filed.",
                "emitToolBlocks": true,
                "opencodeExecuteShape": true,
                "opencodeExecuteKind": "other"
            },
            {
                "ifPromptContains": "OPENCODE_APPLY:",
                "promptArgPrefix": "OPENCODE_APPLY:",
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": apply_code, "summary": "apply sibling proposal" }
                },
                "responseFromToolResultText": true,
                "emitToolBlocks": true,
                "opencodeExecuteShape": true,
                "opencodeExecuteKind": "other"
            }
        ],
        "response": "plain response"
    })
    .to_string();

    let env: [(&str, &str); 3] = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("MOCK_AGENT_SCRIPT_PATH", &script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
    ];
    let child = spawn_serve(&data_dir, &env);
    let _daemon = Daemon {
        child,
        data_dir: data_dir.clone(),
    };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().expect("port")).unwrap();
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let cfg = client_config(&fingerprint);

    let mut sub = connect_ws(port, cfg.clone()).await;
    wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    let mut created_sub = connect_ws(port, cfg.clone()).await;
    wss_rpc(
        &mut created_sub,
        2,
        "events.subscribe",
        json!({ "eventTypes": ["workspace:created"] }),
    )
    .await;
    let mut rpc = connect_ws(port, cfg).await;
    let settings = wss_rpc(
        &mut rpc,
        3,
        "settings.update",
        json!({ "changes": [
            { "path": "workspaceApi.toonOutput", "value": false },
            { "path": "model.defaultProvider", "value": "mock" },
        ] }),
    )
    .await;
    assert_eq!(settings["applied"][0]["value"], json!(false), "{settings}");
    assert_eq!(settings["applied"][1]["value"], json!("mock"), "{settings}");

    let created = wss_rpc(
        &mut rpc,
        10,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "OpenCodeProposer", "model": "default", "provider": "mock" }),
    )
    .await;
    let agent_id = created["agent"]["id"].as_str().unwrap().to_string();

    // Turn 1: first proposal via OpenCode execute (`kind: "other"`).
    let (proposal_id_1, idempotency_key_1, _msg_1) = run_opencode_propose_turn(
        &mut rpc,
        &mut sub,
        20,
        &ws_id,
        &agent_id,
        "OPENCODE_PROPOSE_1",
    )
    .await;

    // Turn 2: apply first proposal by proposalId.
    let apply_text_1 =
        run_opencode_apply_turn(&mut rpc, &mut sub, 30, &ws_id, &agent_id, &proposal_id_1).await;
    let apply_1: Value = serde_json::from_str(&apply_text_1)
        .unwrap_or_else(|e| panic!("apply by proposalId returned non-JSON ({e}): {apply_text_1}"));
    assert_eq!(apply_1["ok"], true, "{apply_1:#}");
    assert_eq!(apply_1["proposalId"], proposal_id_1, "{apply_1:#}");
    assert_eq!(apply_1["outcome"], "applied", "{apply_1:#}");
    assert_eq!(
        apply_1["workspace"]["title"], "M6 server folder sync",
        "{apply_1:#}"
    );
    let created_ws_1 = apply_1["workspace"]["id"]
        .as_str()
        .expect("created workspace 1 id")
        .to_string();
    assert_ne!(created_ws_1, ws_id);

    let created_event_1 = loop {
        let frame = wss_event(&mut created_sub, 30).await;
        let ev = &frame["params"]["event"];
        if ev["type"] == "workspace:created" && ev["data"]["workspaceId"] == created_ws_1 {
            break ev["data"].clone();
        }
    };
    assert_eq!(created_event_1["origin"]["proposalId"], proposal_id_1);

    let listed = wss_rpc(&mut rpc, 35, "workspace.list", json!({})).await;
    assert_eq!(
        listed["workspaces"].as_array().map(Vec::len),
        Some(2),
        "exactly one sibling workspace created: {listed:#}"
    );

    // Turn 3: retry by proposalId must resolve idempotently without creating a duplicate.
    let retry_text_1 =
        run_opencode_apply_turn(&mut rpc, &mut sub, 40, &ws_id, &agent_id, &proposal_id_1).await;
    let retry_1: Value = serde_json::from_str(&retry_text_1)
        .unwrap_or_else(|e| panic!("retry by proposalId returned non-JSON ({e}): {retry_text_1}"));
    assert_eq!(retry_1["ok"], true, "{retry_1:#}");
    assert_eq!(retry_1["proposalId"], proposal_id_1, "{retry_1:#}");
    assert_eq!(retry_1["outcome"], "applied", "{retry_1:#}");
    assert_eq!(retry_1["alreadyResolved"], true, "{retry_1:#}");

    // Turn 4: retry by already-applied idempotencyKey must not create a duplicate.
    let retry_key_text_1 = run_opencode_apply_turn(
        &mut rpc,
        &mut sub,
        50,
        &ws_id,
        &agent_id,
        &idempotency_key_1,
    )
    .await;
    assert!(
        retry_key_text_1.contains("Error:"),
        "resolved idempotencyKey retry should error cleanly: {retry_key_text_1}"
    );
    let listed = wss_rpc(&mut rpc, 55, "workspace.list", json!({})).await;
    assert_eq!(
        listed["workspaces"].as_array().map(Vec::len),
        Some(2),
        "retries must never create a duplicate workspace: {listed:#}"
    );

    // Turn 5: second proposal via OpenCode execute (`kind: "other"`).
    let (proposal_id_2, idempotency_key_2, _msg_2) = run_opencode_propose_turn(
        &mut rpc,
        &mut sub,
        60,
        &ws_id,
        &agent_id,
        "OPENCODE_PROPOSE_2",
    )
    .await;
    assert_ne!(proposal_id_2, proposal_id_1);
    assert_ne!(idempotency_key_2, idempotency_key_1);

    // Turn 6: apply second proposal by idempotencyKey.
    let apply_text_2 = run_opencode_apply_turn(
        &mut rpc,
        &mut sub,
        70,
        &ws_id,
        &agent_id,
        &idempotency_key_2,
    )
    .await;
    let apply_2: Value = serde_json::from_str(&apply_text_2).unwrap_or_else(|e| {
        panic!("apply by idempotencyKey returned non-JSON ({e}): {apply_text_2}")
    });
    assert_eq!(apply_2["ok"], true, "{apply_2:#}");
    assert_eq!(apply_2["proposalId"], proposal_id_2, "{apply_2:#}");
    assert_eq!(apply_2["outcome"], "applied", "{apply_2:#}");
    assert_eq!(
        apply_2["workspace"]["title"], "M6 server folder sync part 2",
        "{apply_2:#}"
    );
    let created_ws_2 = apply_2["workspace"]["id"]
        .as_str()
        .expect("created workspace 2 id")
        .to_string();
    assert_ne!(created_ws_2, ws_id);
    assert_ne!(created_ws_2, created_ws_1);

    // Turn 7: retry second proposal by proposalId -> idempotent, still 3 workspaces total.
    let retry_text_2 =
        run_opencode_apply_turn(&mut rpc, &mut sub, 80, &ws_id, &agent_id, &proposal_id_2).await;
    let retry_2: Value = serde_json::from_str(&retry_text_2)
        .unwrap_or_else(|e| panic!("retry 2 returned non-JSON ({e}): {retry_text_2}"));
    assert_eq!(retry_2["ok"], true, "{retry_2:#}");
    assert_eq!(retry_2["proposalId"], proposal_id_2, "{retry_2:#}");
    assert_eq!(retry_2["outcome"], "applied", "{retry_2:#}");
    assert_eq!(retry_2["alreadyResolved"], true, "{retry_2:#}");

    let listed = wss_rpc(&mut rpc, 85, "workspace.list", json!({})).await;
    assert_eq!(
        listed["workspaces"].as_array().map(Vec::len),
        Some(3),
        "two distinct proposals created exactly two sibling workspaces: {listed:#}"
    );
    let lite = wss_rpc(&mut rpc, 86, "agent.get", json!({ "agentId": agent_id })).await;
    assert_eq!(
        lite["agent"]["metadata"]["proposalResolutions"],
        json!({
            proposal_id_1.as_str(): "applied",
            proposal_id_2.as_str(): "applied",
        }),
        "{lite:#}"
    );
    assert_eq!(
        lite["agent"]["metadata"]["proposalCreatedWorkspaces"],
        json!({
            proposal_id_1.as_str(): created_ws_1,
            proposal_id_2.as_str(): created_ws_2,
        }),
        "{lite:#}"
    );
}
