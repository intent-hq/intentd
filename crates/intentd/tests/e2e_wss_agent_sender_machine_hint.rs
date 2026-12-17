//! E2E test for sender-machine hints in remote mode (including desktop + mobile
//! device switches, `workspace.create` initial prompt, and local UDS -> mobile
//! -> local UDS round-trip) over the real `intentd serve` UDS + WSS listeners.

#![cfg(unix)]

use crate::common;

use std::path::Path;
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
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpStream, UnixStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

const TOKEN: &str = "dadadadadadadadadadadadadadadadadadadadadadadadadadadadadadadada";

type Ws = WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>;

struct Daemon {
    child: GuardedChild,
    data_dir: tempfile::TempDir,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill_tree();
        let log_path = self.data_dir.path().join("daemon.log");
        if let Ok(log) = std::fs::read_to_string(&log_path) {
            if !log.is_empty() {
                eprintln!("=== DAEMON LOG ===\n{log}\n=== END LOG ===");
            }
        }
    }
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
            // timing-guard: poll interval while waiting for the daemon UDS socket to bind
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
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let digest = Sha256::digest(end_entity.as_ref());
        let actual: String = digest
            .iter()
            .map(|b| format!("{b:02X}"))
            .collect::<Vec<_>>()
            .join(":");
        if actual == self.fingerprint {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::General(format!(
                "fingerprint mismatch: {actual}"
            )))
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

async fn wss_connect(port: u16, cfg: Arc<ClientConfig>) -> Ws {
    let url = format!("wss://localhost:{port}/ws?token={TOKEN}");
    common::wss_connect_with_retry(port, cfg, &url).await
}

async fn wss_rpc(ws: &mut Ws, id: i64, method: &str, params: Value) -> Value {
    let req = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
    ws.send(Message::Text(req.to_string().into()))
        .await
        .expect("send");
    loop {
        let msg = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            ws.next(),
        )
        .await
        .expect("ws rpc timeout")
        .expect("ws closed")
        .expect("ws error");
        if let Message::Text(text) = msg {
            let v: Value = serde_json::from_str(&text).expect("invalid json");
            if v["id"] == id {
                return v;
            }
        }
    }
}

struct UdsClient {
    reader: BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: tokio::net::unix::OwnedWriteHalf,
}

impl UdsClient {
    async fn connect(socket: &Path) -> Self {
        let stream = UnixStream::connect(socket).await.expect("uds connect");
        let (r, w) = stream.into_split();
        Self {
            reader: BufReader::new(r),
            writer: w,
        }
    }

    async fn rpc(&mut self, id: i64, method: &str, params: Value) -> Value {
        let req = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        self.writer
            .write_all(format!("{req}\n").as_bytes())
            .await
            .expect("uds write");
        self.writer.flush().await.expect("uds flush");
        let mut line = String::new();
        loop {
            line.clear();
            let n = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(10)),
                self.reader.read_line(&mut line),
            )
            .await
            .expect("uds rpc timeout")
            .expect("uds read");
            assert!(n > 0, "uds closed unexpectedly");
            let v: Value = serde_json::from_str(&line).expect("uds json");
            if v["id"] == id {
                return v;
            }
        }
    }
}

async fn await_stream_end(sub: &mut Ws, agent_id: &str) {
    for _ in 0..120 {
        let next = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(30)),
            sub.next(),
        )
        .await
        .expect("wss event timed out");
        if let Some(Ok(Message::Text(text))) = next {
            let frame: Value = serde_json::from_str(&text).expect("json frame");
            if frame["method"] == "events.event" {
                let ev = &frame["params"]["event"];
                if ev["type"] == "agent:stream:end" && ev["data"]["agentId"] == agent_id {
                    return;
                }
            }
        }
    }
    panic!("agent:stream:end not observed for agent {agent_id}");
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

fn read_prompt_log(path: &Path) -> Vec<String> {
    let raw = std::fs::read_to_string(path).expect("read prompt log");
    raw.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            let v: Value = serde_json::from_str(l).expect("prompt log json");
            v["text"].as_str().expect("text").to_string()
        })
        .collect()
}

#[tokio::test]
async fn sender_machine_hint_tracks_remote_desktop_mobile_and_local_uds_switches() {
    let Some(script) = gate("sender machine hint E2E") else {
        return;
    };

    let data_dir_guard = common::test_tempdir_in("/tmp", "itd-sender-hint-");
    let data_dir = data_dir_guard.path().to_path_buf();
    let socket = data_dir.join("intentd.sock");
    let prompt_log = data_dir.join("prompt-log.jsonl");
    let prompt_log_str = prompt_log.to_string_lossy().into_owned();
    let behavior = json!({ "response": "ok" }).to_string();

    let _daemon = Daemon {
        data_dir: data_dir_guard,
        child: spawn_serve(
            &data_dir,
            &[
                ("INTENTD_AUTH_TOKEN", TOKEN),
                ("MOCK_AGENT_SCRIPT_PATH", &script),
                ("MOCK_AGENT_BEHAVIOR", &behavior),
                ("MOCK_AGENT_PROMPT_LOG", &prompt_log_str),
            ],
        ),
    };
    assert!(await_uds(&socket).await, "daemon did not start");

    let status = common::await_wss_status(&socket).await;
    let fp = status["result"]["fingerprint"].as_str().expect("fp");
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("port fits u16");
    let cfg = client_config(fp);

    let mut sub = wss_connect(port, cfg.clone()).await;
    let sub_resp = wss_rpc(
        &mut sub,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"] }),
    )
    .await;
    assert!(
        sub_resp["result"]["subscriptionId"].is_string(),
        "{sub_resp}"
    );

    // Connect four distinct clients:
    // 1. Remote Desktop (WSS)
    let mut remote_mbp = wss_connect(port, cfg.clone()).await;
    let _ = wss_rpc(
        &mut remote_mbp,
        1,
        "client.hello",
        json!({
            "clientId": "mbp-remote",
            "name": "Intent Desktop",
            "prettyHostname": "Clement's MacBook Pro",
            "hostname": "clements-mbp.local",
            "deviceKind": "laptop",
        }),
    )
    .await;

    // 2. Mobile iOS (WSS, matches real iOS client.hello without hostname)
    let mut ios_phone = wss_connect(port, cfg.clone()).await;
    let _ = wss_rpc(
        &mut ios_phone,
        1,
        "client.hello",
        json!({
            "clientId": "ios-phone",
            "name": "Intent",
            "deviceKind": "phone",
        }),
    )
    .await;

    // 3. Mobile Android (WSS, matches real Android client.hello)
    let mut android_phone = wss_connect(port, cfg.clone()).await;
    let _ = wss_rpc(
        &mut android_phone,
        1,
        "client.hello",
        json!({
            "clientId": "android-phone",
            "name": "Intent Android",
            "deviceKind": "phone",
        }),
    )
    .await;

    // 4. Local Desktop (UDS)
    let mut local_studio = UdsClient::connect(&socket).await;
    let _ = local_studio
        .rpc(
            1,
            "client.hello",
            json!({
                "clientId": "studio-local",
                "name": "Intent Desktop",
                "prettyHostname": "Clement's Mac Studio",
                "hostname": "studio.local",
                "deviceKind": "macStudio",
            }),
        )
        .await;

    // --- Scenario A: Remote WSS chat started via workspace.create initialAgent ---
    let created = wss_rpc(
        &mut remote_mbp,
        2,
        "workspace.create",
        json!({
            "title": "Remote desktop files",
            "branch": "main",
            "skipWorktree": true,
            "initialAgent": {
                "name": "Remote Helper",
                "provider": "mock",
                "model": "default",
                "prompt": "TURN_1_REMOTE_MBP",
            }
        }),
    )
    .await;
    assert!(created.get("error").is_none(), "{created}");
    let ws_a = created["result"]["workspace"]["id"]
        .as_str()
        .expect("ws id")
        .to_string();
    let agent_a = created["result"]["initialAgent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();
    await_stream_end(&mut sub, &agent_a).await;

    // Turn 2 from the SAME remote desktop -> no repeat hint.
    let send2 = wss_rpc(
        &mut remote_mbp,
        3,
        "agent.sendMessage",
        json!({ "workspaceId": ws_a, "agentId": agent_a, "content": "TURN_2_SAME_MBP" }),
    )
    .await;
    assert!(send2.get("error").is_none(), "{send2}");
    await_stream_end(&mut sub, &agent_a).await;

    // Turn 3 from iOS mobile -> switched device hint.
    let send3 = wss_rpc(
        &mut ios_phone,
        2,
        "agent.sendMessage",
        json!({ "workspaceId": ws_a, "agentId": agent_a, "content": "TURN_3_IOS" }),
    )
    .await;
    assert!(send3.get("error").is_none(), "{send3}");
    await_stream_end(&mut sub, &agent_a).await;

    // Turn 4 from SAME iOS mobile -> no repeat hint.
    let send4 = wss_rpc(
        &mut ios_phone,
        3,
        "agent.sendMessage",
        json!({ "workspaceId": ws_a, "agentId": agent_a, "content": "TURN_4_SAME_IOS" }),
    )
    .await;
    assert!(send4.get("error").is_none(), "{send4}");
    await_stream_end(&mut sub, &agent_a).await;

    // Turn 5 from Android mobile -> switched device hint.
    let send5 = wss_rpc(
        &mut android_phone,
        2,
        "agent.sendMessage",
        json!({ "workspaceId": ws_a, "agentId": agent_a, "content": "TURN_5_ANDROID" }),
    )
    .await;
    assert!(send5.get("error").is_none(), "{send5}");
    await_stream_end(&mut sub, &agent_a).await;

    // Turn 6 back to remote desktop -> switched device hint.
    let send6 = wss_rpc(
        &mut remote_mbp,
        4,
        "agent.sendMessage",
        json!({ "workspaceId": ws_a, "agentId": agent_a, "content": "TURN_6_BACK_MBP" }),
    )
    .await;
    assert!(send6.get("error").is_none(), "{send6}");
    await_stream_end(&mut sub, &agent_a).await;

    // --- Scenario B: Purely local UDS chat -> switches to mobile -> back to local UDS ---
    let created_local = local_studio
        .rpc(
            2,
            "workspace.create",
            json!({
                "title": "Local studio work",
                "branch": "main",
                "skipWorktree": true,
                "initialAgent": {
                    "name": "Local Helper",
                    "provider": "mock",
                    "model": "default",
                    "prompt": "TURN_7_LOCAL_UDS",
                }
            }),
        )
        .await;
    assert!(created_local.get("error").is_none(), "{created_local}");
    let ws_b = created_local["result"]["workspace"]["id"]
        .as_str()
        .expect("ws b")
        .to_string();
    let agent_b = created_local["result"]["initialAgent"]["id"]
        .as_str()
        .expect("agent b")
        .to_string();
    await_stream_end(&mut sub, &agent_b).await;

    let send8 = wss_rpc(
        &mut ios_phone,
        4,
        "agent.sendMessage",
        json!({ "workspaceId": ws_b, "agentId": agent_b, "content": "TURN_8_LOCAL_TO_IOS" }),
    )
    .await;
    assert!(send8.get("error").is_none(), "{send8}");
    await_stream_end(&mut sub, &agent_b).await;

    let send9 = local_studio
        .rpc(
            3,
            "agent.sendMessage",
            json!({ "workspaceId": ws_b, "agentId": agent_b, "content": "TURN_9_BACK_TO_LOCAL_UDS" }),
        )
        .await;
    assert!(send9.get("error").is_none(), "{send9}");
    await_stream_end(&mut sub, &agent_b).await;

    let prompts = read_prompt_log(&prompt_log);
    assert_eq!(prompts.len(), 9, "expected 9 prompts: {prompts:#?}");

    assert!(
        prompts[0].contains(
            "[System: The user is messaging from Clement's MacBook Pro (laptop, hostname: clements-mbp.local).]"
        ),
        "turn 1 should carry initial remote desktop hint: {}",
        prompts[0]
    );
    assert!(
        !prompts[1].contains("[System: The user"),
        "turn 2 from same desktop must not repeat hint: {}",
        prompts[1]
    );
    assert!(
        prompts[2].contains(
            "[System: The user switched devices and is now messaging from a mobile phone \
             (previously Clement's MacBook Pro (laptop, hostname: clements-mbp.local)).]"
        ),
        "turn 3 should carry iOS switch hint: {}",
        prompts[2]
    );
    assert!(
        !prompts[3].contains("[System: The user"),
        "turn 4 from same iOS device must not repeat hint: {}",
        prompts[3]
    );
    assert!(
        prompts[4].contains(
            "[System: The user switched devices and is now messaging from an Android mobile phone \
             (previously a mobile phone).]"
        ),
        "turn 5 should carry Android switch hint: {}",
        prompts[4]
    );
    assert!(
        prompts[5].contains(
            "[System: The user switched devices and is now messaging from Clement's MacBook Pro \
             (laptop, hostname: clements-mbp.local) (previously an Android mobile phone).]"
        ),
        "turn 6 should carry return-to-MBP switch hint: {}",
        prompts[5]
    );

    // Scenario B assertions:
    assert!(
        !prompts[6].contains("[System: The user"),
        "turn 7 purely local UDS must not hint: {}",
        prompts[6]
    );
    assert!(
        prompts[7].contains("[System: The user is messaging from a mobile phone.]"),
        "turn 8 switching to iOS mobile should hint: {}",
        prompts[7]
    );
    assert!(
        prompts[8].contains(
            "[System: The user switched devices and is now messaging from Clement's Mac Studio \
             (hostname: studio.local) (previously a mobile phone).]"
        ),
        "turn 9 returning to local UDS should update from mobile: {}",
        prompts[8]
    );

    // Hint must stay ephemeral (never persisted on user rows or projected on agent.get).
    let got = wss_rpc(
        &mut remote_mbp,
        10,
        "agent.get",
        json!({ "workspaceId": ws_a, "agentId": agent_a }),
    )
    .await;
    assert!(
        got["result"]["agent"]["metadata"]
            .get("lastSenderMachineHint")
            .is_none(),
        "internal hint key must not leak onto AgentLite: {got}"
    );
    let session = wss_rpc(
        &mut remote_mbp,
        11,
        "agent.getSession",
        json!({ "workspaceId": ws_a, "agentId": agent_a }),
    )
    .await;
    assert!(
        session["result"]["session"]["metadata"]
            .get("lastSenderMachineHint")
            .is_none(),
        "internal hint key must not leak onto agent.getSession: {session}"
    );
    let conv = wss_rpc(
        &mut remote_mbp,
        12,
        "agent.getConversation",
        json!({ "workspaceId": ws_a, "agentId": agent_a }),
    )
    .await;
    let conv_text = conv.to_string();
    assert!(
        !conv_text.contains("[System: The user"),
        "hint must not mutate persisted transcript: {conv_text}"
    );
}
