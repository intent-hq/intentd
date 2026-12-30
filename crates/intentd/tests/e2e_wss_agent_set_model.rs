//! WSS e2e test for STAB-115: `agent.setModel` triggering provider respawn.
//!
//! Boots a real `intentd serve` (WSS listener enabled via config) against the mock ACP provider and
//! verifies that calling `agent.setModel` while a provider child is live causes
//! the next turn to respawn the child with the new model.
//!
//! Gated on `node` + the mock script; skips cleanly otherwise.

#![cfg(unix)]

use crate::common;

use intentd_test_support::GuardedChild;
use std::path::Path;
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
use tokio::net::{TcpStream, UnixStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

const TOKEN: &str = "efefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef";

struct Daemon {
    child: GuardedChild,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill_tree();
    }
}

fn temp_data_dir() -> tempfile::TempDir {
    common::test_tempdir_in("/tmp", "itd-wss-setmodel-")
}

fn spawn_serve(data_dir: &Path, listen: &str, env: &[(&str, &str)]) -> GuardedChild {
    let log = std::fs::File::create(data_dir.join("daemon.log")).expect("create daemon log");
    let workspaces_dir = data_dir.join("workspaces");
    std::fs::create_dir_all(&workspaces_dir).expect("mkdir hermetic workspaces dir");
    if listen != "uds" {
        common::enable_ws_api(data_dir);
    }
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

async fn connect_ws(
    port: u16,
    cfg: Arc<ClientConfig>,
) -> WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>> {
    let url = format!("wss://localhost:{port}/ws?token={TOKEN}");
    common::wss_connect_with_retry(port, cfg, &url).await
}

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

/// Read the live Antigravity catalog over `models.list`, tolerating a failed
/// probe (intent-hq/intent#4971). A probe that times out or whose adapter
/// exits is answered with the daemon's static fallback (`source: "static"`,
/// `models: []`, `warning`) — the designed degraded response, and under
/// package-level CPU load the fixed 4s `initialize` budget makes it a
/// reachable one — so asserting `models[0]` on the first response races the
/// probe and fails with an uninformative `Null`. The first read is a plain,
/// cache-honoring read so the identity/staleness assertions callers make stay
/// meaningful (a stale last-good list is still served as `source:
/// "antigravity"` + `stale: true`, never as `static`); only a static fallback
/// is re-read, with `forceRefresh` to bypass the 60s negative entry the failed
/// probe recorded. Panics with the last response (its `warning` names the
/// probe failure) once the budget is spent.
async fn antigravity_catalog<S>(ws: &mut WebSocketStream<S>, id: i64) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let deadline = tokio::time::Instant::now() + common::test_timeout(Duration::from_secs(45));
    let mut response = wss_rpc(ws, id, "models.list", json!({"providerId":"antigravity"})).await;
    let mut attempts = 1;
    while response["source"] == "static" {
        assert!(
            tokio::time::Instant::now() < deadline,
            "antigravity catalog probe kept failing after {attempts} attempts: {response}"
        );
        attempts += 1;
        response = wss_rpc(
            ws,
            id,
            "models.list",
            json!({"providerId":"antigravity","forceRefresh":true}),
        )
        .await;
    }
    response
}

/// Read the live Antigravity auth verdict over `host.providerAuthStatus`
/// (`force: true`), tolerating an inconclusive probe (intent-hq/intent#4971).
/// The auth probe is the same one-shot ACP `initialize` against the configured
/// executable, with the same fixed budget, and the wire folds a failed or
/// timed-out probe to `authenticated: null` — no reason travels with it, so a
/// single read under package-level CPU load cannot distinguish "not yet" from
/// "unauthenticated". Re-probes while the verdict is `null`; a `true` / `false`
/// verdict is returned as-is for the caller to assert. Panics with the last
/// response once the budget is spent (the retained daemon.log names the probe
/// failure).
async fn antigravity_auth_status<S>(ws: &mut WebSocketStream<S>, id: i64) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let deadline = tokio::time::Instant::now() + common::test_timeout(Duration::from_secs(45));
    let params = json!({"providerId":"antigravity","force":true});
    let mut response = wss_rpc(ws, id, "host.providerAuthStatus", params.clone()).await;
    let mut attempts = 1;
    while response["providers"][0]["authenticated"].is_null() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "antigravity auth probe stayed inconclusive after {attempts} attempts: {response}"
        );
        attempts += 1;
        response = wss_rpc(ws, id, "host.providerAuthStatus", params.clone()).await;
    }
    response
}

fn gate() -> Option<String> {
    let script = std::env::var("MOCK_AGENT_SCRIPT_PATH").unwrap_or_else(|_| {
        format!(
            "{}/tests/fixtures/mock-acp-agent.mjs",
            env!("CARGO_MANIFEST_DIR")
        )
    });
    if intent_providers::resolve_on_path("node").is_none() {
        eprintln!("skipping WSS setModel E2E: node not on PATH");
        return None;
    }
    if !std::path::Path::new(&script).exists() {
        eprintln!("skipping WSS setModel E2E: mock script missing at {script}");
        return None;
    }
    Some(script)
}

/// Exercise the real Antigravity registry/launch/session path with the existing
/// deterministic ACP fixture, including both cold load and recreation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn antigravity_catalog_override_change_and_restart_use_current_executable_over_wss() {
    use std::os::unix::fs::PermissionsExt;
    let Some(script) = gate() else { return };
    let node = intent_providers::resolve_on_path("node").unwrap();
    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let mut wrappers = Vec::new();
    for model in ["model-a", "model-b"] {
        let wrapper = data_dir.join(model);
        let catalog = json!({"configOptions":[{
            "id":"model", "name":"Model", "type":"select",
            "currentValue":model, "options":[{"value":model,"name":model}]
        }]});
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\nexport MOCK_AGENT_SESSION_RESULT='{}'\nexec '{}' '{}'\n",
                catalog,
                node.display(),
                script,
            ),
        )
        .unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
        wrappers.push(wrapper);
    }
    let env = [("INTENTD_AUTH_TOKEN", TOKEN)];
    let mut daemon = Daemon {
        child: spawn_serve(&data_dir, "both", &env),
    };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await);
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().unwrap()).unwrap();
    let mut rpc = connect_ws(
        port,
        client_config(status["result"]["fingerprint"].as_str().unwrap()),
    )
    .await;
    for (index, expected) in [(0, "model-a"), (1, "model-b"), (0, "model-a")] {
        wss_rpc(
            &mut rpc,
            1,
            "settings.update",
            json!({"changes":[{"path":"providers.paths","value":{"antigravity":wrappers[index]}}]}),
        )
        .await;
        let response = antigravity_catalog(&mut rpc, 2).await;
        assert_eq!(response["source"], "antigravity");
        assert_eq!(response["models"][0]["id"], expected, "{response}");
    }
    // Persist B's setting while the last saved catalog still belongs to A.
    wss_rpc(
        &mut rpc,
        3,
        "settings.update",
        json!({"changes":[{"path":"providers.paths","value":{"antigravity":wrappers[1]}}]}),
    )
    .await;
    drop(rpc);
    daemon.child.kill_tree().unwrap();
    daemon.child = spawn_serve(&data_dir, "both", &env);
    assert!(await_uds(&socket).await);
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().unwrap()).unwrap();
    let mut rpc = connect_ws(
        port,
        client_config(status["result"]["fingerprint"].as_str().unwrap()),
    )
    .await;
    let response = antigravity_catalog(&mut rpc, 4).await;
    assert_eq!(response["source"], "antigravity", "{response}");
    assert_eq!(response["models"][0]["id"], "model-b", "{response}");
    assert_eq!(response["models"][0]["isDefault"], true, "{response}");
    let workspace = wss_rpc(
        &mut rpc,
        5,
        "workspace.create",
        json!({"title":"Antigravity cache identity", "noPrompt":true}),
    )
    .await;
    let created = wss_rpc(&mut rpc, 6, "agent.create", json!({"workspaceId":workspace["workspace"]["id"],"name":"Cached default", "provider":"antigravity"})).await;
    assert_eq!(created["agent"]["model"], "model-b", "{created}");
}

/// Antigravity launches `agy acp` with the stored model applied through
/// `session/set_config_option`, never `authenticate` or a mode change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn antigravity_runs_agy_acp_and_applies_the_stored_model_over_wss() {
    use std::os::unix::fs::PermissionsExt;
    let Some(script) = gate() else { return };
    let node = intent_providers::resolve_on_path("node").unwrap();
    for load in [true, false] {
        let data_dir_guard = temp_data_dir();
        let data_dir = data_dir_guard.path().to_path_buf();
        let wrapper = data_dir.join("agy");
        std::fs::write(
            &wrapper,
            format!("#!/bin/sh\nexec '{}' '{}' \"$@\"\n", node.display(), script),
        )
        .unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(
            data_dir.join("config.toml"),
            format!(
                "[providers.paths]\nantigravity = \"{}\"\n",
                wrapper.display()
            ),
        )
        .unwrap();
        let log = data_dir.join("acp-rpc.jsonl");
        let behavior =
            json!({"advertiseLoadSession":load,"response":"antigravity fixture complete"})
                .to_string();
        let catalog = json!({"models":{"currentModelId":"gemini-3.8-flash-medium","availableModels":[
            {"modelId":"gemini-3.8-flash-medium","name":"Gemini 3.8 Flash (Medium)"},
            {"modelId":"gemini-3.8-flash-low","name":"Gemini 3.8 Flash (Low)"},
            {"modelId":"gemini-4-carbon-medium","name":"Gemini 4 Carbon (Medium)"}
        ]},"configOptions":[{"id":"model","category":"model","name":"Model","type":"select","currentValue":"gemini-3.8-flash","options":[
            {"value":"gemini-3.8-flash","name":"Gemini 3.8 Flash"},
            {"value":"gemini-4-carbon","name":"Gemini 4 Carbon"}
        ]},{"id":"thought_level","category":"thought_level","name":"Thinking Level","type":"select","currentValue":"medium","options":[
            {"value":"low","name":"Low"},{"value":"medium","name":"Medium"},{"value":"high","name":"High"}
        ]}]})
        .to_string();
        let child = spawn_serve(
            &data_dir,
            "both",
            &[
                ("INTENTD_AUTH_TOKEN", TOKEN),
                ("MOCK_AGENT_BEHAVIOR", &behavior),
                ("MOCK_AGENT_SESSION_RESULT", &catalog),
                ("MOCK_AGENT_RPC_LOG", log.to_str().unwrap()),
            ],
        );
        let _daemon = Daemon { child };
        let socket = data_dir.join("intentd.sock");
        assert!(await_uds(&socket).await, "daemon did not start");
        let status = common::await_wss_status(&socket).await;
        let port = u16::try_from(status["result"]["port"].as_u64().unwrap()).unwrap();
        let cfg = client_config(status["result"]["fingerprint"].as_str().unwrap());
        let mut rpc = connect_ws(port, cfg.clone()).await;
        let discovered = wss_rpc(&mut rpc, 2, "host.providerDiscovery", json!({})).await;
        let provider = discovered["providers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "antigravity")
            .unwrap();
        assert_eq!(provider["installed"], true);
        assert_eq!(provider["command"], "agy");
        let authenticated = antigravity_auth_status(&mut rpc, 3).await;
        assert_eq!(
            authenticated["providers"],
            json!([{"id":"antigravity","authenticated":true}])
        );
        let models = antigravity_catalog(&mut rpc, 4).await;
        let ids: Vec<_> = models["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["gemini-3.8-flash", "gemini-4-carbon"], "{models}");
        assert_eq!(models["models"][0]["isDefault"], true);
        assert_eq!(
            models["models"][0]["effortLevels"],
            json!(["low", "medium", "high"])
        );
        let workspace = wss_rpc(
            &mut rpc,
            10,
            "workspace.create",
            json!({"title":"Antigravity session test","noPrompt":true}),
        )
        .await;
        let workspace_id = workspace["workspace"]["id"].as_str().unwrap();
        let mut events = connect_ws(port, cfg).await;
        wss_rpc(
            &mut events,
            1,
            "events.subscribe",
            json!({"workspaceId":workspace_id,"eventTypes":["agent:*"]}),
        )
        .await;
        let created = wss_rpc(&mut rpc, 11, "agent.create", json!({"workspaceId":workspace_id,"name":"Antigravity fixture","provider":"antigravity","model":"gemini-3.8-flash"})).await;
        let agent = created["agent"]["id"].as_str().unwrap();
        for (turn, model) in [(0, "gemini-3.8-flash"), (1, "gemini-4-carbon")] {
            if turn == 1 {
                wss_rpc(&mut rpc, 12, "agent.setModel", json!({"workspaceId":workspace_id,"agentId":agent,"providerId":"antigravity","modelId":model})).await;
            }
            wss_rpc(&mut rpc, 20 + turn, "agent.sendMessage", json!({"workspaceId":workspace_id,"agentId":agent,"content":format!("test turn {turn}")})).await;
            timeout(common::test_timeout(Duration::from_secs(40)), async {
                loop {
                    if let Some(Ok(Message::Text(text))) = events.next().await {
                        let frame: Value = serde_json::from_str(&text).unwrap();
                        let event = &frame["params"]["event"];
                        if event["data"]["agentId"] == agent {
                            assert_ne!(event["type"], "agent:failed", "session error: {event}");
                            if event["type"] == "agent:idle" {
                                break;
                            }
                        }
                    }
                }
            })
            .await
            .expect("Antigravity turn must finish");
        }
        let calls: Vec<Value> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(!calls
            .iter()
            .any(|call| call["method"] == "authenticate" || call["method"] == "session/set_mode"));
        let prompts: Vec<_> = calls
            .iter()
            .filter(|call| call["method"] == "session/prompt")
            .collect();
        assert_eq!(prompts.len(), 2, "one prompt per turn: {calls:?}");
        assert_ne!(
            prompts[0]["pid"], prompts[1]["pid"],
            "model change respawns"
        );
        for (prompt, model) in prompts.iter().zip(["gemini-3.8-flash", "gemini-4-carbon"]) {
            assert_eq!(
                prompt["argv"],
                json!(["acp"]),
                "sessions use the default app data"
            );
            let process: Vec<_> = calls
                .iter()
                .filter(|call| call["pid"] == prompt["pid"])
                .collect();
            let selected = process
                .iter()
                .position(|call| {
                    call["method"] == "session/set_config_option"
                        && call["params"]["configId"] == "model"
                })
                .unwrap();
            let sent = process
                .iter()
                .position(|call| call["method"] == "session/prompt")
                .unwrap();
            assert!(selected < sent);
            assert_eq!(process[selected]["params"]["value"], model);
            let opened = process
                .iter()
                .find(|call| call["method"] == "session/new" || call["method"] == "session/load")
                .unwrap();
            assert!(opened["params"]["mcpServers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|server| server["name"] == "workspace-mcp"));
        }
        assert!(
            calls
                .iter()
                .filter(|call| call["method"] == "session/new")
                .all(|call| {
                    let argv = call["argv"].as_array().map(Vec::as_slice);
                    matches!(argv, Some([a]) if a == "acp")
                        || matches!(
                            argv,
                            Some([a, flag, dir])
                                if a == "acp"
                                    && flag == "--gemini-dir"
                                    && dir
                                        .as_str()
                                        .is_some_and(|p| p.contains("intentd-antigravity-probe-"))
                        )
                }),
            "probes run in an isolated ephemeral --gemini-dir: {calls:?}"
        );
        let agent_session = calls
            .iter()
            .find(|call| {
                call["method"] == "session/new"
                    && matches!(call["argv"].as_array().map(Vec::as_slice), Some([a]) if a == "acp")
            })
            .expect("the agent opens a session/new");
        assert!(
            agent_session["params"]["_meta"]["antigravity"]["systemPrompt"]["append"]
                .as_str()
                .is_some_and(|append| {
                    !append.trim().is_empty()
                        && append.contains(intent_acp::WORKSPACE_API_SYSTEM_PROMPT_HEADING)
                        && append.contains(intent_providers::ANTIGRAVITY_SUBAGENT_PROMPT_NOTE)
                }),
            "instructions, ws.* reference, and native-subagent restriction ride agy's systemPrompt.append: {agent_session}"
        );
        assert_eq!(
            agent_session["params"]["_meta"]["antigravity"]["eagerMcpServers"],
            json!([intent_acp::WORKSPACE_MCP_SERVER_NAME]),
            "session/new opts workspace-mcp into eager loading: {agent_session}"
        );
        assert!(
            !prompts[0]["params"]["prompt"]
                .to_string()
                .contains("<system>"),
            "no first-turn <system> copy"
        );
        if load {
            assert!(
                !prompts[1]["params"]["prompt"]
                    .to_string()
                    .contains(intent_acp::WORKSPACE_API_SYSTEM_PROMPT_HEADING),
                "post-upgrade resumed session already received the reference on session/new"
            );
        }
        let load_session = calls.iter().find(|call| call["method"] == "session/load");
        assert_eq!(load_session.is_some(), load);
        if let Some(load_session) = load_session {
            assert_eq!(
                load_session["params"]["_meta"]["antigravity"]["eagerMcpServers"],
                json!([intent_acp::WORKSPACE_MCP_SERVER_NAME]),
                "session/load opts workspace-mcp into eager loading: {load_session}"
            );
            assert!(
                load_session["params"]["_meta"]["antigravity"]["systemPrompt"].is_null(),
                "session/load does not resend systemPrompt.append: {load_session}"
            );
        }
        let agent = wss_rpc(
            &mut rpc,
            40,
            "agent.get",
            json!({"workspaceId":workspace_id,"agentId":agent}),
        )
        .await;
        assert_eq!(agent["agent"]["provider"], "antigravity");
        assert_eq!(agent["agent"]["model"], "gemini-4-carbon");
    }
}

/// Regression: an Antigravity session created before `truncates_tool_descriptions`
/// was enabled has an existing `acp_session_id` whose original `session/new`
/// `systemPrompt.append` lacked `# Workspace API Reference`. When resumed via
/// `session/load` on this build, the compact tool description points at that
/// section, so the first resumed turn delivers the reference once as a
/// `<system>` block, and subsequent turns do not repeat it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn antigravity_resumed_pre_upgrade_session_receives_workspace_api_reference_once_over_wss() {
    use std::os::unix::fs::PermissionsExt;
    async fn wait_idle(
        events: &mut WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>,
        agent: &str,
    ) {
        timeout(common::test_timeout(Duration::from_secs(40)), async {
            loop {
                if let Some(Ok(Message::Text(text))) = events.next().await {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    let event = &frame["params"]["event"];
                    if event["data"]["agentId"] == agent {
                        assert_ne!(event["type"], "agent:failed", "session error: {event}");
                        if event["type"] == "agent:idle" {
                            break;
                        }
                    }
                }
            }
        })
        .await
        .expect("Antigravity turn must finish");
    }
    let Some(script) = gate() else { return };
    let node = intent_providers::resolve_on_path("node").unwrap();
    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let wrapper = data_dir.join("agy");
    std::fs::write(
        &wrapper,
        format!("#!/bin/sh\nexec '{}' '{}' \"$@\"\n", node.display(), script),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(
        data_dir.join("config.toml"),
        format!(
            "[providers.paths]\nantigravity = \"{}\"\n",
            wrapper.display()
        ),
    )
    .unwrap();
    let log = data_dir.join("acp-rpc.jsonl");
    let behavior =
        json!({"advertiseLoadSession":true,"response":"antigravity resume ok"}).to_string();
    let catalog = json!({"models":{"currentModelId":"gemini-3.8-flash-medium","availableModels":[
        {"modelId":"gemini-3.8-flash-medium","name":"Gemini 3.8 Flash (Medium)"},
        {"modelId":"gemini-4-carbon-medium","name":"Gemini 4 Carbon (Medium)"}
    ]},"configOptions":[{"id":"model","category":"model","name":"Model","type":"select","currentValue":"gemini-3.8-flash","options":[
        {"value":"gemini-3.8-flash","name":"Gemini 3.8 Flash"},
        {"value":"gemini-4-carbon","name":"Gemini 4 Carbon"}
    ]},{"id":"thought_level","category":"thought_level","name":"Thinking Level","type":"select","currentValue":"medium","options":[
        {"value":"low","name":"Low"},{"value":"medium","name":"Medium"},{"value":"high","name":"High"}
    ]}]})
    .to_string();
    let env = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("MOCK_AGENT_BEHAVIOR", behavior.as_str()),
        ("MOCK_AGENT_SESSION_RESULT", catalog.as_str()),
        ("MOCK_AGENT_RPC_LOG", log.to_str().unwrap()),
    ];
    let socket = data_dir.join("intentd.sock");

    // Turn 0 establishes a persisted `acp_session_id`, then the first daemon
    // stops so we can rewrite `system_prompt` offline (modelling an upgrade
    // restart) without racing a live SQLite writer.
    let (workspace_id, agent) = {
        let _daemon = Daemon {
            child: spawn_serve(&data_dir, "both", &env),
        };
        assert!(await_uds(&socket).await, "daemon did not start");
        let status = common::await_wss_status(&socket).await;
        let port = u16::try_from(status["result"]["port"].as_u64().unwrap()).unwrap();
        let cfg = client_config(status["result"]["fingerprint"].as_str().unwrap());
        let mut rpc = connect_ws(port, cfg.clone()).await;
        let _ = antigravity_catalog(&mut rpc, 4).await;
        let workspace = wss_rpc(
            &mut rpc,
            10,
            "workspace.create",
            json!({"title":"Antigravity pre-upgrade resume","noPrompt":true}),
        )
        .await;
        let workspace_id = workspace["workspace"]["id"].as_str().unwrap().to_owned();
        let mut events = connect_ws(port, cfg).await;
        wss_rpc(
            &mut events,
            1,
            "events.subscribe",
            json!({"workspaceId":workspace_id,"eventTypes":["agent:*"]}),
        )
        .await;
        let created = wss_rpc(
            &mut rpc,
            11,
            "agent.create",
            json!({"workspaceId":workspace_id,"name":"Pre-upgrade Antigravity","provider":"antigravity","model":"gemini-3.8-flash"}),
        )
        .await;
        let agent = created["agent"]["id"].as_str().unwrap().to_owned();

        wss_rpc(
            &mut rpc,
            20,
            "agent.sendMessage",
            json!({"workspaceId":workspace_id,"agentId":agent,"content":"turn 0"}),
        )
        .await;
        wait_idle(&mut events, &agent).await;
        (workspace_id, agent)
    };
    let _ = std::fs::remove_file(&socket);

    // Simulate a pre-upgrade session: rewrite the persisted `system_prompt` to
    // omit `# Workspace API Reference` while keeping `acp_session_id` intact,
    // then restart the daemon so Turn 1 resumes via `session/load`.
    let _daemon = common::seed_then_start(
        &data_dir,
        async |store, _| {
            store
                .set_agent_session_system_prompt(
                    &intent_core::WorkspaceId::from(workspace_id.as_str()),
                    &intent_core::AgentId::from(agent.as_str()),
                    "Pre-upgrade instructions without workspace API reference.",
                )
                .await
                .expect("seed pre-upgrade system_prompt");
        },
        async |()| Daemon {
            child: spawn_serve(&data_dir, "both", &env),
        },
    )
    .await;
    assert!(await_uds(&socket).await, "restarted daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().unwrap()).unwrap();
    let cfg = client_config(status["result"]["fingerprint"].as_str().unwrap());
    let mut rpc = connect_ws(port, cfg.clone()).await;
    let mut events = connect_ws(port, cfg).await;
    wss_rpc(
        &mut events,
        1,
        "events.subscribe",
        json!({"workspaceId":workspace_id,"eventTypes":["agent:*"]}),
    )
    .await;

    // Turn 1 resumes via `session/load` and must deliver `# Workspace API Reference` once.
    wss_rpc(
        &mut rpc,
        22,
        "agent.sendMessage",
        json!({"workspaceId":workspace_id,"agentId":agent,"content":"turn 1 after upgrade"}),
    )
    .await;
    wait_idle(&mut events, &agent).await;

    // Turn 2 runs on the resumed session and must not repeat the reference.
    wss_rpc(
        &mut rpc,
        23,
        "agent.sendMessage",
        json!({"workspaceId":workspace_id,"agentId":agent,"content":"turn 2 steady state"}),
    )
    .await;
    wait_idle(&mut events, &agent).await;

    let calls: Vec<Value> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        calls.iter().any(|call| call["method"] == "session/load"),
        "turn 1 must resume through session/load: {calls:?}"
    );
    let prompts: Vec<_> = calls
        .iter()
        .filter(|call| call["method"] == "session/prompt")
        .collect();
    assert_eq!(prompts.len(), 3, "three turns expected: {calls:?}");
    let turn1_prompt = prompts[1]["params"]["prompt"].to_string();
    assert!(
        turn1_prompt.contains("<system>")
            && turn1_prompt.contains(intent_acp::WORKSPACE_API_SYSTEM_PROMPT_HEADING),
        "first resumed turn must deliver the missing Workspace API reference once: {turn1_prompt}"
    );
    let turn2_prompt = prompts[2]["params"]["prompt"].to_string();
    assert!(
        !turn2_prompt.contains(intent_acp::WORKSPACE_API_SYSTEM_PROMPT_HEADING),
        "subsequent turns must not repeat the Workspace API reference: {turn2_prompt}"
    );
}

/// End-to-end Antigravity API key profile & Default key lifecycle over WSS:
/// - `providers.catalog` advertises `supportsProfiles: true` for `antigravity`.
/// - Creating an `antigravity` profile with `GEMINI_API_KEY` + `GOOGLE_GEMINI_BASE_URL`
///   runs probes and agent launches with `--gemini-dir` seeded with
///   `antigravity-cli/settings.json` (`{"modelProvider":"gemini"}`) and does not
///   leak `INTENTD_ANTIGRAVITY_GEMINI_DIR`.
/// - `host.providerTestPrompt` rejects a streamed `⚠ agent executor error: ... API key not valid`
///   response with `reason: "auth-required"` and accepts a valid response.
/// - Setting `GEMINI_API_KEY` on Antigravity Default (`providers.profiles.updateDefault`)
///   also routes Default launches into `~/.intent/antigravity-api-key/default-<digest>`.
#[cfg(unix)]
#[tokio::test]
async fn antigravity_api_key_profile_and_default_use_isolated_gemini_dir_over_wss() {
    use std::os::unix::fs::PermissionsExt;
    let Some(script) = gate() else { return };
    let node = intent_providers::resolve_on_path("node").unwrap();
    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let home_dir = data_dir.join("home");
    std::fs::create_dir_all(&home_dir).unwrap();
    let env_log = data_dir.join("agy-launch.jsonl");
    let wrapper = data_dir.join("agy");
    std::fs::write(
        &wrapper,
        format!(
            r#"#!/bin/sh
if [ "$1" = --version ]; then echo 1.5.25; exit 0; fi
gemini_dir=""
for a in "$@"; do
  if [ "$prev" = --gemini-dir ]; then gemini_dir="$a"; fi
  prev="$a"
done
has_settings=false
if [ -n "$gemini_dir" ] && grep -q '"modelProvider":"gemini"' "$gemini_dir/antigravity-cli/settings.json" 2>/dev/null; then
  has_settings=true
fi
printf '{{"argv":"%s","geminiDir":"%s","hasSettings":%s,"apiKey":"%s","baseUrl":"%s","internalLeaked":"%s"}}\n' \
  "$*" "$gemini_dir" "$has_settings" "${{GEMINI_API_KEY:-}}" "${{GOOGLE_GEMINI_BASE_URL:-}}" "${{INTENTD_ANTIGRAVITY_GEMINI_DIR:-}}" >> '{}'
if [ "$GEMINI_API_KEY" = "AIzaSyBadKey123456789012345678901234" ]; then
  export MOCK_AGENT_BEHAVIOR='{{"advertiseLoadSession":true,"response":"\n⚠ agent executor error: generating and executing: Error 400, Message: API key not valid. Please pass a valid API key., Status: INVALID_ARGUMENT"}}'
fi
exec '{}' '{}' "$@"
"#,
            env_log.display(),
            node.display(),
            script
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(
        data_dir.join("config.toml"),
        format!(
            "[providers.paths]\nantigravity = \"{}\"\n",
            wrapper.display()
        ),
    )
    .unwrap();
    let behavior =
        json!({"advertiseLoadSession":true,"response":"antigravity profile ok"}).to_string();
    let catalog = json!({"models":{"currentModelId":"gemini-4-carbon-medium","availableModels":[
        {"modelId":"gemini-4-carbon-medium","name":"Gemini 4 Carbon (Medium)"}
    ]},"configOptions":[{"id":"model","category":"model","name":"Model","type":"select","currentValue":"gemini-4-carbon","options":[
        {"value":"gemini-4-carbon","name":"Gemini 4 Carbon"}
    ]},{"id":"thought_level","category":"thought_level","name":"Thinking Level","type":"select","currentValue":"medium","options":[
        {"value":"medium","name":"Medium"}
    ]}]})
    .to_string();
    let child = spawn_serve(
        &data_dir,
        "both",
        &[
            ("HOME", home_dir.to_str().unwrap()),
            ("INTENTD_AUTH_TOKEN", TOKEN),
            ("MOCK_AGENT_BEHAVIOR", &behavior),
            ("MOCK_AGENT_SESSION_RESULT", &catalog),
        ],
    );
    let _daemon = Daemon { child };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().unwrap()).unwrap();
    let cfg = client_config(status["result"]["fingerprint"].as_str().unwrap());
    let mut rpc = connect_ws(port, cfg).await;

    let providers_catalog = wss_rpc(&mut rpc, 1, "providers.catalog", json!({})).await;
    let row = providers_catalog["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "antigravity")
        .unwrap();
    assert_eq!(row["supportsProfiles"], true);

    // Bad key profile fails host.providerTestPrompt with auth-required.
    let bad = wss_rpc(
        &mut rpc,
        2,
        "providers.profiles.create",
        json!({
            "baseProviderId": "antigravity",
            "name": "Bad Key",
            "env": [{"key": "GEMINI_API_KEY", "kind": "set", "value": "AIzaSyBadKey123456789012345678901234"}]
        }),
    )
    .await;
    let bad_ref = bad["profile"]["providerRef"].as_str().unwrap().to_owned();
    let bad_test = wss_rpc(
        &mut rpc,
        3,
        "host.providerTestPrompt",
        json!({"providerId": bad_ref}),
    )
    .await;
    assert_eq!(bad_test["ok"], false, "{bad_test}");
    assert_eq!(bad_test["reason"], "auth-required", "{bad_test}");

    // Good key profile with custom endpoint passes auth, catalog, test prompt, and turn launch.
    let good = wss_rpc(
        &mut rpc,
        4,
        "providers.profiles.create",
        json!({
            "baseProviderId": "antigravity",
            "name": "Work Gemini",
            "env": [
                {"key": "GEMINI_API_KEY", "kind": "set", "value": "AIzaSyGoodKey12345678901234567890123"},
                {"key": "GOOGLE_GEMINI_BASE_URL", "kind": "set", "value": "https://gemini.work.invalid"}
            ]
        }),
    )
    .await;
    let good_ref = good["profile"]["providerRef"].as_str().unwrap().to_owned();
    let good_id = good["profile"]["id"].as_str().unwrap().to_owned();
    let good_test = wss_rpc(
        &mut rpc,
        5,
        "host.providerTestPrompt",
        json!({"providerId": good_ref}),
    )
    .await;
    assert_eq!(good_test["ok"], true, "{good_test}");

    let models = wss_rpc(
        &mut rpc,
        6,
        "models.list",
        json!({"providerId": good_ref, "forceRefresh": true}),
    )
    .await;
    assert_eq!(models["models"][0]["id"], "gemini-4-carbon", "{models}");
    assert_eq!(models["models"][0]["provider"], good_ref, "{models}");

    // Default with Set API key also runs in ~/.intent/antigravity-api-key/default-<digest>.
    let _default_set = wss_rpc(
        &mut rpc,
        7,
        "providers.profiles.updateDefault",
        json!({
            "baseProviderId": "antigravity",
            "env": [{"key": "GEMINI_API_KEY", "kind": "set", "value": "AIzaSyDefaultKey1234567890123456789"}]
        }),
    )
    .await;
    let default_test = wss_rpc(
        &mut rpc,
        8,
        "host.providerTestPrompt",
        json!({"providerId": "antigravity"}),
    )
    .await;
    assert_eq!(default_test["ok"], true, "{default_test}");

    let launches: Vec<Value> = std::fs::read_to_string(&env_log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        launches.iter().any(|l| {
            l["apiKey"] == "AIzaSyGoodKey12345678901234567890123"
                && l["baseUrl"] == "https://gemini.work.invalid"
                && l["hasSettings"] == true
                && l["internalLeaked"] == ""
                && l["geminiDir"]
                    .as_str()
                    .is_some_and(|d| d.contains(&format!(".intent/antigravity-api-key/{good_id}-")))
        }),
        "expected profile launch with isolated gemini-dir and settings.json: {launches:?}"
    );
    assert!(
        launches.iter().any(|l| {
            l["apiKey"] == "AIzaSyDefaultKey1234567890123456789"
                && l["hasSettings"] == true
                && l["internalLeaked"] == ""
                && l["geminiDir"]
                    .as_str()
                    .is_some_and(|d| d.contains(".intent/antigravity-api-key/default-"))
        }),
        "expected Default launch with isolated gemini-dir and settings.json: {launches:?}"
    );
}

/// STAB-115: agent.setModel triggers respawn on next turn when provider child is live.
/// 1. Create agent with model "sonnet4.5" on provider "auggie"
/// 2. Send message (spawns child with sonnet4.5)
/// 3. Call agent.setModel to change to "haiku"
/// 4. Send another message (should respawn with haiku)
/// 5. Verify agent.get shows model="haiku"
#[tokio::test]
async fn agent_set_model_triggers_respawn_over_wss() {
    let Some(script) = gate() else {
        return;
    };

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let behavior = json!({
        "response": "mock response",
    })
    .to_string();
    let env: [(&str, &str); 3] = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("MOCK_AGENT_SCRIPT_PATH", &script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
    ];
    let child = spawn_serve(&data_dir, "both", &env);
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

    let mut ws = connect_ws(port, cfg).await;

    // Create workspace
    let ws_result = wss_rpc(
        &mut ws,
        10,
        "workspace.create",
        json!({ "title": "STAB-115 WSS E2E", "noPrompt": true }),
    )
    .await;
    let ws_id = ws_result["workspace"]["id"].as_str().expect("workspace id");

    // Create agent with initial model "sonnet4.5" on provider "auggie"
    let agent_result = wss_rpc(
        &mut ws,
        20,
        "agent.create",
        json!({
            "workspaceId": ws_id,
            "name": "SetModel Test",
            "model": "sonnet4.5", "provider": "auggie",
        }),
    )
    .await;
    let agent_id = agent_result["agent"]["id"].as_str().expect("agent id");

    // Send first message (spawns child with sonnet4.5)
    wss_rpc(
        &mut ws,
        30,
        "agent.sendMessage",
        json!({
            "workspaceId": ws_id,
            "agentId": agent_id,
            "content": "first message",
        }),
    )
    .await;

    // Change model to "haiku"
    wss_rpc(
        &mut ws,
        40,
        "agent.setModel",
        json!({
            "workspaceId": ws_id,
            "agentId": agent_id,
            "modelId": "haiku",
            "providerId": "auggie",
        }),
    )
    .await;

    // Send second message (should trigger respawn with haiku)
    wss_rpc(
        &mut ws,
        50,
        "agent.sendMessage",
        json!({
            "workspaceId": ws_id,
            "agentId": agent_id,
            "content": "second message",
        }),
    )
    .await;

    // Verify the model changed via agent.get. The respawn applies the new
    // model asynchronously after agent.sendMessage returns, so poll with a
    // bounded deadline instead of asserting immediately.
    let deadline = tokio::time::Instant::now() + common::test_timeout(Duration::from_secs(30));
    let mut rpc_id = 60;
    loop {
        let get_result = wss_rpc(
            &mut ws,
            rpc_id,
            "agent.get",
            json!({
                "agentId": agent_id,
                "workspaceId": ws_id,
            }),
        )
        .await;
        let model = get_result["agent"]["model"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if model == "haiku" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "model should have changed to haiku after setModel; last saw {model:?}"
        );
        rpc_id += 1;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Startup warning data follows the installed CLI, never an adapter override.
/// A confirmed-old CLI also reports the bundled CLI launches use instead.
#[intent_test_macros::daemon_test]
async fn wss_provider_cli_minimum_reports_old_supported_and_unknown_with_restricted_path() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_data_dir();
    let data_dir = dir.path();
    let bin = data_dir.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let codex = bin.join("codex");
    std::fs::write(
        &codex,
        "#!/usr/bin/env node\nif(process.argv[2]!==\"--version\")process.exit(92);if(JSON.parse(require(\"node:fs\").readFileSync(\"package.json\")).name!==\"intentd-npx-launch\")process.exit(93);process.stdout.write(require(\"node:fs\").readFileSync(process.argv[1]+\".version\"));\n",
    )
    .unwrap();
    std::fs::set_permissions(&codex, std::fs::Permissions::from_mode(0o700)).unwrap();
    let version_file = bin.join("codex.version");
    // cli-fixture-version: allow — set-model against a confirmed-old Codex
    std::fs::write(&version_file, "codex-cli 0.114.0\n").unwrap();
    // The CLI is selected from inherited PATH, but its Node interpreter must
    // come from the same enhanced PATH used by the real adapter launch.
    let node = intent_providers::find_node().expect("Node fixture prerequisite");
    let tool_bin = data_dir.join("home/.local/bin");
    std::fs::create_dir_all(&tool_bin).unwrap();
    std::os::unix::fs::symlink(node, tool_bin.join("node")).unwrap();
    let requirement = intent_providers::adapter_cli::requirement("codex").unwrap();
    let bundled = requirement.bundled.clone().unwrap();
    // Intent's managed copy, already installed so no npm runs. It reports an
    // old version itself, so the test prompt fails before any adapter launch
    // while proving the launch selected it instead of the installed CLI.
    let bundled_dir = data_dir
        .join("home/.local/share/intent/providers/bundled-cli/openai_codex")
        .join(bundled.version.to_string());
    std::fs::create_dir_all(bundled_dir.join("node_modules/.bin")).unwrap();
    let bundled_codex = bundled_dir.join("node_modules/.bin/codex");
    std::fs::write(
        &bundled_codex,
        // cli-fixture-version: allow — a bundled copy that is itself old
        "#!/bin/sh\n[ \"$1\" = --version ] || exit 94\nprintf 'codex-cli 0.0.2\\n'\n",
    )
    .unwrap();
    std::fs::set_permissions(&bundled_codex, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(bundled_dir.join(".intent-bundled-ready"), bundled.spec()).unwrap();
    let path = bin.to_string_lossy().into_owned();
    let home = data_dir.join("home").to_string_lossy().into_owned();
    let _daemon = Daemon {
        child: spawn_serve(
            data_dir,
            "both",
            &[
                ("INTENTD_AUTH_TOKEN", TOKEN),
                ("PATH", &path),
                ("CODEX_PATH", "/must-not-probe-this-adapter"),
                ("HOME", &home),
                ("USERPROFILE", &home),
                ("SHELL", "/bin/false"),
            ],
        ),
    };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await);
    let status = common::await_wss_status(&socket).await;
    let port = u16::try_from(status["result"]["port"].as_u64().unwrap()).unwrap();
    let mut rpc = connect_ws(
        port,
        client_config(status["result"]["fingerprint"].as_str().unwrap()),
    )
    .await;
    let minimum = requirement.minimum.to_string();
    for (index, (version, expected)) in [
        // cli-fixture-version: allow — old Codex versions in the set-model gate
        ("codex-cli 0.0.1", Some(false)),
        (minimum.as_str(), Some(true)),
        // cli-fixture-version: allow — a far-newer Codex passes the set-model gate
        ("codex-cli 99.0.0", Some(true)),
        ("codex unknown build", None),
    ]
    .into_iter()
    .enumerate()
    {
        std::fs::write(&version_file, version).unwrap();
        let discovered = wss_rpc(
            &mut rpc,
            i64::try_from(index).unwrap() + 1,
            "host.providerDiscovery",
            json!({}),
        )
        .await;
        let providers = discovered["providers"].as_array().unwrap();
        let row = providers.iter().find(|row| row["id"] == "codex").unwrap();
        assert_eq!(row["cliCommand"], "codex");
        assert_eq!(row["cliResolvedPath"], json!(codex));
        assert_eq!(row["cliResolved"], true);
        assert_eq!(row["cliVersion"], version);
        assert_eq!(row["cliMinimumVersion"], minimum);
        assert_eq!(row["cliVersionRange"], requirement.range);
        assert_eq!(row.get("cliVersionOk"), expected.map(Value::Bool).as_ref());
        assert_eq!(
            row.get("cliBundledVersion"),
            (expected == Some(false))
                .then(|| json!(bundled.version.to_string()))
                .as_ref(),
            "{row}"
        );
        assert!(
            row.get("unavailableReason").is_none(),
            "discovery remains descriptive: {row}"
        );
        if expected == Some(false) {
            let prompt = wss_rpc(
                &mut rpc,
                100,
                "host.providerTestPrompt",
                json!({"providerId": "codex"}),
            )
            .await;
            assert_eq!(prompt["ok"], false, "{prompt}");
            let message = prompt["message"].as_str().unwrap();
            assert!(
                // cli-fixture-version: allow — the error names the old bundled version
                message.contains("codex-cli 0.0.2"),
                "bundled CLI selected: {prompt}"
            );
            assert!(!message.contains(version), "{prompt}");
            assert!(message.contains(&minimum), "{prompt}");
            assert!(message.contains("Upgrade Codex"), "{prompt}");
        }
        // Claude derives its minimum from its pinned SDK's `claudeCodeVersion`; the
        // host's own claude (if any) decides the verdict, so only the
        // requirement itself is asserted.
        let claude = providers
            .iter()
            .find(|row| row["id"] == "claude-code")
            .unwrap();
        let claude_requirement = intent_providers::adapter_cli::requirement("claude-code").unwrap();
        assert_eq!(claude["cliCommand"], "claude");
        assert_eq!(
            claude["cliMinimumVersion"],
            claude_requirement.minimum.to_string()
        );
    }
}
