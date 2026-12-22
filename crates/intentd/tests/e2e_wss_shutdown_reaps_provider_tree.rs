//! WSS end-to-end: graceful shutdown reaps the FULL provider process tree.
//!
//! Boots a real `intentd serve` (WSS listener enabled via config) against the mock ACP provider,
//! which (via `MOCK_AGENT_TREE_PID_FILE`) spawns a long-lived grandchild
//! (`sleep 300`) that inherits the provider's process group — the bridge-style
//! tree a real provider produces (e.g. an npx-launched MCP bridge). The agent parks
//! mid-turn so the child is guaranteed live, then `system.shutdown` triggers
//! the graceful teardown path and the test asserts BOTH the provider child AND
//! its grandchild are dead within the bounded kill-sweep window (<4s) — the
//! orphan class the parallel shutdown kill sweep + group-kill hardening fixes.
//!
//! Gated on `node` + the mock script; skips cleanly otherwise.

#![cfg(unix)]

use crate::common;
use crate::common::uds_exchange::uds_rpc;

use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::DaemonGuard;
use futures_util::{SinkExt, StreamExt};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use serde_json::{json, Value};
use tokio::net::{TcpStream, UnixStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

const TOKEN: &str = "efefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef";

fn temp_data_dir() -> tempfile::TempDir {
    common::test_tempdir_in("/tmp", "itd-wss-reap-")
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
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        use sha2::{Digest, Sha256};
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
        .unwrap_or_else(|_| panic!("WSS RPC {method} (id {id}) timed out waiting for response"));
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

/// Read one `events.event` notification from a subscriber connection (bounded;
/// the timeout is total, so heartbeat Pings do not reset it).
async fn wss_event<S>(ws: &mut WebSocketStream<S>, secs: u64) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let deadline =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(secs));
    loop {
        let remaining = match deadline.checked_duration_since(tokio::time::Instant::now()) {
            Some(d) if !d.is_zero() => d,
            _ => panic!("wss event timed out"),
        };
        let Ok(next) = timeout(remaining, ws.next()).await else {
            panic!("wss event timed out")
        };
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
            other => panic!("expected event frame, got {other:?}"),
        }
    }
}

/// Mock-agent gate (parity with the other WSS E2E suites).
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

/// `true` once `pid` no longer exists as a live process. `kill(pid, 0)`
/// answers ESRCH once the pid is gone; a zombie (dead, awaiting reap by the
/// daemon's kill-sweep wait task or by init after the daemon exits) is still
/// signalable, so treat state `Z` as dead too — the process has terminated,
/// only the wait(2) bookkeeping remains.
fn pid_dead(pid: i32) -> bool {
    use nix::errno::Errno;
    use nix::sys::signal::kill;
    use nix::unistd::Pid;
    match kill(Pid::from_raw(pid), None) {
        Err(Errno::ESRCH) => true,
        Err(_) => false,
        Ok(()) => Command::new("ps")
            .args(["-o", "state=", "-p"])
            .arg(pid.to_string())
            .output()
            .is_ok_and(|o| {
                !o.status.success()
                    || String::from_utf8_lossy(&o.stdout)
                        .trim_start()
                        .starts_with('Z')
            }),
    }
}

/// Graceful shutdown must reap the provider child AND its grandchild within
/// one bounded kill-sweep window. The mock provider spawns `sleep 300` in its
/// process group and reports both pids via `MOCK_AGENT_TREE_PID_FILE`; the
/// agent parks mid-turn (`blockUntilCancel`) so the tree is guaranteed live
/// when `system.shutdown` lands.
#[tokio::test]
async fn shutdown_reaps_provider_child_and_grandchild() {
    let Some(script) = gate("WSS shutdown provider-tree reap E2E") else {
        return;
    };

    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let socket = data_dir.join("intentd.sock");
    let ws_id = "ws-reap-test";

    // Pre-seed the workspace so agent.create succeeds (store is closed before
    // the daemon opens the same data dir).
    {
        use intent_core::WorkspaceId;
        use intent_store::Store;
        let store = Store::open(&data_dir.join("intentd.db"))
            .await
            .expect("open store");
        store
            .insert_workspace(&workspace_seed(&WorkspaceId(ws_id.to_string())))
            .await
            .expect("insert ws");
    }

    let pid_file = data_dir.join("tree-pids.json");
    let behavior = json!({ "blockUntilCancel": true }).to_string();
    common::enable_ws_api(&data_dir);
    let workspaces_dir = data_dir.join("workspaces");
    std::fs::create_dir_all(&workspaces_dir).expect("mkdir hermetic workspaces dir");
    let mut cmd = common::hermetic_serve_command(&data_dir);

    // gh auth token can otherwise select an inherited enterprise credential.
    cmd.env_remove("GH_HOST")
        .env_remove("GH_ENTERPRISE_TOKEN")
        .env_remove("GITHUB_ENTERPRISE_TOKEN")
        .env("INTENTD_DATA_DIR", &data_dir)
        .env("INTENTD_WORKSPACES_DIR", &workspaces_dir)
        .env("INTENTD_ASSERT_HERMETIC_ROOT", "1")
        .env("INTENTD_LEGACY_IMPORT_ROOTS", "")
        .env("INTENTD_AUTH_TOKEN", TOKEN)
        .env("MOCK_AGENT_SCRIPT_PATH", &script)
        .env("MOCK_AGENT_BEHAVIOR", &behavior)
        .env("MOCK_AGENT_TREE_PID_FILE", &pid_file)
        .stdout(Stdio::null())
        .stderr(Stdio::from(
            std::fs::File::create(data_dir.join("daemon.log")).unwrap(),
        ));
    // Assert before boot so a missing override cannot fall back to shared state.
    let explicit_env: std::collections::HashMap<_, _> = cmd.get_envs().collect();
    let owned_workspaces = explicit_env.get(std::ffi::OsStr::new("INTENTD_WORKSPACES_DIR"))
        == Some(&Some(data_dir.join("workspaces").as_os_str()));
    let owned_secrets = explicit_env.get(std::ffi::OsStr::new("INTENTD_SECRETS_FILE"))
        == Some(&Some(data_dir.join("secrets.json").as_os_str()));
    let isolated_gh = explicit_env.get(std::ffi::OsStr::new("GH_CONFIG_DIR"))
        == Some(&Some(data_dir.join("gh-config").as_os_str()));
    let no_host_auth_env = [
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "GH_HOST",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
    ]
    .iter()
    .all(|key| explicit_env.get(std::ffi::OsStr::new(key)) == Some(&None));
    assert!(
        owned_workspaces && owned_secrets && isolated_gh && no_host_auth_env,
        "shutdown fixture isolation: owned workspaces={owned_workspaces}, owned secrets={owned_secrets}, disposable GH_CONFIG_DIR={isolated_gh}, removed credential env={no_host_auth_env}"
    );
    let child = common::spawn_guarded(&mut cmd).expect("spawn intentd serve");
    let mut daemon = DaemonGuard::process_only(child);
    if !await_uds(&socket).await {
        if let Ok(log) = std::fs::read_to_string(data_dir.join("daemon.log")) {
            eprintln!("Daemon log:\n{log}");
        }
        panic!("daemon did not start");
    }

    let status = common::await_wss_status(&socket).await;
    let fp = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let cfg = client_config(&fp);

    // Subscriber BEFORE the turn so the parked-chunk signal cannot be missed.
    let mut sub = connect_ws(port, cfg.clone()).await;
    let sub_resp = wss_rpc(
        &mut sub,
        10,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    assert!(
        sub_resp["subscriptionId"].is_string(),
        "subscribed: {sub_resp}"
    );

    let mut rpc = connect_ws(port, cfg.clone()).await;
    let created = wss_rpc(
        &mut rpc,
        11,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Reap Agent", "model": "default", "provider": "mock" }),
    )
    .await;
    assert!(
        created["agent"]["id"].is_string(),
        "agent created: {created}"
    );

    let sent = wss_rpc(
        &mut rpc,
        12,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": created["agent"]["id"], "content": "park" }),
    )
    .await;
    assert_eq!(sent["success"], true, "sendMessage ok: {sent}");

    // blockUntilCancel streams one chunk then parks the prompt unresolved —
    // seeing the chunk proves the provider child is live and mid-turn.
    let mut saw_chunk = false;
    for _ in 0..20 {
        let frame = wss_event(&mut sub, 30).await;
        if frame["params"]["event"]["type"] == "agent:stream:activity" {
            saw_chunk = true;
            break;
        }
    }
    assert!(saw_chunk, "agent did not signal its parked-turn activity");

    // The mock writes the pid file at process startup, so it must exist by the
    // time a chunk streamed; the short poll only absorbs fs visibility lag.
    let pids: Value = {
        let mut parsed = None;
        for _ in 0..100 {
            if let Ok(raw) = std::fs::read_to_string(&pid_file) {
                if let Ok(v) = serde_json::from_str::<Value>(raw.trim()) {
                    parsed = Some(v);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        parsed.expect("mock never wrote MOCK_AGENT_TREE_PID_FILE")
    };
    let child_pid =
        i32::try_from(pids["childPid"].as_i64().expect("childPid")).expect("pid fits in i32");
    let grandchild_pid = i32::try_from(pids["grandchildPid"].as_i64().expect("grandchildPid"))
        .expect("pid fits in i32");
    assert!(!pid_dead(child_pid), "provider child live before shutdown");
    assert!(!pid_dead(grandchild_pid), "grandchild live before shutdown");

    // Graceful shutdown via the UDS-only control fast-path (PROTOCOL §5.7).
    let shutdown = uds_rpc(&socket, 2, "system.shutdown", json!({})).await;
    assert_eq!(shutdown["result"].get("ok"), Some(&json!(true)));

    // BOTH pids must be gone after the kill sweep: SIGTERM is group-wide and
    // immediate, then SIGKILL after the shared 2s grace. The regression signal
    // is a tree that survives the sweep, so this is a hang guard, not a
    // latency budget.
    let budget = common::test_timeout(Duration::from_secs(10));
    let deadline = Instant::now() + budget;
    loop {
        if pid_dead(child_pid) && pid_dead(grandchild_pid) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "provider tree survived the kill sweep past {budget:?}: \
             child {child_pid} dead={}, grandchild {grandchild_pid} dead={}",
            pid_dead(child_pid),
            pid_dead(grandchild_pid)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // The daemon itself exits cleanly after the sweep.
    let exit_ok = timeout(common::test_timeout(Duration::from_secs(10)), async {
        loop {
            match daemon.child_mut().try_wait() {
                Ok(Some(status)) => return status.success(),
                Ok(None) => tokio::time::sleep(Duration::from_millis(100)).await,
                Err(e) => panic!("failed to wait for daemon: {e}"),
            }
        }
    })
    .await
    .expect(
        "daemon-exit phase timed out after system.shutdown acknowledgement and provider tree reap",
    );
    assert!(exit_ok, "daemon-exit phase returned a non-zero status");
    eprintln!("shutdown complete: provider tree reaped; daemon exited successfully");
}

fn workspace_seed(id: &intent_core::WorkspaceId) -> intent_core::Workspace {
    use intent_core::{now_iso, Workspace};
    let ts = now_iso();
    Workspace {
        id: id.clone(),
        title: "WSS-REAP".to_string(),
        branch: "main".to_string(),
        created_at: ts.clone(),
        updated_at: ts,
        ..Default::default()
    }
}

/// Return the PIDs of any live `mock-acp-agent.mjs` processes whose command
/// line references `marker` (typically the test's unique temp `data_dir`).
fn mock_agent_pids_for(marker: &Path) -> Vec<u32> {
    let needle = marker.to_string_lossy();
    let Ok(out) = Command::new("ps")
        .args(["-axww", "-o", "pid=,stat=,args="])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
    else {
        return Vec::new();
    };
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim_start();
            let (pid_str, rest) = trimmed.split_once(char::is_whitespace)?;
            let rest = rest.trim_start();
            let (stat, args) = rest.split_once(char::is_whitespace)?;
            if stat.starts_with('Z') {
                return None;
            }
            if args.contains("mock-acp-agent.mjs") && args.contains(needle.as_ref()) {
                pid_str.parse::<u32>().ok()
            } else {
                None
            }
        })
        .collect()
}

/// Boot a daemon in `data_dir` with `behavior`, create a workspace and mock
/// agent, start one prompt mid-turn, and wait until `mock-acp-agent.mjs` has
/// recorded its pid in `MOCK_AGENT_PID_FILE` and is live.
async fn boot_with_live_mock_turn(
    data_dir: &Path,
    script: &str,
    behavior: &str,
    prompt: &str,
    wait_for_stream_activity: bool,
) -> (DaemonGuard, u32) {
    let socket = data_dir.join("intentd.sock");
    let pid_file = data_dir.join("mock.pids");
    common::enable_ws_api(data_dir);
    let workspaces_dir = data_dir.join("workspaces");
    std::fs::create_dir_all(&workspaces_dir).expect("mkdir hermetic workspaces dir");
    let mut cmd = common::hermetic_serve_command(data_dir);
    cmd.env("INTENTD_DATA_DIR", data_dir)
        .env("INTENTD_WORKSPACES_DIR", &workspaces_dir)
        .env("INTENTD_ASSERT_HERMETIC_ROOT", "1")
        .env("INTENTD_LEGACY_IMPORT_ROOTS", "")
        .env("INTENTD_AUTH_TOKEN", TOKEN)
        .env("MOCK_AGENT_SCRIPT_PATH", script)
        .env("MOCK_AGENT_BEHAVIOR", behavior)
        .env("MOCK_AGENT_PID_FILE", &pid_file)
        .stdout(Stdio::null())
        .stderr(Stdio::from(
            std::fs::File::create(data_dir.join("daemon.log")).unwrap(),
        ));
    let child = common::spawn_guarded(&mut cmd).expect("spawn intentd serve");
    let daemon = DaemonGuard::process_only(child);
    assert!(
        await_uds(&socket).await,
        "daemon did not start:\n{}",
        std::fs::read_to_string(data_dir.join("daemon.log")).unwrap_or_default()
    );
    let status = common::await_wss_status(&socket).await;
    let fp = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let cfg = client_config(&fp);
    let mut rpc = connect_ws(port, cfg.clone()).await;
    let worktree = data_dir.join("repo");
    std::fs::create_dir_all(&worktree).expect("mkdir worktree");
    let ws_created = wss_rpc(
        &mut rpc,
        1,
        "workspace.create",
        json!({
            "title": "Orphan Regression",
            "worktreePath": worktree,
            "path": worktree,
        }),
    )
    .await;
    let ws_id = ws_created["workspace"]["id"]
        .as_str()
        .expect("workspace id")
        .to_string();

    let mut sub = connect_ws(port, cfg.clone()).await;
    let sub_resp = wss_rpc(
        &mut sub,
        2,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    assert!(sub_resp["subscriptionId"].is_string());

    let created = wss_rpc(
        &mut rpc,
        3,
        "agent.create",
        json!({
            "workspaceId": ws_id,
            "name": "Orphan Probe",
            "model": "default",
            "provider": "mock",
        }),
    )
    .await;
    let agent_id = created["agent"]["id"].as_str().expect("agent id");
    let sent = wss_rpc(
        &mut rpc,
        4,
        "agent.sendMessage",
        json!({
            "workspaceId": ws_id,
            "agentId": agent_id,
            "content": prompt,
        }),
    )
    .await;
    assert_eq!(sent["success"], true);

    if wait_for_stream_activity {
        let mut saw_activity = false;
        for _ in 0..20 {
            let frame = wss_event(&mut sub, 30).await;
            if frame["params"]["event"]["type"] == "agent:stream:activity" {
                saw_activity = true;
                break;
            }
        }
        assert!(saw_activity, "mock agent did not enter mid-turn state");
    }

    let deadline = Instant::now() + common::test_timeout(Duration::from_secs(15));
    let mock_pid = loop {
        if let Ok(raw) = std::fs::read_to_string(&pid_file) {
            if let Some(pid) = raw.lines().find_map(|line| line.trim().parse::<u32>().ok()) {
                break pid;
            }
        }
        assert!(
            Instant::now() < deadline,
            "mock agent never wrote MOCK_AGENT_PID_FILE"
        );
        // timing-guard: poll for mock startup pid file
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert!(
        intentd_test_support::is_running(mock_pid),
        "mock agent pid {mock_pid} must be running before daemon kill"
    );
    (daemon, mock_pid)
}

/// Regression: sending `SIGKILL` to the daemon directly while `mock-acp-agent.mjs` is
/// mid-turn — both in `wedgeTransport` mode (stdin paused + keepalive interval)
/// and in a held `releaseFile` barrier — must leave zero mock-agent processes
/// tied to the test's temp dir running after a bounded wait.
#[tokio::test]
async fn sigkilled_daemon_leaves_no_mock_agent_running() {
    use nix::sys::signal::Signal;

    let Some(script) = gate("WSS SIGKILLed daemon orphan regression") else {
        return;
    };

    for (label, use_wedge) in [("wedgeTransport", true), ("releaseFile", false)] {
        let dir = temp_data_dir();
        let data_dir = dir.path().to_path_buf();
        let behavior = if use_wedge {
            json!({ "wedgeTransport": { "requestCount": 500 } }).to_string()
        } else {
            json!({
                "rules": [{
                    "ifPromptContains": "HOLD",
                    "releaseFile": data_dir.join("never-created.release"),
                    "response": "never",
                }]
            })
            .to_string()
        };

        let (mut daemon, mock_pid) =
            boot_with_live_mock_turn(&data_dir, &script, &behavior, "HOLD", use_wedge).await;

        // SIGKILL only the daemon itself and reap it (bypassing GuardedChild's
        // sweep) to prove mock-acp-agent.mjs exits on its own when its parent
        // dies — even in wedgeTransport where stdin is paused.
        daemon
            .child_mut()
            .signal(Signal::SIGKILL)
            .expect("SIGKILL daemon");
        let _ = daemon
            .child_mut()
            .wait_with_timeout(common::test_timeout(Duration::from_secs(10)))
            .expect("reap SIGKILLed daemon")
            .expect("daemon exits on SIGKILL");

        let budget = common::test_timeout(Duration::from_secs(10));
        let deadline = Instant::now() + budget;
        loop {
            let matching = mock_agent_pids_for(&data_dir);
            if !intentd_test_support::is_running(mock_pid) && matching.is_empty() {
                break;
            }
            if Instant::now() >= deadline {
                let _ = nix::sys::signal::kill(
                    nix::unistd::Pid::from_raw(mock_pid.cast_signed()),
                    Signal::SIGKILL,
                );
                for pid in &matching {
                    let _ = nix::sys::signal::kill(
                        nix::unistd::Pid::from_raw(pid.cast_signed()),
                        Signal::SIGKILL,
                    );
                }
                panic!(
                    "mode {label}: mock-acp-agent survived SIGKILLed daemon past {budget:?}: \
                     mock_pid={mock_pid} running={}, matching={matching:?}",
                    intentd_test_support::is_running(mock_pid),
                );
            }
            // timing-guard: poll until orphaned mock-acp-agent exits
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// Env var carrying `<handoff_file>` for [`killed_test_process_child_probe`].
const KILLED_TEST_PROBE_ENV: &str = "INTENTD_KILLED_TEST_MOCK_PROBE";

/// Child test process for [`killed_test_process_leaves_no_mock_agent_or_daemon_running`].
/// Boots a real daemon + wedged `mock-acp-agent.mjs`, reports their PIDs and
/// `data_dir`, then parks until the parent test sends `SIGKILL` (so NO
/// `Drop` runs).
#[tokio::test]
#[ignore = "run by killed_test_process_leaves_no_mock_agent_or_daemon_running, which SIGKILLs it"]
async fn killed_test_process_child_probe() {
    let Ok(handoff) = std::env::var(KILLED_TEST_PROBE_ENV) else {
        eprintln!(
            "skipped: run through killed_test_process_leaves_no_mock_agent_or_daemon_running"
        );
        return;
    };
    let Some(script) = gate("killed test process child probe") else {
        return;
    };
    let dir = temp_data_dir();
    let data_dir = dir.path().to_path_buf();
    let behavior = json!({ "wedgeTransport": { "requestCount": 500 } }).to_string();
    let (daemon, mock_pid) =
        boot_with_live_mock_turn(&data_dir, &script, &behavior, "wedge", true).await;
    let daemon_pid = daemon.child_id();
    let tmp = format!("{handoff}.tmp");
    std::fs::write(
        &tmp,
        json!({
            "daemonPid": daemon_pid,
            "mockPid": mock_pid,
            "dataDir": data_dir,
        })
        .to_string(),
    )
    .expect("write handoff");
    std::fs::rename(&tmp, &handoff).expect("publish handoff");
    // timing-guard: park until parent test SIGKILLs this process (no Drop runs)
    tokio::time::sleep(Duration::from_secs(300)).await;
    drop(daemon);
    drop(dir);
}

/// Regression: when the test process itself is killed with SIGKILL (as nextest
/// does on timeout, Ctrl-C, or `panic=abort`, running no `Drop` at all),
/// neither the spawned `intentd serve` nor its foreign-group `mock-acp-agent.mjs`
/// may outlive it.
#[test]
fn killed_test_process_leaves_no_mock_agent_or_daemon_running() {
    use nix::sys::signal::Signal;

    if gate("killed test process orphan regression").is_none() {
        return;
    }

    let coord = temp_data_dir();
    let handoff = coord.path().join("handoff.json");
    let log_path = coord.path().join("probe.log");
    let log = std::fs::File::create(&log_path).expect("create probe log");
    let child_test = common::exact_test_name(module_path!(), "killed_test_process_child_probe");

    let mut cmd = Command::new(std::env::current_exe().expect("test exe"));
    cmd.args([child_test.as_str(), "--exact", "--ignored", "--nocapture"])
        .args(["--test-threads", "1"])
        .env(KILLED_TEST_PROBE_ENV, &handoff)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log.try_clone().expect("clone log")))
        .stderr(Stdio::from(log));
    let mut probe = common::spawn_guarded(&mut cmd).expect("spawn child test probe");

    let start_budget = common::daemon_startup_timeout();
    let start_deadline = Instant::now() + start_budget;
    let info: Value = loop {
        if let Ok(raw) = std::fs::read_to_string(&handoff) {
            if let Ok(v) = serde_json::from_str(&raw) {
                break v;
            }
        }
        let exited = probe.try_wait().expect("poll child test probe");
        assert!(
            exited.is_none() && Instant::now() < start_deadline,
            "child test probe never reported daemon/mock pids ({exited:?}):\n{}",
            std::fs::read_to_string(&log_path).unwrap_or_default()
        );
        // timing-guard: poll for child test probe handoff file
        std::thread::sleep(Duration::from_millis(50));
    };

    let daemon_pid = u32::try_from(info["daemonPid"].as_u64().expect("daemonPid")).unwrap();
    let mock_pid = u32::try_from(info["mockPid"].as_u64().expect("mockPid")).unwrap();
    let child_data_dir = Path::new(info["dataDir"].as_str().expect("dataDir")).to_path_buf();

    assert!(
        intentd_test_support::is_running(daemon_pid),
        "child test's daemon {daemon_pid} must be running"
    );
    assert!(
        intentd_test_support::is_running(mock_pid),
        "child test's mock agent {mock_pid} must be running"
    );

    // SIGKILL only the child test process itself (like nextest on timeout):
    // no Rust Drop runs in the child test.
    probe.signal(Signal::SIGKILL).expect("SIGKILL child test");
    let _ = probe
        .wait_with_timeout(common::test_timeout(Duration::from_secs(10)))
        .expect("reap killed child test")
        .expect("child test exits on SIGKILL");

    let budget = common::test_timeout(Duration::from_secs(10));
    let deadline = Instant::now() + budget;
    let clean = loop {
        let matching = mock_agent_pids_for(&child_data_dir);
        if !intentd_test_support::is_running(daemon_pid)
            && !intentd_test_support::is_running(mock_pid)
            && matching.is_empty()
        {
            break true;
        }
        if Instant::now() >= deadline {
            for pid in [daemon_pid, mock_pid].into_iter().chain(matching) {
                let _ = nix::sys::signal::kill(
                    nix::unistd::Pid::from_raw(pid.cast_signed()),
                    Signal::SIGKILL,
                );
            }
            break false;
        }
        // timing-guard: poll until watchdog + parent-death sweep complete
        std::thread::sleep(Duration::from_millis(50));
    };

    // Clean up the killed child's temp dir (its TempDir Drop never ran).
    let _ = std::fs::remove_dir_all(&child_data_dir);

    assert!(
        clean,
        "killed test process left daemon ({daemon_pid}) or mock agent ({mock_pid}) running past {budget:?}"
    );
}
