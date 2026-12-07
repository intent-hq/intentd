//! WSS end-to-end for the agent event-subscription policy + `ws.agent.watch`
//! (monorepo#1229), driven through the REAL agent surface: a mock ACP child
//! whose `workspace_api` tool calls exercise the MCP bridge end-to-end.
//!
//! Covers the policy contract that the wire-level guard assertions in
//! `e2e_wss_event_subscription.rs` cannot reach:
//!  - an agent calling `ws.event.subscribe` with an `agent:`-prefixed type is
//!    rejected with the error pointing at `ws.agent.watch`; a bare `*`
//!    silently narrows to the non-agent categories;
//!  - `ws.agent.watch(agentId)` wakes the watcher on the target's idle,
//!    blocker (`ws.agent.reportBlocker`), discussion
//!    (`ws.agent.requestDiscussion`), and terminal failure; attention wakes
//!    never consume the watch, each completion wake retires it (deliver-once;
//!    the watcher re-arms with another `ws.agent.watch`); `ws.agent.unwatch`
//!    stops the wakes;
//!  - a bare-`*` agent subscription never wakes on another agent's
//!    message/tool-call/idle events but does wake on non-agent categories;
//!  - the FE `events.subscribe` stream still receives `agent:message` and
//!    `agent:tool:call` (the restriction is agent-caller-only);
//!  - agent-waiting deferral (monorepo#1468): a completion watch on an
//!    idle-but-waiting target (one that itself holds a live outgoing
//!    completion watch on a third agent) does not fire on the target's
//!    interim idle (stamped `isWaitingForOtherAgents: true`) — on both the
//!    live delivery path and the registration-time reconcile (re-arm on an
//!    already-idle-but-waiting target) — and delivers exactly once when the
//!    chain settles;
//!  - monitoring-idle advisory: a child idling while it monitors PRs delivers
//!    ONE advisory wake per PR wait, plus one more for each PR monitor it adds,
//!    and leaves the ungrouped watch armed (`watchStillArmed: true`,
//!    `ws.agent.unwatch` opt-out; intent-hq/intent#4254); hook-only waits stay
//!    silent; the SAME watch fires exactly once at the genuine completion;
//!  - event-subscription waits: a child idling while it holds a live
//!    `ws.event.subscribe` subscription advises once and keeps the watch
//!    armed through the event's wake turn; `agent.unsubscribe` of its last
//!    subscription settles the watch.
//!
//! Gated on `node` + the mock script; skips cleanly otherwise.
//!
//! The `ws.agent.watch` lifecycle is covered by one test per wake arm, and every
//! wait is clamped to a per-test [`TestBudget`] so a stall panics naming its
//! own step before nextest's kill (monorepo#1562).

#![cfg(unix)]

use crate::common;

use intentd_test_support::{GuardedChild, TestBudget};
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

const TOKEN: &str = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd";

type TlsWs = WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>;

struct Daemon {
    child: GuardedChild,
    data_dir: tempfile::TempDir,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill_tree();
        if std::thread::panicking() {
            if let Ok(log) = std::fs::read_to_string(self.data_dir.path().join("daemon.log")) {
                eprintln!("=== DAEMON LOG ===\n{log}\n=== END LOG ===");
            }
        }
    }
}

fn temp_data_dir() -> tempfile::TempDir {
    common::test_tempdir_in("/tmp", "itd-wss-watch-")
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

async fn await_uds(socket: &Path, deadline: tokio::time::Instant) -> bool {
    tokio::time::timeout_at(deadline, async {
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

async fn connect_ws(port: u16, cfg: Arc<ClientConfig>) -> TlsWs {
    let url = format!("wss://localhost:{port}/ws?token={TOKEN}");
    common::wss_connect_with_retry(port, cfg, &url).await
}

/// Bound for one RPC round-trip, stricter than the shared
/// `common::rpc_read_timeout`: a live daemon answers in milliseconds.
fn rpc_read_budget() -> Duration {
    common::rpc_read_timeout().min(Duration::from_secs(45))
}

async fn wss_rpc(ws: &mut TlsWs, id: i64, method: &str, params: Value) -> Value {
    let frame = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
    ws.send(Message::Text(frame.to_string().into()))
        .await
        .expect("send rpc frame");
    // One deadline for the whole round-trip, not per frame: heartbeat `Ping`s
    // and unrelated notifications must not extend the bound (monorepo#1562).
    let deadline = tokio::time::Instant::now() + rpc_read_budget();
    loop {
        let next = tokio::time::timeout_at(deadline, ws.next())
            .await
            .unwrap_or_else(|_| panic!("wss rpc {method} timed out"));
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

/// Read `events.event` notifications until `deadline`; `None` on timeout.
async fn wss_event_opt_until(ws: &mut TlsWs, deadline: tokio::time::Instant) -> Option<Value> {
    loop {
        let remaining = deadline.checked_duration_since(tokio::time::Instant::now())?;
        if remaining.is_zero() {
            return None;
        }
        let next = timeout(remaining, ws.next()).await.ok()?;
        match next {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                if v["method"] == "events.event" {
                    return Some(v);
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
    use intent_store::Store;
    let store = Store::open(&data_dir.join("intentd.db"))
        .await
        .expect("open store");
    let ts = now_iso();
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&Workspace {
            id: ws.clone(),
            title: "WSS-WATCH-E2E".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts,
            ..Default::default()
        })
        .await
        .expect("insert ws");
    ws.0
}

/// Boot the daemon with the mock ACP provider + one FE subscriber connection
/// (`agent:*` + the named extra types) and one RPC connection.
struct Setup {
    // Held for its drop: it stops the daemon and removes the data dir.
    daemon: Daemon,
    ws_id: String,
    sub: TlsWs,
    rpc: TlsWs,
}

async fn boot_daemon(
    script: &str,
    behavior: &str,
    sub_event_types: Value,
    budget: TestBudget,
) -> Setup {
    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let ws_id = seed_workspace_only(&data_dir).await;
    let env: Vec<(&str, &str)> = vec![
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("MOCK_AGENT_SCRIPT_PATH", script),
        ("MOCK_AGENT_BEHAVIOR", behavior),
    ];
    let child = spawn_serve(&data_dir, &env);
    let daemon = Daemon {
        child,
        data_dir: data_dir_guard,
    };
    let socket = data_dir.join("intentd.sock");
    // Startup is clamped to the same whole-test budget: the shared
    // `daemon_startup_timeout` / `await_wss_status` bounds are 60s each and
    // scale with the multiplier, so unclamped they can span the whole nextest
    // kill window on their own (monorepo#1562).
    assert!(
        await_uds(&socket, budget.step(Duration::from_secs(60))).await,
        "daemon did not start"
    );
    let status = tokio::time::timeout_at(
        budget.step(Duration::from_secs(60)),
        common::await_wss_status(&socket),
    )
    .await
    .expect("daemon wss status not ready within budget");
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
        json!({ "eventTypes": sub_event_types, "workspaceId": ws_id }),
    )
    .await;
    assert!(
        sub_resp["subscriptionId"].is_string(),
        "subscribed: {sub_resp}"
    );
    let rpc = connect_ws(port, cfg).await;
    Setup {
        daemon,
        ws_id,
        sub,
        rpc,
    }
}

async fn create_agent(rpc: &mut TlsWs, id: i64, ws_id: &str, name: &str) -> String {
    let created = wss_rpc(
        rpc,
        id,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": name, "model": "default", "provider": "mock" }),
    )
    .await;
    created["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string()
}

/// Await `agent:idle` for `agent_id` on the subscriber stream and return the
/// full event payload (for idle-annotation assertions such as
/// `isWaitingForOtherAgents`).
async fn await_idle_event(
    sub: &mut TlsWs,
    agent_id: &str,
    deadline: tokio::time::Instant,
) -> Value {
    loop {
        let frame = wss_event_opt_until(sub, deadline)
            .await
            .unwrap_or_else(|| panic!("timed out awaiting agent:idle for {agent_id}"));
        let event = &frame["params"]["event"];
        if event["data"]["agentId"].as_str() != Some(agent_id) {
            continue;
        }
        match event["type"].as_str() {
            Some("agent:idle") => return event.clone(),
            Some("agent:failed") => panic!("agent:failed while awaiting idle: {frame}"),
            _ => {}
        }
    }
}

/// Await `agent:idle` for `agent_id` on the subscriber stream.
async fn await_idle(sub: &mut TlsWs, agent_id: &str, deadline: tokio::time::Instant) {
    let _ = await_idle_event(sub, agent_id, deadline).await;
}

/// The `agent.getConversation` page for an agent.
async fn conversation_page(rpc: &mut TlsWs, id: i64, ws_id: &str, agent_id: &str) -> Value {
    wss_rpc(
        rpc,
        id,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await
}

/// Serialized conversation text for an agent (substring assertions only —
/// cross-time equality goes through `common::conversation_fingerprint`).
async fn conversation_text(rpc: &mut TlsWs, id: i64, ws_id: &str, agent_id: &str) -> String {
    conversation_page(rpc, id, ws_id, agent_id)
        .await
        .to_string()
}

/// Poll the watcher's conversation until `needle` appears (or panic at the
/// deadline). Returns the conversation text containing the needle.
async fn await_conversation_contains(
    rpc: &mut TlsWs,
    req_id: &mut i64,
    ws_id: &str,
    agent_id: &str,
    needle: &str,
    deadline: tokio::time::Instant,
) -> String {
    loop {
        let text = conversation_text(rpc, *req_id, ws_id, agent_id).await;
        *req_id += 1;
        if text.contains(needle) {
            return text;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "conversation for {agent_id} never contained {needle:?}: {text}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Poll until the agent's conversation stops changing across two consecutive
/// reads 400ms apart with no turn in flight (all queued wake turns drained).
/// "Changing" is judged on the `common::conversation_fingerprint` (persisted
/// row identity/content), not the raw payload, so read-time `author`
/// hydration cannot keep the loop spinning (intent-hq/intent#5603). A turn
/// persists nothing until it ends, so the page-level `turnInFlight` flag
/// (dropped by the fingerprint) is checked separately: matching fingerprints
/// while a wake turn is still running do not count as settled. Returns the
/// settled page.
async fn await_conversation_settled(
    rpc: &mut TlsWs,
    req_id: &mut i64,
    ws_id: &str,
    agent_id: &str,
    deadline: tokio::time::Instant,
) -> Value {
    let mut prev = conversation_page(rpc, *req_id, ws_id, agent_id).await;
    *req_id += 1;
    loop {
        tokio::time::sleep(Duration::from_millis(400)).await;
        let next = conversation_page(rpc, *req_id, ws_id, agent_id).await;
        *req_id += 1;
        let turn_in_flight = next["turnInFlight"].as_bool() == Some(true);
        if !turn_in_flight
            && common::conversation_fingerprint(&next) == common::conversation_fingerprint(&prev)
        {
            return next;
        }
        prev = next;
        assert!(
            tokio::time::Instant::now() < deadline,
            "conversation for {agent_id} never settled"
        );
    }
}

/// Serialize a conversation row's `contentBlocks` for substring assertions.
fn blocks_text(message: &Value) -> String {
    serde_json::to_string(&message["contentBlocks"]).unwrap_or_default()
}

/// Number of completion watches the agent owns on `target` (via the wire
/// `agent.getSubscriptions` introspection).
async fn watch_count_on_target(
    rpc: &mut TlsWs,
    id: i64,
    ws_id: &str,
    agent_id: &str,
    target: &str,
) -> usize {
    let subs = wss_rpc(
        rpc,
        id,
        "agent.getSubscriptions",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    subs["subscriptions"]
        .as_array()
        .expect("subscriptions array")
        .iter()
        .filter(|s| s["actorIds"] == json!([target]))
        .count()
}

/// Poll until the agent owns exactly `expected` watches on `target`.
async fn await_watch_count(
    rpc: &mut TlsWs,
    req_id: &mut i64,
    ws_id: &str,
    agent_id: &str,
    target: &str,
    expected: usize,
    deadline: tokio::time::Instant,
) {
    loop {
        let n = watch_count_on_target(rpc, *req_id, ws_id, agent_id, target).await;
        *req_id += 1;
        if n == expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "watch count on {target} never reached {expected} (last {n})"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// POLICY-1 (monorepo#1229): through the real MCP bridge, an agent calling
/// `ws.event.subscribe` with an exact agent event type (`agent:message`,
/// `agent:tool:call`) is rejected with the error pointing at `ws.agent.watch`;
/// a bare `*` silently narrows (no `agent:*`, no `chat:stream:delta`; keeps
/// `file:*`). The narrowed live subscription then never wakes the subscriber
/// on another agent's message/tool-call/idle events but does wake on
/// `note:created` — while the FE `events.subscribe` stream still receives the
/// other agent's `agent:message` and `agent:tool:call`.
#[tokio::test]
async fn agent_subscribe_policy_and_bare_star_narrowing_via_mcp_over_wss() {
    const SETUP_SUBS: &str = "WATCH1_SETUP_SUBS";
    const TARGET_GO: &str = "WATCH1_TARGET_GO";
    let Some(script) = gate("WSS agent-subscribe policy E2E") else {
        return;
    };
    let budget = TestBudget::start();

    let subs_js = r"
        const out = [];
        try { await ws.event.subscribe(['agent:message']); out.push('msgGuard=missing'); }
        catch (e) { out.push('msgGuard=' + (e.message.includes('ws.agent.watch') ? 'watch' : 'other')); }
        try { await ws.event.subscribe(['agent:tool:call']); out.push('toolGuard=missing'); }
        catch (e) { out.push('toolGuard=' + (e.message.includes('ws.agent.watch') ? 'watch' : 'other')); }
        try { await ws.event.subscribe(['agent:*']); out.push('wildGuard=missing'); }
        catch (e) { out.push('wildGuard=' + (e.message.includes('ws.agent.watch') ? 'watch' : 'other')); }
        const sub = await ws.event.subscribe(['*'], { batchWindow: 50 });
        out.push('starAgent=' + sub.eventTypes.includes('agent:*'));
        out.push('starDelta=' + sub.eventTypes.includes('chat:stream:delta'));
        out.push('starFile=' + sub.eventTypes.includes('file:*'));
        return out.join(' ');
    ";
    let behavior = json!({
        "rules": [
            { "ifPromptContains": "[WORKSPACE EVENTS]", "response": "watcher acknowledged wake" },
            {
                "ifPromptContains": SETUP_SUBS,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": subs_js, "summary": "probe subscription policy" }
                },
                "emitToolBlocks": true,
                "response": "subs setup done",
            },
            {
                "ifPromptContains": TARGET_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": "return await ws.workspace.info()", "summary": "target tool call" }
                },
                "emitToolBlocks": true,
                "response": "target turn done",
            },
        ],
    })
    .to_string();
    let mut setup = boot_daemon(&script, &behavior, json!(["agent:*"]), budget).await;
    let ws_id = setup.ws_id.clone();

    let watcher = create_agent(&mut setup.rpc, 10, &ws_id, "Watcher").await;
    let sent = wss_rpc(
        &mut setup.rpc,
        11,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": watcher, "content": SETUP_SUBS }),
    )
    .await;
    assert_eq!(sent["success"], true, "watcher setup send ok: {sent}");
    await_idle(
        &mut setup.sub,
        &watcher,
        budget.step(Duration::from_secs(60)),
    )
    .await;

    // The probe's tool result (persisted via emitToolBlocks) carries the
    // policy flags: both exact agent types rejected pointing at
    // ws.agent.watch; bare `*` narrowed.
    let mut req_id = 20i64;
    let text = await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        "msgGuard=",
        budget.step(Duration::from_secs(30)),
    )
    .await;
    for flag in [
        "msgGuard=watch",
        "toolGuard=watch",
        "wildGuard=watch",
        "starAgent=false",
        "starDelta=false",
        "starFile=true",
    ] {
        assert!(text.contains(flag), "policy flag {flag} in: {text}");
    }

    // Another agent's full turn: the FE subscriber (agent:*) must see its
    // agent:message and agent:tool:call — the restriction is
    // agent-caller-only, the FE stream is unaffected.
    let target = create_agent(&mut setup.rpc, 30, &ws_id, "Target").await;
    let sent = wss_rpc(
        &mut setup.rpc,
        31,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": target, "content": TARGET_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "target send ok: {sent}");
    let deadline = budget.step(Duration::from_secs(60));
    let mut saw_message = false;
    let mut saw_tool_call = false;
    let mut saw_idle = false;
    while !saw_idle {
        let frame = wss_event_opt_until(&mut setup.sub, deadline)
            .await
            .unwrap_or_else(|| {
                panic!("timed out: message={saw_message} toolCall={saw_tool_call} idle={saw_idle}")
            });
        let event = &frame["params"]["event"];
        if event["data"]["agentId"].as_str() != Some(target.as_str()) {
            continue;
        }
        match event["type"].as_str() {
            Some("agent:message") => saw_message = true,
            Some("agent:tool:call") => saw_tool_call = true,
            Some("agent:idle") => saw_idle = true,
            Some("agent:failed") => panic!("target turn failed: {frame}"),
            _ => {}
        }
    }
    assert!(saw_message, "FE stream received the target's agent:message");
    assert!(
        saw_tool_call,
        "FE stream received the target's agent:tool:call"
    );

    // A `note:created` (front door, non-agent category) DOES wake the
    // watcher's narrowed bare-* subscription.
    wss_rpc(
        &mut setup.rpc,
        40,
        "note.create",
        json!({ "workspaceId": ws_id, "title": "N1", "content": "one" }),
    )
    .await;
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        "note:created",
        budget.step(Duration::from_secs(30)),
    )
    .await;

    // Wake-row audit: the target's agent:message / agent:tool:call / agent:idle
    // all fired BEFORE the note event, so a policy leak would have delivered
    // an agent-event wake by now (same 50ms batch window). No wake row may
    // name an agent event.
    let convo = wss_rpc(
        &mut setup.rpc,
        50,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": watcher }),
    )
    .await;
    let messages = convo["messages"].as_array().expect("messages array");
    let wake_rows: Vec<String> = messages
        .iter()
        .filter(|m| m["role"] == "user")
        .map(blocks_text)
        .filter(|t| t.contains("[WORKSPACE EVENTS]"))
        .collect();
    assert!(
        wake_rows.iter().any(|t| t.contains("note:created")),
        "note:created wake row present: {wake_rows:?}"
    );
    for row in &wake_rows {
        for leaked in ["agent:message", "agent:tool:call", "agent:idle"] {
            assert!(
                !row.contains(leaked),
                "wake row must not carry {leaked}: {row}"
            );
        }
    }
}

// WATCH-1 (monorepo#1229): the `ws.agent.watch` lifecycle. Each wake arm below
// is a separate test (monorepo#1562): the arms are independent, and one
// daemon-boot-plus-five-target-turns test could not finish its scaled budgets
// inside nextest's 180s kill window, so a stall was reported as a bare timeout
// instead of a named step.
const DO_WATCH: &str = "WATCH2_DO_WATCH";
const DO_UNWATCH: &str = "WATCH2_DO_UNWATCH";
const TARGET_PLAIN1: &str = "WATCH2_PLAIN_ONE";
const TARGET_BLOCKER: &str = "WATCH2_BLOCKER";
const TARGET_DISCUSS: &str = "WATCH2_DISCUSS";
const TARGET_PLAIN2: &str = "WATCH2_PLAIN_TWO";
const TARGET_DIE: &str = "WATCH2_DIE";
const BLOCKER_REASON: &str = "WATCH2 sandbox is broken";
const DISCUSS_REASON: &str = "WATCH2 need a coordinator decision";

/// The mock behavior shared by every WATCH-2 arm.
fn watch_lifecycle_behavior() -> String {
    let watch_js = r"
        const agents = await ws.agent.list();
        const t = agents.find(a => a.name === 'WatchTarget');
        const r = await ws.agent.watch(t.id);
        return 'watched=' + r.ok + ' watchTarget=' + r.agentId;
    ";
    let unwatch_js = r"
        const agents = await ws.agent.list();
        const t = agents.find(a => a.name === 'WatchTarget');
        const r = await ws.agent.unwatch(t.id);
        return 'unwatched=' + r.removed;
    ";
    let blocker_js = format!(
        "return await ws.agent.reportBlocker({});",
        json!(BLOCKER_REASON)
    );
    let discuss_js = format!(
        "return await ws.agent.requestDiscussion({});",
        json!(DISCUSS_REASON)
    );
    json!({
        "exitIfPromptContains": TARGET_DIE,
        "rules": [
            { "ifPromptContains": "[WORKSPACE EVENTS]", "response": "watcher acknowledged wake" },
            {
                "ifPromptContains": DO_WATCH,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": watch_js, "summary": "register agent watch" }
                },
                "emitToolBlocks": true,
                "response": "watch registered",
            },
            {
                "ifPromptContains": DO_UNWATCH,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": unwatch_js, "summary": "remove agent watch" }
                },
                "emitToolBlocks": true,
                "response": "unwatch done",
            },
            {
                "ifPromptContains": TARGET_BLOCKER,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": blocker_js, "summary": "raise blocker" }
                },
                "response": "target raised a blocker",
            },
            {
                "ifPromptContains": TARGET_DISCUSS,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": discuss_js, "summary": "request discussion" }
                },
                "response": "target requested a discussion",
            },
            { "ifPromptContains": TARGET_PLAIN1, "response": "target plain turn one" },
            { "ifPromptContains": TARGET_PLAIN2, "response": "target plain turn two" },
        ],
    })
    .to_string()
}

/// One WATCH-2 arm's fixture: the daemon, the WatchTarget/Watcher pair, and the
/// watcher's first `ws.agent.watch(target)` already armed.
struct WatchLifecycle {
    setup: Setup,
    ws_id: String,
    target: String,
    watcher: String,
    req_id: i64,
}

async fn boot_watch_lifecycle(script: &str, budget: TestBudget) -> WatchLifecycle {
    let mut setup = boot_daemon(
        script,
        &watch_lifecycle_behavior(),
        json!(["agent:*"]),
        budget,
    )
    .await;
    let ws_id = setup.ws_id.clone();

    // Target FIRST (so the watcher's ws.agent.list lookup finds it), then the
    // watcher registers the watch through the bridge.
    let target = create_agent(&mut setup.rpc, 10, &ws_id, "WatchTarget").await;
    let watcher = create_agent(&mut setup.rpc, 11, &ws_id, "Watcher").await;
    let sent = wss_rpc(
        &mut setup.rpc,
        12,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": watcher, "content": DO_WATCH }),
    )
    .await;
    assert_eq!(sent["success"], true, "watch send ok: {sent}");
    await_idle(
        &mut setup.sub,
        &watcher,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    let mut req_id = 20i64;
    let text = await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        "watched=true",
        budget.step(Duration::from_secs(30)),
    )
    .await;
    assert!(
        text.contains(&format!("watchTarget={target}")),
        "watch names the target: {text}"
    );
    WatchLifecycle {
        setup,
        ws_id,
        target,
        watcher,
        req_id,
    }
}

/// WATCH-2a: the target's idle completion wakes the watcher ("Watched agent …
/// completed" — the target is a peer, not the watcher's delegation child;
/// monorepo#3906) and retires the watch (deliver-once).
#[tokio::test]
async fn agent_watch_wakes_on_target_idle_completion_over_wss() {
    let Some(script) = gate("WSS agent.watch idle-wake E2E") else {
        return;
    };
    let budget = TestBudget::start();
    let mut fx = boot_watch_lifecycle(&script, budget).await;

    let sent = wss_rpc(
        &mut fx.setup.rpc,
        30,
        "agent.sendMessage",
        json!({ "workspaceId": fx.ws_id, "agentId": fx.target, "content": TARGET_PLAIN1 }),
    )
    .await;
    assert_eq!(sent["success"], true, "target turn 1 ok: {sent}");
    let text = await_conversation_contains(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        "Watched agent WatchTarget",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    assert!(
        text.contains("completed."),
        "idle wake reports the target completed: {text}"
    );
    // monorepo#2051: the retiring wake says so explicitly and points at the
    // re-arm call.
    assert!(
        text.contains("the watch is now retired"),
        "idle wake states the watch retirement: {text}"
    );
    assert!(
        text.contains(&format!("ws.agent.watch(\\\"{}\\\")", fx.target)),
        "idle wake carries the re-arm instruction naming the target: {text}"
    );
    // monorepo#2060: the retiring wake's event_notification metadata carries
    // the machine-readable twin of the retirement note.
    assert!(
        text.contains("\"watchStillArmed\":false"),
        "idle wake metadata tags watchStillArmed=false: {text}"
    );
    await_watch_count(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        &fx.target,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
}

/// WATCH-2b: the target's blocker (`ws.agent.reportBlocker`) and discussion
/// (`ws.agent.requestDiscussion`) each deliver an attention wake carrying the
/// reason. An attention wake does not consume the watch — the trailing idle of
/// the same target turn does, so the watcher re-arms between the two turns.
#[tokio::test]
async fn agent_watch_wakes_on_blocker_and_discussion_attention_over_wss() {
    let Some(script) = gate("WSS agent.watch attention-wake E2E") else {
        return;
    };
    let budget = TestBudget::start();
    let mut fx = boot_watch_lifecycle(&script, budget).await;

    let sent = wss_rpc(
        &mut fx.setup.rpc,
        32,
        "agent.sendMessage",
        json!({ "workspaceId": fx.ws_id, "agentId": fx.target, "content": TARGET_BLOCKER }),
    )
    .await;
    assert_eq!(sent["success"], true, "target blocker turn ok: {sent}");
    let text = await_conversation_contains(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        "reports a blocker",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    assert!(
        text.contains(BLOCKER_REASON),
        "blocker wake carries the reason: {text}"
    );
    // monorepo#2051: the attention wake is non-terminal — it states the
    // watch remains armed.
    assert!(
        text.contains("remains armed"),
        "blocker wake states the watch remains armed: {text}"
    );
    // monorepo#2060: the attention wake's event_notification metadata carries
    // the machine-readable twin of the "remains armed" note.
    assert!(
        text.contains("\"watchStillArmed\":true"),
        "blocker wake metadata tags watchStillArmed=true: {text}"
    );

    // The trailing idle of the blocker turn consumed the watch; re-arm, then
    // the discussion attention wake.
    await_watch_count(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        &fx.target,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    let sent = wss_rpc(
        &mut fx.setup.rpc,
        33,
        "agent.sendMessage",
        json!({ "workspaceId": fx.ws_id, "agentId": fx.watcher, "content": DO_WATCH }),
    )
    .await;
    assert_eq!(sent["success"], true, "re-watch send ok: {sent}");
    await_watch_count(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        &fx.target,
        1,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    let sent = wss_rpc(
        &mut fx.setup.rpc,
        34,
        "agent.sendMessage",
        json!({ "workspaceId": fx.ws_id, "agentId": fx.target, "content": TARGET_DISCUSS }),
    )
    .await;
    assert_eq!(sent["success"], true, "target discussion turn ok: {sent}");
    let text = await_conversation_contains(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        "requests a discussion",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    assert!(
        text.contains(DISCUSS_REASON),
        "discussion wake carries the reason: {text}"
    );
}

/// WATCH-2c: `ws.agent.unwatch` removes the live watch, and a further target
/// completion delivers NO new wake.
#[tokio::test]
async fn agent_unwatch_stops_further_wakes_over_wss() {
    let Some(script) = gate("WSS agent.unwatch E2E") else {
        return;
    };
    let budget = TestBudget::start();
    let mut fx = boot_watch_lifecycle(&script, budget).await;

    // The fixture's watch must still be live going in, so a regression that
    // retires watches early fails here rather than as `unwatched=false` below.
    await_watch_count(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        &fx.target,
        1,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    let sent = wss_rpc(
        &mut fx.setup.rpc,
        36,
        "agent.sendMessage",
        json!({ "workspaceId": fx.ws_id, "agentId": fx.watcher, "content": DO_UNWATCH }),
    )
    .await;
    assert_eq!(sent["success"], true, "unwatch send ok: {sent}");
    await_conversation_contains(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        "unwatched=true",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    // The registry no longer holds a watcher→target watch.
    await_watch_count(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        &fx.target,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    // Drain any wake turns still in flight before taking the baseline. The
    // baseline/after comparison is on the row fingerprint (id/seq/role/
    // contentBlocks/timestamp): the read-time `author` projection may hydrate
    // between the two reads and must not count as a wake (#5603).
    let baseline = common::conversation_fingerprint(
        &await_conversation_settled(
            &mut fx.setup.rpc,
            &mut fx.req_id,
            &fx.ws_id,
            &fx.watcher,
            budget.step(Duration::from_secs(60)),
        )
        .await,
    );
    let sent = wss_rpc(
        &mut fx.setup.rpc,
        60,
        "agent.sendMessage",
        json!({ "workspaceId": fx.ws_id, "agentId": fx.target, "content": TARGET_PLAIN2 }),
    )
    .await;
    assert_eq!(sent["success"], true, "target turn 2 ok: {sent}");
    // Prove turn 2 finished via the target's OWN transcript (the shared
    // subscriber stream may hold stale buffered idles from earlier turns).
    await_conversation_contains(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.target,
        "target plain turn two",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    let after = common::conversation_fingerprint(
        &conversation_page(&mut fx.setup.rpc, 61, &fx.ws_id, &fx.watcher).await,
    );
    assert!(
        baseline == after,
        "no wake may be delivered after unwatch; changed rows:\n{}",
        common::fingerprint_diff(&baseline, &after)
    );
}

/// WATCH-2d: the target's terminal failure wakes the watcher ("Watched agent
/// … failed" — a peer target; monorepo#3906) — the mock kills every attempt
/// on the DIE marker, so the one-shot silent redrive is spent and the
/// failure goes terminal.
#[tokio::test]
async fn agent_watch_wakes_on_target_terminal_failure_over_wss() {
    let Some(script) = gate("WSS agent.watch failure-wake E2E") else {
        return;
    };
    let budget = TestBudget::start();
    let mut fx = boot_watch_lifecycle(&script, budget).await;

    let sent = wss_rpc(
        &mut fx.setup.rpc,
        63,
        "agent.sendMessage",
        json!({ "workspaceId": fx.ws_id, "agentId": fx.target, "content": TARGET_DIE }),
    )
    .await;
    assert_eq!(sent["success"], true, "target die turn accepted: {sent}");
    // The failure path includes a full silent-redrive cycle (kill + respawn +
    // re-prompt), so the window is generous. `format_completion_wake` renders
    // an AGENT_FAILED completion as "Watched agent <label> failed." for a
    // non-child target — the `agent:failed` payload carries `agentName`
    // (intent-hq/monorepo#2869), so the label is the session name, not the
    // bare agent id.
    let text = await_conversation_contains(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        "failed.",
        budget.step(Duration::from_secs(90)),
    )
    .await;
    assert!(
        text.contains("Watched agent WatchTarget"),
        "failure wake names the target by its session name: {text}"
    );
    // monorepo#2051: the terminal failure wake retired the watch and says so.
    assert!(
        text.contains("the watch is now retired"),
        "failure wake states the watch retirement: {text}"
    );
    assert!(
        text.contains(&format!("ws.agent.watch(\\\"{}\\\")", fx.target)),
        "failure wake carries the re-arm instruction naming the target: {text}"
    );
    // monorepo#2060: the terminal failure wake's metadata also tags the
    // retirement machine-readably.
    assert!(
        text.contains("\"watchStillArmed\":false"),
        "failure wake metadata tags watchStillArmed=false: {text}"
    );
    // agent:failed stays terminal under the persistent-advisory contract
    // (intent-hq/intent#4254): the registry drops the watch and exactly one
    // failure wake lands.
    await_watch_count(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        &fx.target,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_conversation_settled(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    let wakes = wake_row_count(
        &mut fx.setup.rpc,
        fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        "failed.",
    )
    .await;
    fx.req_id += 1;
    assert_eq!(wakes, 1, "exactly one terminal failure wake");
}

/// WATCH-2e: the target's deletion (`agent.delete`) stays terminal under the
/// persistent-advisory contract (intent-hq/intent#4254) — the watcher hears
/// exactly ONE "was deleted" wake carrying the retirement NOTE (with the
/// cannot-be-re-watched pointer replacement — a deleted agent is rejected by
/// `agent.watch`) and `watchStillArmed: false`, and the registry drops the
/// watch.
#[tokio::test]
async fn agent_watch_wakes_on_target_deletion_over_wss() {
    let Some(script) = gate("WSS agent.watch deletion-wake E2E") else {
        return;
    };
    let budget = TestBudget::start();
    let mut fx = boot_watch_lifecycle(&script, budget).await;

    // The fixture's watch must still be live going in.
    await_watch_count(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        &fx.target,
        1,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    let deleted = wss_rpc(
        &mut fx.setup.rpc,
        63,
        "agent.delete",
        json!({ "workspaceId": fx.ws_id, "agentId": fx.target }),
    )
    .await;
    assert_eq!(deleted["success"], true, "agent.delete ok: {deleted}");
    let text = await_conversation_contains(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        "was deleted",
        budget.step(Duration::from_secs(90)),
    )
    .await;
    assert!(
        text.contains("Watched agent WatchTarget"),
        "deletion wake names the target by its session name: {text}"
    );
    assert!(
        text.contains("the watch is now retired"),
        "deletion wake states the watch retirement: {text}"
    );
    assert!(
        text.contains("cannot be re-watched"),
        "deletion wake notes a deleted agent has no next completion: {text}"
    );
    assert!(
        text.contains("\"watchStillArmed\":false"),
        "deletion wake metadata tags watchStillArmed=false: {text}"
    );
    await_watch_count(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        &fx.target,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_conversation_settled(
        &mut fx.setup.rpc,
        &mut fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    let wakes = wake_row_count(
        &mut fx.setup.rpc,
        fx.req_id,
        &fx.ws_id,
        &fx.watcher,
        "was deleted",
    )
    .await;
    fx.req_id += 1;
    assert_eq!(wakes, 1, "exactly one terminal deletion wake");
}

/// Number of the agent's persisted wake rows (user rows framed with
/// `[WORKSPACE EVENTS]`) whose text contains `needle`.
async fn wake_row_count(
    rpc: &mut TlsWs,
    id: i64,
    ws_id: &str,
    agent_id: &str,
    needle: &str,
) -> usize {
    let convo = wss_rpc(
        rpc,
        id,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    convo["messages"]
        .as_array()
        .expect("messages array")
        .iter()
        .filter(|m| m["role"] == "user")
        .map(blocks_text)
        .filter(|t| t.contains("[WORKSPACE EVENTS]") && t.contains(needle))
        .count()
}

/// DEFER-1 (monorepo#1468): live-path agent-waiting deferral through the real
/// MCP bridge. Coord watches Middle; Middle's turn registers its own watch on
/// Leaf, so Middle's idle is interim (stamped `isWaitingForOtherAgents: true`)
/// and Coord's watch neither delivers nor retires. When Leaf completes, the
/// chain settles bottom-up — Middle wakes, goes genuinely idle, and Coord
/// receives exactly ONE completion wake for Middle.
#[tokio::test]
async fn agent_waiting_defers_completion_watch_until_chain_settles_over_wss() {
    const COORD_GO: &str = "WATCH3_COORD_GO";
    const MIDDLE_GO: &str = "WATCH3_MIDDLE_GO";
    const LEAF_GO: &str = "WATCH3_LEAF_GO";
    let Some(script) = gate("WSS agent-waiting deferral E2E") else {
        return;
    };
    let budget = TestBudget::start();

    let coord_watch_js = r"
        const agents = await ws.agent.list();
        const t = agents.find(a => a.name === 'DeferMiddle');
        const r = await ws.agent.watch(t.id);
        return 'coordWatched=' + r.ok;
    ";
    let middle_watch_js = r"
        const agents = await ws.agent.list();
        const t = agents.find(a => a.name === 'DeferLeaf');
        const r = await ws.agent.watch(t.id);
        return 'midWatched=' + r.ok;
    ";
    let behavior = json!({
        "rules": [
            { "ifPromptContains": "[WORKSPACE EVENTS]", "response": "watcher acknowledged wake" },
            {
                "ifPromptContains": COORD_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": coord_watch_js, "summary": "coord watches middle" }
                },
                "emitToolBlocks": true,
                "response": "coord watch registered",
            },
            {
                "ifPromptContains": MIDDLE_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": middle_watch_js, "summary": "middle watches leaf" }
                },
                "emitToolBlocks": true,
                "response": "middle watch registered",
            },
            { "ifPromptContains": LEAF_GO, "response": "leaf turn done" },
        ],
    })
    .to_string();
    let mut setup = boot_daemon(&script, &behavior, json!(["agent:*"]), budget).await;
    let ws_id = setup.ws_id.clone();

    // Watch targets FIRST so the watchers' ws.agent.list lookups find them.
    let leaf = create_agent(&mut setup.rpc, 10, &ws_id, "DeferLeaf").await;
    let middle = create_agent(&mut setup.rpc, 11, &ws_id, "DeferMiddle").await;
    let coord = create_agent(&mut setup.rpc, 12, &ws_id, "DeferCoord").await;

    // Coord registers its watch on Middle through the bridge. Its own idle is
    // stamped interim — it now holds a live outgoing watch on Middle.
    let sent = wss_rpc(
        &mut setup.rpc,
        13,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": coord, "content": COORD_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "coord watch send ok: {sent}");
    let coord_idle =
        await_idle_event(&mut setup.sub, &coord, budget.step(Duration::from_secs(60))).await;
    assert_eq!(
        coord_idle["data"]["isWaitingForOtherAgents"],
        json!(true),
        "coord idle is stamped agent-waiting: {coord_idle}"
    );
    let mut req_id = 20i64;
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &coord,
        "coordWatched=true",
        budget.step(Duration::from_secs(30)),
    )
    .await;

    // Middle's turn registers ITS watch on Leaf, then ends. That idle is
    // interim (Middle waits on Leaf), so Coord's watch must neither deliver
    // nor retire.
    let sent = wss_rpc(
        &mut setup.rpc,
        30,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": middle, "content": MIDDLE_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "middle send ok: {sent}");
    let middle_idle = await_idle_event(
        &mut setup.sub,
        &middle,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    assert_eq!(
        middle_idle["data"]["isWaitingForOtherAgents"],
        json!(true),
        "middle interim idle is stamped agent-waiting: {middle_idle}"
    );
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &middle,
        "midWatched=true",
        budget.step(Duration::from_secs(30)),
    )
    .await;

    // Deferred: no wake reached Coord and its watch on Middle stays armed.
    tokio::time::sleep(Duration::from_millis(800)).await;
    let text = await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &coord,
        budget.step(Duration::from_secs(60)),
    )
    .await
    .to_string();
    assert!(
        !text.contains("Watched agent") && !text.contains("Child agent"),
        "no completion wake may be delivered on the interim idle: {text}"
    );
    let n = watch_count_on_target(&mut setup.rpc, req_id, &ws_id, &coord, &middle).await;
    req_id += 1;
    assert_eq!(n, 1, "coord's watch on middle stays armed while deferred");

    // Leaf completes → Middle's watch fires → Middle's wake turn ends in a
    // GENUINE idle (its watch on Leaf was retired at delivery) → Coord's
    // deferred watch finally delivers, exactly once.
    let sent = wss_rpc(
        &mut setup.rpc,
        50,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": leaf, "content": LEAF_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "leaf send ok: {sent}");
    let text = await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &coord,
        "Watched agent DeferMiddle",
        budget.step(Duration::from_secs(90)),
    )
    .await;
    assert!(
        text.contains("completed."),
        "settlement wake reports middle completed: {text}"
    );
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &coord,
        &middle,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    // Exactly-one wake: drain Coord's wake turns, then count the persisted
    // wake rows naming Middle.
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &coord,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    let wakes = wake_row_count(
        &mut setup.rpc,
        req_id,
        &ws_id,
        &coord,
        "Watched agent DeferMiddle",
    )
    .await;
    assert_eq!(wakes, 1, "exactly one completion wake for middle");
}

/// DEFER-2 (monorepo#1468): registration-time reconcile honors the deferral.
/// Arming `ws.agent.watch` on a target that is ALREADY idle-but-agent-waiting
/// (Middle idled holding its own live watch on Leaf) must not fire the
/// synthetic completion — the watch stays armed until the chain settles, then
/// delivers exactly once.
#[tokio::test]
async fn agent_watch_rearm_on_idle_but_waiting_target_defers_over_wss() {
    const MIDDLE_GO: &str = "WATCH4_MIDDLE_GO";
    const REARM_GO: &str = "WATCH4_REARM_GO";
    const LEAF_GO: &str = "WATCH4_LEAF_GO";
    let Some(script) = gate("WSS agent-waiting re-arm deferral E2E") else {
        return;
    };
    let budget = TestBudget::start();

    let middle_watch_js = r"
        const agents = await ws.agent.list();
        const t = agents.find(a => a.name === 'RearmLeaf');
        const r = await ws.agent.watch(t.id);
        return 'midWatched=' + r.ok;
    ";
    let rearm_js = r"
        const agents = await ws.agent.list();
        const t = agents.find(a => a.name === 'RearmMiddle');
        const r = await ws.agent.watch(t.id);
        return 'rearmed=' + r.ok;
    ";
    let behavior = json!({
        "rules": [
            { "ifPromptContains": "[WORKSPACE EVENTS]", "response": "watcher acknowledged wake" },
            {
                "ifPromptContains": MIDDLE_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": middle_watch_js, "summary": "middle watches leaf" }
                },
                "emitToolBlocks": true,
                "response": "middle watch registered",
            },
            {
                "ifPromptContains": REARM_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": rearm_js, "summary": "watch the idle-but-waiting middle" }
                },
                "emitToolBlocks": true,
                "response": "rearm done",
            },
            { "ifPromptContains": LEAF_GO, "response": "leaf turn done" },
        ],
    })
    .to_string();
    let mut setup = boot_daemon(&script, &behavior, json!(["agent:*"]), budget).await;
    let ws_id = setup.ws_id.clone();

    let leaf = create_agent(&mut setup.rpc, 10, &ws_id, "RearmLeaf").await;
    let middle = create_agent(&mut setup.rpc, 11, &ws_id, "RearmMiddle").await;
    let watcher = create_agent(&mut setup.rpc, 12, &ws_id, "Rearmer").await;

    // Middle runs FIRST: it watches Leaf, then idles — the idle-but-waiting
    // shape the re-arm reconcile must treat as interim.
    let sent = wss_rpc(
        &mut setup.rpc,
        13,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": middle, "content": MIDDLE_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "middle send ok: {sent}");
    let middle_idle = await_idle_event(
        &mut setup.sub,
        &middle,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    assert_eq!(
        middle_idle["data"]["isWaitingForOtherAgents"],
        json!(true),
        "middle interim idle is stamped agent-waiting: {middle_idle}"
    );
    let mut req_id = 20i64;
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &middle,
        "midWatched=true",
        budget.step(Duration::from_secs(30)),
    )
    .await;

    // NOW the watcher arms a watch on the already-idle Middle. Without the
    // deferral the registration-time reconcile would fire an instant
    // synthetic "completed" wake off the RuntimeIdle status.
    let sent = wss_rpc(
        &mut setup.rpc,
        30,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": watcher, "content": REARM_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "rearm send ok: {sent}");
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        "rearmed=true",
        budget.step(Duration::from_secs(60)),
    )
    .await;

    // No synthetic completion: the watcher's transcript stays wake-free and
    // its watch on Middle stays armed.
    tokio::time::sleep(Duration::from_millis(800)).await;
    let text = await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        budget.step(Duration::from_secs(60)),
    )
    .await
    .to_string();
    assert!(
        !text.contains("Watched agent") && !text.contains("Child agent"),
        "re-arm on an idle-but-waiting target must not fire synthetically: {text}"
    );
    let n = watch_count_on_target(&mut setup.rpc, req_id, &ws_id, &watcher, &middle).await;
    req_id += 1;
    assert_eq!(n, 1, "watch on the waiting middle stays armed");

    // Leaf completes → Middle wakes and settles → the watcher's deferred
    // watch delivers exactly once.
    let sent = wss_rpc(
        &mut setup.rpc,
        50,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": leaf, "content": LEAF_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "leaf send ok: {sent}");
    let text = await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        "Watched agent RearmMiddle",
        budget.step(Duration::from_secs(90)),
    )
    .await;
    assert!(
        text.contains("completed."),
        "settlement wake reports middle completed: {text}"
    );
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        &middle,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    let wakes = wake_row_count(
        &mut setup.rpc,
        req_id,
        &ws_id,
        &watcher,
        "Watched agent RearmMiddle",
    )
    .await;
    assert_eq!(wakes, 1, "exactly one completion wake for middle");
}

/// Poll `agent.list` until an agent named `name` appears; returns its id.
/// Needed for agents spawned by another agent's turn (`ws.agent.create`),
/// whose id the test does not learn from its own RPC call.
async fn await_agent_id_by_name(
    rpc: &mut TlsWs,
    req_id: &mut i64,
    ws_id: &str,
    name: &str,
    deadline: tokio::time::Instant,
) -> String {
    loop {
        let list = wss_rpc(rpc, *req_id, "agent.list", json!({ "workspaceId": ws_id })).await;
        *req_id += 1;
        if let Some(agent) = list["agents"]
            .as_array()
            .expect("agents array")
            .iter()
            .find(|a| a["name"] == json!(name))
        {
            return agent["id"].as_str().expect("agent id").to_string();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "agent named {name} never appeared: {list}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Real WSS regression: reportToParent emits progress but leaves the original
/// parent watch armed. The child's agent-waiting idle defers settlement; when
/// its leaf completes, the genuine terminal idle emits one final wake and
/// retires the watch without any re-arm call.
#[tokio::test]
async fn report_progress_keeps_original_watch_for_terminal_completion_over_wss() {
    const SPAWN_GO: &str = "WATCH5_SPAWN_GO";
    const CHILD_GO: &str = "WATCH5_CHILD_GO";
    const LEAF_GO: &str = "WATCH5_LEAF_GO";
    const REPORT: &str = "WATCH5_REPORT leaf watch armed; waiting on it";
    let Some(script) = gate("WSS progress then terminal watch E2E") else {
        return;
    };
    let budget = TestBudget::start();

    let spawn_js = format!(
        "const r = await ws.agent.create('AdoptChild', '{CHILD_GO} do your work', \
         {{ model: 'default', provider: 'mock' }}); return 'spawned=' + r.ok;"
    );
    let child_watch_js = r"
        const agents = await ws.agent.list();
        const t = agents.find(a => a.name === 'AdoptLeaf');
        const r = await ws.agent.watch(t.id);
        return 'leafWatched=' + r.ok;
    ";
    let child_report_js = format!("return await ws.agent.reportToParent({});", json!(REPORT));
    // Wake-ack rules FIRST: every wake turn (report wake, hook/completion
    // wakes) must ack, never re-run a marker rule off replayed history.
    let behavior = json!({
        "rules": [
            { "ifPromptContains": "[WORKSPACE EVENTS]", "response": "wake acknowledged" },
            {
                "ifPromptContains": SPAWN_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": spawn_js, "summary": "spawn the reporting child" }
                },
                "emitToolBlocks": true,
                "response": "child spawned",
            },
            {
                "ifPromptContains": CHILD_GO,
                "toolCalls": [
                    {
                        "name": "workspace_api",
                        "arguments": { "code": child_watch_js, "summary": "child watches leaf" }
                    },
                    {
                        "name": "workspace_api",
                        "arguments": { "code": child_report_js, "summary": "child reports" }
                    },
                ],
                "emitToolBlocks": true,
                "response": "child parked on leaf",
            },
            { "ifPromptContains": LEAF_GO, "response": "leaf turn done" },
        ],
    })
    .to_string();
    let mut setup = boot_daemon(&script, &behavior, json!(["agent:*"]), budget).await;
    let ws_id = setup.ws_id.clone();

    // Leaf FIRST (the child's ws.agent.list lookup must find it), then the
    // parent, who spawns the child through the bridge (parent linkage is what
    // makes reportToParent legal and arms the auto parent→child watch).
    let _leaf = create_agent(&mut setup.rpc, 10, &ws_id, "AdoptLeaf").await;
    let parent = create_agent(&mut setup.rpc, 11, &ws_id, "AdoptParent").await;
    let sent = wss_rpc(
        &mut setup.rpc,
        12,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": parent, "content": SPAWN_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "spawn send ok: {sent}");
    let mut req_id = 20i64;
    let child = await_agent_id_by_name(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        "AdoptChild",
        budget.step(Duration::from_secs(60)),
    )
    .await;

    // Child watches the leaf, reports progress, then idles agent-waiting.
    let child_idle =
        await_idle_event(&mut setup.sub, &child, budget.step(Duration::from_secs(90))).await;
    assert_eq!(
        child_idle["data"]["isWaitingForOtherAgents"],
        json!(true),
        "child interim idle is stamped agent-waiting: {child_idle}"
    );
    let text = await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        "reported. Report:",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    assert!(
        !text.contains("consumed your one-shot watch"),
        "progress wake does not claim terminal retirement: {text}"
    );
    let n = watch_count_on_target(&mut setup.rpc, req_id, &ws_id, &parent, &child).await;
    req_id += 1;
    assert_eq!(n, 1, "progress leaves the original watch armed");

    // Leaf completion wakes the child; its genuine terminal idle then wakes
    // the parent through the original watch.
    let leaf = await_agent_id_by_name(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        "AdoptLeaf",
        budget.step(Duration::from_secs(30)),
    )
    .await;
    let sent = wss_rpc(
        &mut setup.rpc,
        50,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": leaf, "content": LEAF_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "leaf send ok: {sent}");
    let text = await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        "completed.",
        budget.step(Duration::from_secs(90)),
    )
    .await;
    assert!(
        text.contains(&format!("Child agent AdoptChild ({child})")),
        "completion wake names the child: {text}"
    );
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    let wakes = wake_row_count(&mut setup.rpc, req_id, &ws_id, &parent, "completed.").await;
    req_id += 1;
    assert_eq!(wakes, 1, "exactly one terminal completion wake");
    // The wake row is visible before the retire write commits (monorepo#4380):
    // poll for retirement instead of a one-shot read.
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        &child,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
}

/// The child reports during a silent in-turn tail. The report wake is visible
/// while the original watch stays armed; when that same turn reaches genuine
/// idle, a separate terminal wake retires it.
#[tokio::test]
async fn in_turn_progress_is_followed_by_terminal_wake_over_wss() {
    const SPAWN_GO: &str = "WATCH7_SPAWN_GO";
    const CHILD_GO: &str = "WATCH7_CHILD_GO";
    const REPORT: &str = "WATCH7_REPORT shipped the thing";
    let Some(script) = gate("WSS in-turn progress then terminal E2E") else {
        return;
    };
    let budget = TestBudget::start();

    let spawn_js = format!(
        "const r = await ws.agent.create('DedupChild', '{CHILD_GO} do your work', \
         {{ model: 'default', provider: 'mock' }}); return 'spawned=' + r.ok;"
    );
    let child_report_js = format!("return await ws.agent.reportToParent({});", json!(REPORT));
    // Wake-ack rule FIRST: the report wake and any completion wake ack,
    // never re-run a marker rule off replayed history. The child's reporting
    // rule parks a silent tail AFTER the report tool call and BEFORE the
    // prompt resolves — the in-turn window where the parent's re-arm lands,
    // keeping the child's eventual idle in the SAME report cycle.
    let behavior = json!({
        "rules": [
            { "ifPromptContains": "[WORKSPACE EVENTS]", "response": "wake acknowledged" },
            {
                "ifPromptContains": SPAWN_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": spawn_js, "summary": "spawn the reporting child" }
                },
                "emitToolBlocks": true,
                "response": "child spawned",
            },
            {
                "ifPromptContains": CHILD_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": child_report_js, "summary": "child reports" }
                },
                "emitToolBlocks": true,
                "silentTailBeforeResultMs": 5000,
                "response": "child lingered then finished",
            },
        ],
    })
    .to_string();
    let mut setup = boot_daemon(&script, &behavior, json!(["agent:*"]), budget).await;
    let ws_id = setup.ws_id.clone();

    // This scenario audits the IMMEDIATE in-turn progress wake — disable the
    // report debounce (default 30s), which would otherwise park the wake and
    // fold it into the terminal wake.
    let upd = wss_rpc(
        &mut setup.rpc,
        9,
        "settings.update",
        json!({ "changes": [
            { "path": "agents.reportToParentDebounceSeconds", "value": 0 }
        ] }),
    )
    .await;
    assert_eq!(
        upd["applied"][0]["path"], "agents.reportToParentDebounceSeconds",
        "debounce disabled: {upd}"
    );

    // Parent spawns the child through the bridge: parent linkage makes
    // reportToParent legal and arms the auto parent→child watch.
    let parent = create_agent(&mut setup.rpc, 10, &ws_id, "DedupParent").await;
    let sent = wss_rpc(
        &mut setup.rpc,
        11,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": parent, "content": SPAWN_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "spawn send ok: {sent}");
    let mut req_id = 20i64;
    let child = await_agent_id_by_name(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        "DedupChild",
        budget.step(Duration::from_secs(60)),
    )
    .await;

    // Progress wake is visible while the child is still in its silent tail.
    let text = await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        "reported. Report:",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    assert!(
        !text.contains("consumed your one-shot watch"),
        "progress wake does not claim terminal retirement: {text}"
    );
    let n = watch_count_on_target(&mut setup.rpc, req_id, &ws_id, &parent, &child).await;
    req_id += 1;
    assert_eq!(n, 1, "progress leaves the original watch armed");

    // The silent tail expires and genuine idle emits the terminal wake.
    let child_idle =
        await_idle_event(&mut setup.sub, &child, budget.step(Duration::from_secs(90))).await;
    assert_ne!(
        child_idle["data"]["isWaitingForOtherAgents"],
        json!(true),
        "child idle is genuine (no interim deferral): {child_idle}"
    );
    let text = await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(60)),
    )
    .await
    .to_string();
    assert!(
        text.contains("completed."),
        "same-cycle terminal wake must be distinct from progress: {text}"
    );
    let reports =
        wake_row_count(&mut setup.rpc, req_id, &ws_id, &parent, "reported. Report:").await;
    req_id += 1;
    assert_eq!(reports, 1, "exactly one report wake in the cycle");
    // Same retire-after-wake window as monorepo#4380: poll for retirement.
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        &child,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
}

/// monorepo#2532 Gap B: arming a watch on a child that REPORTED and idled
/// while holding an ACTIVE background hook must not fire instantly with the
/// stale report — the registration-time reconcile defers, the watch stays
/// armed, and the hook's dispatch (child's next real completion) delivers
/// exactly once, without the stale report.
#[tokio::test]
async fn agent_watch_on_reported_hook_waiting_child_defers_over_wss() {
    const SPAWN_GO: &str = "WATCH6_SPAWN_GO";
    const CHILD_GO: &str = "WATCH6_CHILD_GO";
    const ARM_GO: &str = "WATCH6_ARM_GO";
    const REPORT: &str = "WATCH6_REPORT PR ready; hook stays armed for late comments";
    let Some(script) = gate("WSS hook-waiting registration deferral E2E") else {
        return;
    };
    let budget = TestBudget::start();

    let spawn_js = format!(
        "const r = await ws.agent.create('HookChild', '{CHILD_GO} do your work', \
         {{ model: 'default', provider: 'mock' }}); return 'spawned=' + r.ok;"
    );
    // Armed-timer hook: the immediate validation run holds (state marker),
    // every later run (driven by hook.runNow below) dispatches — the
    // one-shot dispatch is the hook's terminal transition.
    let child_hook_js = format!(
        "const r = await ws.hook.schedule({{ name: 'late-watch', code: {}, delayMs: 60000 }}); \
         return 'hooked=' + r.hook.state;",
        json!(
            "if (hookState === null) { return { dispatch: false, state: { armed: true } }; } \
             return { dispatch: true, message: 'late change detected' };"
        )
    );
    let child_report_js = format!("return await ws.agent.reportToParent({});", json!(REPORT));
    let arm_js = r"
        const agents = await ws.agent.list();
        const t = agents.find(a => a.name === 'HookChild');
        const r = await ws.agent.watch(t.id);
        return 'armed=' + r.ok;
    ";
    let behavior = json!({
        "rules": [
            { "ifPromptContains": "[Background hook", "response": "hook wake handled" },
            { "ifPromptContains": "[WORKSPACE EVENTS]", "response": "wake acknowledged" },
            {
                "ifPromptContains": SPAWN_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": spawn_js, "summary": "spawn the hooked child" }
                },
                "emitToolBlocks": true,
                "response": "child spawned",
            },
            {
                "ifPromptContains": CHILD_GO,
                "toolCalls": [
                    {
                        "name": "workspace_api",
                        "arguments": { "code": child_hook_js, "summary": "child schedules hook" }
                    },
                    {
                        "name": "workspace_api",
                        "arguments": { "code": child_report_js, "summary": "child reports" }
                    },
                ],
                "emitToolBlocks": true,
                "response": "child settled behind its hook",
            },
            {
                "ifPromptContains": ARM_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": arm_js, "summary": "watch the reported hooked child" }
                },
                "emitToolBlocks": true,
                "response": "arm done",
            },
        ],
    })
    .to_string();
    let mut setup = boot_daemon(&script, &behavior, json!(["agent:*"]), budget).await;
    let ws_id = setup.ws_id.clone();

    // The scenario audits the immediate report wake on the spawner — disable
    // the report debounce (default 30s) so the wake lands as soon as the
    // child reports.
    let upd = wss_rpc(
        &mut setup.rpc,
        9,
        "settings.update",
        json!({ "changes": [
            { "path": "agents.reportToParentDebounceSeconds", "value": 0 }
        ] }),
    )
    .await;
    assert_eq!(
        upd["applied"][0]["path"], "agents.reportToParentDebounceSeconds",
        "debounce disabled: {upd}"
    );

    // The spawner is the child's parent (reportToParent target); the WATCHER
    // is a separate fresh agent whose NEW registration is the gap under test.
    let spawner = create_agent(&mut setup.rpc, 10, &ws_id, "HookSpawner").await;
    let watcher = create_agent(&mut setup.rpc, 11, &ws_id, "HookWatcher").await;
    let sent = wss_rpc(
        &mut setup.rpc,
        12,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": spawner, "content": SPAWN_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "spawn send ok: {sent}");
    let mut req_id = 20i64;
    let child = await_agent_id_by_name(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        "HookChild",
        budget.step(Duration::from_secs(60)),
    )
    .await;

    // Child schedules its hook, reports, and idles: the report SETTLES it
    // despite the active hook (#1945). The spawner's auto watch then retires
    // on the terminal idle, leaving the child RuntimeIdle with a persisted
    // report and an active hook.
    let child_idle =
        await_idle_event(&mut setup.sub, &child, budget.step(Duration::from_secs(90))).await;
    assert!(
        child_idle["data"]["waitingOnHooks"].is_array(),
        "child idle is stamped hook-waiting: {child_idle}"
    );
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &spawner,
        "reported. Report:",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &spawner,
        &child,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;

    // The watcher arms a FRESH watch on the reported, hook-holding idle
    // child. Pre-fix the registration-time reconcile synthesized an instant
    // idle whose report bypassed the hook deferral — an immediate wake with
    // the STALE report.
    let sent = wss_rpc(
        &mut setup.rpc,
        30,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": watcher, "content": ARM_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "arm send ok: {sent}");
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        "armed=true",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    let text = await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        budget.step(Duration::from_secs(60)),
    )
    .await
    .to_string();
    assert!(
        !text.contains("Watched agent") && !text.contains("Child agent"),
        "watch on a reported hook-waiting child must not fire instantly: {text}"
    );
    let n = watch_count_on_target(&mut setup.rpc, req_id, &ws_id, &watcher, &child).await;
    req_id += 1;
    assert_eq!(n, 1, "deferred watch stays armed");

    // Fire the hook (its terminal one-shot dispatch): the child's wake turn
    // ends in its REAL completion — the deferred watch delivers exactly
    // once, without the stale report (cleared at the wake turn's start).
    let listed = wss_rpc(
        &mut setup.rpc,
        40,
        "hook.list",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    let hook_id = listed["hooks"]
        .as_array()
        .expect("hooks array")
        .iter()
        .find(|h| h["name"] == "late-watch" && h["state"] == "scheduled")
        .unwrap_or_else(|| panic!("scheduled late-watch hook in hook.list: {listed}"))["hookId"]
        .as_str()
        .expect("hookId")
        .to_string();
    let ran = wss_rpc(
        &mut setup.rpc,
        41,
        "hook.runNow",
        json!({ "workspaceId": ws_id, "hookId": hook_id }),
    )
    .await;
    assert_eq!(ran["ok"], true, "hook.runNow ok: {ran}");
    let text = await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        &format!("Watched agent HookChild ({child})"),
        budget.step(Duration::from_secs(90)),
    )
    .await;
    assert!(
        text.contains("completed."),
        "settlement wake reports the child completed: {text}"
    );
    assert!(
        !text.contains("WATCH6_REPORT"),
        "the deferred wake must not carry the stale report: {text}"
    );
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        &child,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &watcher,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    let wakes = wake_row_count(
        &mut setup.rpc,
        req_id,
        &ws_id,
        &watcher,
        &format!("Watched agent HookChild ({child})"),
    )
    .await;
    assert_eq!(wakes, 1, "exactly one completion wake for the hooked child");
}

/// The agent's persisted wake rows (user rows framed with
/// `[WORKSPACE EVENTS]`), each serialized WHOLE — content blocks plus the
/// row's metadata — for per-row disclosure assertions (wake metadata such as
/// `watchStillArmed` round-trips on transcript reads).
async fn wake_rows_serialized(
    rpc: &mut TlsWs,
    id: i64,
    ws_id: &str,
    agent_id: &str,
) -> Vec<String> {
    let convo = wss_rpc(
        rpc,
        id,
        "agent.getConversation",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    convo["messages"]
        .as_array()
        .expect("messages array")
        .iter()
        .filter(|m| m["role"] == "user")
        .map(std::string::ToString::to_string)
        .filter(|t| t.contains("[WORKSPACE EVENTS]"))
        .collect()
}

#[expect(clippy::similar_names)] // deliberate parallel naming across the scenario's instances
/// monorepo#2528: the immediate `agent.reportToParent` wake over the real
/// transport says "reported" (a report is not necessarily a completion) and
/// keeps the parent's ungrouped completion watch armed across progress:
///  - each report before completion omits the retirement NOTE and carries
///    `watchStillArmed: true` on the wake metadata;
///  - the child's genuine idle delivers the distinct terminal wake and retires
///    the watch with `watchStillArmed: false`;
///  - a post-retirement report still wakes the parent but omits the
///    `watchStillArmed` key because no watch remains.
/// (The disclosed re-arm path itself — `ws.agent.watch` after the report wake
/// firing at the child's next genuine completion — is covered by the WATCH5
/// adoption test above.)
#[tokio::test]
async fn report_wake_disclosure_tracks_progress_and_terminal_watch_over_wss() {
    const SPAWN_GO: &str = "WATCH7_SPAWN_GO";
    const CHILD_GO: &str = "WATCH7_CHILD_GO";
    const CHILD_AGAIN: &str = "WATCH7_CHILD_AGAIN";
    const REPORT1: &str = "WATCH7_REPORT_ONE first slice landed";
    const REPORT2: &str = "WATCH7_REPORT_TWO second slice landed";
    const REPORT3: &str = "WATCH7_REPORT_THREE post-retirement progress";
    let Some(script) = gate("WSS report-wake disclosure E2E") else {
        return;
    };
    let budget = TestBudget::start();

    let spawn_js = format!(
        "const r = await ws.agent.create('DiscloseChild', '{CHILD_GO} do your work', \
         {{ model: 'default', provider: 'mock' }}); return 'spawned=' + r.ok;"
    );
    let report1_js = format!("return await ws.agent.reportToParent({});", json!(REPORT1));
    let report2_js = format!("return await ws.agent.reportToParent({});", json!(REPORT2));
    let report3_js = format!("return await ws.agent.reportToParent({});", json!(REPORT3));
    // Wake-ack rule FIRST (wake turns must never re-run a marker rule off
    // replayed history), and CHILD_AGAIN before CHILD_GO: the child's second
    // turn replays its kickoff prompt in history, so the later marker must
    // match first.
    let behavior = json!({
        "rules": [
            { "ifPromptContains": "[WORKSPACE EVENTS]", "response": "wake acknowledged" },
            {
                "ifPromptContains": SPAWN_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": spawn_js, "summary": "spawn the reporting child" }
                },
                "emitToolBlocks": true,
                "response": "child spawned",
            },
            {
                "ifPromptContains": CHILD_AGAIN,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": report3_js, "summary": "child reports post-retirement" }
                },
                "emitToolBlocks": true,
                "response": "child reported again",
            },
            {
                "ifPromptContains": CHILD_GO,
                "toolCalls": [
                    {
                        "name": "workspace_api",
                        "arguments": { "code": report1_js, "summary": "child first report" }
                    },
                    {
                        "name": "workspace_api",
                        "arguments": { "code": report2_js, "summary": "child repeat report" }
                    },
                ],
                "emitToolBlocks": true,
                "response": "child kickoff done",
            },
        ],
    })
    .to_string();
    let mut setup = boot_daemon(&script, &behavior, json!(["agent:*"]), budget).await;
    let ws_id = setup.ws_id.clone();

    // This scenario audits the IMMEDIATE per-report wake shape — disable the
    // report debounce (default 30s), which would otherwise park the wakes on
    // the parent's queue and fold them into the terminal wake.
    let upd = wss_rpc(
        &mut setup.rpc,
        9,
        "settings.update",
        json!({ "changes": [
            { "path": "agents.reportToParentDebounceSeconds", "value": 0 }
        ] }),
    )
    .await;
    assert_eq!(
        upd["applied"][0]["path"], "agents.reportToParentDebounceSeconds",
        "debounce disabled: {upd}"
    );

    // The parent spawns the child through the bridge (parent linkage makes
    // reportToParent legal and arms the auto parent→child watch).
    let parent = create_agent(&mut setup.rpc, 10, &ws_id, "DiscloseParent").await;
    let sent = wss_rpc(
        &mut setup.rpc,
        11,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": parent, "content": SPAWN_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "spawn send ok: {sent}");
    let mut req_id = 20i64;
    let child = await_agent_id_by_name(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        "DiscloseChild",
        budget.step(Duration::from_secs(60)),
    )
    .await;

    // The child's kickoff turn reports twice and ends holding nothing — its
    // idle is GENUINE (no outgoing watches, no hooks).
    let child_idle =
        await_idle_event(&mut setup.sub, &child, budget.step(Duration::from_secs(90))).await;
    assert_ne!(
        child_idle["data"]["isWaitingForOtherAgents"],
        json!(true),
        "child idle is genuine: {child_idle}"
    );
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        REPORT2,
        budget.step(Duration::from_secs(60)),
    )
    .await;

    // Per-row disclosure audit. Both progress reports retain the auto watch.
    let rows = wake_rows_serialized(&mut setup.rpc, req_id, &ws_id, &parent).await;
    req_id += 1;
    let row1 = rows
        .iter()
        .find(|r| r.contains(REPORT1))
        .unwrap_or_else(|| panic!("first report wake row present: {rows:?}"));
    assert!(
        row1.contains("reported. Report:"),
        "first report wake says reported: {row1}"
    );
    assert!(
        !row1.contains("consumed your one-shot watch"),
        "first progress wake carries no disarm NOTE: {row1}"
    );
    assert!(
        row1.contains("\"watchStillArmed\":true"),
        "first progress wake metadata tags watchStillArmed=true: {row1}"
    );
    // A repeat report is also progress and leaves the same watch armed.
    let row2 = rows
        .iter()
        .find(|r| r.contains(REPORT2))
        .unwrap_or_else(|| panic!("repeat report wake row present: {rows:?}"));
    assert!(
        row2.contains("reported. Report:"),
        "repeat report wake says reported: {row2}"
    );
    assert!(
        !row2.contains("consumed your one-shot watch"),
        "repeat report wake must not carry the disarm NOTE: {row2}"
    );
    assert!(
        row2.contains("\"watchStillArmed\":true"),
        "repeat progress wake metadata tags watchStillArmed=true: {row2}"
    );

    // Terminal completion retires the still-armed watch and delivers a distinct
    // completion wake after the two progress wakes.
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        &child,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    let text = await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(60)),
    )
    .await
    .to_string();
    assert!(
        text.contains("completed."),
        "the reported child's idle delivers the terminal wake: {text}"
    );
    let rows = wake_rows_serialized(&mut setup.rpc, req_id, &ws_id, &parent).await;
    req_id += 1;
    let terminal = rows
        .iter()
        .find(|row| row.contains("completed."))
        .unwrap_or_else(|| panic!("terminal wake row present: {rows:?}"));
    assert!(
        terminal.contains("\"watchStillArmed\":false"),
        "terminal wake metadata tags watchStillArmed=false: {terminal}"
    );
    let wakes = wake_row_count(
        &mut setup.rpc,
        req_id,
        &ws_id,
        &parent,
        "Child agent DiscloseChild",
    )
    .await;
    req_id += 1;
    assert_eq!(wakes, 3, "two progress wakes and one terminal wake");

    // Post-retirement report (the watch is gone, nothing to flip): the wake
    // still delivers, again with no disclosure.
    let sent = wss_rpc(
        &mut setup.rpc,
        40,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": child, "content": CHILD_AGAIN }),
    )
    .await;
    assert_eq!(sent["success"], true, "child again send ok: {sent}");
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        REPORT3,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    let rows = wake_rows_serialized(&mut setup.rpc, req_id, &ws_id, &parent).await;
    req_id += 1;
    let row3 = rows
        .iter()
        .find(|r| r.contains(REPORT3))
        .unwrap_or_else(|| panic!("post-retirement report wake row present: {rows:?}"));
    assert!(
        row3.contains("reported. Report:"),
        "post-retirement report wake says reported: {row3}"
    );
    assert!(
        !row3.contains("consumed your one-shot watch"),
        "post-retirement report wake must not carry the disarm NOTE: {row3}"
    );
    assert!(
        !row3.contains("watchStillArmed"),
        "post-retirement report wake metadata must omit the watchStillArmed key: {row3}"
    );
    // And the watchless idle after this second turn delivers nothing else.
    tokio::time::sleep(Duration::from_millis(800)).await;
    let wakes = wake_row_count(
        &mut setup.rpc,
        req_id,
        &ws_id,
        &parent,
        "Child agent DiscloseChild",
    )
    .await;
    assert_eq!(
        wakes, 4,
        "two initial progress wakes, one terminal wake, and one watchless progress wake"
    );
}

/// Hook-only waits send no monitoring-idle advisory: a child that goes idle
/// while only a background hook keeps it waiting defers its ungrouped
/// watcher SILENTLY, through a redundant re-arm and through a real child
/// turn (the poke), and the same still-armed watch delivers the genuine
/// completion exactly once when the hook's terminal dispatch settles the
/// child. Hooks are bounded and wake the child themselves; only PR-monitor
/// waits advise (covered by the `agent_ops` unit tests).
#[tokio::test]
async fn hook_waiting_idles_defer_silently_until_genuine_completion_over_wss() {
    const SPAWN_GO: &str = "WATCH8_SPAWN_GO";
    const CHILD_GO: &str = "WATCH8_CHILD_GO";
    const REARM_GO: &str = "WATCH8_REARM_GO";
    const POKE_GO: &str = "WATCH8_POKE_GO";
    const ADVISORY_NEEDLE: &str = "idle but still waiting on external monitoring";
    let Some(script) = gate("WSS monitoring-idle advisory E2E") else {
        return;
    };
    let budget = TestBudget::start();

    let spawn_js = format!(
        "const r = await ws.agent.create('AdvisoryChild', '{CHILD_GO} do your work', \
         {{ model: 'default', provider: 'mock' }}); return 'spawned=' + r.ok;"
    );
    // Armed-timer hook, NO report: the child idles hook-waiting, so its idle
    // is a monitoring idle — not a settled completion. The immediate
    // validation run holds (state marker); the later `hook.runNow` dispatch
    // is the hook's terminal transition.
    let child_hook_js = format!(
        "const r = await ws.hook.schedule({{ name: 'pr-review-watch', code: {}, delayMs: 60000 }}); \
         return 'hooked=' + r.hook.state;",
        json!(
            "if (hookState === null) { return { dispatch: false, state: { armed: true } }; } \
             return { dispatch: true, message: 'review landed' };"
        )
    );
    // try/catch: the parent's completion-wake turn replays REARM_GO from
    // history and re-runs this rule — by then the child has settled with
    // nothing pending, so the re-watch is rejected and must not fail the
    // turn (or re-arm anything).
    let rearm_js = r"
        const agents = await ws.agent.list(true);
        const t = agents.find(a => a.name === 'AdvisoryChild');
        if (!t) { return 'rearmed=missing'; }
        try { const r = await ws.agent.watch(t.id); return 'rearmed=' + r.ok; }
        catch (e) { return 'rearmed=rejected'; }
    ";
    // Later-turn markers before earlier ones: prompts replay history, so an
    // earlier turn's rule would shadow the later marker (see WATCH7 note).
    let behavior = json!({
        "rules": [
            {
                "ifPromptContains": REARM_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": rearm_js, "summary": "parent re-arms the watch" }
                },
                "emitToolBlocks": true,
                "response": "re-arm done",
            },
            { "ifPromptContains": "[Background hook", "response": "hook wake handled" },
            { "ifPromptContains": "[WORKSPACE EVENTS]", "response": "wake acknowledged" },
            { "ifPromptContains": POKE_GO, "response": "child poked" },
            {
                "ifPromptContains": SPAWN_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": spawn_js, "summary": "spawn the monitoring child" }
                },
                "emitToolBlocks": true,
                "response": "child spawned",
            },
            {
                "ifPromptContains": CHILD_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": child_hook_js, "summary": "child schedules hook" }
                },
                "emitToolBlocks": true,
                "response": "child parked behind its hook",
            },
        ],
    })
    .to_string();
    let mut setup = boot_daemon(&script, &behavior, json!(["agent:*"]), budget).await;
    let ws_id = setup.ws_id.clone();

    // The parent spawns the child through the bridge — the auto parent→child
    // completion watch is the ungrouped watch under test.
    let parent = create_agent(&mut setup.rpc, 10, &ws_id, "AdvisoryParent").await;
    let sent = wss_rpc(
        &mut setup.rpc,
        11,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": parent, "content": SPAWN_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "spawn send ok: {sent}");
    let mut req_id = 20i64;
    let child = await_agent_id_by_name(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        "AdvisoryChild",
        budget.step(Duration::from_secs(60)),
    )
    .await;

    // The child schedules its hook and idles WITHOUT reporting: the idle is
    // stamped hook-waiting — a monitoring idle, not its completion.
    let child_idle =
        await_idle_event(&mut setup.sub, &child, budget.step(Duration::from_secs(90))).await;
    assert!(
        child_idle["data"]["waitingOnHooks"].is_array(),
        "child idle is stamped hook-waiting: {child_idle}"
    );

    // No advisory: the watch stays armed and the parent hears nothing.
    let n = watch_count_on_target(&mut setup.rpc, req_id, &ws_id, &parent, &child).await;
    req_id += 1;
    assert_eq!(
        n, 1,
        "the hook-waiting idle leaves the ungrouped watch armed"
    );

    // A redundant re-arm is idempotent adoption and stays silent.
    let sent = wss_rpc(
        &mut setup.rpc,
        30,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": parent, "content": REARM_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "re-arm send ok: {sent}");
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        "rearmed=true",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        &child,
        1,
        budget.step(Duration::from_secs(60)),
    )
    .await;

    // A real child turn inside the hook wait: its next idle is still
    // hook-waiting and still silent.
    let sent = wss_rpc(
        &mut setup.rpc,
        40,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": child, "content": POKE_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "poke send ok: {sent}");
    let poke_idle =
        await_idle_event(&mut setup.sub, &child, budget.step(Duration::from_secs(90))).await;
    assert!(
        poke_idle["data"]["waitingOnHooks"].is_array(),
        "child's second idle is still hook-waiting: {poke_idle}"
    );
    let text = await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(60)),
    )
    .await
    .to_string();
    assert!(
        !text.contains(ADVISORY_NEEDLE),
        "a hook-only wait never sends an advisory: {text}"
    );
    assert!(
        !text.contains("completed."),
        "no completion wake while the child still waits on its hook: {text}"
    );

    // Fire the hook (its terminal one-shot dispatch): the child's wake turn
    // ends in its GENUINE completion — the still-armed watch delivers it
    // and only then retires.
    let listed = wss_rpc(
        &mut setup.rpc,
        50,
        "hook.list",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    let hook_id = listed["hooks"]
        .as_array()
        .expect("hooks array")
        .iter()
        .find(|h| h["name"] == "pr-review-watch" && h["state"] == "scheduled")
        .unwrap_or_else(|| panic!("scheduled pr-review-watch hook in hook.list: {listed}"))
        ["hookId"]
        .as_str()
        .expect("hookId")
        .to_string();
    let ran = wss_rpc(
        &mut setup.rpc,
        51,
        "hook.runNow",
        json!({ "workspaceId": ws_id, "hookId": hook_id }),
    )
    .await;
    assert_eq!(ran["ok"], true, "hook.runNow ok: {ran}");
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        "completed.",
        budget.step(Duration::from_secs(90)),
    )
    .await;
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        &child,
        0,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(60)),
    )
    .await;

    let rows = wake_rows_serialized(&mut setup.rpc, req_id, &ws_id, &parent).await;
    let terminal = rows
        .iter()
        .find(|r| r.contains("completed."))
        .unwrap_or_else(|| panic!("terminal completion wake row present: {rows:?}"));
    assert!(
        terminal.contains("\"watchStillArmed\":false"),
        "terminal wake metadata tags watchStillArmed=false: {terminal}"
    );
    assert_eq!(
        rows.iter().filter(|r| r.contains("completed.")).count(),
        1,
        "exactly one genuine completion wake: {rows:?}"
    );
    assert_eq!(
        rows.iter().filter(|r| r.contains(ADVISORY_NEEDLE)).count(),
        0,
        "no advisory wake for a hook-only wait: {rows:?}"
    );
}

/// Rows of the watcher's conversation that are monitoring-idle advisories.
async fn advisory_rows(rpc: &mut TlsWs, id: i64, ws_id: &str, agent_id: &str) -> Vec<String> {
    wake_rows_serialized(rpc, id, ws_id, agent_id)
        .await
        .into_iter()
        .filter(|r| r.contains("idle but still waiting on external monitoring"))
        .collect()
}

/// Insert an active PR monitor on `acme/widgets#pr` owned by `agent`, as
/// `ws.pr.monitor` would. A real registration needs a forge; the daemon's
/// egress is dead, so its own polls of this row fail and never wake the owner.
async fn seed_pr_monitor(
    store: &intent_store::Store,
    ws_id: &str,
    agent: &str,
    pr: i64,
) -> intent_core::PrMonitorId {
    let now = intent_core::now_iso();
    let monitor = intent_core::PrMonitor {
        monitor_id: intent_core::PrMonitorId::new(),
        workspace_id: intent_core::WorkspaceId::from(ws_id),
        agent_id: intent_core::AgentId::from(agent),
        repo_owner: "acme".into(),
        repo_name: "widgets".into(),
        pr_number: pr,
        state: intent_core::PrMonitorState::Active,
        last_snapshot: None,
        baseline_snapshot: None,
        pending_changes: Vec::new(),
        pending_since: None,
        last_change_at: None,
        last_polled_at: None,
        last_error: None,
        created_at: now.clone(),
        updated_at: now,
    };
    let target = intent_core::ReviewTarget {
        repository: intent_core::RepositoryTarget {
            provider: intent_core::RepositoryProvider::Github,
            instance_base_url: "https://github.com".into(),
            project_path: "acme/widgets".into(),
        },
        kind: intent_core::RepositoryResourceKind::PullRequest,
        number: u64::try_from(pr).expect("pr number"),
    };
    assert!(
        store
            .insert_qualified_pr_monitor(
                &monitor,
                &target,
                intent_store::MonitorTargetProvenance::LegacyGithubWriter,
            )
            .await
            .expect("insert pr monitor"),
        "pr monitor #{pr} inserted"
    );
    monitor.monitor_id
}

/// Send the child a poke and wait for the idle that ends its turn.
async fn poke_child_until_idle(
    setup: &mut Setup,
    id: i64,
    child: &str,
    deadline: tokio::time::Instant,
) -> Value {
    let sent = wss_rpc(
        &mut setup.rpc,
        id,
        "agent.sendMessage",
        json!({ "workspaceId": setup.ws_id, "agentId": child, "content": "WATCH9_POKE_GO" }),
    )
    .await;
    assert_eq!(sent["success"], true, "poke send ok: {sent}");
    await_idle_event(&mut setup.sub, child, deadline).await
}

/// PR-monitor waits over the real transport: a child that idles while it
/// monitors a PR sends its watcher ONE advisory. Its later turns inside the
/// same wait (pokes standing in for monitor wakes) and an on-demand monitor
/// check that finds nothing stay silent. Adding a second PR monitor sends
/// exactly one more advisory naming it; a monitor that ends while another
/// remains stays silent; and the watch fires its genuine completion once
/// when no monitor is left.
#[tokio::test]
async fn pr_wait_advises_once_per_new_pr_monitor_over_wss() {
    const WATCH_GO: &str = "WATCH9_WATCH_GO";
    let Some(script) = gate("WSS PR-wait advisory E2E") else {
        return;
    };
    let budget = TestBudget::start();

    let watch_js = r"
        const agents = await ws.agent.list(true);
        const t = agents.find(a => a.name === 'PrChild');
        if (!t) { return 'watched=missing'; }
        try { const r = await ws.agent.watch(t.id); return 'watched=' + r.ok; }
        catch (e) { return 'watched=rejected'; }
    ";
    let behavior = json!({
        "rules": [
            { "ifPromptContains": "[WORKSPACE EVENTS]", "response": "wake acknowledged" },
            { "ifPromptContains": "WATCH9_POKE_GO", "response": "child poked" },
            {
                "ifPromptContains": WATCH_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": watch_js, "summary": "parent watches the child" }
                },
                "emitToolBlocks": true,
                "response": "watch armed",
            },
        ],
        "response": "ok",
    })
    .to_string();
    let mut setup = boot_daemon(&script, &behavior, json!(["agent:*"]), budget).await;
    let ws_id = setup.ws_id.clone();
    let parent = create_agent(&mut setup.rpc, 10, &ws_id, "PrParent").await;
    let child = create_agent(&mut setup.rpc, 11, &ws_id, "PrChild").await;
    let db = setup.daemon.data_dir.path().join("intentd.db");
    // live-store-write: allow — PR monitor rows need a forge no RPC can reach here; each write is one BEGIN IMMEDIATE insert or one autocommit update, so it waits instead of upgrading
    let store = intent_store::Store::open(&db).await.expect("open store");
    // live-store-write: allow — a PR monitor row needs a forge no RPC reaches here; the insert is one BEGIN IMMEDIATE transaction, so it waits instead of upgrading
    let pr42 = seed_pr_monitor(&store, &ws_id, &child, 42).await;

    let sent = wss_rpc(
        &mut setup.rpc,
        12,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": parent, "content": WATCH_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "watch send ok: {sent}");
    let mut req_id = 100i64;
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        "watched=true",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        &child,
        1,
        budget.step(Duration::from_secs(30)),
    )
    .await;

    // First idle inside the PR wait: one advisory naming #42.
    let idle =
        poke_child_until_idle(&mut setup, 20, &child, budget.step(Duration::from_secs(60))).await;
    assert!(
        idle["data"]["waitingOnPrMonitors"].is_array(),
        "child idle is stamped PR-monitor-waiting: {idle}"
    );
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        "idle but still waiting on external monitoring",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    let rows = advisory_rows(&mut setup.rpc, req_id, &ws_id, &parent).await;
    req_id += 1;
    assert_eq!(rows.len(), 1, "one advisory for the PR wait: {rows:?}");
    assert!(rows[0].contains("acme/widgets#42"), "names #42: {rows:?}");

    // An on-demand monitor check runs against the dead forge and delivers
    // nothing: no child turn, no parent wake.
    let check = json!({
        "jsonrpc": "2.0",
        "id": 30,
        "method": "prMonitor.flush",
        "params": { "workspaceId": ws_id, "monitorId": pr42.as_str(), "check": true },
    });
    setup
        .rpc
        .send(Message::Text(check.to_string().into()))
        .await
        .expect("send flush");
    let deadline = budget.step(Duration::from_secs(45));
    let flushed = loop {
        let next = tokio::time::timeout_at(deadline, setup.rpc.next())
            .await
            .expect("flush reply");
        match next {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                if v["id"] == json!(30) {
                    break v;
                }
            }
            Some(Ok(_)) => {}
            other => panic!("rpc socket closed awaiting the flush reply: {other:?}"),
        }
    };
    assert!(
        flushed.get("error").is_some() || flushed["result"]["flushed"] == false,
        "the failed check delivers nothing: {flushed}"
    );

    // More child turns inside the same PR wait stay silent.
    for i in 0..2 {
        let idle = poke_child_until_idle(
            &mut setup,
            40 + i,
            &child,
            budget.step(Duration::from_secs(60)),
        )
        .await;
        assert!(idle["data"]["waitingOnPrMonitors"].is_array(), "{idle}");
    }
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    let rows = advisory_rows(&mut setup.rpc, req_id, &ws_id, &parent).await;
    req_id += 1;
    assert_eq!(
        rows.len(),
        1,
        "turns inside the PR wait stay silent: {rows:?}"
    );

    // A second PR monitor: exactly one more advisory, naming #43.
    // live-store-write: allow — a PR monitor row needs a forge no RPC reaches here; the insert is one BEGIN IMMEDIATE transaction, so it waits instead of upgrading
    let pr43 = seed_pr_monitor(&store, &ws_id, &child, 43).await;
    poke_child_until_idle(&mut setup, 50, &child, budget.step(Duration::from_secs(60))).await;
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        "acme/widgets#43 (new)",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    poke_child_until_idle(&mut setup, 51, &child, budget.step(Duration::from_secs(60))).await;
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    let rows = advisory_rows(&mut setup.rpc, req_id, &ws_id, &parent).await;
    req_id += 1;
    assert_eq!(rows.len(), 2, "one advisory per new PR monitor: {rows:?}");
    assert!(rows[1].contains("acme/widgets#43"), "names #43: {rows:?}");

    // #42 ends while #43 stays: a smaller set is not news.
    assert!(store
        .update_pr_monitor_state(
            &pr42,
            intent_core::PrMonitorState::Completed,
            &intent_core::now_iso()
        )
        .await
        .expect("complete #42"));
    poke_child_until_idle(&mut setup, 60, &child, budget.step(Duration::from_secs(60))).await;
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    let rows = advisory_rows(&mut setup.rpc, req_id, &ws_id, &parent).await;
    req_id += 1;
    assert_eq!(
        rows.len(),
        2,
        "a monitor ending sends no advisory: {rows:?}"
    );

    // No monitor left: the next idle is the genuine completion.
    assert!(store
        .update_pr_monitor_state(
            &pr43,
            intent_core::PrMonitorState::Completed,
            &intent_core::now_iso()
        )
        .await
        .expect("complete #43"));
    poke_child_until_idle(&mut setup, 70, &child, budget.step(Duration::from_secs(60))).await;
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        "completed.",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        &child,
        0,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    let rows = wake_rows_serialized(&mut setup.rpc, req_id, &ws_id, &parent).await;
    assert_eq!(
        rows.iter().filter(|r| r.contains("completed.")).count(),
        1,
        "exactly one genuine completion wake: {rows:?}"
    );
    assert_eq!(
        rows.iter()
            .filter(|r| r.contains("idle but still waiting on external monitoring"))
            .count(),
        2,
        "two advisories in total: {rows:?}"
    );
}

/// Event-subscription waits over the real transport: a child that idles while
/// it holds a live `ws.event.subscribe` subscription has not completed — it
/// runs again when a matching event arrives. Its watcher gets ONE advisory
/// naming the subscription and the watch stays armed; the event's wake turn
/// ends in another subscription-waiting idle that stays silent; and removing
/// the last subscription (`agent.unsubscribe`) settles the still-armed watch
/// with the child's genuine completion exactly once.
#[tokio::test]
async fn event_subscription_wait_keeps_watch_armed_over_wss() {
    const WATCH_GO: &str = "WATCH10_WATCH_GO";
    const SUB_GO: &str = "WATCH10_SUB_GO";
    const ADVISORY_NEEDLE: &str = "idle but still waiting on external monitoring";
    let Some(script) = gate("WSS event-subscription wait E2E") else {
        return;
    };
    let budget = TestBudget::start();

    let watch_js = r"
        const agents = await ws.agent.list(true);
        const t = agents.find(a => a.name === 'SubChild');
        if (!t) { return 'watched=missing'; }
        try { const r = await ws.agent.watch(t.id); return 'watched=' + r.ok; }
        catch (e) { return 'watched=rejected'; }
    ";
    let sub_js = r"
        const s = await ws.event.subscribe(['note:*'], { batchWindow: 50 });
        return 'subscribed=' + (typeof s.subscriptionId === 'string');
    ";
    // Wake rules first: prompts replay history, so the event wake turn must
    // not re-run the subscribe rule.
    let behavior = json!({
        "rules": [
            { "ifPromptContains": "[WORKSPACE EVENTS]", "response": "wake acknowledged" },
            {
                "ifPromptContains": SUB_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": sub_js, "summary": "child subscribes to notes" }
                },
                "emitToolBlocks": true,
                "response": "child waits for a note",
            },
            {
                "ifPromptContains": WATCH_GO,
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": watch_js, "summary": "parent watches the child" }
                },
                "emitToolBlocks": true,
                "response": "watch armed",
            },
        ],
        "response": "ok",
    })
    .to_string();
    let mut setup = boot_daemon(&script, &behavior, json!(["agent:*"]), budget).await;
    let ws_id = setup.ws_id.clone();
    let parent = create_agent(&mut setup.rpc, 10, &ws_id, "SubParent").await;
    let child = create_agent(&mut setup.rpc, 11, &ws_id, "SubChild").await;

    let sent = wss_rpc(
        &mut setup.rpc,
        12,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": parent, "content": WATCH_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "watch send ok: {sent}");
    let mut req_id = 100i64;
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        "watched=true",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        &child,
        1,
        budget.step(Duration::from_secs(30)),
    )
    .await;

    // The child subscribes and idles without reporting: one advisory, the
    // watch stays armed, no completion wake.
    let sent = wss_rpc(
        &mut setup.rpc,
        20,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": child, "content": SUB_GO }),
    )
    .await;
    assert_eq!(sent["success"], true, "subscribe send ok: {sent}");
    await_idle(&mut setup.sub, &child, budget.step(Duration::from_secs(60))).await;
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &child,
        "subscribed=true",
        budget.step(Duration::from_secs(30)),
    )
    .await;
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        ADVISORY_NEEDLE,
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    let rows = advisory_rows(&mut setup.rpc, req_id, &ws_id, &parent).await;
    req_id += 1;
    assert_eq!(
        rows.len(),
        1,
        "one advisory for the subscription wait: {rows:?}"
    );
    assert!(
        rows[0].contains("note:*"),
        "names the subscription: {rows:?}"
    );
    assert!(
        rows[0].contains("waitingOnEventSubscriptions")
            && rows[0].contains("\"watchStillArmed\":true"),
        "advisory metadata names the subscriptions and the armed watch: {rows:?}"
    );
    assert_eq!(
        watch_count_on_target(&mut setup.rpc, req_id, &ws_id, &parent, &child).await,
        1,
        "the subscription-waiting idle leaves the watch armed"
    );
    req_id += 1;

    // The awaited event arrives: the child's wake turn ends in another
    // subscription-waiting idle, which stays silent.
    wss_rpc(
        &mut setup.rpc,
        30,
        "note.create",
        json!({ "workspaceId": ws_id, "title": "Awaited", "content": "here" }),
    )
    .await;
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &child,
        "note:created",
        budget.step(Duration::from_secs(30)),
    )
    .await;
    await_idle(&mut setup.sub, &child, budget.step(Duration::from_secs(60))).await;
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    let rows = wake_rows_serialized(&mut setup.rpc, req_id, &ws_id, &parent).await;
    req_id += 1;
    assert_eq!(
        rows.iter().filter(|r| r.contains(ADVISORY_NEEDLE)).count(),
        1,
        "the event's wake turn stays inside the same wait: {rows:?}"
    );
    assert!(
        !rows.iter().any(|r| r.contains("completed.")),
        "no completion wake while the child still holds its subscription: {rows:?}"
    );
    assert_eq!(
        watch_count_on_target(&mut setup.rpc, req_id, &ws_id, &parent, &child).await,
        1,
        "the watch is still armed after the event's wake turn"
    );
    req_id += 1;

    // Removing the last subscription settles the deferred watch.
    let subs = wss_rpc(
        &mut setup.rpc,
        40,
        "agent.getSubscriptions",
        json!({ "workspaceId": ws_id, "agentId": child }),
    )
    .await;
    let sub_id = subs["eventSubscriptions"][0]["id"]
        .as_str()
        .unwrap_or_else(|| panic!("child's event subscription listed: {subs}"))
        .to_string();
    let removed = wss_rpc(
        &mut setup.rpc,
        41,
        "agent.unsubscribe",
        json!({ "workspaceId": ws_id, "subscriptionId": sub_id }),
    )
    .await;
    assert_eq!(removed["success"], true, "agent.unsubscribe ok: {removed}");
    await_conversation_contains(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        "completed.",
        budget.step(Duration::from_secs(60)),
    )
    .await;
    await_watch_count(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        &child,
        0,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    await_conversation_settled(
        &mut setup.rpc,
        &mut req_id,
        &ws_id,
        &parent,
        budget.step(Duration::from_secs(30)),
    )
    .await;
    let rows = wake_rows_serialized(&mut setup.rpc, req_id, &ws_id, &parent).await;
    assert_eq!(
        rows.iter().filter(|r| r.contains("completed.")).count(),
        1,
        "exactly one genuine completion wake: {rows:?}"
    );
}
