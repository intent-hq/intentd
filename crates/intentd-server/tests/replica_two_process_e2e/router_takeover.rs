//! End-to-end router takeover tests (R4) with real binaries:
//! `intentd-router`, two `intentd-server` processes (holder `orch-a` and
//! replica `orch-b`), Postgres, and NATS.
//!
//! Reuses the two-daemon harness from `replica_two_process_e2e` and the shared
//! mTLS + TLS-fingerprint helpers from `intentd_test_support::mtls` (R3).
//!
//! Every test runs with real mTLS on the internal hop (never
//! `--insecure-internal`) and checks the per-tenant TLS certificate
//! fingerprint seen by the client before and after takeover / router restart:
//!
//! - (a) `router_takeover_a_client_calls_through_router`: client connects over
//!   WSS through `intentd-router`, verifies the per-tenant cert fingerprint
//!   against Postgres `tenant_tls_cert`, and runs both request-safe and
//!   owner-only RPCs routed over mTLS to the holder (never the replica).
//! - (b) `router_takeover_b_holder_sigkill_reconnects_to_new_holder`: holder
//!   is killed (`SIGKILL`), client receives `1001 Going Away`, holder's lease
//!   is lapsed via the existing SQL test seam, replica promotes to holder,
//!   client reconnects through the router with the same cert fingerprint, and
//!   no connection reaches the stopped holder's address after the stop.
//! - (c) `router_takeover_c_clean_handoff_reconnects_to_new_holder`: holder is
//!   stopped gracefully with `INTENTD_SERVER_HANDOFF=1`, client receives
//!   `1001 Going Away`, replica promotes to holder, client reconnects through
//!   the router with the same cert fingerprint, and no connection reaches the
//!   stopped holder's address after the stop.
//! - (d) `router_takeover_d_durable_events_ordered_and_transient_gap_emits_events_lost`:
//!   durable `note:*` events stay in exact Postgres `row_seq` order with no
//!   loss across a takeover reconnect, and a transient NATS outage delivers
//!   `events.lost` through the router before transient events resume.
//! - (e) `router_takeover_e_router_restart_servers_keep_running`: `intentd-router`
//!   restarts (`SIGTERM` -> fresh binary) while both `intentd-server` processes
//!   keep running; client receives `1001` (`"router shutting down"`), reconnects
//!   with the same per-tenant cert fingerprint from Postgres, and continues
//!   calling the uninterrupted holder.

use std::collections::HashSet;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_store::postgres::{get_tenant_tls_cert_fingerprint, TenantId};
use intentd_server::listen::{
    INTERNAL_BIND_ENV, INTERNAL_CA_ENV, INTERNAL_CERT_ENV, INTERNAL_KEY_ENV, INTERNAL_PORT_ENV,
    PUBLIC_DOMAIN_ENV,
};
use intentd_server::{HANDOFF_ENV, INTERNAL_ADDR_ENV, NATS_URL_ENV};
use intentd_test_support::mtls::{generate_mtls_bundle, try_connect_tls_client, MtlsPaths};
use intentd_test_support::nats::{FaultProxy, NatsServer};
use intentd_test_support::GuardedChild;
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_rustls::client::TlsStream;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::WebSocketStream;

use super::*;

pub(super) const ROUTER_DOMAIN: &str = "intent.test";
pub(super) const TENANT_HOST: &str = "default.intent.test";
const SECRETS_KEY_B64: &str = "WlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlo=";
const SECRETS_KEY_ID: &str = "test";
pub(super) const CLAIMED_LOG: &str = "the replica claimed the tenant: serving it as its owner";
pub(super) const OWNER_LISTENER_LOG: &str = "serving the default tenant's clients";
pub(super) const NATS_CONNECTED: &str = "NATS connected";
pub(super) const NATS_DISCONNECTED: &str = "NATS disconnected";
const WATCHED_EVENTS: &[&str] = &["note:*", "discussion:*"];

/// Locate the compiled `intentd-router` binary: `INTENTD_ROUTER_BIN` if set,
/// otherwise sibling of `CARGO_BIN_EXE_intentd-server`, otherwise the
/// workspace `target/debug/intentd-router`.
#[track_caller]
pub(super) fn router_bin() -> PathBuf {
    if let Ok(explicit) = std::env::var("INTENTD_ROUTER_BIN") {
        let p = PathBuf::from(explicit);
        assert!(
            p.exists(),
            "INTENTD_ROUTER_BIN={} does not exist",
            p.display()
        );
        return p;
    }
    let server_bin = PathBuf::from(env!("CARGO_BIN_EXE_intentd-server"));
    let sibling = server_bin
        .parent()
        .expect("server binary parent dir")
        .join("intentd-router");
    if sibling.exists() {
        return sibling;
    }
    let workspace_fallback =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/debug/intentd-router");
    if workspace_fallback.exists() {
        return workspace_fallback;
    }
    panic!(
        "intentd-router binary not found at {} (or {}); build it first with: \
         cargo build -p intentd-router --bin intentd-router --features postgres",
        sibling.display(),
        workspace_fallback.display()
    );
}

/// Parse `internal_port=Some(<PORT>)` from `intentd-server`'s
/// `multi-tenant client listener started` log line.
pub(super) fn parse_internal_port(log_text: &str) -> Option<u16> {
    let line = log_text
        .lines()
        .find(|l| l.contains("multi-tenant client listener started"))?;
    let at = line.find("internal_port=Some(")?;
    line[at + "internal_port=Some(".len()..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>()
        .parse()
        .ok()
}

/// Transparent raw-TCP byte-forwarding tap placed at each `intentd-server`'s
/// advertised `INTENTD_SERVER_INTERNAL_ADDR`.
///
/// The tap binds an OS-assigned loopback port up front and learns the server's
/// OS-assigned `INTENTD_SERVER_INTERNAL_PORT=0` once the server logs it,
/// eliminating any bind-and-drop TOCTOU port race under heavy parallel stress.
/// TLS/mTLS stays end-to-end between `intentd-router` and `intentd-server`.
/// The tap counts every incoming TCP connection so tests can assert that:
/// 1. Traffic reached the live holder's advertised address over mTLS.
/// 2. Zero connections reach a stopped holder's address after it stops.
pub(super) struct CountingTcpTap {
    port: u16,
    accepted: Arc<AtomicUsize>,
    target_tx: tokio::sync::watch::Sender<Option<u16>>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl CountingTcpTap {
    pub(super) async fn start() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind tcp tap");
        let port = listener.local_addr().expect("tap local addr").port();
        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_clone = accepted.clone();
        let (target_tx, target_rx) = tokio::sync::watch::channel::<Option<u16>>(None);
        let (tx, mut rx) = oneshot::channel::<()>();

        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    res = listener.accept() => {
                        let Ok((mut downstream, _)) = res else { break };
                        accepted_clone.fetch_add(1, Ordering::SeqCst);
                        let mut target_rx = target_rx.clone();
                        tokio::spawn(async move {
                            let _ = downstream.set_nodelay(true);
                            let current = *target_rx.borrow();
                            let target_port = if let Some(p) = current {
                                p
                            } else {
                                let Ok(guard) = target_rx.wait_for(Option::is_some).await else {
                                    return;
                                };
                                let Some(p) = *guard else {
                                    return;
                                };
                                p
                            };
                            let Ok(mut upstream) =
                                TcpStream::connect((Ipv4Addr::LOCALHOST, target_port)).await
                            else {
                                return;
                            };
                            let _ = upstream.set_nodelay(true);
                            let _ = tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await;
                        });
                    }
                }
            }
        });

        Self {
            port,
            accepted,
            target_tx,
            shutdown_tx: Some(tx),
            task,
        }
    }

    pub(super) fn set_target_port(&self, target_port: u16) {
        let _ = self.target_tx.send(Some(target_port));
    }

    pub(super) fn addr(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    pub(super) fn accepted_count(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    pub(super) async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.task.await;
    }
}

/// One real `intentd-router` binary process configured with real internal mTLS.
pub(super) struct RouterProc {
    name: String,
    pub(super) port: u16,
    pub(super) log: PathBuf,
    child: GuardedChild,
}

impl RouterProc {
    async fn start(url: &str, dir: &Path, name: &str, mtls: &MtlsPaths) -> Self {
        Self::start_with(url, dir, name, mtls, &[]).await
    }

    /// [`Self::start`] with `extra` environment (e.g. `INTENTD_ROUTER_MODE`).
    pub(super) async fn start_with(
        url: &str,
        dir: &Path,
        name: &str,
        mtls: &MtlsPaths,
        extra: &[(&str, &str)],
    ) -> Self {
        let log = dir.join(format!("{name}.log"));
        let out = std::fs::File::create(&log).unwrap();
        let mut command = Command::new(router_bin());
        command
            .env("INTENTD_POSTGRES_URL", url)
            .env("INTENTD_ROUTER_BIND", "127.0.0.1")
            .env("INTENTD_ROUTER_PORT", "0")
            .env("INTENTD_ROUTER_PUBLIC_DOMAIN", ROUTER_DOMAIN)
            .env("INTENTD_ROUTER_INTERNAL_CERT", &mtls.client_cert)
            .env("INTENTD_ROUTER_INTERNAL_KEY", &mtls.client_key)
            .env("INTENTD_ROUTER_INTERNAL_CA", &mtls.ca)
            .env("INTENTD_ROUTER_INTERNAL_SERVER_NAME", "localhost")
            .env("INTENTD_SECRETS_KEY", SECRETS_KEY_B64)
            .env("INTENTD_SECRETS_KEY_ID", SECRETS_KEY_ID)
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1")
            .env_remove("INTENTD_ROUTER_INSECURE")
            .env_remove("INTENTD_ROUTER_INSECURE_INTERNAL")
            .env_remove("INTENTD_ROUTER_MODE")
            .stdin(Stdio::null())
            .stdout(out.try_clone().unwrap())
            .stderr(out);
        for (key, value) in extra {
            command.env(key, value);
        }
        let child = GuardedChild::spawn(&mut command).expect("start intentd-router");
        let mut proc = Self {
            name: name.to_owned(),
            port: 0,
            log,
            child,
        };
        let line = proc.logged("intentd-router listening").await;
        proc.port = parse_router_port(&line)
            .unwrap_or_else(|| panic!("{name}: could not parse port from router log:\n{line}"));
        proc
    }

    pub(super) fn text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    pub(super) async fn logged(&self, needle: &str) -> String {
        tokio::time::timeout(wait(), async {
            loop {
                let text = self.text();
                if text.contains(needle) {
                    return text;
                }
                // timing-guard: poll interval while waiting for a router log line
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} never logged {needle:?}:\n{}", self.name, self.text()))
    }

    #[track_caller]
    fn signal(&self, signal: &str) {
        let status = Command::new("kill")
            .args([signal, &self.child.id().to_string()])
            .status()
            .expect("send signal to router");
        assert!(status.success());
    }

    async fn exit_code(&mut self) -> Option<i32> {
        let child = &mut self.child;
        tokio::time::timeout(wait(), async {
            loop {
                if let Some(status) = child.try_wait().expect("poll intentd-router") {
                    return status.code();
                }
                // timing-guard: poll interval while waiting for router to exit
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} did not exit:\n{}", self.name, self.text()))
    }
}

fn parse_router_port(log_text: &str) -> Option<u16> {
    let line = log_text
        .lines()
        .find(|l| l.contains("intentd-router listening"))?;
    let at = line.find("port=")?;
    line[at + "port=".len()..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>()
        .parse()
        .ok()
}

/// Real WSS JSON-RPC client connected through `intentd-router` with TLS
/// certificate fingerprint verification.
pub(super) struct RouterWsClient {
    pub(super) name: String,
    pub(super) ws: WebSocketStream<TlsStream<TcpStream>>,
    pub(super) fingerprint: String,
    /// The `clientId` this client sent in `client.hello`.
    pub(super) client_id: String,
    pub(super) next_id: i64,
    pub(super) events: Vec<Value>,
    pub(super) lost: Vec<Value>,
    /// Notifications other than `events.event` / `events.lost`, in arrival
    /// order (channel snapshots and updates).
    pub(super) other: Vec<Value>,
}

impl RouterWsClient {
    /// Connect through `intentd-router`, retrying transient `503` / connect
    /// errors while a holder takeover is in progress. If `expected_fp` is
    /// `Some`, asserts that the presented per-tenant TLS certificate matches.
    pub(super) async fn connect(
        name: &str,
        router_port: u16,
        token: &str,
        expected_fp: Option<&str>,
    ) -> Self {
        Self::connect_with(name, router_port, token, expected_fp, json!({})).await
    }

    /// [`Self::connect`] with `hello` fields merged into `client.hello`
    /// (e.g. a desktop's `capabilities`).
    pub(super) async fn connect_with(
        name: &str,
        router_port: u16,
        token: &str,
        expected_fp: Option<&str>,
        hello: Value,
    ) -> Self {
        let (ws, fingerprint) = tokio::time::timeout(wait(), async {
            loop {
                let Ok((tls, fp)) = try_connect_tls_client(router_port, TENANT_HOST).await else {
                    // timing-guard: retry TLS connect during router startup/takeover
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                if let Some(expected) = expected_fp {
                    assert_eq!(
                        fp, expected,
                        "{name}: per-tenant TLS certificate fingerprint changed across reconnect"
                    );
                }
                let host_header = format!("{TENANT_HOST}:{router_port}");
                let uri = format!("wss://{host_header}/ws?token={token}");
                let req = tokio_tungstenite::tungstenite::http::Request::builder()
                    .uri(&uri)
                    .header("Host", &host_header)
                    .header("Origin", format!("https://{TENANT_HOST}"))
                    .header("Connection", "Upgrade")
                    .header("Upgrade", "websocket")
                    .header("Sec-WebSocket-Version", "13")
                    .header(
                        "Sec-WebSocket-Key",
                        tokio_tungstenite::tungstenite::handshake::client::generate_key(),
                    )
                    .body(())
                    .unwrap();
                match tokio_tungstenite::client_async(req, tls).await {
                    Ok((ws, _)) => return (ws, fp),
                    Err(WsError::Http(resp)) if resp.status().as_u16() == 503 => {
                        // timing-guard: retry 503 Service Unavailable during holder takeover
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(err) => {
                        panic!("{name}: unexpected WS upgrade error through router: {err}");
                    }
                }
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!("{name}: timed out connecting through router on port {router_port}")
        });

        let client_id = format!("r4-{name}-{}", uuid::Uuid::new_v4().simple());
        let mut client = Self {
            name: name.to_owned(),
            ws,
            fingerprint,
            client_id: client_id.clone(),
            next_id: 0,
            events: Vec::new(),
            lost: Vec::new(),
            other: Vec::new(),
        };
        let mut params = hello;
        params["clientId"] = json!(client_id);
        client.ok("client.hello", params).await;
        client
    }

    pub(super) fn record_notification(&mut self, frame: &Value) {
        match frame["method"].as_str() {
            Some("events.event") => self.events.push(frame["params"]["event"].clone()),
            Some("events.lost") => self.lost.push(frame["params"].clone()),
            Some(_) => self.other.push(frame.clone()),
            None => {}
        }
    }

    pub(super) async fn read_json(&mut self, what: &str) -> Value {
        let deadline = tokio::time::Instant::now() + wait();
        loop {
            let msg = tokio::time::timeout_at(deadline, self.ws.next())
                .await
                .unwrap_or_else(|_| panic!("{}: {what} timed out", self.name))
                .unwrap_or_else(|| panic!("{}: {what}: stream ended", self.name))
                .unwrap_or_else(|e| panic!("{}: {what}: ws error: {e}", self.name));
            match msg {
                Message::Text(txt) => return serde_json::from_str(&txt).expect("valid jsonrpc"),
                Message::Ping(payload) => {
                    let _ = self.ws.send(Message::Pong(payload)).await;
                }
                Message::Pong(_) => {}
                Message::Close(frame) => {
                    panic!("{}: {what}: unexpected close frame {frame:?}", self.name);
                }
                other => panic!("{}: {what}: unexpected ws frame {other:?}", self.name),
            }
        }
    }

    pub(super) async fn call(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        let payload =
            json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }).to_string();
        tokio::time::timeout(wait(), self.ws.send(Message::Text(payload.into())))
            .await
            .unwrap_or_else(|_| panic!("{}: send {method} timed out", self.name))
            .unwrap_or_else(|e| panic!("{}: send {method} failed: {e}", self.name));
        loop {
            let frame = self.read_json(method).await;
            if frame.get("id").is_none() {
                self.record_notification(&frame);
                continue;
            }
            assert_eq!(frame["id"], id, "{}: reply id mismatch: {frame}", self.name);
            return frame;
        }
    }

    pub(super) async fn ok(&mut self, method: &str, params: Value) -> Value {
        let reply = self.call(method, params).await;
        assert!(
            reply.get("error").is_none(),
            "{}: {method} failed: {reply}",
            self.name
        );
        reply["result"].clone()
    }

    /// Wait for the router to close this WebSocket with `1001 Going Away`.
    pub(super) async fn expect_close_1001(&mut self, expected_reason: Option<&str>) {
        let deadline = tokio::time::Instant::now() + wait();
        loop {
            let msg = tokio::time::timeout_at(deadline, self.ws.next())
                .await
                .unwrap_or_else(|_| panic!("{}: timed out waiting for 1001 close", self.name));
            match msg {
                Some(Ok(Message::Close(Some(frame)))) => {
                    assert_eq!(
                        frame.code,
                        CloseCode::Away,
                        "{}: expected 1001 Going Away, got {frame:?}",
                        self.name
                    );
                    if let Some(reason) = expected_reason {
                        assert_eq!(
                            frame.reason.as_str(),
                            reason,
                            "{}: unexpected 1001 close reason",
                            self.name
                        );
                    }
                    return;
                }
                Some(Ok(Message::Text(txt))) => {
                    if let Ok(frame) = serde_json::from_str::<Value>(&txt) {
                        if frame.get("id").is_none() {
                            self.record_notification(&frame);
                        }
                    }
                }
                Some(Ok(Message::Ping(p))) => {
                    let _ = self.ws.send(Message::Pong(p)).await;
                }
                Some(Ok(Message::Pong(_))) => {}
                other => {
                    panic!(
                        "{}: expected WebSocket 1001 Close frame, got {other:?}",
                        self.name
                    );
                }
            }
        }
    }

    pub(super) async fn until(&mut self, what: &str, done: impl Fn(&[Value], &[Value]) -> bool) {
        let deadline = tokio::time::Instant::now() + wait();
        while !done(&self.events, &self.lost) {
            let msg = tokio::time::timeout_at(deadline, self.ws.next())
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "{}: {what} never arrived; events={:?}, lost={:?}",
                        self.name,
                        self.events
                            .iter()
                            .map(|e| (e["type"].clone(), e["id"].clone()))
                            .collect::<Vec<_>>(),
                        self.lost
                    )
                })
                .unwrap_or_else(|| panic!("{}: {what}: stream ended", self.name))
                .unwrap_or_else(|e| panic!("{}: {what}: ws error: {e}", self.name));
            match msg {
                Message::Text(txt) => {
                    let frame: Value = serde_json::from_str(&txt).expect("valid jsonrpc");
                    if frame.get("id").is_none() {
                        self.record_notification(&frame);
                    }
                }
                Message::Ping(p) => {
                    let _ = self.ws.send(Message::Pong(p)).await;
                }
                Message::Pong(_) => {}
                other => panic!("{}: {what}: unexpected ws frame {other:?}", self.name),
            }
        }
    }

    pub(super) async fn saw(&mut self, event_type: &str, pred: impl Fn(&Value) -> bool) -> Value {
        self.until(event_type, |events, _| {
            events.iter().any(|e| e["type"] == event_type && pred(e))
        })
        .await;
        self.events
            .iter()
            .find(|e| e["type"] == event_type && pred(e))
            .unwrap()
            .clone()
    }

    pub(super) fn note_event_ids(&self) -> Vec<String> {
        self.events
            .iter()
            .filter(|e| e["type"].as_str().is_some_and(|t| t.starts_with("note:")))
            .filter_map(|e| e["id"].as_str().map(str::to_owned))
            .collect()
    }
}

/// A fresh, migrated database with one seeded workspace (same as
/// `nats_events::Pair`): `(database, url, pool, workspace)`.
pub(super) async fn seeded_database(base: &str) -> (String, String, PgPool, WorkspaceId) {
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let (database, db_url) = fresh_database(base, &run).await;
    let pool = postgres::connect(&db_url, 8)
        .await
        .expect("connect test db");
    postgres::migrate(&pool).await.expect("migrate test db");
    let store = Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(DEFAULT_TENANT).unwrap(),
        PostgresOptions::default(),
        "seed",
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open tenant to seed");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("seed workspace");
    drop(store);
    (database, db_url, pool, ws)
}

/// The tenant's owner bearer token, read over `orch`'s local socket
/// (`server.pairingInfo`).
pub(super) async fn owner_token(orch: &Orch) -> String {
    let mut uds = Client::connect("uds-pair", &orch.socket).await;
    let token = uds.ok("server.pairingInfo", json!({})).await["token"]
        .as_str()
        .expect("owner bearer token")
        .to_owned();
    drop(uds);
    token
}

/// Start one real `intentd-server` behind a [`CountingTcpTap`] advertised as
/// its `INTENTD_SERVER_INTERNAL_ADDR`, with real internal mTLS and NATS at
/// `nats_url`, plus `extra` environment. Waits for `serving_log`, the NATS
/// connection and the `server_process` registration.
pub(super) async fn start_tapped_server(
    db_url: &str,
    dir: &Path,
    name: &str,
    mtls: &MtlsPaths,
    nats_url: &str,
    extra: &[(&str, &str)],
    serving_log: &str,
) -> (Orch, CountingTcpTap) {
    let tap = CountingTcpTap::start().await;
    let addr = tap.addr();
    let cert = mtls.server_cert.to_string_lossy().into_owned();
    let key = mtls.server_key.to_string_lossy().into_owned();
    let ca = mtls.ca.to_string_lossy().into_owned();
    let mut env = vec![
        (NATS_URL_ENV, nats_url),
        (PUBLIC_DOMAIN_ENV, ROUTER_DOMAIN),
        (INTERNAL_BIND_ENV, "127.0.0.1"),
        (INTERNAL_PORT_ENV, "0"),
        (INTERNAL_CERT_ENV, cert.as_str()),
        (INTERNAL_KEY_ENV, key.as_str()),
        (INTERNAL_CA_ENV, ca.as_str()),
        (INTERNAL_ADDR_ENV, addr.as_str()),
    ];
    env.extend_from_slice(extra);
    let orch = Orch::start(db_url, dir, name, &env);
    orch.logged(serving_log).await;
    orch.logged(NATS_CONNECTED).await;
    let log = orch.logged("registered in server_process").await;
    let port = parse_internal_port(&log)
        .unwrap_or_else(|| panic!("{name}: missing internal_port in log:\n{log}"));
    tap.set_target_port(port);
    (orch, tap)
}

/// Full R4 stack: Postgres DB, NATS + `FaultProxy`, mTLS bundle, holder (`orch-a`)
/// + tap, replica (`orch-b`) + tap, and `intentd-router`.
struct RouterStack {
    base: String,
    database: String,
    pool: PgPool,
    db_url: String,
    ws: WorkspaceId,
    mtls: MtlsPaths,
    token: String,
    a: Orch,
    tap_a: CountingTcpTap,
    b: Orch,
    tap_b: CountingTcpTap,
    router: RouterProc,
    proxy: FaultProxy,
    _nats: NatsServer,
    dir: tempfile::TempDir,
}

impl RouterStack {
    async fn start(handoff_on_a: bool) -> Option<Self> {
        let base = url()?;
        let nats = NatsServer::start().await?;
        let _ = router_bin();
        let proxy = FaultProxy::start(nats.addr()).await;
        let (database, db_url, pool, ws) = seeded_database(&base).await;

        let dir = tempfile::tempdir().unwrap();
        intentd_test_support::record_test_tempdir(dir.path());
        let mtls = generate_mtls_bundle().write_to(dir.path());
        let nats_url = proxy.url();

        let mut env_a = Vec::new();
        if handoff_on_a {
            env_a.push((HANDOFF_ENV, "1"));
        }
        let (a, tap_a) = start_tapped_server(
            &db_url,
            dir.path(),
            "orch-a",
            &mtls,
            &nats_url,
            &env_a,
            "serving the tenant",
        )
        .await;
        let (b, tap_b) = start_tapped_server(
            &db_url,
            dir.path(),
            "orch-b",
            &mtls,
            &nats_url,
            &[(REPLICA_ENV, "1"), (CLAIM_WAIT_ENV, "0")],
            "serving the tenant as a replica",
        )
        .await;

        let token = owner_token(&a).await;

        let router = RouterProc::start(&db_url, dir.path(), "router-1", &mtls).await;

        Some(Self {
            base,
            database,
            pool,
            db_url,
            ws,
            mtls,
            token,
            a,
            tap_a,
            b,
            tap_b,
            router,
            proxy,
            _nats: nats,
            dir,
        })
    }

    fn logs(&self) -> LogOnPanic {
        LogOnPanic(vec![
            self.a.log.clone(),
            self.b.log.clone(),
            self.router.log.clone(),
        ])
    }

    async fn log_order(&self) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT id FROM event WHERE tenant_id = $1 AND workspace_id = $2 \
             AND event_type LIKE 'note:%' ORDER BY row_seq",
        )
        .bind(DEFAULT_TENANT)
        .bind(self.ws.as_str())
        .fetch_all(&self.pool)
        .await
        .expect("read durable note:* event log")
    }

    async fn wait_for_b_owner(&self) {
        self.b.logged(CLAIMED_LOG).await;
        let text = self.b.logged_after(CLAIMED_LOG, OWNER_LISTENER_LOG).await;
        assert!(
            !text.contains(" ERROR "),
            "orch-b errors on promotion:\n{text}"
        );
        assert_eq!(
            tenant_holder(&self.pool).await.as_deref(),
            Some("orch-b"),
            "orch-b must hold the tenant lease"
        );
    }

    async fn stop(self) {
        let Self {
            base,
            database,
            pool,
            a,
            tap_a,
            b,
            tap_b,
            router,
            ..
        } = self;
        drop(router);
        drop(b);
        drop(a);
        tap_a.stop().await;
        tap_b.stop().await;
        pool.close().await;
        let server = postgres::connect(&base, 1)
            .await
            .expect("connect pg server");
        drop_database(&server, &database).await;
        server.close().await;
    }
}

/// Case (a): client calls through `intentd-router` over mTLS, verifies the
/// per-tenant cert fingerprint matches Postgres `tenant_tls_cert`, and runs
/// both request-safe and owner-only RPCs against the holder (never replica).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn router_takeover_a_client_calls_through_router() {
    let Some(stack) = RouterStack::start(false).await else {
        return;
    };
    let _logs = stack.logs();

    let mut client =
        RouterWsClient::connect("client-a", stack.router.port, &stack.token, None).await;

    // Verify the client saw the per-tenant certificate stored in Postgres.
    let db_fp =
        get_tenant_tls_cert_fingerprint(&stack.pool, &TenantId::new(DEFAULT_TENANT).unwrap())
            .await
            .expect("query tenant_tls_cert")
            .expect("tenant_tls_cert row must exist after client TLS handshake");
    assert_eq!(
        client.fingerprint, db_fp,
        "client TLS fingerprint must match Postgres tenant_tls_cert"
    );

    // Verify router connected to holder over mTLS and never touched replica.
    assert_eq!(
        stack.tap_a.accepted_count(),
        1,
        "router must connect to holder"
    );
    assert_eq!(
        stack.tap_b.accepted_count(),
        0,
        "router must not connect to replica"
    );

    // Request-safe write + read through the router.
    let created = client
        .ok(
            "note.create",
            json!({ "workspaceId": stack.ws, "title": "Via Router", "content": "hello" }),
        )
        .await;
    let note_id = created["note"]["id"].as_str().unwrap().to_owned();
    let fetched = client
        .ok(
            "note.get",
            json!({ "workspaceId": stack.ws, "noteId": note_id }),
        )
        .await;
    assert_eq!(
        fetched.get("note").unwrap_or(&fetched)["title"],
        "Via Router"
    );

    // Owner-only RPC succeeds through the router because it routes to the holder.
    client.ok("settings.update", json!({ "changes": [] })).await;
    assert_eq!(leases_held_by(&stack.pool, "orch-b").await, 0);
    assert_eq!(tenant_holder(&stack.pool).await.as_deref(), Some("orch-a"));

    drop(client);
    stack.stop().await;
}

/// Case (b): holder killed (`SIGKILL`), lease expires (lapsed via SQL test
/// seam), client receives `1001`, reconnects through `intentd-router` to the
/// new holder with the same per-tenant TLS fingerprint, and no connection
/// reaches the stopped holder's address after the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn router_takeover_b_holder_sigkill_reconnects_to_new_holder() {
    let Some(mut stack) = RouterStack::start(false).await else {
        return;
    };
    let _logs = stack.logs();

    let mut client =
        RouterWsClient::connect("client-b-before", stack.router.port, &stack.token, None).await;
    let fp_before = client.fingerprint.clone();
    assert_eq!(stack.tap_a.accepted_count(), 1);
    assert_eq!(stack.tap_b.accepted_count(), 0);

    let note_id = client
        .ok(
            "note.create",
            json!({ "workspaceId": stack.ws, "title": "Before Crash", "content": "v1" }),
        )
        .await["note"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Kill holder abruptly (SIGKILL).
    stack.a.signal("-KILL");
    stack.a.exit_code().await;
    let tap_a_at_stop = stack.tap_a.accepted_count();

    // Router detects upstream drop and closes client with 1001 Going Away.
    client
        .expect_close_1001(Some("tenant holder changed"))
        .await;
    drop(client);

    // Lapse the crashed holder's lease (existing test seam; avoids 30 s sleep).
    let lapsed = sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = '' AND holder = 'orch-a'",
    )
    .bind(DEFAULT_TENANT)
    .execute(&stack.pool)
    .await
    .expect("lapse orch-a lease")
    .rows_affected();
    assert_eq!(lapsed, 1);

    stack.wait_for_b_owner().await;

    // Client reconnects through the router; asserts identical cert fingerprint.
    let mut reconnected = RouterWsClient::connect(
        "client-b-after",
        stack.router.port,
        &stack.token,
        Some(&fp_before),
    )
    .await;
    assert_eq!(reconnected.fingerprint, fp_before);

    // Verify reads, writes, and owner-only RPCs work on the new holder.
    let fetched = reconnected
        .ok(
            "note.get",
            json!({ "workspaceId": stack.ws, "noteId": note_id }),
        )
        .await;
    assert_eq!(
        fetched.get("note").unwrap_or(&fetched)["title"],
        "Before Crash"
    );
    reconnected
        .ok(
            "note.add",
            json!({ "workspaceId": stack.ws, "noteId": note_id, "content": "after crash" }),
        )
        .await;
    reconnected
        .ok("settings.update", json!({ "changes": [] }))
        .await;

    // Router routed to orch-b and never sent a connection to stopped orch-a.
    assert!(
        stack.tap_b.accepted_count() >= 1,
        "router must connect to new holder orch-b"
    );
    assert_eq!(
        stack.tap_a.accepted_count(),
        tap_a_at_stop,
        "router must never send a connection to stopped orch-a after SIGKILL"
    );

    drop(reconnected);
    stack.stop().await;
}

/// Case (c): clean hand-off (`SIGTERM` with `INTENTD_SERVER_HANDOFF=1`),
/// client receives `1001`, reconnects through `intentd-router` to the new
/// holder with the same per-tenant TLS fingerprint, and no connection reaches
/// the stopped holder's address after the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn router_takeover_c_clean_handoff_reconnects_to_new_holder() {
    let Some(mut stack) = RouterStack::start(true).await else {
        return;
    };
    let _logs = stack.logs();

    let mut client =
        RouterWsClient::connect("client-c-before", stack.router.port, &stack.token, None).await;
    let fp_before = client.fingerprint.clone();
    assert_eq!(stack.tap_a.accepted_count(), 1);
    assert_eq!(stack.tap_b.accepted_count(), 0);

    let note_id = client
        .ok(
            "note.create",
            json!({ "workspaceId": stack.ws, "title": "Before Handoff", "content": "v1" }),
        )
        .await["note"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Graceful hand-off stop of holder: read 1001 concurrently with exit so
    // the client completes the WebSocket close handshake without waiting out
    // the router's CLOSE_FLUSH_TIMEOUT.
    stack.a.signal("-TERM");
    let (exit_code, ()) = tokio::join!(
        stack.a.exit_code(),
        client.expect_close_1001(Some("tenant holder changed")),
    );
    assert_eq!(exit_code, Some(0), "clean hand-off exits 0");
    let tap_a_at_stop = stack.tap_a.accepted_count();
    drop(client);

    stack.wait_for_b_owner().await;

    // Reconnect through the router; asserts identical cert fingerprint.
    let mut reconnected = RouterWsClient::connect(
        "client-c-after",
        stack.router.port,
        &stack.token,
        Some(&fp_before),
    )
    .await;
    assert_eq!(reconnected.fingerprint, fp_before);

    let fetched = reconnected
        .ok(
            "note.get",
            json!({ "workspaceId": stack.ws, "noteId": note_id }),
        )
        .await;
    assert_eq!(
        fetched.get("note").unwrap_or(&fetched)["title"],
        "Before Handoff"
    );
    reconnected
        .ok(
            "note.add",
            json!({ "workspaceId": stack.ws, "noteId": note_id, "content": "after handoff" }),
        )
        .await;
    reconnected
        .ok("settings.update", json!({ "changes": [] }))
        .await;

    assert!(
        stack.tap_b.accepted_count() >= 1,
        "router must connect to new holder orch-b"
    );
    assert_eq!(
        stack.tap_a.accepted_count(),
        tap_a_at_stop,
        "router must never send a connection to stopped orch-a after clean hand-off"
    );

    drop(reconnected);
    stack.stop().await;
}

/// Case (d): durable events stay in Postgres `row_seq` order with no loss
/// across a takeover reconnect, and a transient NATS gap produces `events.lost`
/// delivered through `intentd-router`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn router_takeover_d_durable_events_ordered_and_transient_gap_emits_events_lost() {
    let Some(mut stack) = RouterStack::start(true).await else {
        return;
    };
    let _logs = stack.logs();

    let mut client =
        RouterWsClient::connect("client-d-before", stack.router.port, &stack.token, None).await;
    let fp_before = client.fingerprint.clone();

    let sub_ack = client
        .ok(
            "events.subscribe",
            json!({
                "workspaceId": stack.ws,
                "eventTypes": WATCHED_EVENTS,
                "lossRecovery": 1,
            }),
        )
        .await;
    assert_eq!(
        sub_ack["lossRecovery"], 1,
        "lossRecovery must be negotiated"
    );

    // 1. Emit durable events before takeover through the router.
    let note_id = client
        .ok(
            "note.create",
            json!({ "workspaceId": stack.ws, "title": "Ordered", "content": "start" }),
        )
        .await["note"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for i in 0..5 {
        client
            .ok(
                "note.add",
                json!({
                    "workspaceId": stack.ws,
                    "noteId": note_id,
                    "content": format!("pre-{i}"),
                }),
            )
            .await;
    }
    let pre_log = stack.log_order().await;
    assert_eq!(pre_log.len(), 6, "expected 1 create + 5 adds: {pre_log:?}");
    let pre_last = pre_log.last().unwrap().clone();
    client
        .until("pre-takeover durable events", |events, _| {
            events.iter().any(|e| e["id"] == pre_last)
        })
        .await;
    let pre_seen = client.note_event_ids();
    assert_eq!(
        pre_seen, pre_log,
        "pre-takeover events must match row_seq order"
    );

    // 2. Clean hand-off of orch-a -> orch-b.
    stack.a.signal("-TERM");
    let (exit_code, ()) = tokio::join!(
        stack.a.exit_code(),
        client.expect_close_1001(Some("tenant holder changed")),
    );
    assert_eq!(exit_code, Some(0));
    drop(client);

    stack.wait_for_b_owner().await;

    // 3. Emit durable events while the router client is disconnected (gap writes).
    let mut uds_b = Client::connect("uds-b-gap", &stack.b.socket).await;
    for i in 0..5 {
        uds_b
            .ok(
                "note.add",
                json!({
                    "workspaceId": stack.ws,
                    "noteId": note_id,
                    "content": format!("during-gap-{i}"),
                }),
            )
            .await;
    }
    drop(uds_b);

    // 4. Reconnect through the router with identical fingerprint, re-subscribe
    //    with lossRecovery, and catch up missed durable events via `event.query`.
    let mut reconnected = RouterWsClient::connect(
        "client-d-after",
        stack.router.port,
        &stack.token,
        Some(&fp_before),
    )
    .await;
    assert_eq!(reconnected.fingerprint, fp_before);

    let sub_ack2 = reconnected
        .ok(
            "events.subscribe",
            json!({
                "workspaceId": stack.ws,
                "eventTypes": WATCHED_EVENTS,
                "lossRecovery": 1,
            }),
        )
        .await;
    assert_eq!(sub_ack2["lossRecovery"], 1);

    // Catch up durable events from the store via `event.query` through the router.
    let queried = reconnected
        .ok(
            "event.query",
            json!({ "workspaceId": stack.ws, "limit": 200 }),
        )
        .await;
    let mut catchup_ids: Vec<String> = queried
        .as_array()
        .expect("event.query events array")
        .iter()
        .filter(|e| e["type"].as_str().is_some_and(|t| t.starts_with("note:")))
        .filter_map(|e| e["id"].as_str().map(str::to_owned))
        .collect();
    // `event.query` returns newest-first; reverse to chronological order if needed.
    if catchup_ids.first() != pre_log.first() {
        catchup_ids.reverse();
    }

    // 5. Emit post-reconnect durable events through the router.
    for i in 0..5 {
        reconnected
            .ok(
                "note.add",
                json!({
                    "workspaceId": stack.ws,
                    "noteId": note_id,
                    "content": format!("post-{i}"),
                }),
            )
            .await;
    }
    let _ = reconnected
        .ok(
            "note.create",
            json!({ "workspaceId": stack.ws, "title": "Sentinel", "content": "end" }),
        )
        .await;
    let full_log = stack.log_order().await;
    assert_eq!(
        full_log.len(),
        6 + 5 + 5 + 1,
        "expected 17 durable note:* events: {full_log:?}"
    );
    let final_id = full_log.last().unwrap().clone();
    reconnected
        .until("post-reconnect sentinel event", |events, _| {
            events.iter().any(|e| e["id"] == final_id)
        })
        .await;

    // Verify post-reconnect live stream emitted no duplicate durable events.
    let post_live = reconnected.note_event_ids();
    let post_unique: HashSet<&String> = post_live.iter().collect();
    assert_eq!(
        post_unique.len(),
        post_live.len(),
        "post-reconnect live stream must not emit duplicate durable events: {post_live:?}"
    );

    // Merge pre_seen + catchup_ids + post-reconnect live events, deduplicating
    // overlap at the subscribe/query boundary while preserving exact arrival order.
    let mut merged: Vec<String> = Vec::new();
    let mut seen_set: HashSet<String> = HashSet::new();
    for id in pre_seen.into_iter().chain(catchup_ids).chain(post_live) {
        if seen_set.insert(id.clone()) {
            merged.push(id);
        }
    }
    assert_eq!(
        merged, full_log,
        "durable events across takeover reconnect must match Postgres row_seq order with no loss"
    );

    // 6. Transient gap: cut NATS, emit a write while down, restore NATS, and
    //    verify `events.lost` arrives through `intentd-router` and transient
    //    events resume afterwards.
    stack.proxy.set_down(true);
    stack.proxy.cut();
    stack.b.logged(NATS_DISCONNECTED).await;

    reconnected
        .ok(
            "note.add",
            json!({ "workspaceId": stack.ws, "noteId": note_id, "content": "during-nats-outage" }),
        )
        .await;

    stack.proxy.set_down(false);
    stack
        .b
        .logged_after(NATS_DISCONNECTED, NATS_CONNECTED)
        .await;

    reconnected
        .until("events.lost after transient NATS gap", |_, lost| {
            !lost.is_empty()
        })
        .await;
    for lost in &reconnected.lost {
        assert_eq!(
            lost["scope"]["workspaceId"],
            stack.ws.as_str(),
            "events.lost must name the subscribed workspace: {lost}"
        );
    }

    // Transient event flows through the router again once NATS is back.
    let msg_id = format!("msg-{}", uuid::Uuid::new_v4().simple());
    let sent = reconnected
        .ok(
            "discussion.send",
            json!({
                "workspaceId": stack.ws,
                "messageId": msg_id,
                "body": "after nats recovery",
                "createConversation": true,
            }),
        )
        .await;
    let saved_msg = sent["message"]["id"].as_str().unwrap().to_owned();
    let arrived = reconnected
        .saw("discussion:message", |e| {
            e["data"]["message"]["id"] == saved_msg
        })
        .await;
    assert_eq!(arrived["data"]["message"]["body"], "after nats recovery");

    drop(reconnected);
    stack.stop().await;
}

/// Case (e): `intentd-router` restarts while both `intentd-server` processes
/// keep running; client receives `1001` (`"router shutting down"`), reconnects
/// through the restarted router with the same per-tenant TLS fingerprint, and
/// calls the uninterrupted holder.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn router_takeover_e_router_restart_servers_keep_running() {
    let Some(mut stack) = RouterStack::start(false).await else {
        return;
    };
    let _logs = stack.logs();

    let mut client =
        RouterWsClient::connect("client-e-before", stack.router.port, &stack.token, None).await;
    let fp_before = client.fingerprint.clone();
    assert_eq!(stack.tap_a.accepted_count(), 1);
    assert_eq!(stack.tap_b.accepted_count(), 0);

    let note_id = client
        .ok(
            "note.create",
            json!({ "workspaceId": stack.ws, "title": "Before Router Restart", "content": "v1" }),
        )
        .await["note"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Stop router-1 gracefully while both servers stay up.
    stack.router.signal("-TERM");
    let (exit_code, ()) = tokio::join!(
        stack.router.exit_code(),
        client.expect_close_1001(Some("router shutting down")),
    );
    assert_eq!(exit_code, Some(0), "router clean shutdown must exit 0");
    drop(client);

    // Both intentd-server processes are still running and orch-a still holds the lease.
    assert!(
        stack.a.child.try_wait().expect("poll orch-a").is_none(),
        "orch-a must keep running across router restart"
    );
    assert!(
        stack.b.child.try_wait().expect("poll orch-b").is_none(),
        "orch-b must keep running across router restart"
    );
    assert_eq!(
        tenant_holder(&stack.pool).await.as_deref(),
        Some("orch-a"),
        "orch-a must still hold the lease"
    );

    // Start router-2 on the same Postgres DB, keyring, and mTLS bundle.
    let router2 = RouterProc::start(&stack.db_url, stack.dir.path(), "router-2", &stack.mtls).await;
    let _log2 = LogOnPanic(vec![router2.log.clone()]);

    let mut reconnected = RouterWsClient::connect(
        "client-e-after",
        router2.port,
        &stack.token,
        Some(&fp_before),
    )
    .await;
    assert_eq!(
        reconnected.fingerprint, fp_before,
        "restarted router must serve the same persisted per-tenant TLS cert"
    );

    // Both servers are still up; RPCs go to the uninterrupted holder orch-a.
    let fetched = reconnected
        .ok(
            "note.get",
            json!({ "workspaceId": stack.ws, "noteId": note_id }),
        )
        .await;
    assert_eq!(
        fetched.get("note").unwrap_or(&fetched)["title"],
        "Before Router Restart"
    );
    reconnected
        .ok(
            "note.add",
            json!({ "workspaceId": stack.ws, "noteId": note_id, "content": "after router restart" }),
        )
        .await;
    reconnected
        .ok("settings.update", json!({ "changes": [] }))
        .await;

    assert!(
        stack.tap_a.accepted_count() >= 2,
        "restarted router must connect to uninterrupted holder orch-a"
    );
    assert_eq!(
        stack.tap_b.accepted_count(),
        0,
        "replica orch-b must never receive router traffic"
    );
    assert!(stack.a.child.try_wait().expect("poll orch-a").is_none());
    assert!(stack.b.child.try_wait().expect("poll orch-b").is_none());

    drop(reconnected);
    drop(router2);
    stack.stop().await;
}
