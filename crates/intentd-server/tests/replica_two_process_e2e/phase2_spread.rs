//! Router phase 2 end-to-end tests (P6) with real binaries: `intentd-router`
//! in `INTENTD_ROUTER_MODE=spread`, three `intentd-server` processes with
//! `INTENTD_SERVER_FORWARDING=1` (holder `orch-a`, replicas `orch-b` and
//! `orch-c`), Postgres, and NATS behind one `FaultProxy` per server.
//!
//! Extends the R4 suite (`router_takeover`): the router, tap, server-start and
//! WSS client helpers are R4's. Every hop uses real mTLS, and every client
//! checks the per-tenant certificate fingerprint against Postgres
//! `tenant_tls_cert` (case 6). Where a client landed is read from the P4
//! `desktop_connection` registry (`instance_id` by `clientId`).
//!
//! - (1) `p6_a_replica_client_runs_a_full_session`: a client on a replica
//!   runs forwarded unary calls (read-your-writes through a local read), a
//!   forwarded channel (`workspace.subscribe`), a forwarded stream
//!   (`host.execStream`), and answers a reverse `browser.exec` the holder
//!   sends to it (`browser.navigateTab` of a tab it hosts).
//! - (2) `p6_b_holder_sigkill_mid_session`: the holder is killed. A
//!   unary-only replica client keeps its WebSocket and its next forwarded
//!   call reaches the new holder; a channel client is closed with `1001`
//!   (`"holder changed"`) and resubscribes; the in-flight forwarded call
//!   reports `holder-changed` / `outcome: "unknown"` and is not run again;
//!   stored events arrive in order with no gaps; an open `host.execStream`
//!   gets a failed exit and a `remoteLinkTraffic` capture a stop frame.
//! - (3) `p6_c_clean_handoff_mid_session`: the holder stops with
//!   `INTENTD_SERVER_HANDOFF=1`; same checks, the call in flight gets
//!   `holder-changed` / `outcome: "unknown"`, and no call started after the
//!   stopping holder's fence fired ends with `outcome: "unknown"`.
//! - (4) `p6_d_single_replica_and_cluster_nats_loss`: P5's single-replica
//!   drain after the grace, holder-sticky fallback during a cluster-wide
//!   NATS outage, and recovery, against real servers.
//! - (5) `p6_e_invite_and_tunnel_reach_the_holder`: `/invite` and `/tunnel`
//!   go to the tenant holder in spread mode, before and after a hand-off.
//! - `p6_f_forwarded_call_longer_than_60s_completes`: a forwarded call that
//!   runs longer than 60 s returns its own result.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::Instant as StdInstant;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_store::postgres::get_tenant_tls_cert_fingerprint;
use intentd_server::forward::{FORWARDING_ENV, PEER_SERVER_NAME_ENV};
use intentd_server::HANDOFF_ENV;
use intentd_test_support::mtls::{generate_mtls_bundle, try_connect_tls_client, MtlsPaths};
use intentd_test_support::nats::{FaultProxy, NatsServer};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

use super::router_takeover::{
    owner_token, router_bin, seeded_database, start_tapped_server, CountingTcpTap, RouterProc,
    RouterWsClient, CLAIMED_LOG, NATS_CONNECTED, NATS_DISCONNECTED, OWNER_LISTENER_LOG,
    TENANT_HOST,
};
use super::*;

const HOLDER: &str = "orch-a";
const REPLICAS: [&str; 2] = ["orch-b", "orch-c"];
const NOTE_EVENTS: &[&str] = &["note:*"];
/// The `-32603` `data.code` of a forwarded call whose holder went away after
/// the call was sent (P0 §13.4).
const HOLDER_CHANGED: &str = "holder-changed";
const HOLDER_UNAVAILABLE: &str = "holder-unavailable";
/// The replica closes a channel client with `1001` `"holder changed"`; the
/// router relays every upstream `1001` with its own reason.
const ROUTED_HOLDER_CHANGED: &str = "tenant holder changed";

/// One `intentd-server` of the stack, with its own NATS fault proxy so one
/// process can lose NATS alone.
struct Server {
    orch: Orch,
    tap: CountingTcpTap,
    nats: FaultProxy,
}

/// P6 stack: Postgres, NATS, three forwarding servers and a spread router.
struct SpreadStack {
    base: String,
    database: String,
    pool: PgPool,
    ws: WorkspaceId,
    token: String,
    servers: Vec<Server>,
    router: RouterProc,
    _nats: NatsServer,
    dir: tempfile::TempDir,
}

impl SpreadStack {
    async fn start(handoff_on_holder: bool) -> Option<Self> {
        let base = url()?;
        let nats = NatsServer::start().await?;
        let _ = router_bin();
        let (database, db_url, pool, ws) = seeded_database(&base).await;
        let dir = tempfile::tempdir().unwrap();
        intentd_test_support::record_test_tempdir(dir.path());
        let mtls: MtlsPaths = generate_mtls_bundle().write_to(dir.path());

        let mut servers = Vec::new();
        for name in std::iter::once(HOLDER).chain(REPLICAS) {
            let nats_proxy = FaultProxy::start(nats.addr()).await;
            // Spread-mode forwarding probes exercise `host.exec`, `host.execStream`,
            // and `/tunnel` across holder/replica hand-offs.
            let mut env = vec![
                (FORWARDING_ENV, "1"),
                (PEER_SERVER_NAME_ENV, "localhost"),
                (intentd_server::ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV, "1"),
            ];
            let serving = if name == HOLDER {
                if handoff_on_holder {
                    env.push((HANDOFF_ENV, "1"));
                }
                "serving the tenant"
            } else {
                env.extend([(REPLICA_ENV, "1"), (CLAIM_WAIT_ENV, "0")]);
                "serving the tenant as a replica"
            };
            let (orch, tap) = start_tapped_server(
                &db_url,
                dir.path(),
                name,
                &mtls,
                &nats_proxy.url(),
                &env,
                serving,
            )
            .await;
            servers.push(Server {
                orch,
                tap,
                nats: nats_proxy,
            });
        }
        assert_eq!(tenant_holder(&pool).await.as_deref(), Some(HOLDER));
        let token = owner_token(&servers[0].orch).await;
        let router = RouterProc::start_with(
            &db_url,
            dir.path(),
            "router-1",
            &mtls,
            &[("INTENTD_ROUTER_MODE", "spread")],
        )
        .await;
        router.logged("router upgrade policy").await;
        assert!(
            router.text().contains("mode=\"spread\"") || router.text().contains("mode=spread"),
            "router must run in spread mode:\n{}",
            router.text()
        );
        Some(Self {
            base,
            database,
            pool,
            ws,
            token,
            servers,
            router,
            _nats: nats,
            dir,
        })
    }

    fn server(&self, name: &str) -> &Server {
        self.servers
            .iter()
            .find(|s| s.orch.instance == name)
            .unwrap_or_else(|| panic!("no server {name}"))
    }

    fn server_mut(&mut self, name: &str) -> &mut Server {
        self.servers
            .iter_mut()
            .find(|s| s.orch.instance == name)
            .unwrap_or_else(|| panic!("no server {name}"))
    }

    fn logs(&self) -> LogOnPanic {
        let mut logs: Vec<PathBuf> = self.servers.iter().map(|s| s.orch.log.clone()).collect();
        logs.push(self.router.log.clone());
        LogOnPanic(logs)
    }

    async fn tenant_fingerprint(&self) -> String {
        get_tenant_tls_cert_fingerprint(&self.pool, &TenantId::new(DEFAULT_TENANT).unwrap())
            .await
            .expect("query tenant_tls_cert")
            .expect("tenant_tls_cert row exists once a client connected")
    }

    /// Connect through the router until the client lands on `instance`.
    /// Clients that land elsewhere stay open until then, so least-connections
    /// moves on to the wanted process.
    async fn connect_on(&self, name: &str, instance: &str) -> RouterWsClient {
        self.connect_on_with(name, instance, json!({})).await
    }

    /// [`Self::connect_on`] with `hello` fields (e.g. desktop capabilities).
    async fn connect_on_with(&self, name: &str, instance: &str, hello: Value) -> RouterWsClient {
        // The router learns process health from its `server_process` poll,
        // so a process that just became eligible may take a poll to be
        // picked: retry until the step budget runs out.
        let deadline = tokio::time::Instant::now() + wait();
        let mut parked = Vec::new();
        for attempt in 0.. {
            let client = RouterWsClient::connect_with(
                &format!("{name}-{attempt}"),
                self.router.port,
                &self.token,
                None,
                hello.clone(),
            )
            .await;
            let on = placed_on(&self.pool, &client.client_id).await;
            if on == instance {
                drop(parked);
                return client;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{name}: never placed on {instance} in spread mode (last: {on})"
            );
            parked.push(client);
            if parked.len() > 6 {
                // Keep the other processes busier than `instance`, but
                // bounded.
                parked.remove(0);
                // timing-guard: wait for the router's next process poll
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        unreachable!()
    }

    /// Connect a fresh client (anywhere); `(client, instance)`.
    async fn connect_anywhere(&self, name: &str) -> (RouterWsClient, String) {
        let client = RouterWsClient::connect(name, self.router.port, &self.token, None).await;
        let on = placed_on(&self.pool, &client.client_id).await;
        (client, on)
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

    /// Wait until a replica holds the tenant lease and serves it as owner;
    /// its name.
    async fn wait_for_new_holder(&self) -> String {
        let deadline = tokio::time::Instant::now() + wait();
        let holder = loop {
            if let Some(h) = tenant_holder(&self.pool)
                .await
                .filter(|h| h != HOLDER && !h.is_empty())
            {
                break h;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "no replica claimed the tenant"
            );
            // timing-guard: poll interval while a replica claims the lease
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let orch = &self.server(&holder).orch;
        orch.logged(CLAIMED_LOG).await;
        let text = orch.logged_after(CLAIMED_LOG, OWNER_LISTENER_LOG).await;
        assert!(
            !text.contains(" ERROR "),
            "{holder} errors on promotion:\n{text}"
        );
        holder
    }

    /// Lapse the crashed holder's tenant lease (R4's SQL seam; no 30 s wait).
    async fn lapse_holder_lease(&self) {
        let lapsed = sqlx::query(
            "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
             WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = '' AND holder = $2",
        )
        .bind(DEFAULT_TENANT)
        .bind(HOLDER)
        .execute(&self.pool)
        .await
        .expect("lapse the holder's lease")
        .rows_affected();
        assert_eq!(lapsed, 1);
    }

    async fn nats_healthy(&self, instance: &str) -> bool {
        sqlx::query_scalar(
            "SELECT nats_healthy FROM server_process WHERE instance_id = $1 \
             AND expires_at > clock_timestamp()",
        )
        .bind(instance)
        .fetch_optional(&self.pool)
        .await
        .expect("read server_process")
        .unwrap_or_else(|| panic!("{instance} has no live server_process row"))
    }

    async fn wait_nats_healthy(&self, instance: &str, healthy: bool) {
        let deadline = tokio::time::Instant::now() + wait();
        while self.nats_healthy(instance).await != healthy {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{instance}: server_process.nats_healthy never became {healthy}"
            );
            // timing-guard: poll interval while the heartbeat records NATS health
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn stop(self) {
        let Self {
            base,
            database,
            pool,
            servers,
            router,
            dir,
            ..
        } = self;
        drop(router);
        for server in servers {
            let Server { orch, tap, nats } = server;
            drop(orch);
            tap.stop().await;
            drop(nats);
        }
        drop(dir);
        pool.close().await;
        let server = postgres::connect(&base, 1)
            .await
            .expect("connect pg server");
        drop_database(&server, &database).await;
        server.close().await;
    }
}

/// `client.hello` fields of a desktop that can host and drive a browser.
fn desktop_hello() -> Value {
    json!({ "capabilities": { "browserExec": true, "browserNavigation": true } })
}

/// The process a hello'd client is connected to, from `desktop_connection`.
async fn placed_on(pool: &PgPool, client_id: &str) -> String {
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        let row: Option<String> = sqlx::query_scalar(
            "SELECT instance_id FROM desktop_connection WHERE tenant_id = $1 \
             AND client_id = $2 AND expires_at > clock_timestamp()",
        )
        .bind(DEFAULT_TENANT)
        .bind(client_id)
        .fetch_optional(pool)
        .await
        .expect("read desktop_connection");
        if let Some(instance) = row {
            return instance;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{client_id}: no desktop_connection row"
        );
        // timing-guard: poll interval while hello registers the connection
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// The `data` of a JSON-RPC error reply, or a panic naming the reply.
#[track_caller]
fn error_data<'a>(reply: &'a Value, what: &str) -> &'a Value {
    assert!(
        reply.get("error").is_some(),
        "{what}: expected an error reply, got {reply}"
    );
    &reply["error"]["data"]
}

/// Send a request without reading its reply; its id.
async fn send_only(client: &mut RouterWsClient, method: &str, params: Value) -> i64 {
    client.next_id += 1;
    let id = client.next_id;
    let payload =
        json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }).to_string();
    client
        .ws
        .send(Message::Text(payload.into()))
        .await
        .unwrap_or_else(|e| panic!("{}: send {method}: {e}", client.name));
    id
}

/// Read until the reply to `id`, keeping notifications.
async fn reply_to(client: &mut RouterWsClient, id: i64, what: &str) -> Value {
    loop {
        let frame = client.read_json(what).await;
        if frame.get("id").is_none() {
            client.record_notification(&frame);
            continue;
        }
        if frame["id"] == id {
            return frame;
        }
        panic!("{}: {what}: unexpected frame {frame}", client.name);
    }
}

/// Call `method`; `Err(close frame)` if the socket closes first.
async fn try_call(
    client: &mut RouterWsClient,
    method: &str,
    params: Value,
) -> Result<Value, String> {
    try_call_within(client, method, params, wait()).await
}

/// [`try_call`] with its own budget (for a call meant to outlast [`wait`]).
async fn try_call_within(
    client: &mut RouterWsClient,
    method: &str,
    params: Value,
    budget: Duration,
) -> Result<Value, String> {
    let id = send_only(client, method, params).await;
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        let msg = tokio::time::timeout_at(deadline, client.ws.next())
            .await
            .unwrap_or_else(|_| panic!("{}: {method} timed out", client.name));
        match msg {
            Some(Ok(Message::Text(txt))) => {
                let frame: Value = serde_json::from_str(&txt).expect("valid jsonrpc");
                if frame.get("id").is_none() {
                    client.record_notification(&frame);
                } else if frame["id"] == id {
                    return Ok(frame);
                }
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = client.ws.send(Message::Pong(p)).await;
            }
            Some(Ok(Message::Close(frame))) => return Err(format!("{frame:?}")),
            Some(Ok(_)) => {}
            Some(Err(e)) => return Err(format!("ws error: {e}")),
            None => return Err("stream ended".to_owned()),
        }
    }
}

/// Call `method`, answering every reverse request (`rev-*`) the daemon sends
/// meanwhile with `answer(request)`; `(reply, reverse requests seen)`.
async fn call_answering_reverse(
    client: &mut RouterWsClient,
    method: &str,
    params: Value,
    answer: impl Fn(&Value) -> Value,
) -> (Value, Vec<Value>) {
    let id = send_only(client, method, params).await;
    let mut reverse = Vec::new();
    loop {
        let frame = client.read_json(method).await;
        let rev_id = frame["id"].as_str().filter(|s| s.starts_with("rev-"));
        if let Some(rev_id) = rev_id {
            let result = answer(&frame);
            let reply = json!({ "jsonrpc": "2.0", "id": rev_id, "result": result }).to_string();
            client
                .ws
                .send(Message::Text(reply.into()))
                .await
                .expect("answer the reverse request");
            reverse.push(frame);
            continue;
        }
        if frame.get("id").is_none() {
            client.record_notification(&frame);
            continue;
        }
        assert_eq!(
            frame["id"], id,
            "{}: reply id mismatch: {frame}",
            client.name
        );
        return (frame, reverse);
    }
}

/// Wait for a non-`events.*` notification matching `pred` (channel frames).
async fn saw_other(
    client: &mut RouterWsClient,
    what: &str,
    pred: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        if let Some(found) = client.other.iter().find(|f| pred(f)) {
            return found.clone();
        }
        let frame = tokio::time::timeout_at(deadline, client.read_json(what))
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{}: {what} never arrived; other={:?}",
                    client.name, client.other
                )
            });
        if frame.get("id").is_none() {
            client.record_notification(&frame);
        }
    }
}

/// Record notifications for a bounded window `quiet`, so a duplicate
/// frame that would follow the one already seen is counted too. Ends early
/// only if the socket closes.
async fn drain_for(client: &mut RouterWsClient, quiet: Duration) {
    let deadline = tokio::time::Instant::now() + quiet;
    while let Ok(Some(Ok(msg))) = tokio::time::timeout_at(deadline, client.ws.next()).await {
        match msg {
            Message::Text(txt) => {
                let frame: Value = serde_json::from_str(&txt).expect("valid jsonrpc");
                if frame.get("id").is_none() {
                    client.record_notification(&frame);
                }
            }
            Message::Ping(p) => {
                let _ = client.ws.send(Message::Pong(p)).await;
            }
            Message::Close(_) => return,
            _ => {}
        }
    }
}

/// Subscribe to durable `note:*` events of the seeded workspace with loss
/// recovery.
async fn subscribe_notes(client: &mut RouterWsClient, ws: &WorkspaceId) {
    let ack = client
        .ok(
            "events.subscribe",
            json!({ "workspaceId": ws, "eventTypes": NOTE_EVENTS, "lossRecovery": 1 }),
        )
        .await;
    assert_eq!(ack["lossRecovery"], 1, "lossRecovery must be negotiated");
}

/// `ids` is `log` with some entries left out, in `log` order, no duplicate.
/// Missing entries are allowed only if `lost` carries an `events.lost`.
#[track_caller]
fn assert_ordered_no_gap(who: &str, ids: &[String], log: &[String], lost: &[Value]) -> usize {
    let unique: HashSet<&String> = ids.iter().collect();
    assert_eq!(unique.len(), ids.len(), "{who}: duplicate events: {ids:?}");
    let mut at = 0;
    for id in ids {
        let pos = log[at..]
            .iter()
            .position(|l| l == id)
            .unwrap_or_else(|| panic!("{who}: {id} out of row_seq order: {ids:?} vs {log:?}"));
        at += pos + 1;
    }
    let missing = log.iter().filter(|l| !unique.contains(l)).count();
    // Strict: loss recovery is on, so even after an `events.lost` the
    // missing range must be refilled.
    assert_eq!(
        missing, 0,
        "{who}: {missing} stored events missing (events.lost: {lost:?}): {ids:?} vs {log:?}"
    );
    missing
}

fn marker_lines(path: &Path) -> usize {
    std::fs::read_to_string(path).map_or(0, |t| t.lines().count())
}

async fn wait_for_marker(path: &Path, lines: usize) {
    let deadline = tokio::time::Instant::now() + wait();
    while marker_lines(path) < lines {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} never reached {lines} line(s)",
            path.display()
        );
        // timing-guard: poll interval while the holder runs the command
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// A `host.exec` that appends a line to `marker` and then sleeps `secs`.
fn marked_exec(marker: &Path, secs: u64) -> Value {
    json!({
        "command": "sh",
        // timing-guard: the remote command's own run time is the workload under test, not a wait
        "args": ["-c", format!("echo run >> '{}'; sleep {secs}", marker.display())],
        "timeoutMs": 600_000,
    })
}

/// A raw WSS upgrade of `path` through the router (token in the query): the
/// HTTP status, or `101` with the open socket.
async fn upgrade_path(
    router_port: u16,
    path: &str,
    token: &str,
    expect_fp: &str,
) -> (
    u16,
    Option<
        tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>,
    >,
) {
    let (tls, fp) = try_connect_tls_client(router_port, TENANT_HOST)
        .await
        .expect("TLS to the router");
    assert_eq!(fp, expect_fp, "case 6: {path} gets the tenant certificate");
    let host_header = format!("{TENANT_HOST}:{router_port}");
    let uri = format!("wss://{host_header}{path}?token={token}");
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
        Ok((ws, _)) => (101, Some(ws)),
        Err(WsError::Http(resp)) => (resp.status().as_u16(), None),
        Err(err) => panic!("{path}: upgrade through the router failed: {err}"),
    }
}

/// Tap accept counts of every server, in stack order.
fn tap_counts(stack: &SpreadStack) -> Vec<(String, usize)> {
    stack
        .servers
        .iter()
        .map(|s| (s.orch.instance.clone(), s.tap.accepted_count()))
        .collect()
}

/// Which servers' taps accepted a connection between `before` and `after`.
fn tapped_between(before: &[(String, usize)], after: &[(String, usize)]) -> Vec<String> {
    before
        .iter()
        .zip(after)
        .filter(|((_, b), (_, a))| a > b)
        .map(|((name, _), _)| name.clone())
        .collect()
}

/// A JSON line for the P6 report, printed to the test output.
fn report(test: &str, finding: &Value) {
    println!("P6-REPORT {}", json!({ "test": test, "finding": finding }));
}

// ---------------------------------------------------------------------------
// Case 1: a full session on a replica.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[expect(clippy::too_many_lines, reason = "one session, four checked surfaces")]
async fn p6_a_replica_client_runs_a_full_session() {
    let Some(stack) = SpreadStack::start(false).await else {
        return;
    };
    let _logs = stack.logs();

    let mut desktop = stack
        .connect_on_with("desktop-a", "orch-b", desktop_hello())
        .await;
    let fp = stack.tenant_fingerprint().await;
    assert_eq!(
        desktop.fingerprint, fp,
        "case 6: per-tenant cert through a replica"
    );
    assert_eq!(tenant_holder(&stack.pool).await.as_deref(), Some(HOLDER));

    // 1. Unary calls that need the holder, and read-your-writes through a
    //    replica-local read right after a forwarded write.
    desktop
        .ok("settings.update", json!({ "changes": [] }))
        .await;
    let msg_id = format!("msg-{}", uuid::Uuid::new_v4().simple());
    let sent = desktop
        .ok(
            "discussion.send",
            json!({
                "workspaceId": stack.ws,
                "messageId": msg_id,
                "body": "P6 forwarded write",
                "createConversation": true,
            }),
        )
        .await;
    let saved = sent["message"]["id"].as_str().unwrap().to_owned();
    let conversation = sent["message"]["conversationId"]
        .as_str()
        .or(sent["conversation"]["id"].as_str())
        .unwrap_or_else(|| panic!("discussion.send result: {sent}"))
        .to_owned();
    let listed = desktop
        .ok(
            "discussion.list",
            json!({ "workspaceId": stack.ws, "conversationId": conversation }),
        )
        .await;
    assert!(
        listed.to_string().contains(&saved),
        "a replica-local read sees the forwarded write at once: {listed}"
    );
    let note = desktop
        .ok(
            "note.create",
            json!({ "workspaceId": stack.ws, "title": "Local on replica", "content": "x" }),
        )
        .await;
    let note_id = note["note"]["id"].as_str().unwrap().to_owned();
    let got = desktop
        .ok(
            "note.get",
            json!({ "workspaceId": stack.ws, "noteId": note_id }),
        )
        .await;
    assert_eq!(got.get("note").unwrap_or(&got)["title"], "Local on replica");
    let holder_log = std::fs::read_to_string(&stack.server(HOLDER).orch.log).unwrap_or_default();
    assert!(
        holder_log.contains("accepted /internal/forward peer link peer_instance=orch-b"),
        "the holder accepted orch-b's forwarding peer link"
    );

    // 2. A forwarded channel: snapshot, a live update, unsubscribe.
    let ack = desktop.ok("workspace.subscribe", json!({})).await;
    let sub_id = ack["subscriptionId"]
        .as_str()
        .unwrap_or_else(|| panic!("workspace.subscribe ack: {ack}"))
        .to_owned();
    saw_other(&mut desktop, "workspace snapshot", |f| {
        f["params"]["subscriptionId"] == sub_id.as_str()
    })
    .await;
    let seen = desktop.other.len();
    desktop
        .ok(
            "workspace.update",
            json!({ "workspaceId": stack.ws, "title": "P6 live update" }),
        )
        .await;
    let sid = sub_id.clone();
    let deadline = tokio::time::Instant::now() + wait();
    while !desktop.other.iter().skip(seen).any(|f| {
        f["params"]["subscriptionId"] == sid.as_str() && f.to_string().contains("P6 live update")
    }) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no live workspace update"
        );
        let frame = desktop.read_json("workspace live update").await;
        if frame.get("id").is_none() {
            desktop.record_notification(&frame);
        }
    }
    desktop
        .ok("workspace.unsubscribe", json!({ "subscriptionId": sub_id }))
        .await;

    // 3. A forwarded stream: stdin in, stdout and a clean exit out.
    desktop
        .ok("events.subscribe", json!({ "eventTypes": ["host:exec:*"] }))
        .await;
    let open = desktop
        .ok(
            "host.execStream",
            json!({ "command": "sh", "args": ["-c", "read line; printf 'got:%s\\n' \"$line\""] }),
        )
        .await;
    let request_id = open["requestId"].as_str().unwrap().to_owned();
    let wrote = desktop
        .ok(
            "host.execStream.write",
            json!({ "requestId": request_id, "stdin": "p6\n", "eof": true }),
        )
        .await;
    assert_eq!(wrote["ok"], true);
    let rid = request_id.clone();
    let exit = desktop
        .saw("host:exec:exit", move |e| {
            e["data"]["requestId"] == rid.as_str()
        })
        .await;
    assert_eq!(exit["data"]["ok"], true, "stream exit: {exit}");
    let stdout: String = desktop
        .events
        .iter()
        .filter(|e| {
            e["type"] == "host:exec:stdout" && e["data"]["requestId"] == request_id.as_str()
        })
        .filter_map(|e| e["data"]["chunk"].as_str())
        .map(|c| {
            use base64::Engine as _;
            String::from_utf8_lossy(&base64::engine::general_purpose::STANDARD.decode(c).unwrap())
                .into_owned()
        })
        .collect();
    assert!(
        stdout.contains("got:p6"),
        "stdout through the holder: {stdout:?}"
    );

    // 4. A reverse call from the holder to this desktop: the desktop hosts a
    //    tab (forwarded report under its own hello), and navigating it makes the holder send
    //    `browser.exec` back to the desktop through the replica.
    let tab_id = format!("tab-{}", uuid::Uuid::new_v4().simple());
    let upsert = desktop
        .call(
            "browser.upsertTab",
            json!({
                "workspaceId": stack.ws,
                "tab": { "tabId": tab_id, "url": "https://example.com/", "title": "P6" },
            }),
        )
        .await;
    assert!(
        upsert.get("error").is_none(),
        "the replica desktop hosts its own tab through forwarding: {upsert}"
    );
    let hosted = desktop
        .call("browser.listTabs", json!({ "hosted": true }))
        .await;
    let mine: Vec<&Value> = hosted["result"]["tabs"]
        .as_array()
        .map(|tabs| tabs.iter().filter(|tab| tab["tabId"] == tab_id).collect())
        .unwrap_or_default();
    assert_eq!(mine.len(), 1, "hosted list names the tab: {hosted}");
    assert_eq!(
        mine[0]["hostClientId"], desktop.client_id,
        "the tab is hosted by the desktop's own hello'd id: {hosted}"
    );
    // The holder learns remote desktops from `desktop_connection` on a 2 s
    // cache refresh: until then the desktop reads as not connected.
    let deadline = tokio::time::Instant::now() + wait();
    let mut not_yet = Vec::new();
    let (nav, reverse) = loop {
        let (nav, reverse) = call_answering_reverse(
            &mut desktop,
            "browser.navigateTab",
            json!({ "tabId": tab_id, "url": "https://example.org/" }),
            |req| {
                json!({
                    "success": true,
                    "results": [{ "action": req["params"]["actions"][0]["action"], "success": true }],
                })
            },
        )
        .await;
        let offline = nav["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("is not connected"));
        if !offline || !reverse.is_empty() {
            break (nav, reverse);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the holder never saw the replica's desktop: {nav}"
        );
        not_yet.push(nav);
        // timing-guard: wait for the holder's remote desktop cache refresh
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(
        reverse.len(),
        1,
        "one reverse request reached the desktop: {reverse:?}; navigateTab: {nav}"
    );
    assert_eq!(reverse[0]["method"], "browser.exec");
    assert_eq!(reverse[0]["params"]["tabId"], tab_id.as_str());
    assert!(
        nav.get("error").is_none(),
        "navigateTab via the reverse call: {nav}"
    );
    report(
        "p6_a_replica_client_runs_a_full_session",
        &json!({
            "forwardedUpsertTab": upsert,
            "navigateBeforeCacheRefresh": not_yet.len(),
            "reverseRequest": reverse[0],
            "navigateReply": nav,
        }),
    );

    assert_eq!(
        placed_on(&stack.pool, &desktop.client_id).await,
        "orch-b",
        "the session stayed on the replica"
    );
    assert_eq!(desktop.fingerprint, fp);
    drop(desktop);
    stack.stop().await;
}

// ---------------------------------------------------------------------------
// Cases 2 and 3: holder loss mid-session.

/// The clients of a holder-loss scenario.
struct LossClients {
    /// Unary-only clients, one per replica (either replica may win).
    unary: Vec<(String, RouterWsClient)>,
    /// A client with a forwarded channel open on `orch-b`.
    channel: RouterWsClient,
    channel_sub: String,
}

async fn loss_clients(stack: &SpreadStack) -> LossClients {
    let mut unary = Vec::new();
    for replica in REPLICAS {
        let mut c = stack.connect_on(&format!("unary-{replica}"), replica).await;
        subscribe_notes(&mut c, &stack.ws).await;
        unary.push((replica.to_owned(), c));
    }
    let mut channel = stack.connect_on("channel-b", "orch-b").await;
    let ack = channel.ok("workspace.subscribe", json!({})).await;
    let channel_sub = ack["subscriptionId"].as_str().unwrap().to_owned();
    let sid = channel_sub.clone();
    saw_other(&mut channel, "workspace snapshot", move |f| {
        f["params"]["subscriptionId"] == sid.as_str()
    })
    .await;
    LossClients {
        unary,
        channel,
        channel_sub,
    }
}

/// Write `n` durable note events through `client` (replica-local writes);
/// the note id.
async fn write_notes(client: &mut RouterWsClient, ws: &WorkspaceId, tag: &str, n: usize) -> String {
    let note = client
        .ok(
            "note.create",
            json!({ "workspaceId": ws, "title": format!("P6 {tag}"), "content": tag }),
        )
        .await["note"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for i in 0..n {
        client
            .ok(
                "note.add",
                json!({ "workspaceId": ws, "noteId": note, "content": format!("{tag}-{i}") }),
            )
            .await;
    }
    note
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[expect(
    clippy::too_many_lines,
    reason = "one crash, every client's view checked"
)]
async fn p6_b_holder_sigkill_mid_session() {
    let Some(mut stack) = SpreadStack::start(false).await else {
        return;
    };
    let _logs = stack.logs();
    let mut clients = loss_clients(&stack).await;
    let fp = stack.tenant_fingerprint().await;

    // Before: replica-local writes and a forwarded write; a stream and a
    // remote-link capture on a separate observer client.
    let (_, u_b) = &mut clients.unary[0];
    write_notes(u_b, &stack.ws, "pre", 3).await;
    u_b.ok("settings.update", json!({ "changes": [] })).await;

    let mut observer = stack.connect_on("observer-c", "orch-c").await;
    observer
        .ok(
            "events.subscribe",
            json!({ "eventTypes": ["host:exec:*", "remoteLinkTraffic:*"] }),
        )
        .await;
    let traffic = observer
        .ok("remoteLinkTraffic.start", json!({ "payloads": false }))
        .await;
    assert_eq!(
        traffic["capture"]["active"], true,
        "capture on the holder: {traffic}"
    );
    let open = observer
        .ok("host.execStream", json!({ "command": "cat", "args": [] }))
        .await;
    let stream_id = open["requestId"].as_str().unwrap().to_owned();

    // The in-flight forwarded call: the holder has started it (marker line)
    // when it is killed.
    let marker = stack.dir.path().join("inflight-crash.marker");
    let (_, u_b) = &mut clients.unary[0];
    let inflight = send_only(u_b, "host.exec", marked_exec(&marker, 30)).await;
    wait_for_marker(&marker, 1).await;

    let killed_at = StdInstant::now();
    stack.server(HOLDER).orch.signal("-KILL");
    stack.server_mut(HOLDER).orch.exit_code().await;

    // The in-flight call: holder-changed, outcome unknown, not retryable.
    let (_, u_b) = &mut clients.unary[0];
    let reply = reply_to(u_b, inflight, "in-flight host.exec").await;
    let data = error_data(&reply, "in-flight forwarded call").clone();
    assert_eq!(reply["error"]["code"], -32603, "{reply}");
    assert_eq!(data["code"], HOLDER_CHANGED, "{reply}");
    assert_eq!(data["outcome"], "unknown", "{reply}");
    assert_eq!(data["retryable"], false, "{reply}");
    let inflight_ms = killed_at.elapsed().as_millis();

    // The channel client: its WebSocket closes with 1001 "holder changed".
    clients
        .channel
        .expect_close_1001(Some(ROUTED_HOLDER_CHANGED))
        .await;

    // The stream ends with a synthetic exit; the observer's socket stays up.
    let sid = stream_id.clone();
    let exit = observer
        .saw("host:exec:exit", move |e| {
            e["data"]["requestId"] == sid.as_str()
        })
        .await;
    assert_eq!(
        exit["data"]["ok"], false,
        "synthetic exit after holder loss: {exit}"
    );

    // Read the capture's end before the lease lapses: once a replica is
    // promoted, its own clients (possibly this observer) close with 1001.
    // remoteLinkTraffic: holder loss ends the capture for the client with a
    // stop-shaped records frame (#4558), as a real `stop` would.
    observer
        .until("remoteLinkTraffic stop after holder loss", |events, _| {
            events.iter().any(|e| {
                e["type"] == "remoteLinkTraffic:records" && e["data"]["capture"]["active"] == false
            })
        })
        .await;
    // A second stop frame would follow the first: listen a bounded window.
    drain_for(&mut observer, Duration::from_secs(2)).await;
    let traffic_frames: Vec<Value> = observer
        .events
        .iter()
        .filter(|e| {
            e["type"]
                .as_str()
                .is_some_and(|t| t.starts_with("remoteLinkTraffic"))
        })
        .cloned()
        .collect();
    let traffic_other: Vec<Value> = observer
        .other
        .iter()
        .filter(|f| f.to_string().contains("remoteLinkTraffic"))
        .cloned()
        .collect();
    let stops: Vec<&Value> = traffic_frames
        .iter()
        .filter(|e| e["data"]["capture"]["active"] == false)
        .collect();
    assert_eq!(stops.len(), 1, "exactly one stop frame: {traffic_frames:?}");
    assert_eq!(stops[0]["data"]["records"], json!([]), "{}", stops[0]);
    assert_eq!(
        stops[0]["data"]["capture"]["retained"], 0,
        "a stop carries zeroed counters: {}",
        stops[0]
    );

    stack.lapse_holder_lease().await;
    let new_holder = stack.wait_for_new_holder().await;
    let survivor = REPLICAS.iter().find(|r| **r != new_holder).unwrap();
    let holder_taps_before = stack.server(&new_holder).tap.accepted_count();

    // The survivor's unary client kept its socket; its next forwarded call
    // reaches the new holder (retrying only a pre-send holder gap).
    let at = clients
        .unary
        .iter()
        .position(|(r, _)| r == survivor)
        .unwrap();
    let (_, u_s) = &mut clients.unary[at];
    let deadline = tokio::time::Instant::now() + wait();
    let mut gap_replies = Vec::new();
    loop {
        let reply = u_s.call("settings.update", json!({ "changes": [] })).await;
        if reply.get("error").is_none() {
            break;
        }
        let data = error_data(&reply, "forwarded call after takeover");
        assert_eq!(
            data["code"], HOLDER_UNAVAILABLE,
            "only a holder gap: {reply}"
        );
        assert_eq!(data["retryable"], true, "{reply}");
        gap_replies.push(reply);
        // timing-guard: pace retries while no holder serves the tenant
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            tokio::time::Instant::now() < deadline,
            "never reached the new holder"
        );
    }
    assert!(
        stack.server(&new_holder).tap.accepted_count() > holder_taps_before,
        "the survivor dialled the new holder {new_holder}"
    );
    assert_eq!(
        placed_on(&stack.pool, &u_s.client_id).await,
        *survivor,
        "the unary client kept its connection to {survivor}"
    );
    assert_eq!(
        marker_lines(&marker),
        1,
        "the in-flight call was not run again on the new holder"
    );

    // Finding: the client on the promoted replica (its replica mount is
    // replaced by the owner mount).
    let promoted_at = clients
        .unary
        .iter()
        .position(|(r, _)| *r == new_holder)
        .unwrap();
    let promoted_client = try_call(
        &mut clients.unary[promoted_at].1,
        "settings.update",
        json!({ "changes": [] }),
    )
    .await;
    match &promoted_client {
        Err(close) => assert!(
            close.contains("Away"),
            "promoted replica's client: closed with 1001: {close}"
        ),
        Ok(reply) => panic!("promoted replica's client was not closed: {reply}"),
    }
    let (_, u_s) = &mut clients.unary[at];

    // The channel client reconnects and resubscribes with a fresh snapshot.
    let mut channel =
        RouterWsClient::connect("channel-after", stack.router.port, &stack.token, Some(&fp)).await;
    let ack = channel.ok("workspace.subscribe", json!({})).await;
    let sid = ack["subscriptionId"].as_str().unwrap().to_owned();
    assert_ne!(sid, clients.channel_sub);
    saw_other(&mut channel, "snapshot after resubscribe", move |f| {
        f["params"]["subscriptionId"] == sid.as_str()
    })
    .await;

    // Stored events: in row_seq order, no gap, through the takeover.
    write_notes(u_s, &stack.ws, "post", 3).await;
    let log = stack.log_order().await;
    let last = log.last().unwrap().clone();
    u_s.until("sentinel note event", |events, _| {
        events.iter().any(|e| e["id"] == last)
    })
    .await;
    let missing = assert_ordered_no_gap(survivor, &u_s.note_event_ids(), &log, &u_s.lost);
    let survivor_lost = u_s.lost.clone();

    for (_, c) in &clients.unary {
        assert_eq!(c.fingerprint, fp, "case 6");
    }
    assert_eq!(observer.fingerprint, fp, "case 6");
    assert_eq!(channel.fingerprint, fp, "case 6");
    report(
        "p6_b_holder_sigkill_mid_session",
        &json!({
            "newHolder": new_holder,
            "survivor": survivor,
            "inflightReply": reply,
            "inflightReplyAfterKillMs": inflight_ms,
            "gapRepliesBeforeNewHolder": gap_replies,
            "promotedReplicaClientNextCall": match &promoted_client {
                Ok(reply) => json!({ "reply": reply }),
                Err(close) => json!({ "closed": close }),
            },
            "storedEvents": log.len(),
            "missingWithEventsLost": missing,
            "eventsLost": survivor_lost,
            "streamExit": exit,
            "remoteLinkTraffic": {
                "eventsAfterStart": traffic_frames,
                "otherFrames": traffic_other,
            },
        }),
    );

    drop(channel);
    drop(observer);
    drop(clients);
    stack.stop().await;
}

/// One call's outcome in the hand-off load loop.
#[derive(Debug, Clone)]
struct LoopCall {
    started_after_fence: bool,
    reply: Value,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[expect(
    clippy::too_many_lines,
    reason = "one hand-off, every client's view checked"
)]
async fn p6_c_clean_handoff_mid_session() {
    let Some(mut stack) = SpreadStack::start(true).await else {
        return;
    };
    let _logs = stack.logs();
    let mut clients = loss_clients(&stack).await;
    let fp = stack.tenant_fingerprint().await;
    let (_, u_b) = &mut clients.unary[0];
    write_notes(u_b, &stack.ws, "pre", 3).await;

    // An in-flight forwarded call started before the hand-off.
    let marker = stack.dir.path().join("inflight-handoff.marker");
    let inflight = send_only(u_b, "host.exec", marked_exec(&marker, 30)).await;
    wait_for_marker(&marker, 1).await;

    // Forwarded calls in a loop on both replicas' unary clients, across the
    // hand-off.
    let handoff = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let mut loops = Vec::new();
    let mut ok_after_fence = Vec::new();
    let mut inflight_client = None;
    for (replica, client) in std::mem::take(&mut clients.unary) {
        let handoff = handoff.clone();
        let stop = stop.clone();
        let ok_after = Arc::new(AtomicUsize::new(0));
        ok_after_fence.push((replica.clone(), ok_after.clone()));
        let is_b = replica == "orch-b";
        loops.push(tokio::spawn(async move {
            let mut client = client;
            let mut calls = Vec::new();
            let mut inflight_reply = None;
            if is_b {
                // This client sits on a replica that may be promoted; the
                // in-flight reply is sent before the promotion's mount swap
                // closes it, so `reply_to` reads it ahead of the 1001.
                inflight_reply = Some(reply_to(&mut client, inflight, "in-flight host.exec").await);
            }
            let mut closed = None;
            while !stop.load(AtomicOrdering::SeqCst) {
                let started_after_fence = handoff.load(AtomicOrdering::SeqCst);
                match try_call(&mut client, "settings.update", json!({ "changes": [] })).await {
                    Ok(reply) => {
                        if started_after_fence && reply.get("error").is_none() {
                            ok_after.fetch_add(1, AtomicOrdering::SeqCst);
                        }
                        calls.push(LoopCall {
                            started_after_fence,
                            reply,
                        });
                    }
                    Err(close) => {
                        closed = Some(close);
                        break;
                    }
                }
                // timing-guard: pace the call loop across the hand-off
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            (replica, client, calls, inflight_reply, closed)
        }));
    }

    // The strict rule: no call started after the stopping holder's fence
    // fired ends `outcome: "unknown"`. By then the holder has unmounted the
    // tenant, so it dispatches no new forwarded call: a call it refuses, or
    // never reads before it drains its peer links, is retried on the next
    // holder (its `Goaway`, P6-fix4). A call started between the signal and
    // the fence may still have run there, so the flag follows the fence's
    // log line, not the signal.
    let holder_log = stack.server(HOLDER).orch.log.clone();
    let fence_watch = tokio::spawn({
        let handoff = handoff.clone();
        async move {
            while !std::fs::read_to_string(&holder_log)
                .is_ok_and(|t| t.contains("tenant fence fired"))
            {
                // timing-guard: poll the holder's log for its fence
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            handoff.store(true, AtomicOrdering::SeqCst);
        }
    });
    stack.server(HOLDER).orch.signal("-TERM");
    let (code, ()) = tokio::join!(
        stack.server_mut(HOLDER).orch.exit_code(),
        clients
            .channel
            .expect_close_1001(Some(ROUTED_HOLDER_CHANGED)),
    );
    // 0, or FENCE_OVERRAN_EXIT when a stall made a self-fence step overrun
    // its budget (the designed response; seen under STALL=1).
    assert!(
        code == Some(0) || code == Some(intentd_server::FENCE_OVERRAN_EXIT),
        "clean hand-off exit: {code:?}"
    );
    let new_holder = stack.wait_for_new_holder().await;
    tokio::time::timeout(wait(), fence_watch)
        .await
        .expect("the stopping holder logged its fence")
        .unwrap();
    // Keep the loops running until the survivor has had two calls started
    // after the fence answered (a fixed window missed them under STALL=1).
    let survivor_ok = ok_after_fence
        .iter()
        .find(|(r, _)| *r != new_holder)
        .map(|(_, n)| n.clone())
        .expect("a survivor replica");
    tokio::time::timeout(wait(), async {
        while survivor_ok.load(AtomicOrdering::SeqCst) < 2 {
            // timing-guard: poll the survivor's call loop
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the survivor's calls started after the fence are answered");
    stop.store(true, AtomicOrdering::SeqCst);

    let mut unknown_after = Vec::new();
    let mut outcomes = Vec::new();
    for handle in loops {
        let (replica, client, calls, reply, closed) = handle.await.unwrap();
        if let Some(reply) = reply {
            outcomes.push(json!({ "inflightBeforeHandoff": reply }));
            inflight_client = Some(reply);
        }
        let errors: Vec<&LoopCall> = calls
            .iter()
            .filter(|c| c.reply.get("error").is_some())
            .collect();
        for c in &errors {
            if c.started_after_fence && c.reply["error"]["data"]["outcome"] == "unknown" {
                unknown_after.push(c.reply.clone());
            }
        }
        let last_ok = calls.last().is_some_and(|c| c.reply.get("error").is_none());
        outcomes.push(json!({
            "replica": replica,
            "calls": calls.len(),
            "errors": errors.iter().map(|c| json!({
                "afterFence": c.started_after_fence,
                "error": c.reply["error"],
            })).collect::<Vec<_>>(),
            "lastCallOk": last_ok,
            "closed": closed,
        }));
        if replica == new_holder {
            // Finding: the promoted replica swaps its replica mount for the
            // owner mount, which closes its own clients with 1001.
            let close = closed
                .as_deref()
                .unwrap_or_else(|| panic!("{replica}: the promoted replica closes its clients"));
            assert!(
                close.contains("Away"),
                "{replica}: closed with 1001: {close}"
            );
        } else {
            assert!(
                closed.is_none(),
                "{replica}: the survivor replica keeps the socket: {closed:?}"
            );
            assert!(
                last_ok,
                "{replica}: forwarded calls reach the new holder: {calls:?}"
            );
            assert!(
                calls.iter().any(|c| c.started_after_fence),
                "{replica}: calls started after the holder's fence: {calls:?}"
            );
            assert_eq!(client.fingerprint, fp, "case 6");
        }
        clients.unary.push((replica, client));
    }
    // A fence step that overran exits the holder at once (FENCE_OVERRAN_EXIT,
    // seen under STALL=1): it skips the peer-link drain, like a crash, so its
    // last calls may be lost. Recorded, not asserted, in that case only.
    if code == Some(0) {
        assert!(
            unknown_after.is_empty(),
            "no outcome-unknown for calls started after the holder's fence: {unknown_after:?}"
        );
    }
    assert_eq!(marker_lines(&marker), 1, "the in-flight call ran once");

    // Channel client: reconnect + resubscribe.
    let mut channel =
        RouterWsClient::connect("channel-after", stack.router.port, &stack.token, Some(&fp)).await;
    let ack = channel.ok("workspace.subscribe", json!({})).await;
    let sid = ack["subscriptionId"].as_str().unwrap().to_owned();
    saw_other(&mut channel, "snapshot after resubscribe", move |f| {
        f["params"]["subscriptionId"] == sid.as_str()
    })
    .await;

    // Stored events through the hand-off on the survivor.
    let survivor = REPLICAS.iter().find(|r| **r != new_holder).unwrap();
    let at = clients
        .unary
        .iter()
        .position(|(r, _)| r == survivor)
        .unwrap();
    let (_, u_s) = &mut clients.unary[at];
    write_notes(u_s, &stack.ws, "post", 3).await;
    let log = stack.log_order().await;
    let last = log.last().unwrap().clone();
    u_s.until("sentinel note event", |events, _| {
        events.iter().any(|e| e["id"] == last)
    })
    .await;
    let missing = assert_ordered_no_gap(survivor, &u_s.note_event_ids(), &log, &u_s.lost);

    // The call in flight when the hand-off began: the stopping holder
    // answers holder-changed / outcome unknown (#4558), never a bare
    // -32603, and it ran once.
    let inflight_reply = inflight_client
        .clone()
        .expect("the in-flight call's client got a reply");
    let data = error_data(&inflight_reply, "in-flight call at hand-off").clone();
    assert_eq!(inflight_reply["error"]["code"], -32603, "{inflight_reply}");
    assert_eq!(data["code"], HOLDER_CHANGED, "{inflight_reply}");
    assert_eq!(data["outcome"], "unknown", "{inflight_reply}");
    assert_eq!(data["retryable"], false, "{inflight_reply}");
    assert_eq!(marker_lines(&marker), 1, "the in-flight call ran once");

    report(
        "p6_c_clean_handoff_mid_session",
        &json!({
            "newHolder": new_holder,
            "holderExit": code,
            "unknownAfterFence": unknown_after,
            "inflightStartedBeforeHandoff": inflight_client,
            "loops": outcomes,
            "missingWithEventsLost": missing,
        }),
    );
    drop(channel);
    drop(clients);
    stack.stop().await;
}

// ---------------------------------------------------------------------------
// Case 4: NATS loss (P5) against real servers.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p6_d_single_replica_and_cluster_nats_loss() {
    let Some(stack) = SpreadStack::start(false).await else {
        return;
    };
    let _logs = stack.logs();
    let fp = stack.tenant_fingerprint_after_connect().await;
    let mut on_a = stack.connect_on("holder-client", HOLDER).await;
    let mut on_b = stack.connect_on("replica-b-client", "orch-b").await;
    let mut on_c = stack.connect_on("replica-c-client", "orch-c").await;
    for client in [&on_a, &on_b, &on_c] {
        assert_eq!(client.fingerprint, fp, "case 6: {}", client.name);
    }

    // Single replica loses NATS: drained with 1001 after the grace, and no
    // new upgrade lands on it; the others are untouched.
    let b = stack.server("orch-b");
    b.nats.set_down(true);
    b.nats.cut();
    b.orch.logged(NATS_DISCONNECTED).await;
    stack.wait_nats_healthy("orch-b", false).await;
    on_b.expect_close_1001(Some("replica degraded")).await;
    for i in 0..4 {
        let (client, on) = stack.connect_anywhere(&format!("during-b-{i}")).await;
        assert_ne!(on, "orch-b", "no upgrade lands on the NATS-less replica");
        assert_eq!(client.fingerprint, fp, "case 6");
    }
    on_a.ok("settings.update", json!({ "changes": [] })).await;
    on_c.ok("settings.update", json!({ "changes": [] })).await;

    // Recovery: orch-b takes upgrades again; nobody is disconnected.
    b.nats.set_down(false);
    b.orch.logged_after(NATS_DISCONNECTED, NATS_CONNECTED).await;
    stack.wait_nats_healthy("orch-b", true).await;
    let mut back_on_b = stack.connect_on("back-on-b", "orch-b").await;
    assert_eq!(back_on_b.fingerprint, fp, "case 6");
    back_on_b
        .ok("settings.update", json!({ "changes": [] }))
        .await;

    // Cluster-wide NATS loss: holder-sticky fallback. Replica clients are
    // closed with 1001, new upgrades go to the holder only, the holder's
    // client stays up.
    for s in &stack.servers {
        s.nats.set_down(true);
        s.nats.cut();
    }
    for s in &stack.servers {
        stack.wait_nats_healthy(&s.orch.instance, false).await;
    }
    let (r1, r2) = tokio::join!(
        on_c.expect_close_1001(None),
        back_on_b.expect_close_1001(None),
    );
    let _ = (r1, r2);
    let mut fallback = Vec::new();
    for i in 0..4 {
        let (mut client, on) = stack.connect_anywhere(&format!("during-all-{i}")).await;
        assert_eq!(
            on, HOLDER,
            "holder-sticky fallback while NATS is down everywhere"
        );
        assert_eq!(client.fingerprint, fp, "case 6");
        client.ok("settings.update", json!({ "changes": [] })).await;
        fallback.push(client);
    }
    on_a.ok("settings.update", json!({ "changes": [] })).await;

    // Recovery: spreading resumes, the holder's clients stay connected.
    for s in &stack.servers {
        s.nats.set_down(false);
    }
    for s in &stack.servers {
        stack.wait_nats_healthy(&s.orch.instance, true).await;
    }
    let mut spread_again = stack.connect_on("spread-again", "orch-c").await;
    assert_eq!(spread_again.fingerprint, fp, "case 6");
    spread_again
        .ok("settings.update", json!({ "changes": [] }))
        .await;
    on_a.ok("settings.update", json!({ "changes": [] })).await;
    for client in &mut fallback {
        client.ok("settings.update", json!({ "changes": [] })).await;
    }
    report(
        "p6_d_single_replica_and_cluster_nats_loss",
        &json!({ "fallbackClients": fallback.len() }),
    );
    drop(fallback);
    drop((on_a, on_b, on_c, spread_again));
    stack.stop().await;
}

impl SpreadStack {
    /// Connect once so the tenant certificate exists; its fingerprint.
    async fn tenant_fingerprint_after_connect(&self) -> String {
        let (client, _) = self.connect_anywhere("fingerprint").await;
        let fp = self.tenant_fingerprint().await;
        assert_eq!(client.fingerprint, fp, "case 6");
        fp
    }
}

// ---------------------------------------------------------------------------
// Case 5: /invite and /tunnel reach the holder in spread mode.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p6_e_invite_and_tunnel_reach_the_holder() {
    let Some(mut stack) = SpreadStack::start(true).await else {
        return;
    };
    let _logs = stack.logs();
    // Open the replicas' peer links first so only router hops move the taps.
    let mut on_b = stack.connect_on("warm-b", "orch-b").await;
    on_b.ok("settings.update", json!({ "changes": [] })).await;
    let mut on_c = stack.connect_on("warm-c", "orch-c").await;
    on_c.ok("settings.update", json!({ "changes": [] })).await;
    let fp = stack.tenant_fingerprint().await;
    assert_eq!((&on_b.fingerprint, &on_c.fingerprint), (&fp, &fp), "case 6");

    let mut sockets = Vec::new();
    for path in ["/invite", "/tunnel", "/invite", "/tunnel"] {
        let before = tap_counts(&stack);
        let (status, ws) = upgrade_path(stack.router.port, path, &stack.token, &fp).await;
        let after = tap_counts(&stack);
        assert_eq!(status, 101, "{path} upgrades through the router");
        assert_eq!(
            tapped_between(&before, &after),
            vec![HOLDER.to_owned()],
            "{path} reaches the tenant holder only"
        );
        sockets.push((path, ws.unwrap()));
    }

    // Hand-off: holder-bound sockets close with 1001; the next ones go to
    // the new holder.
    stack.server(HOLDER).orch.signal("-TERM");
    stack.server_mut(HOLDER).orch.exit_code().await;
    let mut closes = Vec::new();
    for (path, ws) in &mut sockets {
        let frame = tokio::time::timeout(wait(), async {
            loop {
                match ws.next().await {
                    Some(Ok(Message::Close(frame))) => return Some(frame),
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => return None,
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{path}: never closed after the hand-off"));
        match &frame {
            Some(Some(close)) => assert_eq!(close.code, CloseCode::Away, "{path}: {close:?}"),
            other => panic!("{path}: closed without a 1001 frame: {other:?}"),
        }
        closes.push(json!({ "path": path, "close": format!("{frame:?}") }));
    }
    let new_holder = stack.wait_for_new_holder().await;
    for path in ["/invite", "/tunnel"] {
        let deadline = tokio::time::Instant::now() + wait();
        loop {
            let before = tap_counts(&stack);
            let (status, ws) = upgrade_path(stack.router.port, path, &stack.token, &fp).await;
            let after = tap_counts(&stack);
            if status == 101 {
                assert_eq!(
                    tapped_between(&before, &after),
                    vec![new_holder.clone()],
                    "{path} follows the new holder"
                );
                drop(ws);
                break;
            }
            assert_eq!(status, 503, "{path}: only a takeover gap: {status}");
            assert!(
                tokio::time::Instant::now() < deadline,
                "{path}: never reached {new_holder}"
            );
            // timing-guard: retry while the router learns the new holder
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    report(
        "p6_e_invite_and_tunnel_reach_the_holder",
        &json!({ "newHolder": new_holder, "closes": closes }),
    );
    drop((on_b, on_c));
    stack.stop().await;
}

// ---------------------------------------------------------------------------
// A forwarded call that runs longer than 60 s completes end to end (router,
// replica, holder): per-method forward deadlines (#4562) replaced the fixed
// 60 s deadline that used to answer `forward-timeout` and abandon the call.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p6_f_forwarded_call_longer_than_60s_completes() {
    let Some(stack) = SpreadStack::start(false).await else {
        return;
    };
    let _logs = stack.logs();
    let mut client = stack.connect_on("long-call", "orch-b").await;
    assert_eq!(
        client.fingerprint,
        stack.tenant_fingerprint().await,
        "case 6"
    );
    let marker = stack.dir.path().join("long-call.marker");
    let done = stack.dir.path().join("long-call.done");
    let started = StdInstant::now();
    // The 66 s command plus slack; not a scaled step budget.
    let budget = Duration::from_secs(120);
    let reply = try_call_within(
        &mut client,
        "host.exec",
        json!({
            "command": "sh",
            "args": ["-c", format!(
                // timing-guard: a 66 s remote command is the workload under test, not a wait
                "echo run >> '{}'; sleep 66; echo done >> '{}'; echo p6-long-ok",
                marker.display(),
                done.display()
            )],
            "timeoutMs": 120_000,
        }),
        budget,
    )
    .await
    .expect("the socket stays open for the whole call");
    let after = started.elapsed();
    assert!(
        reply.get("error").is_none(),
        "a forwarded host.exec longer than 60 s returns its result, not a timeout: {reply}"
    );
    assert!(
        reply["result"].to_string().contains("p6-long-ok"),
        "the command's own output comes back: {reply}"
    );
    assert!(
        after >= Duration::from_secs(66),
        "the reply waited for the command ({after:?}): {reply}"
    );
    assert_eq!(marker_lines(&done), 1, "the command finished");
    assert_eq!(marker_lines(&marker), 1, "the long call ran exactly once");
    // The socket still works after the long call.
    client.ok("settings.update", json!({ "changes": [] })).await;
    report(
        "p6_f_forwarded_call_longer_than_60s_completes",
        &json!({ "reply": reply, "replyAfterMs": after.as_millis() }),
    );
    drop(client);
    stack.stop().await;
}
