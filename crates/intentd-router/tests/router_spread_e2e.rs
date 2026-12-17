//! End-to-end tests for `intentd-router` spread mode (P5,
//! `INTENTD_ROUTER_MODE=spread`).
//!
//! Requires `INTENT_STORE_TEST_PG_URL` (skipped unless `INTENT_STORE_REQUIRE_PG=1`).
//! Each test runs a real router over mTLS against mock `intentd-server`
//! processes whose `server_process` rows the test writes, and covers:
//! - least-connections spreading over the holder and its forwarding,
//!   NATS-healthy replicas (never a non-forwarding, incompatible, expired or
//!   dead process; `421` / dial failure retries the next candidate);
//! - single-process NATS loss: no new upgrades, drain with `1001` after the
//!   grace, and the store predicate behind that process's `/ready` `503`;
//! - holder or cluster-wide NATS loss: holder-sticky fallback, holder never
//!   made ineligible or blackholed, recovery without forced disconnects;
//! - a NATS blip shorter than the grace closes nothing.

#![cfg(feature = "postgres")]

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_store::postgres::{
    deregister_server_process, migrate, other_nats_healthy_process_exists, register_server_process,
    register_server_process_advertising, set_server_process_nats_healthy, PgPool, PostgresOptions,
    SecretKeyring, ServerProcessAdvert, ServerProcessRegistration, TenantId, TenantLease,
};
use intent_store::{OrchestratorOnly, Store};
use intent_transport::http_head::{parse_upgrade_head, read_request_head, reject};
use intent_transport::{build_mtls_server_tls_config, ROUTER_PROTOCOL_VERSION};
use intentd_router::{InternalHopTls, Router, RouterConfig, RouterHandle, RouterMode};
use intentd_test_support::mtls::{connect_tls_client, generate_mtls_bundle, MtlsBundle};
use intentd_test_support::test_timeout;
use sqlx::postgres::PgPoolOptions;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::Message;

const KEY_A: [u8; 32] = [0x42; 32];
const LONG_TTL: Duration = Duration::from_secs(600);
/// Drain grace for tests that expect a drain.
const FAST_GRACE: Duration = Duration::from_millis(300);
/// Drain grace far longer than any test step, for tests that expect none.
const SLOW_GRACE: Duration = Duration::from_secs(600);

type ClientWs =
    tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

#[track_caller]
fn test_pg_url() -> Option<String> {
    match std::env::var("INTENT_STORE_TEST_PG_URL") {
        Ok(u) if !u.trim().is_empty() => Some(u),
        _ => {
            assert!(
                std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
                "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
            );
            None
        }
    }
}

struct TestDb {
    pool: PgPool,
    admin: PgPool,
    schema: String,
}

impl TestDb {
    async fn new() -> Option<Self> {
        let url = test_pg_url()?;
        let admin = PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect admin pg");
        let schema = format!("p5_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA \"{schema}\"")))
            .execute(&admin)
            .await
            .expect("create schema");
        let opts = url
            .parse::<sqlx::postgres::PgConnectOptions>()
            .expect("parse pg url")
            .options([("search_path", schema.as_str())]);
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .connect_with(opts)
            .await
            .expect("connect schema pool");
        migrate(&pool).await.expect("migrate schema");
        Some(Self {
            pool,
            admin,
            schema,
        })
    }

    async fn drop_schema(self) {
        self.pool.close().await;
        let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA IF EXISTS \"{}\" CASCADE",
            self.schema
        )))
        .execute(&self.admin)
        .await;
        self.admin.close().await;
    }
}

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &KEY_A).unwrap())
}

async fn claim_tenant(pool: &PgPool, tenant: &str, instance: &str) -> (Store, TenantLease) {
    Store::open_postgres_owned(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        instance,
        LONG_TTL,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim tenant")
}

/// Minimal mTLS upstream mimicking `intentd-server`'s router hop: echoes
/// each text message prefixed with `"{server_id}:"`, or answers every
/// upgrade with `421` when `misdirected`.
struct MockServer {
    addr: String,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockServer {
    async fn start(server_id: &'static str, bundle: &MtlsBundle, misdirected: bool) -> Self {
        let tls_cfg =
            build_mtls_server_tls_config(&bundle.server_cert, &bundle.server_key, &bundle.ca)
                .expect("build mTLS server config");
        let acceptor = TlsAcceptor::from(tls_cfg);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accepted = listener.accept() => {
                        let Ok((tcp, _)) = accepted else { break };
                        let acceptor = acceptor.clone();
                        conns.spawn(async move {
                            let Ok(mut tls) = acceptor.accept(tcp).await else { return };
                            let Ok(raw) = read_request_head(&mut tls).await else { return };
                            let Some(head) = parse_upgrade_head(&raw) else {
                                let _ = reject(&mut tls, 400, "Bad Request").await;
                                return;
                            };
                            if misdirected {
                                let _ = reject(&mut tls, 421, "Misdirected Request").await;
                                return;
                            }
                            let Some(ws_key) = head.ws_key else {
                                let _ = reject(&mut tls, 400, "Bad Request").await;
                                return;
                            };
                            let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(ws_key.as_bytes());
                            let resp = format!(
                                "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
                            );
                            if tls.write_all(resp.as_bytes()).await.is_err() {
                                return;
                            }
                            let _ = tls.flush().await;
                            let mut ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
                                tls,
                                tokio_tungstenite::tungstenite::protocol::Role::Server,
                                None,
                            )
                            .await;
                            while let Some(Ok(msg)) = ws.next().await {
                                match msg {
                                    Message::Text(txt) => {
                                        let reply = format!("{server_id}:{txt}");
                                        if ws.send(Message::Text(reply.into())).await.is_err() {
                                            break;
                                        }
                                    }
                                    Message::Close(_) => {
                                        let _ = ws.close(None).await;
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        });
                    }
                }
            }
            conns.abort_all();
        });
        Self {
            addr,
            shutdown_tx: Some(tx),
            task,
        }
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.task.await;
    }
}

async fn register(
    pool: &PgPool,
    id: &str,
    addr: &str,
    ttl: Duration,
    forwarding: bool,
) -> ServerProcessRegistration {
    register_server_process_advertising(
        pool,
        id,
        addr,
        ROUTER_PROTOCOL_VERSION,
        "c1",
        ttl,
        ServerProcessAdvert {
            nats_healthy: true,
            forwarding,
        },
    )
    .await
    .unwrap()
}

async fn set_nats(pool: &PgPool, reg: &ServerProcessRegistration, healthy: bool) {
    assert!(set_server_process_nats_healthy(pool, reg, healthy)
        .await
        .unwrap());
}

fn spread_config(bundle: &MtlsBundle, grace: Duration) -> RouterConfig {
    let mut cfg = RouterConfig::new(InternalHopTls::Mtls {
        client_cert_pem: bundle.client_cert.clone(),
        client_key_pem: bundle.client_key.clone(),
        server_ca_pem: bundle.ca.clone(),
        server_name: Some("localhost".to_owned()),
    });
    cfg.bind_addresses = vec![IpAddr::V4(Ipv4Addr::LOCALHOST)];
    cfg.port = 0;
    cfg.public_domain = Some("intent.test".to_owned());
    cfg.holder_poll_interval = Duration::from_millis(100);
    cfg.route_cache_ttl = Duration::from_millis(150);
    cfg.mode = RouterMode::Spread;
    cfg.nats_unhealthy_grace = grace;
    cfg
}

/// Connect a client to `alpha` and return it with the id of the process it
/// landed on (from the echo prefix).
async fn connect(port: u16) -> (ClientWs, String) {
    connect_path(port, "/ws").await
}

/// [`connect`] on another upgrade path (`/invite`, `/tunnel`).
async fn connect_path(port: u16, path: &str) -> (ClientWs, String) {
    let (tls, _) = connect_tls_client(port, "alpha.intent.test").await;
    let (mut ws, _) =
        tokio_tungstenite::client_async(format!("wss://alpha.intent.test{path}"), tls)
            .await
            .expect("WS upgrade through router");
    let server = echo(&mut ws).await;
    (ws, server)
}

/// Round-trip one message and return the server id that answered.
async fn echo(ws: &mut ClientWs) -> String {
    ws.send(Message::Text("ping".into())).await.unwrap();
    let reply = tokio::time::timeout(test_timeout(Duration::from_secs(5)), ws.next())
        .await
        .expect("echo reply in time")
        .expect("echo reply")
        .expect("valid echo reply");
    match reply {
        Message::Text(txt) => txt
            .strip_suffix(":ping")
            .unwrap_or_else(|| panic!("unexpected echo {txt}"))
            .to_owned(),
        other => panic!("expected echo, got {other:?}"),
    }
}

/// Wait for the router to close `ws` with `1001` and return the reason.
async fn expect_going_away(ws: &mut ClientWs) -> String {
    let msg = tokio::time::timeout(test_timeout(Duration::from_secs(10)), ws.next())
        .await
        .expect("router closes the connection in time")
        .expect("close frame")
        .expect("valid close message");
    match msg {
        Message::Close(Some(frame)) => {
            assert_eq!(frame.code, CloseCode::Away);
            frame.reason.as_str().to_owned()
        }
        other => panic!("expected Close(1001), got {other:?}"),
    }
}

/// Wait until the router's directory poll reports `instance` with NATS
/// `unhealthy`.
async fn wait_observed(handle: &RouterHandle, instance: &str, unhealthy: bool) {
    tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
        while handle.observed_nats_unhealthy(instance) != Some(unhealthy) {
            // timing-guard: poll interval while the router's directory poll catches up
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("router observes {instance} nats unhealthy={unhealthy}"));
}

/// Wait until `instance` is no longer listed by the router's directory poll.
async fn wait_unlisted(handle: &RouterHandle, instance: &str) {
    tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
        while handle.observed_nats_unhealthy(instance).is_some() {
            // timing-guard: poll interval while the router's directory poll catches up
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("router stops listing {instance}"));
}

fn tally(servers: &[String]) -> HashMap<String, usize> {
    let mut out = HashMap::new();
    for s in servers {
        *out.entry(s.clone()).or_default() += 1;
    }
    out
}

#[tokio::test]
async fn spread_mode_distributes_clients_across_holder_and_replicas() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let h = MockServer::start("h", &bundle, false).await;
    let r1 = MockServer::start("r1", &bundle, false).await;
    let r2 = MockServer::start("r2", &bundle, false).await;
    let (store_h, lease_h) = claim_tenant(&db.pool, "alpha", "h").await;
    register(&db.pool, "h", &h.addr, LONG_TTL, true).await;
    register(&db.pool, "r1", &r1.addr, LONG_TTL, true).await;
    register(&db.pool, "r2", &r2.addr, LONG_TTL, true).await;
    let router = Router::start(
        db.pool.clone(),
        keyring(),
        spread_config(&bundle, FAST_GRACE),
    )
    .await
    .expect("start router");
    let handle = router.handle();
    // A row the router must never pick: incompatible protocol version
    // (after startup, whose compatibility check refuses it).
    register_server_process(
        &db.pool,
        "v2",
        &h.addr,
        ROUTER_PROTOCOL_VERSION + 1,
        "c2",
        LONG_TTL,
    )
    .await
    .unwrap();

    let mut clients = Vec::new();
    let mut landed = Vec::new();
    for _ in 0..6 {
        let (ws, server) = connect(router.port()).await;
        clients.push(ws);
        landed.push(server);
    }
    let counts = tally(&landed);
    assert_eq!(
        counts,
        HashMap::from([
            ("h".to_owned(), 2),
            ("r1".to_owned(), 2),
            ("r2".to_owned(), 2)
        ]),
        "least-connections spreads sequential clients evenly: {landed:?}"
    );
    assert_eq!(router.handle().connections_by_instance(), counts);

    // A clean hand-off (h -> r1) closes no connection in spread mode: h is
    // still a live, forwarding process; only connections on a process that
    // goes away close.
    store_h.tenant_fence().expect("fence").fire("handoff");
    assert!(store_h.release_tenant_lease(lease_h.epoch).await.unwrap());
    let (_store_r1, _lease_r1) = claim_tenant(&db.pool, "alpha", "r1").await;
    // Two marker rows, each seen by a later poll: the tick that listed the
    // first ran its drain pass over the new holder before the second's.
    let marker = MockServer::start("marker", &bundle, false).await;
    register(&db.pool, "marker-1", &marker.addr, LONG_TTL, false).await;
    wait_observed(&handle, "marker-1", false).await;
    register(&db.pool, "marker-2", &marker.addr, LONG_TTL, false).await;
    wait_observed(&handle, "marker-2", false).await;
    for (ws, server) in clients.iter_mut().zip(&landed) {
        assert_eq!(
            &echo(ws).await,
            server,
            "hand-off closes no spread connection"
        );
    }

    for mut ws in clients {
        let _ = ws.close(None).await;
    }
    router.stop().await;
    for s in [h, r1, r2, marker] {
        s.stop().await;
    }
    db.drop_schema().await;
}

#[tokio::test]
async fn single_replica_nats_loss_drains_replica_and_marks_unready() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let h = MockServer::start("h", &bundle, false).await;
    let r1 = MockServer::start("r1", &bundle, false).await;
    let r2 = MockServer::start("r2", &bundle, false).await;
    let (_store, _lease) = claim_tenant(&db.pool, "alpha", "h").await;
    register(&db.pool, "h", &h.addr, LONG_TTL, true).await;
    let reg_r1 = register(&db.pool, "r1", &r1.addr, LONG_TTL, true).await;
    register(&db.pool, "r2", &r2.addr, LONG_TTL, true).await;

    let router = Router::start(
        db.pool.clone(),
        keyring(),
        spread_config(&bundle, FAST_GRACE),
    )
    .await
    .expect("start router");
    let handle = router.handle();

    let mut by_server: HashMap<String, ClientWs> = HashMap::new();
    for _ in 0..3 {
        let (ws, server) = connect(router.port()).await;
        assert!(by_server.insert(server, ws).is_none());
    }

    // r1 loses NATS: its row reports it; the other processes stay healthy.
    set_nats(&db.pool, &reg_r1, false).await;
    assert!(
        other_nats_healthy_process_exists(&db.pool, "r1", ROUTER_PROTOCOL_VERSION)
            .await
            .unwrap(),
        "r1's /ready fails: another live process reports NATS healthy"
    );

    // After the grace, the router drains r1's client with 1001.
    let mut ws_r1 = by_server.remove("r1").unwrap();
    assert_eq!(expect_going_away(&mut ws_r1).await, "replica degraded");
    // Clients on the holder and the healthy replica stay.
    for ws in by_server.values_mut() {
        let _ = echo(ws).await;
    }

    // New upgrades never land on r1 while it is unhealthy.
    let mut extra = Vec::new();
    for _ in 0..4 {
        let (ws, server) = connect(router.port()).await;
        assert_ne!(server, "r1", "no new upgrades to a NATS-unhealthy replica");
        extra.push(ws);
    }
    assert_eq!(handle.connections_by_instance().get("r1"), None);

    // Recovery: r1 is a spread target again (fewest connections).
    set_nats(&db.pool, &reg_r1, true).await;
    wait_observed(&handle, "r1", false).await;
    let (ws_back, server) = connect(router.port()).await;
    assert_eq!(server, "r1", "recovered replica takes new clients again");
    extra.push(ws_back);

    for mut ws in extra.into_iter().chain(by_server.into_values()) {
        let _ = ws.close(None).await;
    }
    router.stop().await;
    for s in [h, r1, r2] {
        s.stop().await;
    }
    db.drop_schema().await;
}

#[tokio::test]
async fn global_nats_loss_falls_back_to_holder_sticky_without_blackholing() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let h = MockServer::start("h", &bundle, false).await;
    let r1 = MockServer::start("r1", &bundle, false).await;
    let (_store, _lease) = claim_tenant(&db.pool, "alpha", "h").await;
    let reg_h = register(&db.pool, "h", &h.addr, LONG_TTL, true).await;
    let reg_r1 = register(&db.pool, "r1", &r1.addr, LONG_TTL, true).await;

    let router = Router::start(
        db.pool.clone(),
        keyring(),
        spread_config(&bundle, FAST_GRACE),
    )
    .await
    .expect("start router");
    let handle = router.handle();

    let (mut ws_a, a) = connect(router.port()).await;
    let (mut ws_b, b) = connect(router.port()).await;
    let (mut ws_h, mut ws_r1) = match (a.as_str(), b.as_str()) {
        ("h", "r1") => (ws_a, ws_b),
        ("r1", "h") => {
            std::mem::swap(&mut ws_a, &mut ws_b);
            (ws_a, ws_b)
        }
        other => panic!("expected one client per process, got {other:?}"),
    };

    // Every process loses NATS.
    set_nats(&db.pool, &reg_h, false).await;
    set_nats(&db.pool, &reg_r1, false).await;
    assert!(
        !other_nats_healthy_process_exists(&db.pool, "h", ROUTER_PROTOCOL_VERSION)
            .await
            .unwrap(),
        "no other healthy process: the holder's /ready stays 200"
    );

    // Non-holder connections drain after the grace; the holder's stays.
    assert_eq!(expect_going_away(&mut ws_r1).await, "replica degraded");
    assert_eq!(echo(&mut ws_h).await, "h");

    // New upgrades all land on the holder: never 503, never the replica.
    let mut on_holder = Vec::new();
    for _ in 0..3 {
        let (ws, server) = connect(router.port()).await;
        assert_eq!(server, "h", "holder-sticky fallback during a NATS outage");
        on_holder.push(ws);
    }

    // Recovery: spreading resumes for new clients, nobody is disconnected.
    set_nats(&db.pool, &reg_h, true).await;
    set_nats(&db.pool, &reg_r1, true).await;
    wait_observed(&handle, "h", false).await;
    wait_observed(&handle, "r1", false).await;
    let (ws_new, server) = connect(router.port()).await;
    assert_eq!(server, "r1", "spreading resumes on recovery");
    assert_eq!(echo(&mut ws_h).await, "h");
    for ws in &mut on_holder {
        assert_eq!(echo(ws).await, "h", "recovery forces no disconnect");
    }

    for mut ws in on_holder.into_iter().chain([ws_h, ws_new]) {
        let _ = ws.close(None).await;
    }
    router.stop().await;
    h.stop().await;
    r1.stop().await;
    db.drop_schema().await;
}

/// Coordinator condition 2: a holder that lost NATS is never made
/// ineligible; its tenant falls back to holder-sticky.
#[tokio::test]
async fn holder_nats_loss_keeps_holder_eligible_and_drains_replicas() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let h = MockServer::start("h", &bundle, false).await;
    let r1 = MockServer::start("r1", &bundle, false).await;
    let (_store, _lease) = claim_tenant(&db.pool, "alpha", "h").await;
    let reg_h = register(&db.pool, "h", &h.addr, LONG_TTL, true).await;
    register(&db.pool, "r1", &r1.addr, LONG_TTL, true).await;

    let router = Router::start(
        db.pool.clone(),
        keyring(),
        spread_config(&bundle, FAST_GRACE),
    )
    .await
    .expect("start router");

    let (ws_a, a) = connect(router.port()).await;
    let (ws_b, b) = connect(router.port()).await;
    let (mut ws_h, mut ws_r1) = if a == "h" { (ws_a, ws_b) } else { (ws_b, ws_a) };
    assert_eq!(tally(&[a, b]).len(), 2);

    set_nats(&db.pool, &reg_h, false).await;
    assert_eq!(expect_going_away(&mut ws_r1).await, "replica degraded");
    let mut more = Vec::new();
    for _ in 0..3 {
        let (ws, server) = connect(router.port()).await;
        assert_eq!(server, "h", "the holder stays eligible while it lacks NATS");
        more.push(ws);
    }
    assert_eq!(echo(&mut ws_h).await, "h");

    for mut ws in more.into_iter().chain([ws_h]) {
        let _ = ws.close(None).await;
    }
    router.stop().await;
    h.stop().await;
    r1.stop().await;
    db.drop_schema().await;
}

/// Condition A: never spread to a process that cannot forward, even when it
/// has the fewest connections, nor to one registered by older code (column
/// default); holder-sticky routing never reads the column.
#[tokio::test]
async fn spread_mode_never_selects_a_replica_that_cannot_forward() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let h = MockServer::start("h", &bundle, false).await;
    let r_off = MockServer::start("r-off", &bundle, false).await;
    let r_old = MockServer::start("r-old", &bundle, false).await;
    let (_store, _lease) = claim_tenant(&db.pool, "alpha", "h").await;
    // The holder itself does not forward: it never needs to.
    register(&db.pool, "h", &h.addr, LONG_TTL, false).await;
    register(&db.pool, "r-off", &r_off.addr, LONG_TTL, false).await;
    // Older code: plain register_server_process leaves the column default.
    register_server_process(
        &db.pool,
        "r-old",
        &r_old.addr,
        ROUTER_PROTOCOL_VERSION,
        "c0",
        LONG_TTL,
    )
    .await
    .unwrap();

    let router = Router::start(
        db.pool.clone(),
        keyring(),
        spread_config(&bundle, FAST_GRACE),
    )
    .await
    .expect("start router");
    let mut clients = Vec::new();
    for _ in 0..4 {
        let (ws, server) = connect(router.port()).await;
        assert_eq!(server, "h", "only the holder takes clients");
        clients.push(ws);
    }
    for mut ws in clients {
        let _ = ws.close(None).await;
    }
    router.stop().await;

    // Holder-sticky mode routes to a holder whose row says forwarding=false.
    let mut sticky = spread_config(&bundle, FAST_GRACE);
    sticky.mode = RouterMode::HolderSticky;
    let router = Router::start(db.pool.clone(), keyring(), sticky)
        .await
        .expect("start sticky router");
    let (mut ws, server) = connect(router.port()).await;
    assert_eq!(server, "h");
    let _ = ws.close(None).await;
    router.stop().await;

    for s in [h, r_off, r_old] {
        s.stop().await;
    }
    db.drop_schema().await;
}

/// Condition B: a NATS blip shorter than the grace closes nothing (new
/// upgrades skip the process meanwhile).
#[tokio::test]
async fn nats_blip_shorter_than_grace_closes_nothing() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let h = MockServer::start("h", &bundle, false).await;
    let r1 = MockServer::start("r1", &bundle, false).await;
    let (_store, _lease) = claim_tenant(&db.pool, "alpha", "h").await;
    let reg_h = register(&db.pool, "h", &h.addr, LONG_TTL, true).await;
    let reg_r1 = register(&db.pool, "r1", &r1.addr, LONG_TTL, true).await;

    let router = Router::start(
        db.pool.clone(),
        keyring(),
        spread_config(&bundle, SLOW_GRACE),
    )
    .await
    .expect("start router");
    let handle = router.handle();
    let (mut ws_a, a) = connect(router.port()).await;
    let (mut ws_b, b) = connect(router.port()).await;
    assert_eq!(tally(&[a.clone(), b.clone()]).len(), 2);

    // Blip on the replica, then on every process, each seen by the router.
    set_nats(&db.pool, &reg_r1, false).await;
    wait_observed(&handle, "r1", true).await;
    let (mut ws_c, c) = connect(router.port()).await;
    assert_eq!(c, "h", "new upgrades skip the unhealthy replica at once");
    set_nats(&db.pool, &reg_h, false).await;
    wait_observed(&handle, "h", true).await;
    set_nats(&db.pool, &reg_h, true).await;
    set_nats(&db.pool, &reg_r1, true).await;
    wait_observed(&handle, "h", false).await;
    wait_observed(&handle, "r1", false).await;

    // Every client is still connected to the same process.
    assert_eq!(echo(&mut ws_a).await, a);
    assert_eq!(echo(&mut ws_b).await, b);
    assert_eq!(echo(&mut ws_c).await, "h");
    assert_eq!(handle.active_connections(), 3);

    for mut ws in [ws_a, ws_b, ws_c] {
        let _ = ws.close(None).await;
    }
    router.stop().await;
    h.stop().await;
    r1.stop().await;
    db.drop_schema().await;
}

/// Condition D: a dead or expired process is never selected, and a crashed
/// process's stale `nats_healthy = true` row is excluded by its expiry. A
/// `421` or a failed dial retries the next candidate.
#[tokio::test]
async fn spread_mode_never_selects_an_expired_or_dead_process() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let h = MockServer::start("h", &bundle, false).await;
    let crashed = MockServer::start("crashed", &bundle, false).await;
    let misdirected = MockServer::start("misdirected", &bundle, true).await;
    // A dead process: its row is live but nothing listens at its address.
    let dead_addr = {
        let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        l.local_addr().unwrap().to_string()
    };
    let (_store, _lease) = claim_tenant(&db.pool, "alpha", "h").await;
    register(&db.pool, "h", &h.addr, LONG_TTL, true).await;
    register(&db.pool, "crashed", &crashed.addr, LONG_TTL, true).await;

    let router = Router::start(
        db.pool.clone(),
        keyring(),
        spread_config(&bundle, FAST_GRACE),
    )
    .await
    .expect("start router");
    let handle = router.handle();

    // While its row is live, the crashed process takes a client.
    let (ws_a, a) = connect(router.port()).await;
    let (ws_b, b) = connect(router.port()).await;
    let mut ws_crashed = if a == "crashed" {
        drop(ws_b);
        ws_a
    } else {
        assert_eq!(b, "crashed", "least-connections uses both processes");
        drop(ws_a);
        ws_b
    };
    // It crashes: its heartbeat stops, so its row expires on the database
    // clock while still saying nats_healthy = true. The router closes the
    // connection and never picks it again.
    sqlx::query(
        "UPDATE server_process SET expires_at = clock_timestamp() \
         WHERE instance_id = 'crashed' AND nats_healthy",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        expect_going_away(&mut ws_crashed).await,
        "server process gone"
    );
    wait_unlisted(&handle, "crashed").await;

    let mut clients = Vec::new();
    for _ in 0..3 {
        let (ws, server) = connect(router.port()).await;
        assert_eq!(server, "h", "an expired process is never selected");
        clients.push(ws);
    }

    // A dead process (live row, nothing listening), then a misdirected one
    // (421): the refusal retries the next candidate once and is cached, so
    // every upgrade lands on the holder.
    for (id, addr) in [
        ("dead", dead_addr.as_str()),
        ("misdirected", misdirected.addr.as_str()),
    ] {
        let reg = register(&db.pool, id, addr, LONG_TTL, true).await;
        wait_observed(&handle, id, false).await;
        for _ in 0..3 {
            let (ws, server) = connect(router.port()).await;
            assert_eq!(server, "h", "{id} process is skipped");
            clients.push(ws);
        }
        assert!(deregister_server_process(&db.pool, &reg).await.unwrap());
        wait_unlisted(&handle, id).await;
    }

    for mut ws in clients {
        let _ = ws.close(None).await;
    }
    router.stop().await;
    for s in [h, crashed, misdirected] {
        s.stop().await;
    }
    db.drop_schema().await;
}

/// Only `/ws` upgrades are spread. `/invite` (a replica answers it with
/// -32003, owner required) and `/tunnel` go to the tenant holder exactly as
/// in holder-sticky mode, even when a forwarding replica has fewer
/// connections, and close when the holder changes.
#[tokio::test]
async fn spread_mode_sends_invite_and_tunnel_to_the_holder() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let h = MockServer::start("h", &bundle, false).await;
    let r = MockServer::start("r", &bundle, false).await;
    let (store_h, lease_h) = claim_tenant(&db.pool, "alpha", "h").await;
    register(&db.pool, "h", &h.addr, LONG_TTL, true).await;
    register(&db.pool, "r", &r.addr, LONG_TTL, true).await;
    let router = Router::start(
        db.pool.clone(),
        keyring(),
        spread_config(&bundle, FAST_GRACE),
    )
    .await
    .expect("start router");
    let handle = router.handle();

    // Leave the holder with one /ws client and the replica with none, so
    // least-connections alone would pick the replica.
    let mut on_holder = None;
    while on_holder.is_none() {
        let (mut ws, server) = connect(router.port()).await;
        if server == "h" {
            on_holder = Some(ws);
        } else {
            let _ = ws.close(None).await;
        }
    }
    let mut ws_h = on_holder.unwrap();
    tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
        while handle.connections_by_instance() != HashMap::from([("h".to_owned(), 1)]) {
            // timing-guard: poll interval while closed replica connections unregister
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("only the holder's /ws client stays registered");

    let mut holder_bound = Vec::new();
    for path in ["/invite", "/tunnel", "/invite", "/tunnel"] {
        let (ws, server) = connect_path(router.port(), path).await;
        assert_eq!(server, "h", "{path} goes to the tenant holder");
        holder_bound.push(ws);
    }
    // /ws still spreads: the replica has the fewest connections.
    let (mut ws_r, server) = connect(router.port()).await;
    assert_eq!(server, "r", "/ws still spreads to the least-loaded process");

    // Hand-off h -> r: the holder-bound connections close as in
    // holder-sticky mode; the spread /ws connections stay open.
    store_h.tenant_fence().expect("fence").fire("handoff");
    assert!(store_h.release_tenant_lease(lease_h.epoch).await.unwrap());
    let (_store_r, _lease_r) = claim_tenant(&db.pool, "alpha", "r").await;
    for ws in &mut holder_bound {
        assert_eq!(expect_going_away(ws).await, "tenant holder changed");
    }
    assert_eq!(
        echo(&mut ws_h).await,
        "h",
        "spread /ws on the old holder stays open"
    );
    assert_eq!(
        echo(&mut ws_r).await,
        "r",
        "spread /ws on the new holder stays open"
    );
    let (ws, server) = connect_path(router.port(), "/invite").await;
    assert_eq!(server, "r", "/invite follows the new holder");

    for mut ws in [ws, ws_h, ws_r] {
        let _ = ws.close(None).await;
    }
    router.stop().await;
    for s in [h, r] {
        s.stop().await;
    }
    db.drop_schema().await;
}

/// When the cached holder refuses a spread upgrade (here: it is gone after
/// a hand-off, and no process forwards), the router looks the holder up
/// again and dials the new one, as holder-sticky mode does, instead of
/// answering 503.
#[tokio::test]
async fn spread_mode_retries_the_new_holder_when_the_cached_holder_fails() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let a = MockServer::start("a", &bundle, false).await;
    let b = MockServer::start("b", &bundle, false).await;
    let (store_a, lease_a) = claim_tenant(&db.pool, "alpha", "a").await;
    // Nothing forwards, so the holder is the only candidate.
    register(&db.pool, "a", &a.addr, LONG_TTL, false).await;
    register(&db.pool, "b", &b.addr, LONG_TTL, false).await;
    let mut cfg = spread_config(&bundle, FAST_GRACE);
    // The route cache keeps naming `a` after the hand-off.
    cfg.route_cache_ttl = Duration::from_secs(600);
    let router = Router::start(db.pool.clone(), keyring(), cfg)
        .await
        .expect("start router");
    let handle = router.handle();

    let (mut ws, server) = connect(router.port()).await;
    assert_eq!(server, "a");
    let _ = ws.close(None).await;
    // With no live connection the poll loop never refreshes `alpha`'s route.
    tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
        while !handle.connections_by_instance().is_empty() {
            // timing-guard: poll interval while the closed connection unregisters
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the first client unregisters");

    store_a.tenant_fence().expect("fence").fire("handoff");
    assert!(store_a.release_tenant_lease(lease_a.epoch).await.unwrap());
    let (_store_b, _lease_b) = claim_tenant(&db.pool, "alpha", "b").await;
    a.stop().await;

    let (mut ws, server) = connect(router.port()).await;
    assert_eq!(server, "b", "the upgrade follows the new holder");
    let _ = ws.close(None).await;

    router.stop().await;
    b.stop().await;
    db.drop_schema().await;
}
