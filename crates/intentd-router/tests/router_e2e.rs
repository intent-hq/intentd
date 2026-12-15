//! End-to-end integration tests for `intentd-router` (R3).
//!
//! Requires `INTENT_STORE_TEST_PG_URL` (skipped unless `INTENT_STORE_REQUIRE_PG=1`).
//! Covers all 6 R3 requirements:
//! 1. `<tenant>.<domain>` routes to the tenant's live holder over mTLS with
//!    `X-Intent-Tenant`, `X-Forwarded-For`, and `X-Intent-Router-Protocol: 1`
//!    (and strips client-spoofed values).
//! 2. Unknown tenant -> 404 (no `tenant_tls_cert` created); SNI/Host mismatch
//!    -> 421; `/node/*` -> 404; no holder -> 503 with `Retry-After: 1`.
//! 3. Holder change (clean hand-off and expired lease) closes proxied sockets
//!    with WebSocket `1001 Going Away` ("tenant holder changed") and routes
//!    the next connection to the new holder; stale/expired/replaced process
//!    rows are never used.
//! 4. Per-tenant SNI certificate from `tenant_tls_cert` (encrypted with
//!    `SecretKeyring`); concurrent cert creation across two routers converges
//!    on one certificate; fingerprint stays stable across holder changes.
//! 5. Startup compatibility check (`check_schema` + `router_protocol_version`)
//!    fails loudly on mismatch.
//! 6. `/health` and `/ready` endpoints; NATS loss does not fail `/ready`.

#![cfg(feature = "postgres")]

use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_store::postgres::{
    deregister_server_process, get_tenant_tls_cert_fingerprint, migrate, register_server_process,
    PgPool, PostgresOptions, SecretKeyring, TenantId, TenantLease,
};
use intent_store::{OrchestratorOnly, Store};
use intent_transport::http_head::{parse_upgrade_head, read_request_head, reject};
use intent_transport::{
    build_mtls_server_tls_config, fingerprint_from_der, ROUTER_PROTOCOL_VERSION,
};
use intentd_router::{
    check_startup_compatibility, InternalHopTls, NatsHealth, Router, RouterConfig,
};
use intentd_test_support::test_timeout;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use sqlx::postgres::PgPoolOptions;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Barrier;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_tungstenite::tungstenite::http;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::Message;

const KEY_A: [u8; 32] = [0x42; 32];
const LONG_TTL: Duration = Duration::from_secs(600);
const SHORT_TTL: Duration = Duration::from_millis(450);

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
    async fn new(run_migrate: bool) -> Option<Self> {
        let url = test_pg_url()?;
        let admin = PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect admin pg");
        let schema = format!("r3_{}", uuid::Uuid::new_v4().simple());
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

        if run_migrate {
            migrate(&pool).await.expect("migrate schema");
        }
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

fn tid(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
}

async fn claim_tenant(
    pool: &PgPool,
    tenant: &str,
    instance: &str,
    ttl: Duration,
) -> (Store, TenantLease) {
    Store::open_postgres_owned(
        pool.clone(),
        tid(tenant),
        PostgresOptions::default(),
        instance,
        ttl,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim tenant")
}

/// Self-signed cluster CA + leaf certs for router (client) and server (server)
/// to test real mTLS on the internal hop.
struct MtlsBundle {
    ca: String,
    server_cert: String,
    server_key: String,
    client_cert: String,
    client_key: String,
}

fn generate_mtls_bundle() -> MtlsBundle {
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "Intent Cluster CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);

    let mut srv_params =
        CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()]).unwrap();
    srv_params
        .distinguished_name
        .push(DnType::CommonName, "intentd-server");
    let srv_key = KeyPair::generate().unwrap();
    let srv_cert = srv_params.signed_by(&srv_key, &issuer).unwrap();

    let mut cli_params = CertificateParams::new(vec!["intentd-router".to_owned()]).unwrap();
    cli_params
        .distinguished_name
        .push(DnType::CommonName, "intentd-router");
    let cli_key = KeyPair::generate().unwrap();
    let cli_cert = cli_params.signed_by(&cli_key, &issuer).unwrap();

    MtlsBundle {
        ca: ca_cert.pem(),
        server_cert: srv_cert.pem(),
        server_key: srv_key.serialize_pem(),
        client_cert: cli_cert.pem(),
        client_key: cli_key.serialize_pem(),
    }
}

/// Captured metadata from one connection arriving at a mock mTLS holder.
#[derive(Debug, Clone)]
struct CapturedHop {
    target: String,
    tenant_header: Option<String>,
    forwarded_for: Option<String>,
    router_protocol: Option<String>,
}

/// Minimal mTLS upstream server mimicking `intentd-server`'s internal hop:
/// verifies client mTLS cert, checks `X-Intent-Router-Protocol`, records
/// `X-Intent-Tenant` and `X-Forwarded-For`, upgrades WebSocket, and echoes
/// messages prefixed with `"{server_id}:"`.
struct MockMtlsHolder {
    addr: String,
    captured: Arc<Mutex<Vec<CapturedHop>>>,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockMtlsHolder {
    async fn start(server_id: &'static str, bundle: &MtlsBundle) -> Self {
        let tls_cfg =
            build_mtls_server_tls_config(&bundle.server_cert, &bundle.server_key, &bundle.ca)
                .expect("build mTLS server config");
        let acceptor = TlsAcceptor::from(tls_cfg);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let cap_clone = captured.clone();
        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();

        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accepted = listener.accept() => {
                        let Ok((tcp, _)) = accepted else { break };
                        let acceptor = acceptor.clone();
                        let cap = cap_clone.clone();
                        tokio::spawn(async move {
                            let Ok(mut tls) = acceptor.accept(tcp).await else { return };
                            let Ok(raw) = read_request_head(&mut tls).await else { return };
                            let Some(head) = parse_upgrade_head(&raw) else {
                                let _ = reject(&mut tls, 400, "Bad Request").await;
                                return;
                            };
                            if head.router_protocol.as_deref() != Some("1") {
                                let _ = reject(&mut tls, 426, "Upgrade Required").await;
                                return;
                            }
                            cap.lock().unwrap().push(CapturedHop {
                                target: head.target.clone(),
                                tenant_header: head.intent_tenant.clone(),
                                forwarded_for: head.forwarded_for.clone(),
                                router_protocol: head.router_protocol.clone(),
                            });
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
                                    Message::Binary(bin) => {
                                        let mut out = format!("{server_id}:").into_bytes();
                                        out.extend_from_slice(&bin);
                                        if ws.send(Message::Binary(out.into())).await.is_err() {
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
        });

        Self {
            addr,
            captured,
            shutdown_tx: Some(tx),
            task,
        }
    }

    fn captured(&self) -> Vec<CapturedHop> {
        self.captured.lock().unwrap().clone()
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.task.await;
    }
}

/// Custom verifier that accepts self-signed certs (matching `cloudlands-fe`'s
/// `rejectUnauthorized: false` + fingerprint pinning) and records the peer's
/// SHA-256 fingerprint.
#[derive(Debug)]
struct FingerprintCapturingVerifier {
    seen: Arc<Mutex<Option<String>>>,
}

impl ServerCertVerifier for FingerprintCapturingVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        *self.seen.lock().unwrap() = Some(fingerprint_from_der(end_entity.as_ref()));
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

async fn connect_tls_client(
    port: u16,
    sni: &str,
) -> (tokio_rustls::client::TlsStream<TcpStream>, String) {
    let seen = Arc::new(Mutex::new(None));
    let verifier = Arc::new(FingerprintCapturingVerifier { seen: seen.clone() });
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .dangerous()
    .with_custom_certificate_verifier(verifier)
    .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(cfg));
    let tcp = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .expect("connect router tcp");
    let server_name = ServerName::try_from(sni.to_owned()).unwrap();
    let tls = connector
        .connect(server_name, tcp)
        .await
        .expect("router TLS handshake");
    let fp = seen.lock().unwrap().clone().expect("fingerprint captured");
    (tls, fp)
}

async fn send_raw_http_over_tls(port: u16, sni: &str, request: &str) -> (String, String) {
    let (mut tls, fp) = connect_tls_client(port, sni).await;
    tls.write_all(request.as_bytes()).await.unwrap();
    tls.flush().await.unwrap();
    let mut buf = Vec::new();
    let _ = tls.read_to_end(&mut buf).await;
    (String::from_utf8_lossy(&buf).into_owned(), fp)
}

fn router_config_mtls(bundle: &MtlsBundle, domain: &str) -> RouterConfig {
    let mut cfg = RouterConfig::new(InternalHopTls::Mtls {
        client_cert_pem: bundle.client_cert.clone(),
        client_key_pem: bundle.client_key.clone(),
        server_ca_pem: bundle.ca.clone(),
        server_name: Some("localhost".to_owned()),
    });
    cfg.bind_addresses = vec![IpAddr::V4(Ipv4Addr::LOCALHOST)];
    cfg.port = 0;
    cfg.public_domain = Some(domain.to_owned());
    cfg.holder_poll_interval = Duration::from_millis(100);
    cfg.route_cache_ttl = Duration::from_millis(150);
    cfg
}

#[tokio::test]
async fn req1_tenant_routes_to_holder_over_mtls_with_authoritative_headers() {
    let Some(db) = TestDb::new(true).await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let holder = MockMtlsHolder::start("srv-alpha", &bundle).await;

    let (_store, _lease) = claim_tenant(&db.pool, "alpha", "srv-alpha", LONG_TTL).await;
    let reg = register_server_process(
        &db.pool,
        "srv-alpha",
        &holder.addr,
        ROUTER_PROTOCOL_VERSION,
        "commit-1",
        LONG_TTL,
    )
    .await
    .unwrap();

    let router = Router::start(
        db.pool.clone(),
        keyring(),
        router_config_mtls(&bundle, "intent.test"),
    )
    .await
    .expect("start router");

    // Connect to alpha.intent.test over WSS, attempting to spoof X-Intent-Tenant and X-Forwarded-For.
    let (tls, _fp) = connect_tls_client(router.port(), "alpha.intent.test").await;
    let req = http::Request::builder()
        .uri("wss://alpha.intent.test/tunnel?workspaceId=ws-42")
        .header("Host", "alpha.intent.test")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header(
            "Sec-WebSocket-Key",
            tokio_tungstenite::tungstenite::handshake::client::generate_key(),
        )
        .header("X-Intent-Tenant", "spoofed-tenant")
        .header("X-Forwarded-For", "198.51.100.99")
        .body(())
        .unwrap();
    let (mut ws, _resp) = tokio_tungstenite::client_async(req, tls)
        .await
        .expect("WS upgrade through router");

    ws.send(Message::Binary(b"mux-frame".to_vec().into()))
        .await
        .unwrap();
    let reply = ws.next().await.unwrap().unwrap();
    assert_eq!(
        reply,
        Message::Binary(b"srv-alpha:mux-frame".to_vec().into())
    );
    let _ = ws.close(None).await;

    let hops = holder.captured();
    assert_eq!(hops.len(), 1);
    assert_eq!(hops[0].target, "/tunnel?workspaceId=ws-42");
    assert_eq!(
        hops[0].tenant_header.as_deref(),
        Some("alpha"),
        "router must overwrite any client-spoofed X-Intent-Tenant"
    );
    assert_eq!(
        hops[0].forwarded_for.as_deref(),
        Some("127.0.0.1"),
        "router must set X-Forwarded-For to the real peer IP, not client-spoofed header"
    );
    assert_eq!(hops[0].router_protocol.as_deref(), Some("1"));

    let _ = deregister_server_process(&db.pool, &reg).await;
    router.stop().await;
    holder.stop().await;
    db.drop_schema().await;
}

#[tokio::test]
async fn req2_unknown_tenant_node_paths_sni_mismatch_and_no_holder() {
    let Some(db) = TestDb::new(true).await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    // Provision tenant "orphan" (known in Postgres, but no live holder).
    let (store, lease) = claim_tenant(&db.pool, "orphan", "srv-gone", LONG_TTL).await;
    drop(store);
    drop(lease);

    let router = Router::start(
        db.pool.clone(),
        keyring(),
        router_config_mtls(&bundle, "intent.test"),
    )
    .await
    .expect("start router");

    // 1. Unknown tenant -> 404 Not Found, and no tenant_tls_cert row created.
    let (resp, _) = send_raw_http_over_tls(
        router.port(),
        "ghost.intent.test",
        "GET /ws HTTP/1.1\r\nHost: ghost.intent.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
    )
    .await;
    assert!(
        resp.starts_with("HTTP/1.1 404 Not Found"),
        "unknown tenant must return 404, got: {resp}"
    );
    assert!(
        get_tenant_tls_cert_fingerprint(&db.pool, &tid("ghost"))
            .await
            .unwrap()
            .is_none(),
        "unknown tenant must not create a tenant_tls_cert row"
    );

    // 2. SNI vs Host mismatch -> 421 Misdirected Request.
    let (resp, _) = send_raw_http_over_tls(
        router.port(),
        "orphan.intent.test",
        "GET /ws HTTP/1.1\r\nHost: other.intent.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
    )
    .await;
    assert!(
        resp.starts_with("HTTP/1.1 421 Misdirected Request"),
        "SNI/Host mismatch must return 421, got: {resp}"
    );

    // 3. /node/* paths -> 404 Not Found.
    for path in ["/node/link", "/node/git", "/node/claim", "/unknown"] {
        let (resp, _) = send_raw_http_over_tls(
            router.port(),
            "orphan.intent.test",
            &format!("GET {path} HTTP/1.1\r\nHost: orphan.intent.test\r\n\r\n"),
        )
        .await;
        assert!(
            resp.starts_with("HTTP/1.1 404 Not Found"),
            "{path} must return 404, got: {resp}"
        );
    }

    // 4. Known tenant with no live holder -> 503 Service Unavailable + Retry-After: 1.
    let (resp, _) = send_raw_http_over_tls(
        router.port(),
        "orphan.intent.test",
        "GET /ws HTTP/1.1\r\nHost: orphan.intent.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
    )
    .await;
    assert!(
        resp.starts_with("HTTP/1.1 503 Service Unavailable"),
        "no holder must return 503, got: {resp}"
    );
    assert!(
        resp.contains("Retry-After: 1\r\n"),
        "503 must include Retry-After: 1, got: {resp}"
    );

    router.stop().await;
    db.drop_schema().await;
}

#[tokio::test]
async fn req3_holder_handoff_and_expired_lease_close_with_1001_and_reroute() {
    let Some(db) = TestDb::new(true).await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let holder1 = MockMtlsHolder::start("srv-1", &bundle).await;
    let holder2 = MockMtlsHolder::start("srv-2", &bundle).await;

    let (store1, lease1) = claim_tenant(&db.pool, "alpha", "srv-1", LONG_TTL).await;
    let reg1 = register_server_process(
        &db.pool,
        "srv-1",
        &holder1.addr,
        ROUTER_PROTOCOL_VERSION,
        "c1",
        LONG_TTL,
    )
    .await
    .unwrap();

    let router = Router::start(
        db.pool.clone(),
        keyring(),
        router_config_mtls(&bundle, "intent.test"),
    )
    .await
    .expect("start router");

    // Connect client to alpha -> lands on srv-1.
    let (tls1, fp1) = connect_tls_client(router.port(), "alpha.intent.test").await;
    let (mut ws1, _) = tokio_tungstenite::client_async("wss://alpha.intent.test/ws", tls1)
        .await
        .expect("connect to srv-1");
    ws1.send(Message::Text("hello".into())).await.unwrap();
    assert_eq!(
        ws1.next().await.unwrap().unwrap(),
        Message::Text("srv-1:hello".into())
    );

    // Clean hand-off: srv-1 deregisters and releases lease; srv-2 claims and registers.
    let _ = deregister_server_process(&db.pool, &reg1).await;
    store1.tenant_fence().expect("fence").fire("handoff");
    assert!(store1.release_tenant_lease(lease1.epoch).await.unwrap());
    let (_store2, _lease2) = claim_tenant(&db.pool, "alpha", "srv-2", SHORT_TTL).await;
    let _reg2 = register_server_process(
        &db.pool,
        "srv-2",
        &holder2.addr,
        ROUTER_PROTOCOL_VERSION,
        "c2",
        SHORT_TTL,
    )
    .await
    .unwrap();

    // Existing proxied connection MUST be closed with 1001 Going Away.
    let close_msg = tokio::time::timeout(test_timeout(Duration::from_secs(5)), ws1.next())
        .await
        .expect("router must close old connection promptly")
        .expect("close frame")
        .expect("valid close message");
    match close_msg {
        Message::Close(Some(frame)) => {
            assert_eq!(frame.code, CloseCode::Away);
            assert_eq!(frame.reason.as_str(), "tenant holder changed");
        }
        other => panic!("expected Close(1001), got {other:?}"),
    }

    // Next connection lands on srv-2 AND presents the exact same certificate fingerprint!
    let (tls2, fp2) = connect_tls_client(router.port(), "alpha.intent.test").await;
    assert_eq!(
        fp1, fp2,
        "tenant TLS certificate fingerprint must stay stable across holder hand-off"
    );
    let (mut ws2, _) = tokio_tungstenite::client_async("wss://alpha.intent.test/ws", tls2)
        .await
        .expect("connect to srv-2");
    ws2.send(Message::Text("after-handoff".into()))
        .await
        .unwrap();
    assert_eq!(
        ws2.next().await.unwrap().unwrap(),
        Message::Text("srv-2:after-handoff".into())
    );

    // Expired lease + expired server_process (no clean release, simulating crash):
    // wait for SHORT_TTL to elapse without renewing -> router must close ws2 with 1001
    // and refuse new connections with 503 Retry-After: 1 (never using expired rows).
    let close_msg2 = tokio::time::timeout(test_timeout(Duration::from_secs(5)), ws2.next())
        .await
        .expect("router must close connection after lease/process expiry")
        .expect("close frame")
        .expect("valid close message");
    match close_msg2 {
        Message::Close(Some(frame)) => {
            assert_eq!(frame.code, CloseCode::Away);
        }
        other => panic!("expected Close(1001) on expiry, got {other:?}"),
    }

    let (resp, _) = send_raw_http_over_tls(
        router.port(),
        "alpha.intent.test",
        "GET /ws HTTP/1.1\r\nHost: alpha.intent.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
    )
    .await;
    assert!(
        resp.starts_with("HTTP/1.1 503 Service Unavailable") && resp.contains("Retry-After: 1\r\n"),
        "expired holder must return 503 Retry-After: 1, got: {resp}"
    );

    router.stop().await;
    holder1.stop().await;
    holder2.stop().await;
    db.drop_schema().await;
}

#[tokio::test]
async fn req4_per_tenant_sni_certs_distinct_and_concurrent_routers_converge() {
    let Some(db) = TestDb::new(true).await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let (_s1, _l1) = claim_tenant(&db.pool, "alpha", "srv-a", LONG_TTL).await;
    let (_s2, _l2) = claim_tenant(&db.pool, "beta", "srv-b", LONG_TTL).await;
    let (_s3, _l3) = claim_tenant(&db.pool, "gamma", "srv-c", LONG_TTL).await;

    let router_a = Router::start(
        db.pool.clone(),
        keyring(),
        router_config_mtls(&bundle, "intent.test"),
    )
    .await
    .expect("start router A");
    let router_b = Router::start(
        db.pool.clone(),
        keyring(),
        router_config_mtls(&bundle, "intent.test"),
    )
    .await
    .expect("start router B");

    // Distinct tenants get distinct per-tenant SNI fingerprints matching Postgres.
    let (_, fp_alpha) = connect_tls_client(router_a.port(), "alpha.intent.test").await;
    let (_, fp_beta) = connect_tls_client(router_a.port(), "beta.intent.test").await;
    assert_ne!(
        fp_alpha, fp_beta,
        "alpha and beta must present distinct per-tenant TLS fingerprints"
    );
    assert_eq!(
        get_tenant_tls_cert_fingerprint(&db.pool, &tid("alpha"))
            .await
            .unwrap()
            .as_deref(),
        Some(fp_alpha.as_str())
    );
    assert_eq!(
        get_tenant_tls_cert_fingerprint(&db.pool, &tid("beta"))
            .await
            .unwrap()
            .as_deref(),
        Some(fp_beta.as_str())
    );

    // Concurrent race across two routers for brand-new tenant "gamma":
    // both routers race to create the cert on first TLS handshake and MUST
    // present the exact same certificate and SHA-256 fingerprint.
    let barrier = Arc::new(Barrier::new(2));
    let port_a = router_a.port();
    let port_b = router_b.port();
    let b1 = barrier.clone();
    let b2 = barrier.clone();
    let h1 = tokio::spawn(async move {
        b1.wait().await;
        connect_tls_client(port_a, "gamma.intent.test").await.1
    });
    let h2 = tokio::spawn(async move {
        b2.wait().await;
        connect_tls_client(port_b, "gamma.intent.test").await.1
    });
    let fp_gamma_a = h1.await.unwrap();
    let fp_gamma_b = h2.await.unwrap();
    assert_eq!(
        fp_gamma_a, fp_gamma_b,
        "two routers racing to create gamma's cert must converge on one fingerprint"
    );
    let stored_fp = get_tenant_tls_cert_fingerprint(&db.pool, &tid("gamma"))
        .await
        .unwrap()
        .expect("gamma cert persisted");
    assert_eq!(fp_gamma_a, stored_fp);

    router_a.stop().await;
    router_b.stop().await;
    db.drop_schema().await;
}

#[tokio::test]
async fn req5_startup_compatibility_check_fails_loudly_on_schema_or_protocol_mismatch() {
    // 1. Unmigrated / mismatched schema fails loudly.
    let Some(empty_db) = TestDb::new(false).await else {
        return;
    };
    let err = check_startup_compatibility(&empty_db.pool, ROUTER_PROTOCOL_VERSION)
        .await
        .expect_err("unmigrated schema must fail startup compatibility check");
    assert!(
        err.to_string().contains("schema") || err.to_string().contains("migration"),
        "unexpected error: {err}"
    );
    empty_db.drop_schema().await;

    // 2. Live server_process row with incompatible router_protocol_version fails Router::start loudly.
    let Some(db) = TestDb::new(true).await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let reg = register_server_process(
        &db.pool,
        "srv-future",
        "127.0.0.1:9999",
        ROUTER_PROTOCOL_VERSION + 1,
        "future-commit",
        LONG_TTL,
    )
    .await
    .unwrap();

    let Err(err) = Router::start(
        db.pool.clone(),
        keyring(),
        router_config_mtls(&bundle, "intent.test"),
    )
    .await
    else {
        panic!("incompatible live server_process must fail Router::start");
    };
    assert!(
        err.to_string().contains("router_protocol_version")
            && err.to_string().contains("srv-future"),
        "error should name router_protocol_version and incompatible instance, got: {err}"
    );

    let _ = deregister_server_process(&db.pool, &reg).await;
    db.drop_schema().await;
}

#[tokio::test]
async fn req6_health_and_ready_endpoints_survive_nats_loss() {
    let Some(db) = TestDb::new(true).await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let router = Router::start(
        db.pool.clone(),
        keyring(),
        router_config_mtls(&bundle, "intent.test"),
    )
    .await
    .expect("start router");
    let handle = router.handle();

    // Baseline: /health 200 OK, /ready 200 OK.
    let (health, _) = send_raw_http_over_tls(
        router.port(),
        "localhost",
        "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert!(health.starts_with("HTTP/1.1 200 OK"), "health: {health}");
    assert!(health.contains("\"db\":\"ok\""), "health: {health}");

    let (ready, _) = send_raw_http_over_tls(
        router.port(),
        "localhost",
        "GET /ready HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert!(ready.starts_with("HTTP/1.1 200 OK"), "ready: {ready}");
    assert!(ready.contains("\"status\":\"ready\""), "ready: {ready}");

    // Simulate NATS loss: /health reports "nats":"disconnected", /ready stays 200 OK!
    handle.set_nats_health(NatsHealth::Disconnected);

    let (health_down, _) = send_raw_http_over_tls(
        router.port(),
        "localhost",
        "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert!(
        health_down.starts_with("HTTP/1.1 200 OK")
            && health_down.contains("\"nats\":\"disconnected\""),
        "health must report nats disconnected: {health_down}"
    );

    let (ready_down, _) = send_raw_http_over_tls(
        router.port(),
        "localhost",
        "GET /ready HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert!(
        ready_down.starts_with("HTTP/1.1 200 OK") && ready_down.contains("\"status\":\"ready\""),
        "NATS loss must NOT fail /ready in Phase 1: {ready_down}"
    );

    router.stop().await;
    db.drop_schema().await;
}

#[tokio::test]
async fn req3_replaced_process_with_same_instance_id_closes_old_addr_and_reroutes() {
    let Some(db) = TestDb::new(true).await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let old_addr_holder = MockMtlsHolder::start("srv-old-addr", &bundle).await;
    let new_addr_holder = MockMtlsHolder::start("srv-new-addr", &bundle).await;

    let (_store, _lease) = claim_tenant(&db.pool, "alpha", "srv-same-id", LONG_TTL).await;
    let _reg_old = register_server_process(
        &db.pool,
        "srv-same-id",
        &old_addr_holder.addr,
        ROUTER_PROTOCOL_VERSION,
        "c1",
        LONG_TTL,
    )
    .await
    .unwrap();

    let router = Router::start(
        db.pool.clone(),
        keyring(),
        router_config_mtls(&bundle, "intent.test"),
    )
    .await
    .expect("start router");

    let (tls1, _) = connect_tls_client(router.port(), "alpha.intent.test").await;
    let (mut ws1, _) = tokio_tungstenite::client_async("wss://alpha.intent.test/ws", tls1)
        .await
        .expect("connect to old addr");
    ws1.send(Message::Text("ping".into())).await.unwrap();
    assert_eq!(
        ws1.next().await.unwrap().unwrap(),
        Message::Text("srv-old-addr:ping".into())
    );

    // Same instance_id re-registers at a new internal_addr (pod restart with stable id).
    let _reg_new = register_server_process(
        &db.pool,
        "srv-same-id",
        &new_addr_holder.addr,
        ROUTER_PROTOCOL_VERSION,
        "c2",
        LONG_TTL,
    )
    .await
    .unwrap();

    // Router must detect the internal_addr change and close ws1 with 1001.
    let close_msg = tokio::time::timeout(test_timeout(Duration::from_secs(5)), ws1.next())
        .await
        .expect("router must close connection when same instance_id changes address")
        .expect("close frame")
        .expect("valid close message");
    match close_msg {
        Message::Close(Some(frame)) => assert_eq!(frame.code, CloseCode::Away),
        other => panic!("expected Close(1001), got {other:?}"),
    }

    // Next connection reaches the new internal_addr, never the stale one.
    let (tls2, _) = connect_tls_client(router.port(), "alpha.intent.test").await;
    let (mut ws2, _) = tokio_tungstenite::client_async("wss://alpha.intent.test/ws", tls2)
        .await
        .expect("connect to new addr");
    ws2.send(Message::Text("ping2".into())).await.unwrap();
    assert_eq!(
        ws2.next().await.unwrap().unwrap(),
        Message::Text("srv-new-addr:ping2".into())
    );

    router.stop().await;
    old_addr_holder.stop().await;
    new_addr_holder.stop().await;
    db.drop_schema().await;
}

#[tokio::test]
async fn router_stop_drains_connections_and_delivers_1001_shutdown_close() {
    let Some(db) = TestDb::new(true).await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let holder = MockMtlsHolder::start("srv-drain", &bundle).await;

    let (_store, _lease) = claim_tenant(&db.pool, "alpha", "srv-drain", LONG_TTL).await;
    let _reg = register_server_process(
        &db.pool,
        "srv-drain",
        &holder.addr,
        ROUTER_PROTOCOL_VERSION,
        "c1",
        LONG_TTL,
    )
    .await
    .unwrap();

    let router = Router::start(
        db.pool.clone(),
        keyring(),
        router_config_mtls(&bundle, "intent.test"),
    )
    .await
    .expect("start router");

    let (tls, _) = connect_tls_client(router.port(), "alpha.intent.test").await;
    let (mut ws, _) = tokio_tungstenite::client_async("wss://alpha.intent.test/ws", tls)
        .await
        .expect("connect to holder");
    ws.send(Message::Text("hi".into())).await.unwrap();
    assert_eq!(
        ws.next().await.unwrap().unwrap(),
        Message::Text("srv-drain:hi".into())
    );

    // Stopping the router must send 1001 ("router shutting down") and drain
    // the connection task before `stop()` returns.
    let stop_fut = router.stop();
    let recv_fut = tokio::time::timeout(test_timeout(Duration::from_secs(5)), ws.next());
    let ((), close_msg) = tokio::join!(stop_fut, recv_fut);
    let close_msg = close_msg
        .expect("client must receive 1001 on router shutdown")
        .expect("close frame")
        .expect("valid close message");
    match close_msg {
        Message::Close(Some(frame)) => {
            assert_eq!(frame.code, CloseCode::Away);
            assert_eq!(frame.reason.as_str(), "router shutting down");
        }
        other => panic!("expected Close(1001 router shutting down), got {other:?}"),
    }

    holder.stop().await;
    db.drop_schema().await;
}

#[tokio::test]
async fn insecure_modes_refuse_non_loopback_bind_and_non_loopback_internal_target() {
    let Some(db) = TestDb::new(true).await else {
        return;
    };
    let bundle = generate_mtls_bundle();

    // 1. Plain public listener on non-loopback bind must refuse to start.
    let mut non_loopback_public = router_config_mtls(&bundle, "intent.test");
    non_loopback_public.bind_addresses = vec![IpAddr::V4(Ipv4Addr::UNSPECIFIED)];
    non_loopback_public.insecure_public = true;
    let Err(err) = Router::start(db.pool.clone(), keyring(), non_loopback_public).await else {
        panic!("insecure_public on 0.0.0.0 must refuse to start");
    };
    assert!(err.to_string().contains("loopback"), "unexpected: {err}");

    // 2. --insecure-internal on non-loopback bind must refuse to start.
    let mut non_loopback_internal = RouterConfig::new(InternalHopTls::Insecure);
    non_loopback_internal.bind_addresses = vec![IpAddr::V4(Ipv4Addr::UNSPECIFIED)];
    non_loopback_internal.port = 0;
    let Err(err) = Router::start(db.pool.clone(), keyring(), non_loopback_internal).await else {
        panic!("insecure_internal on 0.0.0.0 must refuse to start");
    };
    assert!(err.to_string().contains("loopback"), "unexpected: {err}");

    // 3. --insecure-internal on loopback bind starts, but refuses to dial a
    //    non-loopback server_process.internal_addr (returns 503).
    let (_store, _lease) = claim_tenant(&db.pool, "alpha", "srv-remote", LONG_TTL).await;
    let reg = register_server_process(
        &db.pool,
        "srv-remote",
        "198.51.100.10:5191",
        ROUTER_PROTOCOL_VERSION,
        "c1",
        LONG_TTL,
    )
    .await
    .unwrap();

    let mut loopback_insecure = RouterConfig::new(InternalHopTls::Insecure);
    loopback_insecure.bind_addresses = vec![IpAddr::V4(Ipv4Addr::LOCALHOST)];
    loopback_insecure.port = 0;
    loopback_insecure.public_domain = Some("intent.test".to_owned());
    let router = Router::start(db.pool.clone(), keyring(), loopback_insecure)
        .await
        .expect("loopback insecure-internal router starts");

    let (resp, _) = send_raw_http_over_tls(
        router.port(),
        "alpha.intent.test",
        "GET /ws HTTP/1.1\r\nHost: alpha.intent.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
    )
    .await;
    assert!(
        resp.starts_with("HTTP/1.1 503 Service Unavailable") && resp.contains("Retry-After: 1\r\n"),
        "non-loopback internal target under --insecure-internal must be refused with 503, got: {resp}"
    );

    let _ = deregister_server_process(&db.pool, &reg).await;
    router.stop().await;
    db.drop_schema().await;
}
