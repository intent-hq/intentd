//! Cloud tenant hosts through the router (A0 §5, the A2 red-first list):
//! a token for another tenant `401`; a `?token=` query `400` on a cloud
//! host; the bearer subprotocol never echoed; a revocation closes with
//! `1008`; a client `x-intent-*` spoof stripped; the self-hosted domain
//! unchanged; the wildcard certificate and no `tenant_tls_cert` row for
//! cloud tenants.
//!
//! Requires `INTENT_STORE_TEST_PG_URL` (skipped unless `INTENT_STORE_REQUIRE_PG=1`).

#![cfg(feature = "postgres")]

use std::net::{IpAddr, Ipv4Addr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_cloud_auth::{
    audience_for, AccessClaims, Es256Signer, Jwks, RevocationEvent, SharedRevocations, TenantRole,
};
use intent_store::postgres::{
    add_tenant_placement, get_tenant_tls_cert_fingerprint, migrate, register_server_process,
    PgPool, PlacementKind, PostgresOptions, SecretKeyring, TenantId, TenantLease,
};
use intent_store::{OrchestratorOnly, Store};
use intent_transport::http_head::{read_request_head, reject};
use intent_transport::{
    build_mtls_server_tls_config, generate_certificate, ROUTER_PROTOCOL_VERSION,
};
use intentd_router::{
    CloudAuth, CloudCert, InternalHopTls, KeySource, Router, RouterConfig,
    CLOSE_REASON_ACCESS_REVOKED,
};
use intentd_test_support::mtls::{connect_tls_client, generate_mtls_bundle, MtlsBundle};
use intentd_test_support::test_timeout;
use sqlx::postgres::PgPoolOptions;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::http;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::Message;

const LONG_TTL: Duration = Duration::from_secs(600);
const CLOUD: &str = "cloud.test";
/// A non-production issuer: the router takes it from its settings, never a
/// built-in constant (staging runs the same binary).
const ISSUER: &str = "https://accounts.staging.test";
const SELF_HOSTED: &str = "intent.test";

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
            .max_connections(2)
            .connect(&url)
            .await
            .expect("connect admin pg");
        let schema = format!("a2_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA \"{schema}\"")))
            .execute(&admin)
            .await
            .expect("create schema");
        let opts = url
            .parse::<sqlx::postgres::PgConnectOptions>()
            .expect("parse pg url")
            .options([("search_path", schema.as_str())]);
        let pool = PgPoolOptions::new()
            .max_connections(8)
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

/// What the holder saw on one upgrade.
#[derive(Debug, Clone, Default)]
struct Hop {
    authorization: Option<String>,
    cookie: Option<String>,
    protocols: Vec<String>,
    /// Every `x-intent-*` header, lowercase name and value.
    intent_headers: Vec<(String, String)>,
}

/// An mTLS upstream like `intentd-server`'s internal hop: records each
/// upgrade, selects `select` as the subprotocol when set, and echoes.
struct Holder {
    addr: String,
    hops: Arc<Mutex<Vec<Hop>>>,
    _stop: tokio::sync::oneshot::Sender<()>,
}

impl Holder {
    async fn start(bundle: &MtlsBundle, select: Option<&'static str>) -> Self {
        let tls = build_mtls_server_tls_config(&bundle.server_cert, &bundle.server_key, &bundle.ca)
            .unwrap();
        let acceptor = TlsAcceptor::from(tls);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let hops = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&hops);
        let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = &mut stopped => break,
                    a = listener.accept() => a,
                };
                let Ok((tcp, _)) = accepted else { break };
                let acceptor = acceptor.clone();
                let recorded = Arc::clone(&recorded);
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let Ok(raw) = read_request_head(&mut tls).await else {
                        return;
                    };
                    let Ok(text) = std::str::from_utf8(&raw) else {
                        let _ = reject(&mut tls, 400, "Bad Request").await;
                        return;
                    };
                    let mut hop = Hop::default();
                    let mut key = None;
                    for line in text.lines().skip(1) {
                        let Some((name, value)) = line.split_once(':') else {
                            continue;
                        };
                        let name = name.trim().to_ascii_lowercase();
                        let value = value.trim().to_owned();
                        match name.as_str() {
                            "authorization" => hop.authorization = Some(value),
                            "cookie" => hop.cookie = Some(value),
                            "sec-websocket-protocol" => hop.protocols.push(value),
                            "sec-websocket-key" => key = Some(value),
                            n if n.starts_with("x-intent-") => {
                                hop.intent_headers.push((name, value));
                            }
                            _ => {}
                        }
                    }
                    recorded.lock().unwrap().push(hop);
                    let Some(key) = key else { return };
                    let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(
                        key.as_bytes(),
                    );
                    let protocol = select
                        .map(|p| format!("Sec-WebSocket-Protocol: {p}\r\n"))
                        .unwrap_or_default();
                    let resp = format!(
                        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n{protocol}\r\n"
                    );
                    if tls.write_all(resp.as_bytes()).await.is_err() {
                        return;
                    }
                    let mut ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
                        tls,
                        tokio_tungstenite::tungstenite::protocol::Role::Server,
                        None,
                    )
                    .await;
                    while let Some(Ok(msg)) = ws.next().await {
                        match msg {
                            Message::Text(t) => {
                                if ws
                                    .send(Message::Text(format!("echo:{t}").into()))
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            Message::Close(_) => break,
                            _ => {}
                        }
                    }
                });
            }
        });
        Self {
            addr,
            hops,
            _stop: stop,
        }
    }

    fn hops(&self) -> Vec<Hop> {
        self.hops.lock().unwrap().clone()
    }
}

fn now() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs(),
    )
    .unwrap()
}

fn claims(tenant: &str, sub: &str, sid: &str) -> AccessClaims {
    AccessClaims {
        iss: ISSUER.into(),
        aud: audience_for(tenant),
        sub: sub.into(),
        tid: tenant.into(),
        role: TenantRole::Member,
        sid: sid.into(),
        generation: 1,
        iat: now() - 5,
        nbf: now() - 5,
        exp: now() + 3600,
        jti: uuid::Uuid::new_v4().to_string(),
        name: None,
        avatar: None,
    }
}

struct Cloud {
    auth: Arc<CloudAuth>,
    signer: Es256Signer,
    wildcard_fp: String,
}

fn cloud_auth(keys_down: Arc<AtomicBool>) -> Cloud {
    let signer = Es256Signer::generate("k1").unwrap();
    let jwks = Jwks {
        keys: vec![signer.public_jwk()],
    };
    let wildcard = generate_certificate(vec![format!("*.{CLOUD}")]).unwrap();
    let key_source: KeySource = Arc::new(move || {
        let jwks = jwks.clone();
        let down = keys_down.load(Ordering::SeqCst);
        Box::pin(async move {
            if down {
                Err("account API down".to_owned())
            } else {
                Ok(jwks)
            }
        })
    });
    let auth = Arc::new(CloudAuth::new(
        CLOUD,
        ISSUER,
        CloudCert::from_pem(&wildcard.cert, &wildcard.key).unwrap(),
        key_source,
        SharedRevocations::new(),
    ));
    Cloud {
        auth,
        signer,
        wildcard_fp: wildcard.fingerprint256,
    }
}

fn keys_up() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

fn config(bundle: &MtlsBundle) -> RouterConfig {
    let mut cfg = RouterConfig::new(InternalHopTls::Mtls {
        client_cert_pem: bundle.client_cert.clone(),
        client_key_pem: bundle.client_key.clone(),
        server_ca_pem: bundle.ca.clone(),
        server_name: Some("localhost".to_owned()),
    });
    cfg.bind_addresses = vec![IpAddr::V4(Ipv4Addr::LOCALHOST)];
    cfg.port = 0;
    cfg.public_domain = Some(SELF_HOSTED.to_owned());
    cfg.holder_poll_interval = Duration::from_millis(100);
    cfg.route_cache_ttl = Duration::from_millis(150);
    cfg
}

/// A router with tenants `tc1`, `tc2` (cloud) and `alpha` (self-hosted)
/// held by one mock holder.
struct Rig {
    db: TestDb,
    holder: Holder,
    router: Router,
    cloud: Cloud,
    _stores: Vec<(Store, TenantLease)>,
}

async fn rig(select: Option<&'static str>, keys_down: Arc<AtomicBool>) -> Option<Rig> {
    let db = TestDb::new().await?;
    let bundle = generate_mtls_bundle();
    let holder = Holder::start(&bundle, select).await;
    let mut stores = Vec::new();
    for tenant in ["tc1", "tc2", "alpha"] {
        stores.push(claim_tenant(&db.pool, tenant, "srv").await);
    }
    // As the account API's provisioner places them.
    for tenant in ["tc1", "tc2"] {
        add_tenant_placement(
            &db.pool,
            &TenantId::new(tenant).unwrap(),
            PlacementKind::Cloud,
        )
        .await
        .unwrap();
    }
    register_server_process(
        &db.pool,
        "srv",
        &holder.addr,
        ROUTER_PROTOCOL_VERSION,
        "commit",
        LONG_TTL,
    )
    .await
    .unwrap();
    let up = !keys_down.load(Ordering::SeqCst);
    let cloud = cloud_auth(keys_down);
    if up {
        assert!(cloud.auth.refresh_keys().await);
        // The binary's revocation feed does this after its first read.
        cloud.auth.revocations().mark_caught_up();
    }
    let router = Router::start_with_cloud(
        db.pool.clone(),
        Arc::new(SecretKeyring::new("k1", &[7; 32]).unwrap()),
        config(&bundle),
        Some(Arc::clone(&cloud.auth)),
    )
    .await
    .expect("start router");
    Some(Rig {
        db,
        holder,
        router,
        cloud,
        _stores: stores,
    })
}

impl Rig {
    async fn finish(self) {
        self.router.stop().await;
        self.db.drop_schema().await;
    }
}

/// Sends a raw request head to `sni` and returns the whole answer.
async fn raw(port: u16, sni: &str, head: &str) -> (String, String) {
    let (mut tls, fp) = connect_tls_client(port, sni).await;
    tls.write_all(head.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    let _ = tokio::time::timeout(
        test_timeout(Duration::from_secs(10)),
        tls.read_to_end(&mut buf),
    )
    .await;
    (String::from_utf8_lossy(&buf).into_owned(), fp)
}

/// The SNI for `/ready` probes (any name works; this one is not a tenant).
fn host_for_ready() -> String {
    "localhost".to_owned()
}

fn upgrade_head(host: &str, target: &str, extra: &str) -> String {
    format!(
        "GET {target} HTTP/1.1\r\nHost: {host}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n{extra}\r\n"
    )
}

type ClientWs =
    tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

async fn open(
    port: u16,
    host: &str,
    headers: &[(&str, &str)],
) -> (ClientWs, http::Response<Option<Vec<u8>>>) {
    let (tls, _) = connect_tls_client(port, host).await;
    let mut req = http::Request::builder()
        .uri(format!("wss://{host}/ws"))
        .header("Host", host)
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header(
            "Sec-WebSocket-Key",
            tokio_tungstenite::tungstenite::handshake::client::generate_key(),
        );
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    tokio_tungstenite::client_async(req.body(()).unwrap(), tls)
        .await
        .expect("upgrade through the router")
}

async fn echo(ws: &mut ClientWs) {
    ws.send(Message::Text("hi".into())).await.unwrap();
    let reply = tokio::time::timeout(test_timeout(Duration::from_secs(10)), ws.next())
        .await
        .expect("echo")
        .unwrap()
        .unwrap();
    assert_eq!(reply, Message::Text("echo:hi".into()));
}

async fn expect_close(ws: &mut ClientWs, code: CloseCode, reason: &str) {
    let deadline = test_timeout(Duration::from_secs(1));
    let frame = tokio::time::timeout(deadline, async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Close(frame))) => return frame,
                Some(Ok(_)) => {}
                other => panic!("socket ended without a close frame: {other:?}"),
            }
        }
    })
    .await
    .expect("closed within a second");
    let frame = frame.expect("a close frame with a code");
    assert_eq!(frame.code, code);
    assert_eq!(frame.reason.as_str(), reason);
}

#[tokio::test]
async fn token_checks_at_the_upgrade() {
    let Some(rig) = rig(None, keys_up()).await else {
        return;
    };
    let port = rig.router.port();
    let host = format!("tc1.{CLOUD}");
    let good = rig.cloud.signer.sign(&claims("tc1", "u1", "s1")).unwrap();
    let other_tenant = rig.cloud.signer.sign(&claims("tc2", "u1", "s1")).unwrap();
    let mut expired = claims("tc1", "u1", "s1");
    expired.iat = now() - 7200;
    expired.nbf = expired.iat;
    expired.exp = now() - 3600;
    let expired = rig.cloud.signer.sign(&expired).unwrap();
    let stranger = Es256Signer::generate("k1")
        .unwrap()
        .sign(&claims("tc1", "u1", "s1"))
        .unwrap();

    for (what, extra) in [
        ("no token", String::new()),
        (
            "another tenant's token",
            format!("Authorization: Bearer {other_tenant}\r\n"),
        ),
        ("expired", format!("Authorization: Bearer {expired}\r\n")),
        (
            "another key",
            format!("Authorization: Bearer {stranger}\r\n"),
        ),
        ("not a JWT", "Authorization: Bearer abc\r\n".to_owned()),
        ("basic", "Authorization: Basic dTpw\r\n".to_owned()),
    ] {
        let (resp, _) = raw(port, &host, &upgrade_head(&host, "/ws", &extra)).await;
        assert!(
            resp.starts_with("HTTP/1.1 401 Unauthorized"),
            "{what}: {resp}"
        );
        assert!(
            resp.contains("WWW-Authenticate: Bearer\r\n"),
            "{what}: {resp}"
        );
        assert!(resp.ends_with("\r\n\r\n"), "{what}: no body detail: {resp}");
    }
    // `/tunnel` and `/invite` need the token too.
    for path in ["/tunnel", "/invite"] {
        let (resp, _) = raw(port, &host, &upgrade_head(&host, path, "")).await;
        assert!(resp.starts_with("HTTP/1.1 401"), "{path}: {resp}");
    }
    // A query token is refused on a cloud host, even beside a good header.
    let (resp, _) = raw(
        port,
        &host,
        &upgrade_head(
            &host,
            &format!("/ws?token={good}"),
            &format!("Authorization: Bearer {good}\r\n"),
        ),
    )
    .await;
    assert!(resp.starts_with("HTTP/1.1 400 Bad Request"), "{resp}");
    // A valid token for a tenant that does not exist: 404, and only after
    // the token check, so an unauthenticated client learns nothing.
    let ghost_host = format!("ghost.{CLOUD}");
    let (resp, _) = raw(port, &ghost_host, &upgrade_head(&ghost_host, "/ws", "")).await;
    assert!(resp.starts_with("HTTP/1.1 401"), "{resp}");
    let ghost = rig.cloud.signer.sign(&claims("ghost", "u1", "s1")).unwrap();
    let (resp, _) = raw(
        port,
        &ghost_host,
        &upgrade_head(
            &ghost_host,
            "/ws",
            &format!("Authorization: Bearer {ghost}\r\n"),
        ),
    )
    .await;
    assert!(resp.starts_with("HTTP/1.1 404"), "{resp}");
    assert!(rig.holder.hops().is_empty(), "nothing reached the holder");
    rig.finish().await;
}

#[tokio::test]
async fn upstream_gets_only_the_bearer_and_no_client_intent_headers() {
    let Some(rig) = rig(None, keys_up()).await else {
        return;
    };
    let host = format!("tc1.{CLOUD}");
    let token = rig.cloud.signer.sign(&claims("tc1", "u1", "s1")).unwrap();
    let auth = format!("Bearer {token}");
    let (resp, _) = raw(
        rig.router.port(),
        &host,
        &upgrade_head(
            &host,
            "/ws",
            &format!("Authorization: {auth}\r\nSec-WebSocket-Protocol: intent.v1, Intent.Bearer.second-token\r\n"),
        ),
    )
    .await;
    assert!(
        resp.starts_with("HTTP/1.1 400"),
        "a header bearer plus a bearer subprotocol, in any case, is refused: {resp}"
    );
    assert!(rig.holder.hops().is_empty());

    let (mut ws, _) = open(
        rig.router.port(),
        &host,
        &[
            ("Authorization", auth.as_str()),
            ("X-Intent-Tenant", "tc2"),
            ("X-Intent-Peer-Instance", "srv-forged"),
            ("X-Intent-User", "admin"),
            ("Cookie", "session=legacy"),
        ],
    )
    .await;
    echo(&mut ws).await;
    let hops = rig.holder.hops();
    assert_eq!(hops.len(), 1);
    assert_eq!(hops[0].authorization.as_deref(), Some(auth.as_str()));
    assert_eq!(
        hops[0].cookie, None,
        "no second credential beside the bearer"
    );
    let mut names: Vec<&str> = hops[0]
        .intent_headers
        .iter()
        .map(|(n, _)| n.as_str())
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        ["x-intent-router-protocol", "x-intent-tenant"],
        "only the router's own x-intent-* headers: {:?}",
        hops[0].intent_headers
    );
    assert!(hops[0]
        .intent_headers
        .contains(&("x-intent-tenant".into(), "tc1".into())));
    rig.finish().await;
}

#[tokio::test]
async fn the_bearer_subprotocol_goes_upstream_as_authorization_and_is_never_echoed() {
    // (holder picks, client offers besides the bearer, client gets, holder sees)
    let cases: [(Option<&'static str>, &str, &str, &[&str]); 2] = [
        // The usual browser fallback: the router answers intent.v1 itself
        // and the server, which picks no subprotocol, is not asked to.
        (None, "intent.v1", "intent.v1", &[]),
        // Other offered subprotocols still go upstream and its pick wins.
        (Some("chat"), "intent.v1, chat", "chat", &["chat"]),
    ];
    for (upstream_selects, besides, want_client, want_upstream) in cases {
        let Some(rig) = rig(upstream_selects, keys_up()).await else {
            return;
        };
        let host = format!("tc1.{CLOUD}");
        let token = rig.cloud.signer.sign(&claims("tc1", "u1", "s1")).unwrap();
        let offered = format!("{besides}, intent.bearer.{token}");
        let (mut ws, resp) = open(
            rig.router.port(),
            &host,
            &[("Sec-WebSocket-Protocol", offered.as_str())],
        )
        .await;
        let selected: Vec<_> = resp
            .headers()
            .get_all(http::header::SEC_WEBSOCKET_PROTOCOL)
            .iter()
            .map(|v| v.to_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            selected,
            [want_client],
            "upstream selected {upstream_selects:?}"
        );
        echo(&mut ws).await;
        let hops = rig.holder.hops();
        assert_eq!(
            hops[0].authorization.as_deref(),
            Some(format!("Bearer {token}").as_str())
        );
        assert_eq!(
            hops[0].protocols, want_upstream,
            "the bearer is not a subprotocol upstream"
        );

        // The bearer without intent.v1, or two bearers: 400.
        for bad in [
            format!("intent.bearer.{token}"),
            format!("intent.v1, intent.bearer.{token}, intent.bearer.{token}"),
        ] {
            let (resp, _) = raw(
                rig.router.port(),
                &host,
                &upgrade_head(&host, "/ws", &format!("Sec-WebSocket-Protocol: {bad}\r\n")),
            )
            .await;
            assert!(resp.starts_with("HTTP/1.1 400"), "{resp}");
        }
        rig.finish().await;
    }
}

#[tokio::test]
async fn a_revocation_closes_covered_sockets_with_1008() {
    let Some(rig) = rig(None, keys_up()).await else {
        return;
    };
    let port = rig.router.port();
    let host1 = format!("tc1.{CLOUD}");
    let host2 = format!("tc2.{CLOUD}");
    let u1 = format!(
        "Bearer {}",
        rig.cloud.signer.sign(&claims("tc1", "u1", "s1")).unwrap()
    );
    let u2 = format!(
        "Bearer {}",
        rig.cloud.signer.sign(&claims("tc1", "u2", "s2")).unwrap()
    );
    let u1_other = format!(
        "Bearer {}",
        rig.cloud.signer.sign(&claims("tc2", "u1", "s1")).unwrap()
    );
    let (mut removed, _) = open(port, &host1, &[("Authorization", u1.as_str())]).await;
    let (mut bystander, _) = open(port, &host1, &[("Authorization", u2.as_str())]).await;
    let (mut other_tenant, _) = open(port, &host2, &[("Authorization", u1_other.as_str())]).await;
    let (mut self_hosted, _) = open(port, &format!("alpha.{SELF_HOSTED}"), &[]).await;
    echo(&mut removed).await;

    // u1 is removed from tc1.
    rig.cloud.auth.revoke(&RevocationEvent {
        id: 1,
        user: Some("u1".into()),
        tenant: Some("tc1".into()),
        sid: None,
        not_before: now() + 1,
        reason: "tenant-member-removed".into(),
    });
    expect_close(&mut removed, CloseCode::Policy, CLOSE_REASON_ACCESS_REVOKED).await;
    echo(&mut bystander).await;
    echo(&mut other_tenant).await;
    echo(&mut self_hosted).await;

    // The revoked token no longer upgrades; a token minted after does.
    let (resp, _) = raw(
        port,
        &host1,
        &upgrade_head(&host1, "/ws", &format!("Authorization: {u1}\r\n")),
    )
    .await;
    assert!(resp.starts_with("HTTP/1.1 401"), "{resp}");

    // A session-wide sign-out closes that session on every tenant.
    rig.cloud.auth.revoke(&RevocationEvent {
        id: 2,
        user: Some("u1".into()),
        tenant: None,
        sid: Some("s1".into()),
        not_before: now() + 1,
        reason: "logout".into(),
    });
    expect_close(
        &mut other_tenant,
        CloseCode::Policy,
        CLOSE_REASON_ACCESS_REVOKED,
    )
    .await;
    echo(&mut bystander).await;
    rig.finish().await;
}

#[tokio::test]
async fn cloud_hosts_get_the_wildcard_cert_and_self_hosted_hosts_are_unchanged() {
    // A self-hosted server picks one of the offered subprotocols.
    let Some(rig) = rig(Some("intent.v1"), keys_up()).await else {
        return;
    };
    let port = rig.router.port();
    let host = format!("tc1.{CLOUD}");
    let (_, fp) = connect_tls_client(port, &host).await;
    assert_eq!(fp, rig.cloud.wildcard_fp);
    let (_, fp2) = connect_tls_client(port, &format!("ghost.{CLOUD}")).await;
    assert_eq!(fp2, rig.cloud.wildcard_fp, "every cloud name, known or not");
    assert!(
        get_tenant_tls_cert_fingerprint(&rig.db.pool, &TenantId::new("tc1").unwrap())
            .await
            .unwrap()
            .is_none(),
        "cloud tenants never get a tenant_tls_cert row"
    );

    // Self-hosted: no token needed, its own cert, headers passed as before.
    let alpha = format!("alpha.{SELF_HOSTED}");
    let (_, alpha_fp) = connect_tls_client(port, &alpha).await;
    assert_ne!(alpha_fp, rig.cloud.wildcard_fp);
    let (mut ws, _) = open(
        port,
        &alpha,
        &[
            ("Authorization", "Bearer self-hosted-owner-token"),
            (
                "Sec-WebSocket-Protocol",
                "intent.v1, intent.bearer.not-special-here",
            ),
            ("X-Intent-Custom", "kept"),
        ],
    )
    .await;
    echo(&mut ws).await;
    let hop = rig.holder.hops().pop().unwrap();
    assert_eq!(
        hop.authorization.as_deref(),
        Some("Bearer self-hosted-owner-token")
    );
    assert_eq!(hop.protocols, ["intent.v1, intent.bearer.not-special-here"]);
    assert!(hop
        .intent_headers
        .contains(&("x-intent-custom".into(), "kept".into())));
    let (resp, _) = raw(
        port,
        &alpha,
        &upgrade_head(
            &alpha,
            "/ws?token=abc",
            "Sec-WebSocket-Protocol: intent.v1\r\n",
        ),
    )
    .await;
    assert!(
        resp.starts_with("HTTP/1.1 101"),
        "query tokens still pass on self-hosted: {resp}"
    );

    // SNI on one domain, Host on the other: 421.
    let (resp, _) = raw(port, &host, &upgrade_head(&alpha, "/ws", "")).await;
    assert!(resp.starts_with("HTTP/1.1 421"), "{resp}");
    rig.finish().await;
}

#[tokio::test]
async fn until_keys_and_revocations_load_cloud_upgrades_wait_and_ready_is_503() {
    let down = Arc::new(AtomicBool::new(true));
    let Some(rig) = rig(None, Arc::clone(&down)).await else {
        return;
    };
    let port = rig.router.port();
    let host = format!("tc1.{CLOUD}");
    let bearer = format!(
        "Authorization: Bearer {}\r\n",
        rig.cloud.signer.sign(&claims("tc1", "u1", "s1")).unwrap()
    );
    let (resp, _) = raw(port, &host, &upgrade_head(&host, "/ws", &bearer)).await;
    assert!(resp.starts_with("HTTP/1.1 503"), "{resp}");
    assert!(resp.contains("Retry-After: 5\r\n"), "{resp}");
    let ready = |port| async move {
        raw(
            port,
            &host_for_ready(),
            "GET /ready HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .await
        .0
    };
    let resp = ready(port).await;
    assert!(
        resp.starts_with("HTTP/1.1 503") && resp.contains("\"cloud\":\"keys\""),
        "{resp}"
    );
    let alpha = format!("alpha.{SELF_HOSTED}");
    let (mut ws, _) = open(port, &alpha, &[]).await;
    echo(&mut ws).await;

    // The account API comes back: the router's retry loads the keys.
    down.store(false, Ordering::SeqCst);
    tokio::time::timeout(test_timeout(Duration::from_secs(20)), async {
        while !rig.cloud.auth.has_keys() {
            tokio::time::sleep(Duration::from_millis(100)).await; // timing-guard: waits for the router's key retry
        }
    })
    .await
    .expect("keys loaded after the account API came back");
    let resp = ready(port).await;
    assert!(
        resp.starts_with("HTTP/1.1 503") && resp.contains("\"cloud\":\"revocations\""),
        "not ready before the first revocation read: {resp}"
    );
    let (resp, _) = raw(port, &host, &upgrade_head(&host, "/ws", &bearer)).await;
    assert!(
        resp.starts_with("HTTP/1.1 503") && resp.contains("Retry-After: 5\r\n"),
        "a possibly revoked token waits for the first revocation read: {resp}"
    );
    rig.cloud.auth.revocations().mark_caught_up();
    let resp = ready(port).await;
    assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
    let (resp, _) = raw(port, &host, &upgrade_head(&host, "/ws", &bearer)).await;
    assert!(resp.starts_with("HTTP/1.1 101"), "{resp}");
    rig.finish().await;
}

#[tokio::test]
async fn a_cloud_tenant_is_never_reached_through_another_host() {
    let Some(rig) = rig(None, keys_up()).await else {
        return;
    };
    let token = rig.cloud.signer.sign(&claims("tc1", "u1", "s1")).unwrap();
    let bearer = format!("Authorization: Bearer {token}\r\n");
    // The self-hosted domain names the same tenant table.
    let host = format!("tc1.{SELF_HOSTED}");
    for extra in ["", bearer.as_str()] {
        let (resp, _) = raw(rig.router.port(), &host, &upgrade_head(&host, "/ws", extra)).await;
        assert!(resp.starts_with("HTTP/1.1 404"), "{host}: {resp}");
    }
    // A router with no public domain takes the leftmost label of any name.
    let bundle = generate_mtls_bundle();
    let mut bare = config(&bundle);
    bare.public_domain = None;
    let second = Router::start_with_cloud(
        rig.db.pool.clone(),
        Arc::new(SecretKeyring::new("k1", &[7; 32]).unwrap()),
        bare,
        Some(Arc::clone(&rig.cloud.auth)),
    )
    .await
    .unwrap();
    let other = "tc1.other.test";
    let (resp, _) = raw(second.port(), other, &upgrade_head(other, "/ws", "")).await;
    assert!(resp.starts_with("HTTP/1.1 404"), "{other}: {resp}");
    second.stop().await;

    assert!(rig.holder.hops().is_empty(), "nothing reached the holder");
    assert!(
        get_tenant_tls_cert_fingerprint(&rig.db.pool, &TenantId::new("tc1").unwrap())
            .await
            .unwrap()
            .is_none(),
        "no per-tenant certificate was minted for the cloud tenant"
    );
    // A self-hosted tenant is not served on the cloud domain either.
    let alpha = format!("alpha.{CLOUD}");
    let alpha_token = rig.cloud.signer.sign(&claims("alpha", "u1", "s1")).unwrap();
    let (resp, _) = raw(
        rig.router.port(),
        &alpha,
        &upgrade_head(
            &alpha,
            "/ws",
            &format!("Authorization: Bearer {alpha_token}\r\n"),
        ),
    )
    .await;
    assert!(resp.starts_with("HTTP/1.1 404"), "{resp}");
    rig.finish().await;
}
