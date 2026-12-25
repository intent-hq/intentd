//! R2: Multi-tenant selection in `intentd-server`'s shared listener.
//!
//! Verifies all five R2 design-review conditions:
//! 1. Forwarded headers (`X-Intent-Tenant`, `X-Forwarded-For`,
//!    `X-Intent-Router-Protocol`) are trusted ONLY on the authenticated
//!    router-to-server mTLS listener, never on a public connection.
//! 2. Every peer-address-sensitive decision behind the router (origin policy,
//!    local-only / loopback exemptions, guest connection caps, `/invite` rate
//!    limits, and client-IP logging) works per-tenant / per-client rather than
//!    conflating every client with the router's peer IP.
//! 3. Tenant selection by host name (SNI + `Host`, mismatch `421`), unknown
//!    tenant (`404`), tenant-not-served (`421`), and incompatible router
//!    protocol (`426`).
//! 4. A credential of tenant A is refused (`401`) for tenant B.
//! 5. The default single-tenant setup keeps working unchanged, and pairing /
//!    invite links advertise the tenant's public router host, port, and
//!    certificate fingerprint.
#![cfg(unix)]

mod cloud_fixture;
mod common;
#[cfg(feature = "postgres")]
mod lease_timing;

use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;

use common::{refused_status, result, ws_rpc, Uds, Wss};
use intent_app::tenant::ClientConnections;
use intent_services::{EventBus, Services};
use intent_transport::auth::TOKEN_ACCOUNT;
use intent_transport::{
    build_internal_client_tls_config, PrimaryReverseRegistry, ROUTER_PROTOCOL_VERSION,
};
use intentd_server::listen::{
    InternalMtlsConfig, ListenConfig, MultiTenantListenConfig, MultiTenantListener,
    PublicRouterConfig, TenantMount,
};
use intentd_server::DEFAULT_TENANT;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, PKCS_ECDSA_P256_SHA256};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

#[derive(Debug)]
struct AcceptAnyCert {
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for AcceptAnyCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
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

struct MtlsFixture {
    ca_cert: String,
    server_cert: String,
    server_key: String,
    router_cert: String,
    router_key: String,
    rogue_cert: String,
    rogue_key: String,
}

impl MtlsFixture {
    fn generate() -> Self {
        let make_ca = |cn: &str| {
            let mut params = CertificateParams::default();
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, cn);
            let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
            let cert = params.self_signed(&key).unwrap();
            let issuer = Issuer::new(params, key);
            (cert, issuer)
        };
        let sign_leaf = |issuer: &Issuer<'_, KeyPair>, san: &str, role_uri: Option<&str>| {
            let mut params = CertificateParams::new(vec![san.to_owned()]).unwrap();
            if let Some(uri) = role_uri {
                params
                    .subject_alt_names
                    .push(rcgen::SanType::URI(uri.try_into().unwrap()));
            }
            let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
            let cert = params.signed_by(&key, issuer).unwrap();
            (cert.pem(), key.serialize_pem())
        };
        let (ca_cert, ca_issuer) = make_ca("Cluster CA");
        let (_rogue_ca, rogue_issuer) = make_ca("Rogue CA");
        let (server_cert, server_key) = sign_leaf(
            &ca_issuer,
            "localhost",
            Some(intent_transport::PEER_ROLE_SERVER_URI),
        );
        let (router_cert, router_key) = sign_leaf(
            &ca_issuer,
            "router",
            Some(intent_transport::PEER_ROLE_ROUTER_URI),
        );
        let (rogue_cert, rogue_key) = sign_leaf(
            &rogue_issuer,
            "rogue",
            Some(intent_transport::PEER_ROLE_ROUTER_URI),
        );
        Self {
            ca_cert: ca_cert.pem(),
            server_cert,
            server_key,
            router_cert,
            router_key,
            rogue_cert,
            rogue_key,
        }
    }

    fn internal_config(&self) -> InternalMtlsConfig {
        InternalMtlsConfig {
            bind_addresses: vec![IpAddr::from([127, 0, 0, 1])],
            port: 0,
            server_cert_pem: self.server_cert.clone(),
            server_key_pem: self.server_key.clone(),
            client_ca_pem: self.ca_cert.clone(),
            peer_ca_pem: None,
        }
    }

    fn router_client_config(&self) -> Arc<ClientConfig> {
        build_internal_client_tls_config(&self.router_cert, &self.router_key, &self.ca_cert)
            .unwrap()
    }

    fn rogue_client_config(&self) -> Arc<ClientConfig> {
        build_internal_client_tls_config(&self.rogue_cert, &self.rogue_key, &self.ca_cert).unwrap()
    }
}

async fn sqlite_tenant(
    dir: &Path,
    name: &str,
) -> (Services, EventBus, Arc<PrimaryReverseRegistry>) {
    let root = dir.join(name);
    std::fs::create_dir_all(&root).unwrap();
    let store = intent_store::Store::open(&root.join("db.sqlite"))
        .await
        .unwrap();
    let bus = EventBus::new(store.clone());
    let reverse = Arc::new(PrimaryReverseRegistry::new());
    let services = Services::new_isolated(store)
        .with_event_bus(bus.clone())
        .with_reverse_dispatch(reverse.clone())
        .with_workspaces_root(root.join("workspaces"));
    (services, bus, reverse)
}

async fn sqlite_tenant_with_guest_cap(
    dir: &Path,
    name: &str,
    max_guests: u32,
) -> (Services, EventBus, Arc<PrimaryReverseRegistry>) {
    let root = dir.join(name);
    std::fs::create_dir_all(&root).unwrap();
    let config_path = root.join("config.toml");
    std::fs::write(
        &config_path,
        format!("[sharing]\nmaxGuestConnections = {max_guests}\nmaxConnectionsPerGuest = {max_guests}\n"),
    )
    .unwrap();
    let registry = Arc::new(intent_services::SettingsRegistry::load(config_path).unwrap());
    let store = intent_store::Store::open(&root.join("db.sqlite"))
        .await
        .unwrap();
    let bus = EventBus::new(store.clone());
    let reverse = Arc::new(PrimaryReverseRegistry::new());
    let services = Services::new_isolated(store)
        .with_event_bus(bus.clone())
        .with_reverse_dispatch(reverse.clone())
        .with_settings_registry(registry)
        .with_workspaces_root(root.join("workspaces"));
    (services, bus, reverse)
}

fn owner_token(services: &Services) -> String {
    services
        .secret_source()
        .load(TOKEN_ACCOUNT)
        .unwrap()
        .expect("owner token created on mount")
}

/// Dial the public WSS port with explicit SNI, HTTP `Host`, path, token, and extra headers.
async fn wss_public(
    port: u16,
    sni: &str,
    host_header: &str,
    path: &str,
    token: Option<&str>,
    extra_headers: &[(&str, &str)],
) -> Result<Wss, tokio_tungstenite::tungstenite::Error> {
    let provider = Arc::new(intent_transport::ring_crypto_provider());
    let config = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyCert { provider }))
        .with_no_client_auth();
    let tcp = TcpStream::connect(("127.0.0.1", port)).await?;
    let server_name = ServerName::try_from(sni.to_owned()).unwrap();
    let tls = tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(server_name, tcp)
        .await?;
    let url = match token {
        Some(t) => format!("wss://{host_header}{path}?token={t}"),
        None => format!("wss://{host_header}{path}"),
    };
    let mut builder = tokio_tungstenite::tungstenite::http::Request::builder()
        .uri(&url)
        .header("Host", host_header)
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header(
            "Sec-WebSocket-Key",
            tokio_tungstenite::tungstenite::handshake::client::generate_key(),
        );
    for (k, v) in extra_headers {
        builder = builder.header(*k, *v);
    }
    let req = builder.body(()).unwrap();
    tokio_tungstenite::client_async(req, tls)
        .await
        .map(|(ws, _)| ws)
}

/// Dial the internal mTLS listener as the router.
async fn wss_internal(
    port: u16,
    client_config: Arc<ClientConfig>,
    path: &str,
    token: Option<&str>,
    extra_headers: &[(&str, &str)],
) -> Result<Wss, tokio_tungstenite::tungstenite::Error> {
    let tcp = TcpStream::connect(("127.0.0.1", port)).await?;
    let tls = tokio_rustls::TlsConnector::from(client_config)
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await?;
    let url = match token {
        Some(t) => format!("wss://localhost:{port}{path}?token={t}"),
        None => format!("wss://localhost:{port}{path}"),
    };
    let mut builder = tokio_tungstenite::tungstenite::http::Request::builder()
        .uri(&url)
        .header("Host", format!("localhost:{port}"))
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header(
            "Sec-WebSocket-Key",
            tokio_tungstenite::tungstenite::handshake::client::generate_key(),
        );
    for (k, v) in extra_headers {
        builder = builder.header(*k, *v);
    }
    let req = builder.body(()).unwrap();
    tokio_tungstenite::client_async(req, tls)
        .await
        .map(|(ws, _)| ws)
}

fn multi_config(
    dir: &Path,
    domain: Option<&str>,
    public_port: Option<u16>,
    default_tenant: Option<&str>,
    internal: Option<InternalMtlsConfig>,
) -> MultiTenantListenConfig {
    MultiTenantListenConfig {
        listen: ListenConfig {
            socket_path: dir.join("server.sock"),
            bind_addresses: vec![IpAddr::from([127, 0, 0, 1])],
            ws_port: 0,
            tls_dir: dir.join("tls"),
            insecure: false,
        },
        router: PublicRouterConfig {
            domain: domain.map(str::to_owned),
            port: public_port,
            public_hosts: Vec::new(),
            default_tenant: default_tenant.map(str::to_owned),
        },
        internal,
        forwarding_enabled: false,
        health_listen: None,
    }
}

/// R0 §7.2 test that fails first: a credential of tenant A is refused for
/// tenant B, an unserved tenant returns 421, and an invalid/unknown host
/// returns 404.
#[tokio::test]
async fn credential_of_tenant_a_is_refused_for_tenant_b_and_unserved_tenant_returns_421() {
    let dir = tempfile::tempdir().unwrap();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        Some("intent.example"),
        None,
        None,
        None,
    ))
    .await
    .unwrap();
    let (svc_a, bus_a, rev_a) = sqlite_tenant(dir.path(), "alpha").await;
    let (svc_b, bus_b, rev_b) = sqlite_tenant(dir.path(), "beta").await;
    let conn_a = ClientConnections::default();
    let conn_b = ClientConnections::default();

    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &svc_a,
            bus: &bus_a,
            reverse: rev_a,
            connections: &conn_a,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    listener
        .mount_tenant(TenantMount {
            tenant: "beta",
            services: &svc_b,
            bus: &bus_b,
            reverse: rev_b,
            connections: &conn_b,
            router_fingerprint: None,
        })
        .await
        .unwrap();

    let port = listener.ws_port();
    let tok_a = owner_token(&svc_a);
    let tok_b = owner_token(&svc_b);
    assert_ne!(tok_a, tok_b);

    // Tenant A's credential is refused for Tenant B, and vice versa.
    let err_ab = wss_public(
        port,
        "beta.intent.example",
        "beta.intent.example",
        "/ws",
        Some(&tok_a),
        &[],
    )
    .await
    .expect_err("tenant A token must be refused for tenant B");
    assert_eq!(refused_status(&err_ab), Some(401));

    let err_ba = wss_public(
        port,
        "alpha.intent.example",
        "alpha.intent.example",
        "/ws",
        Some(&tok_b),
        &[],
    )
    .await
    .expect_err("tenant B token must be refused for tenant A");
    assert_eq!(refused_status(&err_ba), Some(401));

    // Unserved tenant returns 421 Misdirected Request.
    let err_unserved = wss_public(
        port,
        "gamma.intent.example",
        "gamma.intent.example",
        "/ws",
        Some(&tok_a),
        &[],
    )
    .await
    .expect_err("unserved tenant must be refused");
    assert_eq!(refused_status(&err_unserved), Some(421));

    // Wrong domain or bare IP with no default tenant returns 404 Not Found.
    let err_wrong_domain = wss_public(
        port,
        "alpha.other.test",
        "alpha.other.test",
        "/ws",
        Some(&tok_a),
        &[],
    )
    .await
    .expect_err("unknown domain must return 404");
    assert_eq!(refused_status(&err_wrong_domain), Some(404));

    let err_bare = wss_public(port, "127.0.0.1", "127.0.0.1", "/ws", Some(&tok_a), &[])
        .await
        .expect_err("bare IP without default tenant must return 404");
    assert_eq!(refused_status(&err_bare), Some(404));

    // Each tenant connects with its own token and sees only its own workspaces.
    let mut ws_a = wss_public(
        port,
        "alpha.intent.example",
        "alpha.intent.example",
        "/ws",
        Some(&tok_a),
        &[],
    )
    .await
    .unwrap();
    let mut ws_b = wss_public(
        port,
        "beta.intent.example",
        "beta.intent.example",
        "/ws",
        Some(&tok_b),
        &[],
    )
    .await
    .unwrap();

    result(
        &ws_rpc(
            &mut ws_a,
            1,
            "workspace.create",
            json!({ "title": "Only Alpha" }),
        )
        .await,
    );
    let listed_b = ws_rpc(&mut ws_b, 1, "workspace.list", json!({})).await;
    assert!(
        result(&listed_b)["workspaces"]
            .as_array()
            .unwrap()
            .is_empty(),
        "tenant B must not see tenant A's workspaces: {listed_b}"
    );

    listener.stop().await;
}

/// R2(3): SNI and HTTP `Host` mismatch returns 421 Misdirected Request.
#[tokio::test]
async fn sni_host_mismatch_returns_421() {
    let dir = tempfile::tempdir().unwrap();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        Some("intent.example"),
        None,
        None,
        None,
    ))
    .await
    .unwrap();
    let (svc_a, bus_a, rev_a) = sqlite_tenant(dir.path(), "alpha").await;
    let conn_a = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &svc_a,
            bus: &bus_a,
            reverse: rev_a,
            connections: &conn_a,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    let tok_a = owner_token(&svc_a);
    let port = listener.ws_port();

    let err = wss_public(
        port,
        "alpha.intent.example",
        "beta.intent.example",
        "/ws",
        Some(&tok_a),
        &[],
    )
    .await
    .expect_err("SNI/Host mismatch must return 421");
    assert_eq!(refused_status(&err), Some(421));

    // Matching SNI + Host with :port succeeds.
    let host_with_port = format!("alpha.intent.example:{port}");
    let mut ws = wss_public(
        port,
        "alpha.intent.example",
        &host_with_port,
        "/ws",
        Some(&tok_a),
        &[],
    )
    .await
    .unwrap();
    result(&ws_rpc(&mut ws, 1, "workspace.list", json!({})).await);

    listener.stop().await;
}

/// R2(1): Public connections carrying `X-Intent-Tenant` or `X-Forwarded-For`
/// have those headers ignored.
#[tokio::test]
async fn public_listener_ignores_forwarded_tenant_and_client_ip_headers() {
    let dir = tempfile::tempdir().unwrap();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        Some("intent.example"),
        None,
        None,
        None,
    ))
    .await
    .unwrap();
    let (svc_a, bus_a, rev_a) = sqlite_tenant(dir.path(), "alpha").await;
    let (svc_b, bus_b, rev_b) = sqlite_tenant(dir.path(), "beta").await;
    let conn_a = ClientConnections::default();
    let conn_b = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &svc_a,
            bus: &bus_a,
            reverse: rev_a,
            connections: &conn_a,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    listener
        .mount_tenant(TenantMount {
            tenant: "beta",
            services: &svc_b,
            bus: &bus_b,
            reverse: rev_b,
            connections: &conn_b,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    let tok_a = owner_token(&svc_a);
    let tok_b = owner_token(&svc_b);
    let port = listener.ws_port();

    // Public client tries to spoof X-Intent-Tenant: beta while dialing alpha.
    let err = wss_public(
        port,
        "alpha.intent.example",
        "alpha.intent.example",
        "/ws",
        Some(&tok_b),
        &[
            ("X-Intent-Tenant", "beta"),
            ("X-Forwarded-For", "198.51.100.99"),
        ],
    )
    .await
    .expect_err("public X-Intent-Tenant must be ignored");
    assert_eq!(refused_status(&err), Some(401));

    // Same spoofed headers with alpha's token connect to alpha, and client_ip
    // stays the TCP peer (127.0.0.1), never the spoofed X-Forwarded-For.
    let mut ws = wss_public(
        port,
        "alpha.intent.example",
        "alpha.intent.example",
        "/ws",
        Some(&tok_a),
        &[
            ("X-Intent-Tenant", "beta"),
            ("X-Forwarded-For", "198.51.100.99"),
        ],
    )
    .await
    .unwrap();
    result(&ws_rpc(&mut ws, 1, "workspace.list", json!({})).await);
    assert_eq!(
        listener.last_client_ip(),
        Some(IpAddr::from([127, 0, 0, 1])),
        "public hop must ignore X-Forwarded-For"
    );

    listener.stop().await;
}

/// R2(1) + R2(3): Internal mTLS listener trusts `X-Intent-Tenant` and
/// `X-Forwarded-For` from the authenticated router, rejects untrusted client
/// certs, rejects wrong protocol version with 426, and returns 421 for
/// unserved or unmounted tenants.
#[tokio::test]
async fn internal_mtls_trusts_router_headers_and_rejects_untrusted_clients() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = MtlsFixture::generate();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        Some("intent.example"),
        None,
        Some("alpha"),
        Some(mtls.internal_config()),
    ))
    .await
    .unwrap();
    let (svc_a, bus_a, rev_a) = sqlite_tenant(dir.path(), "alpha").await;
    let (svc_b, bus_b, rev_b) = sqlite_tenant(dir.path(), "beta").await;
    let conn_a = ClientConnections::default();
    let conn_b = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &svc_a,
            bus: &bus_a,
            reverse: rev_a,
            connections: &conn_a,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    listener
        .mount_tenant(TenantMount {
            tenant: "beta",
            services: &svc_b,
            bus: &bus_b,
            reverse: rev_b,
            connections: &conn_b,
            router_fingerprint: None,
        })
        .await
        .unwrap();

    let internal_port = listener.internal_port().expect("internal mTLS bound");
    let tok_a = owner_token(&svc_a);
    let tok_b = owner_token(&svc_b);
    let proto = ROUTER_PROTOCOL_VERSION.to_string();

    // Rogue client cert is rejected at TLS handshake.
    let rogue_err = wss_internal(
        internal_port,
        mtls.rogue_client_config(),
        "/ws",
        Some(&tok_b),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "beta"),
        ],
    )
    .await;
    assert!(rogue_err.is_err(), "rogue CA client cert must be rejected");

    // Wrong router protocol version -> 426 Upgrade Required.
    let err_426 = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&tok_b),
        &[
            ("X-Intent-Router-Protocol", "99"),
            ("X-Intent-Tenant", "beta"),
        ],
    )
    .await
    .expect_err("incompatible router protocol must return 426");
    assert_eq!(refused_status(&err_426), Some(426));

    // Unserved tenant -> 421 Misdirected Request.
    let err_421 = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&tok_b),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "gamma"),
        ],
    )
    .await
    .expect_err("unserved tenant on internal hop must return 421");
    assert_eq!(refused_status(&err_421), Some(421));

    // Missing or empty X-Intent-Tenant on internal mTLS hop -> 400 Bad Request,
    // never falls back to default_tenant.
    let err_missing = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&tok_a),
        &[("X-Intent-Router-Protocol", &proto)],
    )
    .await
    .expect_err("missing X-Intent-Tenant on internal hop must be refused");
    assert_eq!(refused_status(&err_missing), Some(400));

    let err_empty = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&tok_a),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "   "),
        ],
    )
    .await
    .expect_err("empty X-Intent-Tenant on internal hop must be refused");
    assert_eq!(refused_status(&err_empty), Some(400));

    // Tenant A token refused for Tenant B on internal hop.
    let err_401 = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&tok_a),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "beta"),
        ],
    )
    .await
    .expect_err("tenant A token must be refused for tenant B on internal hop");
    assert_eq!(refused_status(&err_401), Some(401));

    // Authenticated router hop selects beta and adopts X-Forwarded-For.
    let mut ws = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&tok_b),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "beta"),
            ("X-Forwarded-For", "203.0.113.42, 10.0.0.1"),
        ],
    )
    .await
    .unwrap();
    result(&ws_rpc(&mut ws, 1, "workspace.list", json!({})).await);
    assert_eq!(
        listener.last_client_ip(),
        Some("203.0.113.42".parse::<IpAddr>().unwrap()),
        "internal mTLS hop must adopt trusted X-Forwarded-For"
    );

    // Unmounting beta returns 421 for beta while alpha keeps serving.
    listener.unmount_tenant("beta").await;
    let after_unmount = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&tok_b),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "beta"),
        ],
    )
    .await
    .expect_err("unmounted tenant must return 421");
    assert_eq!(refused_status(&after_unmount), Some(421));

    let mut ws_a = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&tok_a),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "alpha"),
        ],
    )
    .await
    .unwrap();
    result(&ws_rpc(&mut ws_a, 1, "workspace.list", json!({})).await);

    listener.stop().await;
}

/// R2(2): Origin check, local-only / loopback exemptions, guest caps, and
/// `/invite` rate limits on the router mTLS hop (where every TCP peer is the
/// router's loopback IP).
#[tokio::test]
async fn router_hop_enforces_origin_local_only_guest_caps_and_invite_throttle() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = MtlsFixture::generate();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        Some("intent.example"),
        None,
        None,
        Some(mtls.internal_config()),
    ))
    .await
    .unwrap();
    let (svc_a, bus_a, rev_a) = sqlite_tenant_with_guest_cap(dir.path(), "alpha", 1).await;
    let (svc_b, bus_b, rev_b) = sqlite_tenant_with_guest_cap(dir.path(), "beta", 1).await;
    let conn_a = ClientConnections::default();
    let conn_b = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &svc_a,
            bus: &bus_a,
            reverse: rev_a,
            connections: &conn_a,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    listener
        .mount_tenant(TenantMount {
            tenant: "beta",
            services: &svc_b,
            bus: &bus_b,
            reverse: rev_b,
            connections: &conn_b,
            router_fingerprint: None,
        })
        .await
        .unwrap();

    let internal_port = listener.internal_port().unwrap();
    let tok_a = owner_token(&svc_a);
    let proto = ROUTER_PROTOCOL_VERSION.to_string();

    // (2a) Origin check: evil origin AND another tenant's origin are rejected
    // with 403 even on router loopback hop; only this tenant's host is allowed.
    for disallowed in ["https://evil.example", "https://beta.intent.example"] {
        let bad_origin = wss_internal(
            internal_port,
            mtls.router_client_config(),
            "/ws",
            Some(&tok_a),
            &[
                ("X-Intent-Router-Protocol", &proto),
                ("X-Intent-Tenant", "alpha"),
                ("X-Forwarded-For", "203.0.113.10"),
                ("Origin", disallowed),
            ],
        )
        .await
        .expect_err("disallowed or cross-tenant origin must be rejected on router hop");
        assert_eq!(refused_status(&bad_origin), Some(403), "{disallowed}");
    }

    let mut ws_a = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&tok_a),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "alpha"),
            ("X-Forwarded-For", "127.0.0.1"),
            ("Origin", "https://alpha.intent.example"),
        ],
    )
    .await
    .unwrap();

    // (2b) Local-only / loopback exemptions: even though peer is 127.0.0.1 and
    // X-Forwarded-For is 127.0.0.1, server.pairingInfo and pairing.getInfo stay refused.
    for method in ["server.pairingInfo", "pairing.getInfo"] {
        let resp = ws_rpc(&mut ws_a, 10, method, json!({})).await;
        assert_eq!(
            resp["error"]["code"],
            json!(-32001),
            "{method} must stay local-only on router hop: {resp}"
        );
    }

    // (2c) Guest connection caps: per-tenant and per-principal, never conflated by router IP.
    let seed_guest = |services: &Services, login: &str| {
        let store = services.store().clone();
        let login = login.to_owned();
        async move {
            let ws_id = intent_core::WorkspaceId::new();
            store
                .insert_workspace(&intent_services::test_support::fixtures::workspace(&ws_id))
                .await
                .unwrap();
            let principal = intent_core::Principal {
                id: intent_core::PrincipalId::new(),
                identity: None,
                github_user_id: None,
                login: Some(login.clone()),
                display_name: Some(login),
                avatar_url: None,
                is_primary: false,
                created_at: intent_core::now_iso(),
                updated_at: intent_core::now_iso(),
            };
            store.upsert_principal(&principal).await.unwrap();
            store
                .add_workspace_member(
                    &ws_id,
                    &principal.id,
                    intent_core::WorkspaceRole::Collaborator,
                )
                .await
                .unwrap();
            let token = format!("guest-{}", uuid::Uuid::new_v4().simple());
            store
                .insert_principal_credential(
                    &principal.id,
                    &intent_transport::auth::hash_token(&token),
                )
                .await
                .unwrap();
            token
        }
    };
    let alpha_guest_tok = seed_guest(&svc_a, "guest-a").await;
    let beta_guest_tok = seed_guest(&svc_b, "guest-b").await;

    let _ga1 = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&alpha_guest_tok),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "alpha"),
            ("X-Forwarded-For", "198.51.100.1"),
        ],
    )
    .await
    .unwrap();
    // Second guest on alpha hits alpha's cap (503).
    let ga2 = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&alpha_guest_tok),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "alpha"),
            ("X-Forwarded-For", "198.51.100.2"),
        ],
    )
    .await
    .expect_err("second guest on alpha must hit alpha's guest cap");
    assert_eq!(refused_status(&ga2), Some(503));
    // Guest on beta is unaffected by alpha's cap even though both arrive from the same router IP.
    let _gb1 = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&beta_guest_tok),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "beta"),
            ("X-Forwarded-For", "198.51.100.3"),
        ],
    )
    .await
    .expect("beta's guest cap must be independent of alpha");

    // (2d) /invite rate limit (RedeemThrottle): exhausting alpha's /invite bucket
    // must NOT throttle beta's /invite endpoint.
    let mut inv_a = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/invite",
        None,
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "alpha"),
            ("X-Forwarded-For", "203.0.113.50"),
        ],
    )
    .await
    .unwrap();
    let mut throttled = false;
    for i in 1..=20 {
        let r = ws_rpc(
            &mut inv_a,
            i,
            "invite.inspect",
            json!({ "inviteId": "nope", "secret": "bad" }),
        )
        .await;
        if r["error"]["data"]["code"] == json!("invite-flow-busy") {
            throttled = true;
            break;
        }
    }
    assert!(throttled, "alpha's /invite throttle must trip under burst");

    let mut inv_b = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/invite",
        None,
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", "beta"),
            ("X-Forwarded-For", "203.0.113.51"),
        ],
    )
    .await
    .unwrap();
    let r_b = ws_rpc(
        &mut inv_b,
        1,
        "invite.inspect",
        json!({ "inviteId": "nope", "secret": "bad" }),
    )
    .await;
    assert_ne!(
        r_b["error"]["data"]["code"],
        json!("invite-flow-busy"),
        "beta's /invite throttle must not be affected by alpha: {r_b}"
    );

    listener.stop().await;
}

/// Pairing info and invite links name the tenant's public router host, port,
/// and certificate fingerprint.
#[tokio::test]
async fn pairing_and_invite_links_name_public_router_address() {
    let dir = tempfile::tempdir().unwrap();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        Some("intent.example"),
        Some(8443),
        None,
        None,
    ))
    .await
    .unwrap();
    let (svc_a, bus_a, rev_a) = sqlite_tenant(dir.path(), "alpha").await;
    let conn_a = ClientConnections::default();
    let router_fp = "AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99";
    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &svc_a,
            bus: &bus_a,
            reverse: rev_a,
            connections: &conn_a,
            router_fingerprint: Some(router_fp.to_owned()),
        })
        .await
        .unwrap();

    let port = listener.ws_port();
    let tok_a = owner_token(&svc_a);
    let mut ws = wss_public(
        port,
        "alpha.intent.example",
        "alpha.intent.example",
        "/ws",
        Some(&tok_a),
        &[],
    )
    .await
    .unwrap();

    // pairing.getSelfInfo advertises alpha.intent.example:8443 and router_fp.
    let self_info = ws_rpc(&mut ws, 1, "pairing.getSelfInfo", json!({})).await;
    let self_res = result(&self_info);
    assert_eq!(self_res["hosts"], json!(["alpha.intent.example"]));
    assert_eq!(self_res["port"], json!(8443));
    assert_eq!(self_res["fingerprint"], json!(router_fp));
    let uri = self_res["uri"].as_str().unwrap();
    assert!(uri.contains("host=alpha.intent.example"), "{uri}");
    assert!(uri.contains("port=8443"), "{uri}");
    assert!(uri.contains(&format!("fp={router_fp}")), "{uri}");

    // workspace.invite.list (through InviteLinkResolver) advertises alpha.intent.example:8443 and router_fp.
    let created = ws_rpc(&mut ws, 2, "workspace.create", json!({ "title": "WS" })).await;
    let ws_id = result(&created)["workspace"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let owner = svc_a.store().get_primary_principal().await.unwrap();
    svc_a
        .store()
        .insert_workspace_invite(&intent_core::WorkspaceInvite {
            id: "inv-router".into(),
            workspace_id: intent_core::WorkspaceId(ws_id.clone()),
            secret_hash: "unused".into(),
            secret: Some("s3cret".into()),
            created_by_principal_id: owner.id,
            pin_identity: None,
            pin_github_user_id: None,
            pin_login: None,
            created_at: intent_core::now_iso(),
            expires_at: "2999-01-01T00:00:00Z".into(),
            redeemed_at: None,
            redeemed_by_principal_id: None,
            revoked_at: None,
            redemption_count: 0,
        })
        .await
        .unwrap();
    let listed = ws_rpc(
        &mut ws,
        3,
        "workspace.invite.list",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    let rows = result(&listed)["invites"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{listed}");
    let inv_url = rows[0]["url"].as_str().unwrap();
    assert!(inv_url.contains("host=alpha.intent.example"), "{inv_url}");
    assert!(inv_url.contains("port=8443"), "{inv_url}");
    assert!(inv_url.contains(&format!("fp={router_fp}")), "{inv_url}");

    listener.stop().await;
}

/// R2(5): The default single-tenant setup keeps working unchanged (bare IP /
/// localhost WSS, local UDS socket, `GET /health`).
#[tokio::test]
async fn default_single_tenant_setup_keeps_working_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        None,
        None,
        Some(DEFAULT_TENANT),
        None,
    ))
    .await
    .unwrap();
    let (svc, bus, rev) = sqlite_tenant(dir.path(), DEFAULT_TENANT).await;
    let conn = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: DEFAULT_TENANT,
            services: &svc,
            bus: &bus,
            reverse: rev,
            connections: &conn,
            router_fingerprint: None,
        })
        .await
        .unwrap();

    let port = listener.ws_port();
    let tok = owner_token(&svc);

    // Bare localhost WSS (default tenant fallback).
    let mut ws = wss_public(port, "localhost", "127.0.0.1", "/ws", Some(&tok), &[])
        .await
        .unwrap();
    result(
        &ws_rpc(
            &mut ws,
            1,
            "workspace.create",
            json!({ "title": "Default WS" }),
        )
        .await,
    );

    // Local UDS works without token and serves server.pairingInfo.
    let mut uds = Uds::connect(listener.socket_path()).await;
    let pairing = uds.rpc(1, "server.pairingInfo", json!({})).await;
    assert_eq!(result(&pairing)["port"], json!(port));
    assert_eq!(result(&pairing)["token"], json!(tok));

    // GET /health returns 200 OK with aggregated client counts.
    let provider = Arc::new(intent_transport::ring_crypto_provider());
    let cfg = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyCert { provider }))
        .with_no_client_auth();
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut tls = tokio_rustls::TlsConnector::from(Arc::new(cfg))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    tls.write_all(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        .await
        .unwrap();
    let mut resp = String::new();
    tls.read_to_string(&mut resp).await.unwrap();
    assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");
    let body: Value = serde_json::from_str(resp.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(body["status"], json!("ok"));
    assert_eq!(body["clients"], json!(1));

    listener.stop().await;
}

/// GET `path` on the listener's public port and return (status line, body).
async fn https_get(port: u16, path: &str) -> (String, Value) {
    let provider = Arc::new(intent_transport::ring_crypto_provider());
    let cfg = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyCert { provider }))
        .with_no_client_auth();
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut tls = tokio_rustls::TlsConnector::from(Arc::new(cfg))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    tls.write_all(format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut resp = String::new();
    tls.read_to_string(&mut resp).await.unwrap();
    let (head, body) = resp.split_once("\r\n\r\n").unwrap();
    (
        head.lines().next().unwrap().to_owned(),
        serde_json::from_str(body).unwrap(),
    )
}

/// P5 §7.2: a process (here a replica: no tenant lease) whose NATS link has
/// been down for the grace fails `GET /ready` only while another process
/// reports NATS healthy; during a
/// cluster-wide outage it stays ready (never blackholes). `GET /health`
/// reports the link at once.
#[tokio::test]
async fn nats_loss_fails_ready_only_while_another_process_is_nats_healthy() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use intentd_server::nats_ready::{NatsReadiness, OtherHealthyProbe};

    let dir = tempfile::tempdir().unwrap();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        None,
        None,
        Some(DEFAULT_TENANT),
        None,
    ))
    .await
    .unwrap();
    let (svc, bus, rev) = sqlite_tenant(dir.path(), DEFAULT_TENANT).await;
    let conn = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: DEFAULT_TENANT,
            services: &svc,
            bus: &bus,
            reverse: rev,
            connections: &conn,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    let port = listener.ws_port();

    // Without NATS: ready, and /health says so.
    let (status, body) = https_get(port, "/health").await;
    assert!(status.contains("200"), "{status}");
    assert_eq!(body["nats"], json!("not_used"));

    let (link_tx, link_rx) = tokio::sync::watch::channel(true);
    let other_healthy = Arc::new(AtomicBool::new(true));
    let probe: OtherHealthyProbe = {
        let flag = other_healthy.clone();
        Arc::new(move || {
            let v = flag.load(Ordering::SeqCst);
            Box::pin(async move { v })
        })
    };
    // A zero grace: the debounce itself is unit-tested in nats_ready.
    listener.set_nats_readiness(NatsReadiness::new(
        link_rx,
        std::time::Duration::ZERO,
        probe,
    ));
    let (status, body) = https_get(port, "/ready").await;
    assert!(status.contains("200"), "{status}");
    assert_eq!(body["status"], json!("ready"));
    assert_eq!(
        https_get(port, "/health").await.1["nats"],
        json!("connected")
    );

    // NATS lost on this process while another is healthy: 503.
    link_tx.send_replace(false);
    let (status, body) = https_get(port, "/ready").await;
    assert!(status.contains("503"), "{status}");
    assert_eq!(
        body,
        json!({ "status": "degraded", "nats": "disconnected" })
    );
    assert_eq!(
        https_get(port, "/health").await.1["nats"],
        json!("disconnected")
    );

    // Cluster-wide outage: stays ready, /health still reports the loss.
    other_healthy.store(false, Ordering::SeqCst);
    assert!(https_get(port, "/ready").await.0.contains("200"));
    assert_eq!(
        https_get(port, "/health").await.1["nats"],
        json!("disconnected")
    );

    // Recovery.
    other_healthy.store(true, Ordering::SeqCst);
    link_tx.send_replace(true);
    assert!(https_get(port, "/ready").await.0.contains("200"));

    listener.stop().await;
}

/// P5 §7.2: the NATS `/ready` 503 never applies to a process holding a
/// tenant lease (the holder serves its tenants without NATS; today's
/// holder-sticky routing sends every client there). Once the lease is lost
/// (fence fired), the rule applies again.
#[tokio::test]
async fn nats_loss_never_makes_a_tenant_lease_holder_unready() {
    use intent_core::tenant_fence::TenantFence;
    use intentd_server::nats_ready::{NatsReadiness, OtherHealthyProbe};

    let dir = tempfile::tempdir().unwrap();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        None,
        None,
        Some(DEFAULT_TENANT),
        None,
    ))
    .await
    .unwrap();
    let (svc, bus, rev) = sqlite_tenant(dir.path(), DEFAULT_TENANT).await;
    let conn = ClientConnections::default();
    let fence = TenantFence::new();
    listener
        .mount_tenant_with_fence(
            TenantMount {
                tenant: DEFAULT_TENANT,
                services: &svc,
                bus: &bus,
                reverse: rev,
                connections: &conn,
                router_fingerprint: None,
            },
            Some(fence.clone()),
        )
        .await
        .unwrap();
    let port = listener.ws_port();

    // NATS down past the grace while another process reports it healthy.
    let (_link_tx, link_rx) = tokio::sync::watch::channel(false);
    let probe: OtherHealthyProbe = Arc::new(|| Box::pin(async { true }));
    listener.set_nats_readiness(NatsReadiness::new(
        link_rx,
        std::time::Duration::ZERO,
        probe,
    ));

    let (status, body) = https_get(port, "/ready").await;
    assert!(
        status.contains("200"),
        "the lease holder stays ready: {status}"
    );
    assert_eq!(body["status"], json!("ready"));
    assert_eq!(
        https_get(port, "/health").await.1["nats"],
        json!("disconnected")
    );

    // Lease lost: the process is no longer a holder, so the rule applies.
    assert!(fence.fire("lease lost"));
    let (status, body) = https_get(port, "/ready").await;
    assert!(status.contains("503"), "{status}");
    assert_eq!(
        body,
        json!({ "status": "degraded", "nats": "disconnected" })
    );

    listener.stop().await;
}

/// Regression test for standalone `INTENTD_SERVER_PUBLIC_HOSTS` without
/// `INTENTD_SERVER_PUBLIC_DOMAIN`: dialing the advertised public hostname
/// routes to the default tenant instead of returning 421.
#[tokio::test]
async fn standalone_public_host_routes_to_default_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = multi_config(dir.path(), None, None, Some(DEFAULT_TENANT), None);
    cfg.router.public_hosts = vec!["server.example.com".to_owned()];
    let listener = MultiTenantListener::start(cfg).await.unwrap();
    let (svc, bus, rev) = sqlite_tenant(dir.path(), DEFAULT_TENANT).await;
    let conn = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: DEFAULT_TENANT,
            services: &svc,
            bus: &bus,
            reverse: rev,
            connections: &conn,
            router_fingerprint: None,
        })
        .await
        .unwrap();

    let port = listener.ws_port();
    let tok = owner_token(&svc);
    let mut ws = wss_public(
        port,
        "server.example.com",
        "server.example.com",
        "/ws",
        Some(&tok),
        &[],
    )
    .await
    .expect("configured standalone public host must route to default tenant");
    result(&ws_rpc(&mut ws, 1, "workspace.list", json!({})).await);

    listener.stop().await;
}

/// Regression test for partial-bind recovery: an unavailable specific
/// non-loopback interface (`AddrNotAvailable`) is skipped and retried while
/// loopback still binds and serves connections; once the interface recovers,
/// existing and subsequently mounted tenants advertise the recovered address
/// in pairing info.
#[tokio::test]
async fn partial_bind_skips_unavailable_interface_and_serves_loopback() {
    let dir = tempfile::tempdir().unwrap();
    let recovered = "203.0.113.254".parse::<IpAddr>().unwrap();
    let mut cfg = multi_config(dir.path(), None, None, Some(DEFAULT_TENANT), None);
    cfg.listen.bind_addresses = vec![recovered, IpAddr::from([127, 0, 0, 1])];
    let listener = MultiTenantListener::start(cfg)
        .await
        .expect("unavailable specific interface must be skipped when loopback binds");
    assert_eq!(
        listener.bound_addresses(),
        vec![IpAddr::from([127, 0, 0, 1])]
    );

    let (svc, bus, rev) = sqlite_tenant(dir.path(), DEFAULT_TENANT).await;
    let conn = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: DEFAULT_TENANT,
            services: &svc,
            bus: &bus,
            reverse: rev,
            connections: &conn,
            router_fingerprint: None,
        })
        .await
        .unwrap();

    let port = listener.ws_port();
    let tok = owner_token(&svc);
    let mut ws = wss_public(port, "localhost", "127.0.0.1", "/ws", Some(&tok), &[])
        .await
        .unwrap();
    result(&ws_rpc(&mut ws, 1, "workspace.list", json!({})).await);

    // Before recovery: listener is loopback-only, so pairing.getInfo refuses
    // and server.pairingInfo omits the unavailable address.
    let mut uds = Uds::connect(listener.socket_path()).await;
    let before = uds.rpc(1, "pairing.getInfo", json!({})).await;
    assert!(
        before.get("error").is_some(),
        "loopback-only listener must not mint pairing info before recovery: {before}"
    );
    let before_server = uds.rpc(2, "server.pairingInfo", json!({})).await;
    assert!(
        !result(&before_server)["localIps"]
            .as_array()
            .unwrap()
            .contains(&json!("203.0.113.254")),
        "{before_server}"
    );

    // After recovery: existing tenant's pairing.getInfo and server.pairingInfo
    // immediately advertise the recovered address, and a subsequently mounted
    // tenant inherits it too.
    listener.record_recovered_public_address(recovered);
    assert_eq!(
        listener.bound_addresses(),
        vec![IpAddr::from([127, 0, 0, 1]), recovered]
    );
    let after = uds.rpc(3, "pairing.getInfo", json!({})).await;
    assert_eq!(result(&after)["hosts"], json!(["203.0.113.254"]), "{after}");
    let after_server = uds.rpc(4, "server.pairingInfo", json!({})).await;
    assert_eq!(
        result(&after_server)["localIps"],
        json!(["203.0.113.254"]),
        "{after_server}"
    );

    let (svc_later, bus_later, rev_later) = sqlite_tenant(dir.path(), "later").await;
    let conn_later = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "later",
            services: &svc_later,
            bus: &bus_later,
            reverse: rev_later,
            connections: &conn_later,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    let tok_later = owner_token(&svc_later);
    let mut ws_later = wss_public(
        port,
        "later.example.test",
        "later.example.test",
        "/ws",
        Some(&tok_later),
        &[],
    )
    .await
    .unwrap();
    let later_info = ws_rpc(&mut ws_later, 1, "pairing.getSelfInfo", json!({})).await;
    assert_eq!(
        result(&later_info)["hosts"],
        json!(["203.0.113.254"]),
        "{later_info}"
    );

    listener.stop().await;
}

/// Postgres-gated multi-tenant test: two real Postgres tenants served through
/// one `MultiTenantListener` isolate credentials and workspaces, and firing
/// one tenant's fence closes only that tenant's connections.
#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_two_tenants_on_one_listener_isolate_credentials_and_fences() {
    let Some(url) = std::env::var("INTENT_STORE_TEST_PG_URL").ok() else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").is_err(),
            "INTENT_STORE_REQUIRE_PG is set without INTENT_STORE_TEST_PG_URL"
        );
        return;
    };
    let pool = intent_store::postgres::connect(&url, 8).await.unwrap();
    let keyring = Arc::new(intent_store::postgres::SecretKeyring::new("k1", &[7u8; 32]).unwrap());
    let dir = tempfile::tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let tenant_a = format!("r2-a-{}", &suffix[..8]);
    let tenant_b = format!("r2-b-{}", &suffix[..8]);
    let instance = format!("r2-inst-{}", &suffix[..8]);

    let mut served_a = intentd_server::serve::serve_tenant(
        pool.clone(),
        &tenant_a,
        dir.path(),
        &instance,
        lease_timing::lease_timing(),
        keyring.clone(),
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .unwrap();
    let mut served_b = intentd_server::serve::serve_tenant(
        pool.clone(),
        &tenant_b,
        dir.path(),
        &instance,
        lease_timing::lease_timing(),
        keyring.clone(),
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .unwrap();

    let mtls = MtlsFixture::generate();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        Some("intent.example"),
        None,
        None,
        Some(mtls.internal_config()),
    ))
    .await
    .unwrap();
    listener
        .mount_tenant(TenantMount {
            tenant: served_a.tenant(),
            services: served_a.services(),
            bus: served_a.bus(),
            reverse: served_a.reverse().clone(),
            connections: served_a.connections(),
            router_fingerprint: None,
        })
        .await
        .unwrap();
    listener
        .mount_tenant(TenantMount {
            tenant: served_b.tenant(),
            services: served_b.services(),
            bus: served_b.bus(),
            reverse: served_b.reverse().clone(),
            connections: served_b.connections(),
            router_fingerprint: None,
        })
        .await
        .unwrap();

    let tok_a = owner_token(served_a.services());
    let tok_b = owner_token(served_b.services());
    let port = listener.ws_port();
    let internal_port = listener.internal_port().unwrap();
    let proto = ROUTER_PROTOCOL_VERSION.to_string();

    // Cross-tenant credential refused on public & internal hops.
    let host_b = format!("{tenant_b}.intent.example");
    let err = wss_public(port, &host_b, &host_b, "/ws", Some(&tok_a), &[])
        .await
        .expect_err("tenant A token must be refused for tenant B");
    assert_eq!(refused_status(&err), Some(401));

    // Both tenants connect over mTLS internal hop.
    let mut ws_a = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&tok_a),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", &tenant_a),
            ("X-Forwarded-For", "203.0.113.1"),
        ],
    )
    .await
    .unwrap();
    let mut ws_b = wss_internal(
        internal_port,
        mtls.router_client_config(),
        "/ws",
        Some(&tok_b),
        &[
            ("X-Intent-Router-Protocol", &proto),
            ("X-Intent-Tenant", &tenant_b),
            ("X-Forwarded-For", "203.0.113.2"),
        ],
    )
    .await
    .unwrap();

    // Firing tenant A's fence closes ws_a while ws_b keeps working.
    served_a.fence().fire("r2 test fence");
    common::ws_ends(&mut ws_a).await;
    result(&ws_rpc(&mut ws_b, 1, "workspace.list", json!({})).await);

    listener.stop().await;
    let _ = served_a.stopped().await;
    served_b.fence().fire("r2 test cleanup");
    let _ = served_b.stopped().await;
    let _ = served_a.lease().release().await;
    let _ = served_b.lease().release().await;
}

/// Mount `tenant` as a cloud tenant (`TenantKind::Cloud`), its secret store
/// holding a legacy owner token and its store a member's per-principal
/// credential from before (as if it had once been served self-hosted).
/// Returns the planted owner token and member token.
async fn plant_cloud_credentials(services: &Services) -> (String, String) {
    let owner = "c".repeat(64);
    services
        .secret_source()
        .store(TOKEN_ACCOUNT, &owner)
        .expect("plant the legacy owner token");
    let member = intent_core::Principal {
        id: intent_core::PrincipalId::new(),
        identity: None,
        github_user_id: None,
        login: None,
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: intent_core::now_iso(),
        updated_at: intent_core::now_iso(),
    };
    let store = services.store();
    store.upsert_principal(&member).await.unwrap();
    sqlx::query("INSERT INTO host_member (principal_id, added_at) VALUES (?, ?)")
        .bind(member.id.as_str())
        .bind(intent_core::now_iso())
        .execute(store.write_pool())
        .await
        .unwrap();
    let member_token = "d".repeat(64);
    store
        .insert_principal_credential(&member.id, &intent_transport::hash_token(&member_token))
        .await
        .unwrap();
    (owner, member_token)
}

/// A3b (monorepo cloud accounts design §6.8 and §12): a cloud tenant
/// refuses the legacy owner token, a member's per-principal bearer
/// credential and `?token=` (`401` on the router mTLS hop, `403` on the
/// public hop, which admits no sign-in at all), answers `/invite` with `404`
/// and refuses `/tunnel` (`403`), on both hops. Its
/// mount creates no owner token. A self-hosted tenant mounted beside it on
/// the same listener keeps every path (the control).
#[tokio::test]
async fn a_cloud_tenant_refuses_every_credential_path_beside_a_self_hosted_one() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = MtlsFixture::generate();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        Some("intent.example"),
        None,
        None,
        Some(mtls.internal_config()),
    ))
    .await
    .unwrap();
    let (cloud, cloud_bus, cloud_rev) = sqlite_tenant(dir.path(), "cloud").await;
    let cloud = cloud.with_tenant_kind(intent_core::TenantKind::Cloud);
    let (owner_planted, member_token) = plant_cloud_credentials(&cloud).await;
    let (fresh, fresh_bus, fresh_rev) = sqlite_tenant(dir.path(), "fresh").await;
    let fresh = fresh.with_tenant_kind(intent_core::TenantKind::Cloud);
    let (own, own_bus, own_rev) = sqlite_tenant(dir.path(), "own").await;
    let (cloud_conn, fresh_conn, own_conn) = (
        ClientConnections::default(),
        ClientConnections::default(),
        ClientConnections::default(),
    );
    for (tenant, services, bus, reverse, connections) in [
        ("cloud", &cloud, &cloud_bus, cloud_rev, &cloud_conn),
        ("fresh", &fresh, &fresh_bus, fresh_rev, &fresh_conn),
        ("own", &own, &own_bus, own_rev, &own_conn),
    ] {
        listener
            .mount_tenant(TenantMount {
                tenant,
                services,
                bus,
                reverse,
                connections,
                router_fingerprint: None,
            })
            .await
            .unwrap();
    }
    assert_eq!(
        fresh.secret_source().load(TOKEN_ACCOUNT).unwrap(),
        None,
        "a cloud tenant's mount creates no owner token"
    );
    let port = listener.ws_port();
    let host = "cloud.intent.example";

    // Public hop: every credential path is refused, before any credential
    // is read (`403`: a cloud tenant admits sign-ins over the router hop
    // only).
    for (case, token) in [
        (
            "the legacy owner token by query",
            Some(owner_planted.as_str()),
        ),
        ("a member credential by query", Some(member_token.as_str())),
        ("no credential", None),
    ] {
        let err = wss_public(port, host, host, "/ws", token, &[])
            .await
            .expect_err(case);
        assert_eq!(refused_status(&err), Some(403), "{case}");
    }
    for (case, token) in [
        ("the legacy owner token by header", &owner_planted),
        ("a member credential by header", &member_token),
    ] {
        let bearer = format!("Bearer {token}");
        let err = wss_public(port, host, host, "/ws", None, &[("Authorization", &bearer)])
            .await
            .expect_err(case);
        assert_eq!(refused_status(&err), Some(403), "{case}");
    }
    let err = wss_public(port, host, host, "/invite", None, &[])
        .await
        .expect_err("/invite");
    assert_eq!(refused_status(&err), Some(404), "/invite is not served");
    let err = wss_public(port, host, host, "/tunnel", Some(&owner_planted), &[])
        .await
        .expect_err("/tunnel");
    assert_eq!(refused_status(&err), Some(403), "/tunnel is off");

    // Router mTLS hop: the same refusals.
    let internal = listener.internal_port().expect("internal mTLS bound");
    let proto = ROUTER_PROTOCOL_VERSION.to_string();
    let routed = [
        ("X-Intent-Router-Protocol", proto.as_str()),
        ("X-Intent-Tenant", "cloud"),
    ];
    for (path, token, want) in [
        ("/ws", Some(owner_planted.as_str()), 401),
        ("/ws", Some(member_token.as_str()), 401),
        ("/invite", None, 404),
        ("/tunnel", Some(owner_planted.as_str()), 403),
    ] {
        let err = wss_internal(internal, mtls.router_client_config(), path, token, &routed)
            .await
            .expect_err(path);
        assert_eq!(refused_status(&err), Some(want), "router hop {path}");
    }

    // The self-hosted tenant beside it keeps its owner token, `/invite` and
    // `/tunnel`.
    let own_host = "own.intent.example";
    let own_token = owner_token(&own);
    let mut ws = wss_public(port, own_host, own_host, "/ws", Some(&own_token), &[])
        .await
        .expect("a self-hosted tenant admits its owner token");
    let listed = ws_rpc(&mut ws, 1, "workspace.list", json!({})).await;
    assert!(result(&listed)["workspaces"].is_array(), "{listed}");
    wss_public(port, own_host, own_host, "/invite", None, &[])
        .await
        .expect("a self-hosted tenant serves /invite");
    wss_public(port, own_host, own_host, "/tunnel", Some(&own_token), &[])
        .await
        .expect("a self-hosted tenant serves /tunnel");

    listener.stop().await;
}

/// A cloud tenant is never the default tenant: the local socket serves the
/// default tenant without a credential, so mounting a cloud tenant there is
/// refused before anything is served.
#[tokio::test]
async fn a_cloud_tenant_cannot_be_the_default_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let listener = MultiTenantListener::start(multi_config(dir.path(), None, None, None, None))
        .await
        .unwrap();
    let (svc, bus, reverse) = sqlite_tenant(dir.path(), DEFAULT_TENANT).await;
    let svc = svc.with_tenant_kind(intent_core::TenantKind::Cloud);
    let connections = ClientConnections::default();
    let refused = listener
        .mount_tenant(TenantMount {
            tenant: DEFAULT_TENANT,
            services: &svc,
            bus: &bus,
            reverse,
            connections: &connections,
            router_fingerprint: None,
        })
        .await
        .expect_err("a cloud tenant cannot be the default tenant");
    assert!(refused.contains("cloud"), "{refused}");
    assert!(
        !dir.path().join("server.sock").exists(),
        "no local socket is bound for it"
    );
    listener.stop().await;
}

/// A3a red-first (A0 §12): a cloud sign-in is admitted only over the router
/// mTLS hop (the public hop is `403`), with the token's tenant (another
/// tenant's token is `403`) and only from `Authorization` (`?token=` or a
/// bearer subprotocol is `401`). The user is mirrored as a host member: an
/// admin is a host administrator and a member is not. A revoked session's
/// open connection closes, and its token no longer upgrades.
#[tokio::test]
async fn cloud_sign_ins_bind_mirrored_members_over_the_router_hop_only() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = MtlsFixture::generate();
    let fixture = cloud_fixture::CloudFixture::new();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        Some("intent.example"),
        None,
        None,
        Some(mtls.internal_config()),
    ))
    .await
    .unwrap();
    let (cloud, cloud_bus, cloud_rev) = sqlite_tenant(dir.path(), "cloud").await;
    let cloud = cloud
        .with_tenant_kind(intent_core::TenantKind::Cloud)
        .with_cloud_authority(fixture.authority(), "cloud");
    let connections = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "cloud",
            services: &cloud,
            bus: &cloud_bus,
            reverse: cloud_rev,
            connections: &connections,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    let internal = listener.internal_port().expect("internal mTLS bound");
    let proto = ROUTER_PROTOCOL_VERSION.to_string();
    let routed = |bearer: &str| {
        vec![
            ("X-Intent-Router-Protocol".to_owned(), proto.clone()),
            ("X-Intent-Tenant".to_owned(), "cloud".to_owned()),
            ("Authorization".to_owned(), format!("Bearer {bearer}")),
        ]
    };
    let dial = |headers: Vec<(String, String)>, token_query: Option<String>| {
        let config = mtls.router_client_config();
        async move {
            let pairs: Vec<(&str, &str)> = headers
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            wss_internal(internal, config, "/ws", token_query.as_deref(), &pairs).await
        }
    };

    let admin = fixture.token("cloud", "u-admin", "s-admin", true);
    let member = fixture.token("cloud", "u-member", "s-member", false);

    // The public hop never admits a cloud sign-in.
    let host = "cloud.intent.example";
    let bearer = format!("Bearer {admin}");
    let err = wss_public(
        listener.ws_port(),
        host,
        host,
        "/ws",
        None,
        &[("Authorization", &bearer)],
    )
    .await
    .expect_err("public hop");
    assert_eq!(refused_status(&err), Some(403), "public hop");

    // Another tenant's token, a query token and a bearer subprotocol.
    let other = fixture.token("other", "u-admin", "s-admin", true);
    let err = dial(routed(&other), None).await.expect_err("other tenant");
    assert_eq!(refused_status(&err), Some(403), "another tenant's token");
    let err = dial(routed(&admin)[..2].to_vec(), Some(admin.clone()))
        .await
        .expect_err("query token");
    assert_eq!(refused_status(&err), Some(401), "?token=");
    let mut smuggled = routed(&admin);
    smuggled.push((
        "Sec-WebSocket-Protocol".to_owned(),
        format!("intent.v1, intent.bearer.{admin}"),
    ));
    let err = dial(smuggled, None).await.expect_err("bearer subprotocol");
    assert_eq!(refused_status(&err), Some(401), "bearer subprotocol");
    let mut shouted = routed(&admin);
    shouted.push((
        "Sec-WebSocket-Protocol".to_owned(),
        format!("Intent.Bearer.{admin}"),
    ));
    let err = dial(shouted, None).await.expect_err("bearer subprotocol");
    assert_eq!(
        refused_status(&err),
        Some(401),
        "bearer subprotocol, any case"
    );
    let err = dial(routed("not-a-jwt"), None).await.expect_err("garbage");
    assert_eq!(refused_status(&err), Some(401), "a malformed token");

    // The admin is a host administrator; the member is not.
    let mut admin_ws = dial(routed(&admin), None).await.expect("admin admitted");
    let listed = ws_rpc(&mut admin_ws, 1, "host.members.list", json!({})).await;
    let members = result(&listed)["members"].as_array().cloned().unwrap();
    let roles: Vec<(&str, &str)> = members
        .iter()
        .map(|m| {
            (
                m["displayName"].as_str().unwrap_or_default(),
                m["hostRole"].as_str().unwrap_or_default(),
            )
        })
        .collect();
    assert!(
        roles.contains(&("u-admin name", "owner")),
        "the admin is mirrored as an administrator: {listed}"
    );
    let mut member_ws = dial(routed(&member), None).await.expect("member admitted");
    let refused = ws_rpc(&mut member_ws, 2, "host.members.list", json!({})).await;
    assert!(
        refused.get("error").is_some(),
        "a member is not an administrator: {refused}"
    );
    let store = cloud.store();
    let mirrored = store
        .list_mirrored_host_members("intent", "cloud.intentapp.dev")
        .await
        .unwrap();
    let mut mirrored: Vec<_> = mirrored
        .iter()
        .map(|m| (m.external_user_id.clone(), m.role))
        .collect();
    mirrored.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        mirrored,
        vec![
            ("u-admin".to_owned(), intent_core::HostMemberRole::Admin),
            ("u-member".to_owned(), intent_core::HostMemberRole::Member),
        ]
    );

    // Revoking the member's session closes its open connection, and the
    // token no longer upgrades; the admin's session is untouched.
    fixture.revoke("s-member");
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        common::ws_ends(&mut member_ws),
    )
    .await
    .expect("the revoked session's connection closes");
    let err = dial(routed(&member), None).await.expect_err("revoked");
    assert_eq!(refused_status(&err), Some(401), "a revoked session");
    result(&ws_rpc(&mut admin_ws, 3, "host.members.list", json!({})).await);

    // A newer token says the admin is now a member: signing in with it
    // moves the mirrored role, and the connection admitted as an
    // administrator closes.
    let demoted = fixture.token("cloud", "u-admin", "s-admin-2", false);
    let mut demoted_ws = dial(routed(&demoted), None)
        .await
        .expect("demoted admitted");
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        common::ws_ends(&mut admin_ws),
    )
    .await
    .expect("the connection admitted under the old role closes");
    let refused = ws_rpc(&mut demoted_ws, 4, "host.members.list", json!({})).await;
    assert!(
        refused.get("error").is_some(),
        "the demoted user is not an administrator: {refused}"
    );

    listener.stop().await;
}

/// A3a red-first (A0 §12): the membership reconcile removes a member the
/// account API no longer lists even when no revocation arrived (NATS
/// missed it): the member's open connection closes and the admin stays. A
/// role the account API changed moves the mirror too, and the connection
/// admitted under the old role closes.
#[tokio::test]
async fn the_membership_reconcile_removes_a_member_nats_missed() {
    use intent_core::HostMemberRole::{Admin, Member};
    let dir = tempfile::tempdir().unwrap();
    let mtls = MtlsFixture::generate();
    let fixture = cloud_fixture::CloudFixture::new();
    let listener = MultiTenantListener::start(multi_config(
        dir.path(),
        Some("intent.example"),
        None,
        None,
        Some(mtls.internal_config()),
    ))
    .await
    .unwrap();
    let (cloud, cloud_bus, cloud_rev) = sqlite_tenant(dir.path(), "cloud").await;
    let cloud = cloud
        .with_tenant_kind(intent_core::TenantKind::Cloud)
        .with_cloud_authority(fixture.authority(), "cloud");
    let connections = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "cloud",
            services: &cloud,
            bus: &cloud_bus,
            reverse: cloud_rev,
            connections: &connections,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    let internal = listener.internal_port().expect("internal mTLS bound");
    let proto = ROUTER_PROTOCOL_VERSION.to_string();
    let dial = |token: String| {
        let config = mtls.router_client_config();
        let headers = [
            ("X-Intent-Router-Protocol".to_owned(), proto.clone()),
            ("X-Intent-Tenant".to_owned(), "cloud".to_owned()),
            ("Authorization".to_owned(), format!("Bearer {token}")),
        ];
        async move {
            let pairs: Vec<(&str, &str)> = headers
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            wss_internal(internal, config, "/ws", None, &pairs).await
        }
    };
    let mirrored = || async {
        let mut rows: Vec<_> = cloud
            .store()
            .list_mirrored_host_members("intent", "cloud.intentapp.dev")
            .await
            .unwrap()
            .into_iter()
            .map(|m| (m.external_user_id, m.role))
            .collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    };

    fixture.list_member("u-admin", Admin);
    fixture.list_member("u-member", Member);
    let mut admin_ws = dial(fixture.token("cloud", "u-admin", "s-admin", true))
        .await
        .expect("admin admitted");
    let mut member_ws = dial(fixture.token("cloud", "u-member", "s-member", false))
        .await
        .expect("member admitted");
    let unchanged = cloud.reconcile_cloud_members().await.unwrap();
    assert!(
        unchanged.removed.is_empty() && unchanged.role_changed.is_empty(),
        "{unchanged:?}"
    );

    // The account API drops the member and NATS never says so.
    fixture.unlist_member("u-member");
    let changed = cloud.reconcile_cloud_members().await.unwrap();
    assert_eq!(changed.removed, vec!["u-member".to_owned()]);
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        common::ws_ends(&mut member_ws),
    )
    .await
    .expect("the removed member's connection closes");
    assert_eq!(mirrored().await, vec![("u-admin".to_owned(), Admin)]);
    result(&ws_rpc(&mut admin_ws, 1, "host.members.list", json!({})).await);

    // The account API demotes the admin: the mirror follows, and the
    // connection admitted as an administrator closes.
    fixture.list_member("u-admin", Member);
    let changed = cloud.reconcile_cloud_members().await.unwrap();
    assert_eq!(changed.role_changed, vec!["u-admin".to_owned()]);
    assert_eq!(mirrored().await, vec![("u-admin".to_owned(), Member)]);
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        common::ws_ends(&mut admin_ws),
    )
    .await
    .expect("the demoted admin's connection closes");

    // The admin is promoted again and signs in, then demoted.
    fixture.list_member("u-admin", Admin);
    let _promoted_ws = dial(fixture.token("cloud", "u-admin", "s-admin-3", true))
        .await
        .expect("promoted admin admitted");
    fixture.list_member("u-admin", Member);

    // The reconcile reads the account API now, but the answer is held
    // while two sign-ins land after it: a new member, and the admin,
    // promoted once more. Neither may be undone by the older list.
    let pause = fixture.hold_member_fetch();
    let mut reconcile = Box::pin(cloud.reconcile_cloud_members());
    assert!(
        pause.reached(&mut reconcile).await.is_none(),
        "the reconcile reaches the member fetch"
    );
    fixture.list_member("u-late", Member);
    let mut late_ws = dial(fixture.token("cloud", "u-late", "s-late", false))
        .await
        .expect("late member admitted");
    fixture.list_member("u-admin", Admin);
    let mut readmitted_ws = dial(fixture.token("cloud", "u-admin", "s-admin-4", true))
        .await
        .expect("re-promoted admin admitted");
    pause.release();
    let changed = reconcile.await.unwrap();
    assert!(
        changed.removed.is_empty() && changed.role_changed.is_empty(),
        "{changed:?}"
    );
    assert_eq!(
        mirrored().await,
        vec![("u-admin".to_owned(), Admin), ("u-late".to_owned(), Member)]
    );
    result(&ws_rpc(&mut late_ws, 1, "workspace.list", json!({})).await);
    result(&ws_rpc(&mut readmitted_ws, 1, "host.members.list", json!({})).await);

    // A token minted before the member's newest role cannot sign in with
    // the older role.
    let stale = fixture.token("cloud", "u-late", "s-late-2", false);
    fixture.list_member("u-late", Admin);
    let _late_admin = dial(fixture.token("cloud", "u-late", "s-late-3", true))
        .await
        .expect("late member promoted");
    let err = dial(stale).await.expect_err("a stale role is refused");
    assert_eq!(refused_status(&err), Some(401));

    listener.stop().await;
}

/// A3a red-first (A0 §12): a cloud tenant served by a holder and a replica
/// (Postgres). When the account API removes a member, the revocation the
/// feed delivers closes the member's connections on both processes, its
/// token no longer upgrades, and the holder's membership reconcile, woken
/// by the revocation, removes the member's mirror. The admin stays.
#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_a_removed_cloud_member_closes_on_the_holder_and_a_replica() {
    use intent_core::HostMemberRole::{Admin, Member};
    let Some(url) = std::env::var("INTENT_STORE_TEST_PG_URL").ok() else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").is_err(),
            "INTENT_STORE_REQUIRE_PG is set without INTENT_STORE_TEST_PG_URL"
        );
        return;
    };
    let pool = intent_store::postgres::connect(&url, 8).await.unwrap();
    intent_store::postgres::migrate(&pool).await.unwrap();
    let keyring = Arc::new(intent_store::postgres::SecretKeyring::new("k1", &[7u8; 32]).unwrap());
    let dir = tempfile::tempdir().unwrap();
    let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
    let tenant = format!("cloud-{suffix}");
    let fixture = cloud_fixture::CloudFixture::new();
    // Every cloud tenant this process opens from now on takes it.
    intentd_server::cloud_auth::install_cloud_authority(fixture.authority()).unwrap();
    fixture.list_member("u-admin", Admin);
    fixture.list_member("u-member", Member);

    let holder_dir = dir.path().join("holder");
    let replica_dir = dir.path().join("replica");
    let mut served = intentd_server::serve::serve_tenant_with_kind(
        pool.clone(),
        &tenant,
        &holder_dir,
        &format!("holder-{suffix}"),
        lease_timing::lease_timing(),
        intent_services::retention::TenantSweepTiming::default(),
        keyring.clone(),
        intent_store::OrchestratorOnly::for_tests(),
        intent_core::TenantKind::Cloud,
    )
    .await
    .unwrap();
    let replica = intentd_server::serve::serve_replica_with_kind(
        pool.clone(),
        &tenant,
        &replica_dir,
        &format!("replica-{suffix}"),
        keyring,
        intent_store::OrchestratorOnly::for_tests(),
        intentd_server::serve::ReplicaTiming::default(),
        intent_core::TenantKind::Cloud,
    )
    .await
    .unwrap();
    let mtls = MtlsFixture::generate();
    let mut listeners = Vec::new();
    for (name, services, bus, reverse, connections) in [
        (
            "holder-listener",
            served.services(),
            served.bus(),
            served.reverse().clone(),
            served.connections(),
        ),
        (
            "replica-listener",
            replica.services(),
            replica.bus(),
            replica.reverse().clone(),
            replica.connections(),
        ),
    ] {
        let listener = MultiTenantListener::start(multi_config(
            &dir.path().join(name),
            Some("intent.example"),
            None,
            None,
            Some(mtls.internal_config()),
        ))
        .await
        .unwrap();
        listener
            .mount_tenant(TenantMount {
                tenant: &tenant,
                services,
                bus,
                reverse,
                connections,
                router_fingerprint: None,
            })
            .await
            .unwrap();
        listeners.push(listener);
    }
    let proto = ROUTER_PROTOCOL_VERSION.to_string();
    let dial = |port: u16, token: String| {
        let config = mtls.router_client_config();
        let headers = [
            ("X-Intent-Router-Protocol".to_owned(), proto.clone()),
            ("X-Intent-Tenant".to_owned(), tenant.clone()),
            ("Authorization".to_owned(), format!("Bearer {token}")),
        ];
        async move {
            let pairs: Vec<(&str, &str)> = headers
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            wss_internal(port, config, "/ws", None, &pairs).await
        }
    };
    let holder_port = listeners[0].internal_port().unwrap();
    let replica_port = listeners[1].internal_port().unwrap();
    let admin = fixture.token(&tenant, "u-admin", "s-admin", true);
    let member = fixture.token(&tenant, "u-member", "s-member", false);

    let mut admin_ws = dial(holder_port, admin.clone())
        .await
        .expect("admin on the holder");
    let mut on_holder = dial(holder_port, member.clone())
        .await
        .expect("member on the holder");
    let mut on_replica = dial(replica_port, member.clone())
        .await
        .expect("member on the replica");
    // A round trip on each proves the connection is live. This replica has
    // no forwarding, so it answers that only the lease holder runs the call.
    let on_replica_reply = ws_rpc(&mut on_replica, 1, "workspace.list", json!({})).await;
    assert_eq!(
        on_replica_reply["error"]["data"]["code"], "owner-required",
        "{on_replica_reply}"
    );
    result(&ws_rpc(&mut on_holder, 1, "workspace.list", json!({})).await);

    fixture.remove_member(&tenant, "u-member");
    for (ws, side) in [(&mut on_holder, "holder"), (&mut on_replica, "replica")] {
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
            common::ws_ends(ws),
        )
        .await
        .unwrap_or_else(|_| panic!("the removed member's connection closes on the {side}"));
    }
    for port in [holder_port, replica_port] {
        let err = dial(port, member.clone()).await.expect_err("removed");
        assert_eq!(refused_status(&err), Some(401), "a removed member's token");
    }

    // The holder's reconcile, woken by the revocation, drops the mirror.
    let store = served.services().store().clone();
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async {
            loop {
                let mirrored = store
                    .list_mirrored_host_members("intent", "cloud.intentapp.dev")
                    .await
                    .unwrap();
                if mirrored.iter().all(|m| m.external_user_id != "u-member") {
                    return mirrored;
                }
                // timing-guard: polls a store row another task writes; the timeout bounds it
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        },
    )
    .await
    .expect("the reconcile removes the member's mirror");
    result(&ws_rpc(&mut admin_ws, 2, "host.members.list", json!({})).await);

    drop(admin_ws);
    for listener in listeners {
        listener.stop().await;
    }
    replica.shutdown().await;
    served.fence().fire("test done");
    let _ = served.stopped().await;
}
