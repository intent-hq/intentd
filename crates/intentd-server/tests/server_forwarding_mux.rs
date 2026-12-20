//! Integration tests for PR 1a: peer-class mTLS (`HopKind::ServerPeerMtls`),
//! positive role SANs (§13.1), `INTENTD_SERVER_FORWARDING` off-by-default gate,
//! `/internal/forward` mux, holder credential re-checks, `is_tcp` clamp,
//! one-hop rule (§13.2), pre-dispatch fenced `NotHolder` (§13.3), and
//! `ParentConnDropped`.

#![cfg(unix)]

mod cloud_fixture;

use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::Arc;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_app::tenant::ClientConnections;
use intent_core::tenant_fence::TenantFence;
use intent_core::{PrincipalId, WorkspaceApi as _};
use intent_services::{EventBus, Services};
use intent_transport::http_head::{HEADER_PEER_INSTANCE, HEADER_PEER_PROTOCOL};
use intent_transport::{
    build_internal_client_tls_config, hash_token, PrimaryReverseRegistry, SecretTokenStore,
    TokenStore as _, PEER_PROTOCOL_VERSION, PEER_ROLE_SERVER_URI,
};
use intentd_server::forward::{
    ForwardEnvelope, ForwardKind, ForwardReply, ForwardReplyFrame, ForwardedCaller,
    ForwardedDesktopConnection, INTERNAL_FORWARD_PATH, MAX_PEER_FRAME_BYTES,
};
use intentd_server::listen::{
    InternalMtlsConfig, ListenConfig, MultiTenantListenConfig, MultiTenantListener,
    PublicRouterConfig, TenantMount,
};
use intentd_test_support::mtls::{generate_mtls_bundle, MtlsBundle};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, PKCS_ECDSA_P256_SHA256};
use rustls_pki_types::ServerName;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::client_async_with_config;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::http::header::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::protocol::{Message, WebSocketConfig};
use tokio_tungstenite::WebSocketStream;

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

fn listen_config(
    dir: &Path,
    mtls: &MtlsBundle,
    peer_ca_pem: Option<String>,
    forwarding_enabled: bool,
) -> MultiTenantListenConfig {
    MultiTenantListenConfig {
        listen: ListenConfig {
            socket_path: dir.join("server.sock"),
            bind_addresses: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
            ws_port: 0,
            tls_dir: dir.join("tls"),
            insecure: false,
        },
        router: PublicRouterConfig {
            domain: Some("intent.test".to_owned()),
            port: None,
            public_hosts: Vec::new(),
            default_tenant: None,
        },
        internal: Some(InternalMtlsConfig {
            bind_addresses: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
            port: 0,
            server_cert_pem: mtls.server_cert.clone(),
            server_key_pem: mtls.server_key.clone(),
            client_ca_pem: mtls.ca.clone(),
            peer_ca_pem,
        }),
        forwarding_enabled,
    }
}

async fn http_status_over_tls<S>(stream: &mut S, raw_request: &str) -> u16
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    stream.write_all(raw_request.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut buf = [0u8; 1024];
    let n = stream.read(&mut buf).await.unwrap();
    let resp = std::str::from_utf8(&buf[..n]).unwrap();
    let status_line = resp.lines().next().expect("HTTP status line");
    status_line
        .split_whitespace()
        .nth(1)
        .expect("HTTP status code")
        .parse()
        .expect("numeric HTTP status code")
}

async fn connect_internal_mtls(
    port: u16,
    cert_pem: &str,
    key_pem: &str,
    ca_pem: &str,
) -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
    let cfg = build_internal_client_tls_config(cert_pem, key_pem, ca_pem).unwrap();
    let connector = TlsConnector::from(cfg);
    let tcp = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
    let name = ServerName::try_from("localhost").unwrap();
    connector.connect(name, tcp).await
}

async fn connect_forward_ws(
    port: u16,
    mtls: &MtlsBundle,
    peer_instance: &str,
) -> WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>> {
    let tls = connect_internal_mtls(port, &mtls.server_cert, &mtls.server_key, &mtls.ca)
        .await
        .expect("server peer mTLS connect");
    let uri = format!("ws://127.0.0.1:{port}{INTERNAL_FORWARD_PATH}");
    let mut req = uri.into_client_request().unwrap();
    req.headers_mut().insert(
        HeaderName::from_static(HEADER_PEER_PROTOCOL),
        HeaderValue::from_str(&PEER_PROTOCOL_VERSION.to_string()).unwrap(),
    );
    req.headers_mut().insert(
        HeaderName::from_static(HEADER_PEER_INSTANCE),
        HeaderValue::from_str(peer_instance).unwrap(),
    );
    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(MAX_PEER_FRAME_BYTES);
    ws_cfg.max_frame_size = Some(MAX_PEER_FRAME_BYTES);
    let (ws, _) = client_async_with_config(req, tls, Some(ws_cfg))
        .await
        .expect("upgrade /internal/forward");
    ws
}

async fn send_envelope(
    ws: &mut WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>,
    env: &ForwardEnvelope,
) -> ForwardReplyFrame {
    let text = serde_json::to_string(env).unwrap();
    ws.send(Message::Text(text.into())).await.unwrap();
    loop {
        match ws.next().await.expect("ws frame").unwrap() {
            Message::Text(reply) => {
                return serde_json::from_str(&reply).expect("ForwardReplyFrame");
            }
            Message::Ping(p) => {
                ws.send(Message::Pong(p)).await.unwrap();
            }
            _ => {}
        }
    }
}

fn owner_token(svc: &Services) -> String {
    SecretTokenStore::new(svc.secret_source())
        .load_token()
        .expect("tenant owner token created on mount")
}

fn unary_envelope(
    tenant: &str,
    stream_id: u64,
    parent_conn_id: u64,
    caller: ForwardedCaller,
    method: &str,
    params: Value,
) -> ForwardEnvelope {
    ForwardEnvelope {
        tenant_id: tenant.to_owned(),
        source_instance_id: "peer-a".to_owned(),
        stream_id,
        parent_conn_id,
        kind: ForwardKind::Unary,
        caller,
        client_id: Some("client-1".to_owned()),
        device_name: None,
        hello: None,
        is_tcp: true,
        desktop: None,
        client_ip: IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10)),
        rpc_id: Some(json!(stream_id)),
        method: method.to_owned(),
        params,
        deadline_ms: 5_000,
    }
}

/// When `INTENTD_SERVER_FORWARDING` is off (the default), `/internal/*` is NOT
/// mounted: every hop kind (`Public`, `RouterMtls`, `ServerPeerMtls`) gets `404`.
#[tokio::test]
async fn internal_forward_returns_404_for_all_hops_when_forwarding_disabled() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, None, false))
        .await
        .unwrap();
    let pub_port = listener.ws_port();
    let int_port = listener.internal_port().unwrap();

    // 1. Public hop -> 404.
    let (mut pub_tls, _) =
        intentd_test_support::mtls::try_connect_tls_client(pub_port, "alpha.intent.test")
            .await
            .unwrap();
    let status = http_status_over_tls(
        &mut pub_tls,
        "GET /internal/forward HTTP/1.1\r\nHost: alpha.intent.test\r\n\r\n",
    )
    .await;
    assert_eq!(
        status, 404,
        "public hop must get 404 when forwarding is off"
    );

    // 2. Router mTLS hop -> 404.
    let mut router_tls =
        connect_internal_mtls(int_port, &mtls.client_cert, &mtls.client_key, &mtls.ca)
            .await
            .unwrap();
    let status = http_status_over_tls(
        &mut router_tls,
        "GET /internal/forward HTTP/1.1\r\nHost: localhost\r\nX-Intent-Router-Protocol: 1\r\nX-Intent-Tenant: alpha\r\n\r\n",
    )
    .await;
    assert_eq!(
        status, 404,
        "router hop must get 404 when forwarding is off"
    );

    // 3. Server peer mTLS hop -> 404.
    let mut peer_tls =
        connect_internal_mtls(int_port, &mtls.server_cert, &mtls.server_key, &mtls.ca)
            .await
            .unwrap();
    let status = http_status_over_tls(
        &mut peer_tls,
        "GET /internal/forward HTTP/1.1\r\nHost: localhost\r\nX-Intent-Peer-Protocol: 1\r\nX-Intent-Peer-Instance: peer-a\r\n\r\n",
    )
    .await;
    assert_eq!(
        status, 404,
        "server peer hop must get 404 when forwarding is off"
    );

    listener.stop().await;
}

/// Access matrix + §13.1 positive role SANs + optional `INTENTD_SERVER_PEER_CA`:
/// - Public `/internal/forward` -> `404`
/// - Router cert (`urn:intent:peer:router`) `/internal/forward` -> `403`
/// - Unlabelled CA-signed cert (no role SAN) -> refused at TLS handshake
/// - Server peer cert (`urn:intent:peer:server`) `/ws` -> `403`
/// - Server peer cert wrong protocol -> `426`, missing instance -> `400`,
///   unknown instance -> `403`
/// - Separate `INTENTD_SERVER_PEER_CA` rejects server cert signed by router CA
#[tokio::test]
async fn router_cert_cannot_open_internal_forward_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, None, true))
        .await
        .unwrap();
    listener.set_peer_instance_validator(Arc::new(|inst| {
        Box::pin(async move { inst == "live-peer" })
    }));
    let pub_port = listener.ws_port();
    let int_port = listener.internal_port().unwrap();

    // Public -> 404.
    let (mut pub_tls, _) =
        intentd_test_support::mtls::try_connect_tls_client(pub_port, "alpha.intent.test")
            .await
            .unwrap();
    let status = http_status_over_tls(
        &mut pub_tls,
        "GET /internal/forward HTTP/1.1\r\nHost: alpha.intent.test\r\n\r\n",
    )
    .await;
    assert_eq!(status, 404);

    // Router cert -> 403 on /internal/forward.
    let mut router_tls =
        connect_internal_mtls(int_port, &mtls.client_cert, &mtls.client_key, &mtls.ca)
            .await
            .unwrap();
    let status = http_status_over_tls(
        &mut router_tls,
        "GET /internal/forward HTTP/1.1\r\nHost: localhost\r\nX-Intent-Router-Protocol: 1\r\nX-Intent-Tenant: alpha\r\n\r\n",
    )
    .await;
    assert_eq!(status, 403);

    // Unlabelled CA-signed cert -> refused on internal port (§13.1).
    let unlabelled_res = connect_internal_mtls(
        int_port,
        &mtls.unlabelled_cert,
        &mtls.unlabelled_key,
        &mtls.ca,
    )
    .await;
    // In TLS 1.3 the client may complete connect before reading the server's
    // post-handshake alert, so attempt a read/write if connect returned Ok.
    let unlabelled_refused = match unlabelled_res {
        Err(_) => true,
        Ok(mut stream) => {
            let _ = stream
                .write_all(b"GET /internal/forward HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await;
            let _ = stream.flush().await;
            let mut buf = [0u8; 64];
            match stream.read(&mut buf).await {
                Ok(0) | Err(_) => true,
                Ok(_) => false,
            }
        }
    };
    assert!(
        unlabelled_refused,
        "CA-signed cert with no positive role SAN must be refused"
    );

    // Server peer cert on /ws -> 403.
    let mut peer_ws =
        connect_internal_mtls(int_port, &mtls.server_cert, &mtls.server_key, &mtls.ca)
            .await
            .unwrap();
    assert_eq!(
        http_status_over_tls(&mut peer_ws, "GET /ws HTTP/1.1\r\nHost: localhost\r\n\r\n").await,
        403
    );

    // Server peer cert with wrong protocol -> 426.
    let mut peer_proto =
        connect_internal_mtls(int_port, &mtls.server_cert, &mtls.server_key, &mtls.ca)
            .await
            .unwrap();
    assert_eq!(
        http_status_over_tls(
            &mut peer_proto,
            "GET /internal/forward HTTP/1.1\r\nHost: localhost\r\nX-Intent-Peer-Protocol: 99\r\nX-Intent-Peer-Instance: live-peer\r\n\r\n"
        )
        .await,
        426
    );

    // Server peer cert missing X-Intent-Peer-Instance -> 400.
    let mut peer_no_inst =
        connect_internal_mtls(int_port, &mtls.server_cert, &mtls.server_key, &mtls.ca)
            .await
            .unwrap();
    assert_eq!(
        http_status_over_tls(
            &mut peer_no_inst,
            "GET /internal/forward HTTP/1.1\r\nHost: localhost\r\nX-Intent-Peer-Protocol: 1\r\n\r\n"
        )
        .await,
        400
    );

    // Server peer cert with unknown/expired instance -> 403.
    let mut peer_unknown =
        connect_internal_mtls(int_port, &mtls.server_cert, &mtls.server_key, &mtls.ca)
            .await
            .unwrap();
    assert_eq!(
        http_status_over_tls(
            &mut peer_unknown,
            "GET /internal/forward HTTP/1.1\r\nHost: localhost\r\nX-Intent-Peer-Protocol: 1\r\nX-Intent-Peer-Instance: dead-peer\r\n\r\n"
        )
        .await,
        403
    );

    listener.stop().await;

    // Separate INTENTD_SERVER_PEER_CA: server cert signed by router CA is refused.
    let mut peer_ca_params = CertificateParams::default();
    peer_ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let peer_ca_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let peer_ca_cert = peer_ca_params.self_signed(&peer_ca_key).unwrap();
    let peer_ca_issuer = Issuer::new(peer_ca_params, peer_ca_key);

    let mut good_peer_params = CertificateParams::new(vec!["peer".to_owned()]).unwrap();
    good_peer_params.subject_alt_names.push(rcgen::SanType::URI(
        PEER_ROLE_SERVER_URI.try_into().unwrap(),
    ));
    let good_peer_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let good_peer_cert = good_peer_params
        .signed_by(&good_peer_key, &peer_ca_issuer)
        .unwrap();

    let dir2 = tempfile::tempdir().unwrap();
    let listener2 = MultiTenantListener::start(listen_config(
        dir2.path(),
        &mtls,
        Some(peer_ca_cert.pem()),
        true,
    ))
    .await
    .unwrap();
    let int_port2 = listener2.internal_port().unwrap();

    // Server cert signed by router CA (not peer CA) must be refused.
    let wrong_ca_res =
        connect_internal_mtls(int_port2, &mtls.server_cert, &mtls.server_key, &mtls.ca).await;
    let wrong_ca_refused = match wrong_ca_res {
        Err(_) => true,
        Ok(mut stream) => {
            let _ = stream
                .write_all(b"GET /internal/forward HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await;
            let _ = stream.flush().await;
            let mut buf = [0u8; 64];
            matches!(stream.read(&mut buf).await, Ok(0) | Err(_))
        }
    };
    assert!(
        wrong_ca_refused,
        "server cert signed by router CA must be refused when INTENTD_SERVER_PEER_CA is set"
    );

    // Server cert signed by peer CA is accepted.
    let mut ok_peer = connect_internal_mtls(
        int_port2,
        &good_peer_cert.pem(),
        &good_peer_key.serialize_pem(),
        &mtls.ca,
    )
    .await
    .unwrap();
    assert_eq!(
        http_status_over_tls(
            &mut ok_peer,
            "GET /internal/forward HTTP/1.1\r\nHost: localhost\r\nX-Intent-Peer-Protocol: 1\r\n\r\n"
        )
        .await,
        400, // reached ServerPeerMtls handler (missing instance header)
    );

    listener2.stop().await;
}

/// §13.2 (One hop only): a process serving a tenant as a replica (or without
/// mounting it) never re-forwards an envelope received on `/internal/forward`;
/// it immediately returns `ForwardReply::NotHolder`.
#[tokio::test]
async fn stale_holder_never_reforwards_received_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, None, true))
        .await
        .unwrap();
    let int_port = listener.internal_port().unwrap();

    // Mount a tenant as a replica (`is_replica() == true`).
    let (svc, bus, rev) = sqlite_tenant(dir.path(), "alpha").await;
    let (_holder_tx, holder_rx) = tokio::sync::watch::channel(Some("real-holder".to_owned()));
    let replica_state = intent_services::replica::ReplicaState::new(holder_rx);
    let replica_svc = svc.with_replica(replica_state);
    let conn = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &replica_svc,
            bus: &bus,
            reverse: rev,
            connections: &conn,
            router_fingerprint: None,
        })
        .await
        .unwrap();

    let mut ws = connect_forward_ws(int_port, &mtls, "peer-a").await;

    // 1. Replica mounted -> immediately returns NotHolder (never forwards).
    let env = unary_envelope(
        "alpha",
        1,
        10,
        ForwardedCaller::LegacyOwner {
            principal_id: PrincipalId::new(),
            token_hash: "unused".to_owned(),
        },
        "system.capabilities",
        json!({}),
    );
    let reply = send_envelope(&mut ws, &env).await;
    assert_eq!(reply.stream_id, 1);
    assert_eq!(reply.outcome, ForwardReply::NotHolder);

    // 2. Unmounted tenant -> immediately returns NotHolder.
    let env2 = unary_envelope(
        "unmounted",
        2,
        10,
        ForwardedCaller::LegacyOwner {
            principal_id: PrincipalId::new(),
            token_hash: "unused".to_owned(),
        },
        "system.capabilities",
        json!({}),
    );
    let reply2 = send_envelope(&mut ws, &env2).await;
    assert_eq!(reply2.stream_id, 2);
    assert_eq!(reply2.outcome, ForwardReply::NotHolder);

    listener.stop().await;
}

/// §13.3: Holder checks its fenced lease before dispatch (`NotHolder` only
/// before side effects); once unfenced, valid calls execute, and once fenced
/// pre-dispatch, calls get `NotHolder` with zero side effects.
#[tokio::test]
async fn not_holder_only_before_side_effects_on_fenced_holder() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, None, true))
        .await
        .unwrap();
    let int_port = listener.internal_port().unwrap();

    let (svc, bus, rev) = sqlite_tenant(dir.path(), "alpha").await;
    let conn = ClientConnections::default();
    let fence = TenantFence::new();
    listener
        .mount_tenant_with_fence(
            TenantMount {
                tenant: "alpha",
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

    let token = owner_token(&svc);
    let primary_id = svc.primary_principal_id().await.unwrap();
    let caller = ForwardedCaller::LegacyOwner {
        principal_id: primary_id,
        token_hash: hash_token(&token),
    };

    let mut ws = connect_forward_ws(int_port, &mtls, "peer-a").await;

    // 1. Unfenced holder dispatches unary RPC and returns RpcResponse.
    let env = unary_envelope(
        "alpha",
        1,
        10,
        caller.clone(),
        "system.capabilities",
        json!({}),
    );
    let reply = send_envelope(&mut ws, &env).await;
    match reply.outcome {
        ForwardReply::RpcResponse(Some(v)) => {
            assert!(v.get("result").is_some(), "expected result, got {v}");
        }
        other => panic!("expected RpcResponse, got {other:?}"),
    }

    // 2. Fire the tenant fence -> subsequent call gets pre-dispatch NotHolder.
    fence.fire("test handoff");
    let env2 = unary_envelope("alpha", 2, 10, caller, "system.capabilities", json!({}));
    let reply2 = send_envelope(&mut ws, &env2).await;
    assert_eq!(reply2.outcome, ForwardReply::NotHolder);

    listener.stop().await;
}

/// `is_tcp` is unconditionally clamped to `true` on `/internal/forward`, so a
/// peer sending `is_tcp: false` cannot invoke UDS-only methods (`system.shutdown`).
#[tokio::test]
async fn is_tcp_clamped_to_true_on_forwarded_calls() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, None, true))
        .await
        .unwrap();
    let int_port = listener.internal_port().unwrap();

    let (svc, bus, rev) = sqlite_tenant(dir.path(), "alpha").await;
    let conn = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &svc,
            bus: &bus,
            reverse: rev,
            connections: &conn,
            router_fingerprint: None,
        })
        .await
        .unwrap();

    let token = owner_token(&svc);
    let primary_id = svc.primary_principal_id().await.unwrap();
    let mut env = unary_envelope(
        "alpha",
        1,
        10,
        ForwardedCaller::LegacyOwner {
            principal_id: primary_id,
            token_hash: hash_token(&token),
        },
        "pairing.getInfo",
        json!({}),
    );
    // Attempt to forge local UDS origin.
    env.is_tcp = false;

    let mut ws = connect_forward_ws(int_port, &mtls, "peer-a").await;
    let reply = send_envelope(&mut ws, &env).await;
    match reply.outcome {
        ForwardReply::RpcResponse(Some(v)) => {
            assert_eq!(
                v["error"]["code"],
                json!(-32001),
                "local-only pairing.getInfo must be refused with -32001 when is_tcp is clamped: {v}"
            );
        }
        other => panic!("expected -32001 RpcResponse, got {other:?}"),
    }

    listener.stop().await;
}

/// Holder re-checks caller credentials and desktop principal ownership on every
/// forwarded call, returning `AuthRevoked` on invalid/rotated token, mismatched
/// desktop principal, or unauthenticated caller.
#[tokio::test]
async fn holder_rechecks_credential_and_rejects_mismatched_desktop_principal() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, None, true))
        .await
        .unwrap();
    let int_port = listener.internal_port().unwrap();

    let (svc, bus, rev) = sqlite_tenant(dir.path(), "alpha").await;
    let conn = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &svc,
            bus: &bus,
            reverse: rev,
            connections: &conn,
            router_fingerprint: None,
        })
        .await
        .unwrap();

    let token = owner_token(&svc);
    let primary_id = svc.primary_principal_id().await.unwrap();

    let mut ws = connect_forward_ws(int_port, &mtls, "peer-a").await;

    // 1. Wrong legacy token hash -> AuthRevoked.
    let bad_token = unary_envelope(
        "alpha",
        1,
        10,
        ForwardedCaller::LegacyOwner {
            principal_id: primary_id.clone(),
            token_hash: hash_token("wrong-token"),
        },
        "system.capabilities",
        json!({}),
    );
    let reply = send_envelope(&mut ws, &bad_token).await;
    assert!(matches!(reply.outcome, ForwardReply::AuthRevoked { .. }));

    // 2. UnauthenticatedInvite on unary -> AuthRevoked.
    let unauth = unary_envelope(
        "alpha",
        2,
        10,
        ForwardedCaller::UnauthenticatedInvite,
        "system.capabilities",
        json!({}),
    );
    let reply = send_envelope(&mut ws, &unauth).await;
    assert!(matches!(reply.outcome, ForwardReply::AuthRevoked { .. }));

    // 3. Valid token + mismatched DesktopConnection principal -> AuthRevoked.
    let mut bad_desktop = unary_envelope(
        "alpha",
        3,
        10,
        ForwardedCaller::LegacyOwner {
            principal_id: primary_id.clone(),
            token_hash: hash_token(&token),
        },
        "system.capabilities",
        json!({}),
    );
    bad_desktop.desktop = Some(ForwardedDesktopConnection {
        client_id: "desk-1".to_owned(),
        principal_id: PrincipalId::new(), // different principal!
        connection_epoch: "epoch-1".to_owned(),
    });
    let reply = send_envelope(&mut ws, &bad_desktop).await;
    assert!(matches!(reply.outcome, ForwardReply::AuthRevoked { .. }));

    // 4. ParentConnDropped is accepted cleanly and mux continues serving other conns.
    let drop_env = ForwardEnvelope {
        tenant_id: "alpha".to_owned(),
        source_instance_id: "peer-a".to_owned(),
        stream_id: 0,
        parent_conn_id: 10,
        kind: ForwardKind::ParentConnDropped,
        caller: ForwardedCaller::UnauthenticatedInvite,
        client_id: None,
        device_name: None,
        hello: None,
        is_tcp: true,
        desktop: None,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        rpc_id: None,
        method: String::new(),
        params: Value::Null,
        deadline_ms: 0,
    };
    ws.send(Message::Text(
        serde_json::to_string(&drop_env).unwrap().into(),
    ))
    .await
    .unwrap();

    // 5. Valid token + matching desktop principal on another parent_conn_id succeeds.
    let mut ok_env = unary_envelope(
        "alpha",
        4,
        11,
        ForwardedCaller::LegacyOwner {
            principal_id: primary_id.clone(),
            token_hash: hash_token(&token),
        },
        "system.capabilities",
        json!({}),
    );
    ok_env.desktop = Some(ForwardedDesktopConnection {
        client_id: "desk-1".to_owned(),
        principal_id: primary_id,
        connection_epoch: "epoch-1".to_owned(),
    });
    let reply = send_envelope(&mut ws, &ok_env).await;
    assert!(matches!(reply.outcome, ForwardReply::RpcResponse(Some(_))));

    listener.stop().await;
}

/// For a read-only method, `ForwardKind::Cancel`, `ForwardKind::ParentConnDropped`,
/// and peer disconnect abort the spawned RPC handler task itself (not just the
/// outer wait) and release its `RpcLimiter` permit promptly: a read leaves no
/// partial state. (Other methods run to completion:
/// `forwarded_write_outlives_each_trigger`.)
#[tokio::test]
async fn cancel_and_parent_conn_dropped_abort_in_flight_handler() {
    use intent_core::{HostRole, WorkspaceApi};
    use intent_transport::{RpcLimiter, WsApiServer, WsOptions};
    use intentd_server::forward::server::drive_forward_peer;
    use intentd_server::forward::{ForwardTargetLookup, MountedForwardTarget};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tokio::sync::{oneshot, Mutex as AsyncMutex};

    struct DropSignal(Option<oneshot::Sender<()>>);
    impl Drop for DropSignal {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }

    struct BlockingApi {
        block: AtomicBool,
        entered: AsyncMutex<Option<oneshot::Sender<()>>>,
        dropped: AsyncMutex<Option<oneshot::Sender<()>>>,
    }
    impl WorkspaceApi for BlockingApi {
        fn replica_credential_current(
            &self,
            _: intent_core::PrincipalId,
            _: String,
            _: HostRole,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<bool>> {
            Box::pin(async { Ok(true) })
        }

        fn list_workspaces(
            &self,
            _: intent_core::WorkspaceListFilter,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Vec<intent_core::Workspace>>> {
            Box::pin(async move {
                if !self.block.load(Ordering::SeqCst) {
                    return Ok(Vec::new());
                }
                let dropped_tx = self.dropped.lock().await.take();
                let _guard = DropSignal(dropped_tx);
                let entered = self.entered.lock().await.take();
                if let Some(tx) = entered {
                    let _ = tx.send(());
                }
                std::future::pending::<()>().await;
                Ok(Vec::new())
            })
        }
    }

    struct SingleTarget {
        ws: Arc<WsApiServer>,
    }
    impl ForwardTargetLookup for SingleTarget {
        fn lookup_forward_target(&self, tenant_id: &str) -> Option<MountedForwardTarget> {
            (tenant_id == "alpha").then(|| MountedForwardTarget {
                ws: self.ws.clone(),
                fence: None,
                connections: None,
            })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = intent_store::Store::open(&dir.path().join("store.db"))
        .await
        .unwrap();
    let bus = EventBus::new(store);
    let api = Arc::new(BlockingApi {
        block: AtomicBool::new(true),
        entered: AsyncMutex::new(None),
        dropped: AsyncMutex::new(None),
    });
    let ws_server = WsApiServer::new_insecure(
        api.clone(),
        bus,
        WsOptions {
            rpc_limiter: RpcLimiter::new(1),
            ..WsOptions::default()
        },
        None,
    );
    let targets: Arc<dyn ForwardTargetLookup> = Arc::new(SingleTarget {
        ws: Arc::new(ws_server),
    });

    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = tcp.local_addr().unwrap().port();
    let server_task = tokio::spawn({
        let targets = targets.clone();
        async move {
            while let Ok((stream, _)) = tcp.accept().await {
                let targets = targets.clone();
                tokio::spawn(async move {
                    if let Ok(ws) = tokio_tungstenite::accept_async(stream).await {
                        drive_forward_peer(ws, "peer-test".to_owned(), targets).await;
                    }
                });
            }
        }
    });

    let caller = || ForwardedCaller::Principal {
        principal_id: intent_core::PrincipalId::from("p-test"),
        token_hash: hash_token("tok"),
        host_role: HostRole::Owner,
    };

    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}"))
        .await
        .unwrap();

    // 1. ForwardKind::Cancel aborts the in-flight RPC handler and releases its permit.
    let (e1_tx, e1_rx) = oneshot::channel();
    let (d1_tx, d1_rx) = oneshot::channel();
    *api.entered.lock().await = Some(e1_tx);
    *api.dropped.lock().await = Some(d1_tx);
    api.block.store(true, Ordering::SeqCst);

    let env1 = unary_envelope("alpha", 1, 10, caller(), "workspace.list", json!({}));
    ws.send(Message::Text(serde_json::to_string(&env1).unwrap().into()))
        .await
        .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        e1_rx,
    )
    .await
    .expect("handler 1 entered")
    .unwrap();

    let cancel = ForwardEnvelope {
        kind: ForwardKind::Cancel,
        stream_id: 1,
        parent_conn_id: 10,
        tenant_id: "alpha".to_owned(),
        source_instance_id: "peer-test".to_owned(),
        caller: ForwardedCaller::UnauthenticatedInvite,
        client_id: None,
        device_name: None,
        hello: None,
        is_tcp: true,
        desktop: None,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        rpc_id: None,
        method: String::new(),
        params: Value::Null,
        deadline_ms: 0,
    };
    ws.send(Message::Text(
        serde_json::to_string(&cancel).unwrap().into(),
    ))
    .await
    .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        d1_rx,
    )
    .await
    .expect("Cancel must abort the spawned RPC handler promptly")
    .unwrap();

    // 2. ForwardKind::ParentConnDropped aborts all in-flight handlers for that parent_conn_id.
    let (e2_tx, e2_rx) = oneshot::channel();
    let (d2_tx, d2_rx) = oneshot::channel();
    *api.entered.lock().await = Some(e2_tx);
    *api.dropped.lock().await = Some(d2_tx);

    let env2 = unary_envelope("alpha", 2, 20, caller(), "workspace.list", json!({}));
    ws.send(Message::Text(serde_json::to_string(&env2).unwrap().into()))
        .await
        .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        e2_rx,
    )
    .await
    .expect("handler 2 entered")
    .unwrap();

    let drop_parent = ForwardEnvelope {
        kind: ForwardKind::ParentConnDropped,
        stream_id: 0,
        parent_conn_id: 20,
        tenant_id: "alpha".to_owned(),
        source_instance_id: "peer-test".to_owned(),
        caller: ForwardedCaller::UnauthenticatedInvite,
        client_id: None,
        device_name: None,
        hello: None,
        is_tcp: true,
        desktop: None,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        rpc_id: None,
        method: String::new(),
        params: Value::Null,
        deadline_ms: 0,
    };
    ws.send(Message::Text(
        serde_json::to_string(&drop_parent).unwrap().into(),
    ))
    .await
    .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        d2_rx,
    )
    .await
    .expect("ParentConnDropped must abort the spawned RPC handler promptly")
    .unwrap();

    // 3. Peer disconnect aborts any remaining in-flight handler and frees the permit.
    let (e3_tx, e3_rx) = oneshot::channel();
    let (d3_tx, d3_rx) = oneshot::channel();
    *api.entered.lock().await = Some(e3_tx);
    *api.dropped.lock().await = Some(d3_tx);

    let env3 = unary_envelope("alpha", 3, 30, caller(), "workspace.list", json!({}));
    ws.send(Message::Text(serde_json::to_string(&env3).unwrap().into()))
        .await
        .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        e3_rx,
    )
    .await
    .expect("handler 3 entered")
    .unwrap();

    drop(ws);
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        d3_rx,
    )
    .await
    .expect("peer disconnect must abort the spawned RPC handler promptly")
    .unwrap();

    // 4. Verify the single RpcLimiter permit was released: a follow-up call
    //    succeeds instead of returning -32011 Server overloaded.
    api.block.store(false, Ordering::SeqCst);
    let (mut ws2, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}"))
        .await
        .unwrap();
    let env4 = unary_envelope("alpha", 4, 40, caller(), "workspace.list", json!({}));
    ws2.send(Message::Text(serde_json::to_string(&env4).unwrap().into()))
        .await
        .unwrap();
    let reply_text = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while let Some(msg) = ws2.next().await {
                if let Ok(Message::Text(t)) = msg {
                    return t;
                }
            }
            panic!("closed before reply");
        },
    )
    .await
    .unwrap();
    let reply: ForwardReplyFrame = serde_json::from_str(&reply_text).unwrap();
    match reply.outcome {
        ForwardReply::RpcResponse(Some(v)) => {
            assert!(
                v.get("result").is_some(),
                "permit must be released after cancellation (got {v})"
            );
        }
        other => panic!("expected successful RpcResponse, got {other:?}"),
    }

    server_task.abort();
}

fn control_envelope(
    kind: ForwardKind,
    tenant: &str,
    stream_id: u64,
    parent: u64,
) -> ForwardEnvelope {
    ForwardEnvelope {
        kind,
        stream_id,
        parent_conn_id: parent,
        tenant_id: tenant.to_owned(),
        source_instance_id: "peer-a".to_owned(),
        caller: ForwardedCaller::UnauthenticatedInvite,
        client_id: None,
        device_name: None,
        hello: None,
        is_tcp: true,
        desktop: None,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        rpc_id: None,
        method: String::new(),
        params: Value::Null,
        deadline_ms: 0,
    }
}

async fn send_only<S>(ws: &mut WebSocketStream<S>, env: &ForwardEnvelope)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    ws.send(Message::Text(serde_json::to_string(env).unwrap().into()))
        .await
        .unwrap();
}

/// The next reply frame for `stream_id`, skipping other frames.
async fn reply_for<S>(ws: &mut WebSocketStream<S>, stream_id: u64, what: &str) -> ForwardReply
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async {
            loop {
                match ws.next().await.expect("ws frame").unwrap() {
                    Message::Text(text) => {
                        let frame: ForwardReplyFrame = serde_json::from_str(&text).unwrap();
                        if frame.stream_id == stream_id {
                            return frame.outcome;
                        }
                    }
                    Message::Ping(p) => ws.send(Message::Pong(p)).await.unwrap(),
                    _ => {}
                }
            }
        },
    )
    .await
    .unwrap_or_else(|_| panic!("no reply for {what}"))
}

/// Close the peer link and wait until the holder has dropped it: its read
/// loop has ended (and handled every in-flight call) once our stream ends.
async fn close_peer_link<S>(mut ws: WebSocketStream<S>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let _ = ws.close(None).await;
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async { while let Some(Ok(_)) = ws.next().await {} },
    )
    .await
    .expect("holder closed the peer link");
}

/// How a forwarded call loses its client in [`forwarded_write_outlives_each_trigger`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Trigger {
    /// The replica's deadline fired: `ForwardKind::Cancel`.
    Cancel,
    /// The client left the replica: `ForwardKind::ParentConnDropped`.
    ParentConnDropped,
    /// The envelope's `deadline_ms` passed on the holder with no Cancel.
    HolderDeadline,
    /// The replica's peer link dropped.
    PeerLinkLost,
}

const TRIGGERS: [Trigger; 4] = [
    Trigger::Cancel,
    Trigger::ParentConnDropped,
    Trigger::HolderDeadline,
    Trigger::PeerLinkLost,
];

/// A short holder `deadline_ms` for [`Trigger::HolderDeadline`], and how long
/// the test lets pass before releasing the call (time itself is the trigger).
const SHORT_DEADLINE_MS: u64 = 100;

/// Fire `trigger` for the in-flight call `(stream_id, parent)` and make sure
/// the holder has handled it before returning. Returns the link back unless
/// the trigger dropped it.
async fn fire<S>(
    trigger: Trigger,
    mut ws: WebSocketStream<S>,
    stream_id: u64,
    parent: u64,
    probe: ForwardEnvelope,
) -> Option<WebSocketStream<S>>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    match trigger {
        Trigger::Cancel | Trigger::ParentConnDropped => {
            let control = if trigger == Trigger::Cancel {
                control_envelope(ForwardKind::Cancel, "alpha", stream_id, parent)
            } else {
                control_envelope(ForwardKind::ParentConnDropped, "alpha", 0, parent)
            };
            send_only(&mut ws, &control).await;
            // The holder handles a link's frames in order: once this probe's
            // reply is back, the trigger has been processed.
            send_only(&mut ws, &probe).await;
            reply_for(&mut ws, probe.stream_id, "probe").await;
            Some(ws)
        }
        Trigger::HolderDeadline => {
            // timing-guard: negative path: the holder deadline must pass before release
            tokio::time::sleep(std::time::Duration::from_millis(SHORT_DEADLINE_MS * 3)).await;
            Some(ws)
        }
        Trigger::PeerLinkLost => {
            close_peer_link(ws).await;
            None
        }
    }
}

/// Each way a forwarded write can lose its client behaves like a direct
/// connection whose client disconnected: the handler keeps running to
/// completion on the holder (a direct connection detaches it; no client RPC
/// cancels a unary call there), and its reply is still produced, though the
/// replica discards it. Before, the holder aborted the handler mid-await on
/// every trigger.
#[tokio::test]
async fn forwarded_write_outlives_each_trigger() {
    use intent_core::{HostRole, WorkspaceApi};
    use intent_transport::{RpcLimiter, WsApiServer, WsOptions};
    use intentd_server::forward::server::drive_forward_peer;
    use intentd_server::forward::{ForwardTargetLookup, MountedForwardTarget};
    use intentd_test_support::PausePoint;
    use std::time::Duration;
    use tokio::sync::mpsc;

    struct HeldApi {
        held: Arc<PausePoint>,
        finished: mpsc::UnboundedSender<&'static str>,
    }
    impl WorkspaceApi for HeldApi {
        fn replica_credential_current(
            &self,
            _: intent_core::PrincipalId,
            _: String,
            _: HostRole,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<bool>> {
            Box::pin(async { Ok(true) })
        }

        fn list_workspaces(
            &self,
            _: intent_core::WorkspaceListFilter,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Vec<intent_core::Workspace>>> {
            // The probe read answers at once.
            Box::pin(async { Ok(Vec::new()) })
        }

        fn dismiss_attention(
            &self,
            id: intent_core::WorkspaceId,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<intent_core::Workspace>> {
            Box::pin(async move {
                self.held.pause().await;
                let _ = self.finished.send("workspace.dismissAttention");
                Ok(intent_core::Workspace {
                    id,
                    ..Default::default()
                })
            })
        }
    }

    struct SingleTarget {
        ws: Arc<WsApiServer>,
    }
    impl ForwardTargetLookup for SingleTarget {
        fn lookup_forward_target(&self, tenant_id: &str) -> Option<MountedForwardTarget> {
            (tenant_id == "alpha").then(|| MountedForwardTarget {
                ws: self.ws.clone(),
                fence: None,
                connections: None,
            })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = intent_store::Store::open(&dir.path().join("store.db"))
        .await
        .unwrap();
    let held = PausePoint::new("forwarded handler");
    let (finished_tx, mut finished_rx) = mpsc::unbounded_channel();
    let ws_server = WsApiServer::new_insecure(
        Arc::new(HeldApi {
            held: held.clone(),
            finished: finished_tx,
        }),
        EventBus::new(store),
        WsOptions {
            rpc_limiter: RpcLimiter::new(16),
            ..WsOptions::default()
        },
        None,
    );
    let targets: Arc<dyn ForwardTargetLookup> = Arc::new(SingleTarget {
        ws: Arc::new(ws_server),
    });
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = tcp.local_addr().unwrap().port();
    let server_task = tokio::spawn(async move {
        while let Ok((stream, _)) = tcp.accept().await {
            let targets = targets.clone();
            tokio::spawn(async move {
                if let Ok(ws) = tokio_tungstenite::accept_async(stream).await {
                    drive_forward_peer(ws, "peer-test".to_owned(), targets).await;
                }
            });
        }
    });
    let caller = || ForwardedCaller::Principal {
        principal_id: intent_core::PrincipalId::from("p-test"),
        token_hash: hash_token("tok"),
        host_role: HostRole::Owner,
    };
    let connect = || async {
        tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}"))
            .await
            .unwrap()
            .0
    };

    let calls = [(
        "workspace.dismissAttention",
        json!({ "workspaceId": "ws-1" }),
    )];
    let mut stream_id = 0;
    for (method, params) in calls {
        for trigger in TRIGGERS {
            stream_id += 2;
            let parent = stream_id * 10;
            let mut ws = connect().await;
            let mut call =
                unary_envelope("alpha", stream_id, parent, caller(), method, params.clone());
            if trigger == Trigger::HolderDeadline {
                call.deadline_ms = SHORT_DEADLINE_MS;
            }
            send_only(&mut ws, &call).await;
            held.wait_reached().await;
            let probe = unary_envelope(
                "alpha",
                stream_id + 1,
                999,
                caller(),
                "workspace.list",
                json!({}),
            );
            let ws = fire(trigger, ws, stream_id, parent, probe).await;
            held.release();
            let done = tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(10)),
                finished_rx.recv(),
            )
            .await;
            assert_eq!(
                done.ok().flatten(),
                Some(method),
                "{method} / {trigger:?}: the holder must run the call to completion, \
                 as a direct connection does when its client disconnects"
            );
            if let Some(mut ws) = ws {
                match reply_for(&mut ws, stream_id, method).await {
                    ForwardReply::RpcResponse(Some(v)) => assert!(
                        v.get("result").is_some(),
                        "{method} / {trigger:?}: the completed call's own reply, \
                         not a holder-side timeout: {v}"
                    ),
                    other => panic!("{method} / {trigger:?}: expected its reply, got {other:?}"),
                }
            }
        }
    }

    server_task.abort();
}

/// Same for `host.exec`: its command keeps running after each trigger and
/// finishes normally, as on a direct connection whose client disconnected
/// (`HostExecRuntime` owns the command; nothing cancels it there).
#[tokio::test]
async fn forwarded_host_exec_outlives_each_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, None, true))
        .await
        .unwrap();
    let int_port = listener.internal_port().unwrap();
    let (svc, bus, rev) = sqlite_tenant(dir.path(), "alpha").await;
    let conn = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &svc,
            bus: &bus,
            reverse: rev,
            connections: &conn,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    let token = owner_token(&svc);
    let primary_id = svc.primary_principal_id().await.unwrap();
    let caller = || ForwardedCaller::LegacyOwner {
        principal_id: primary_id.clone(),
        token_hash: hash_token(&token),
    };

    let mut stream_id = 0;
    for trigger in TRIGGERS {
        stream_id += 2;
        let parent = stream_id * 10;
        let started = dir.path().join(format!("{trigger:?}.started"));
        let release = dir.path().join(format!("{trigger:?}.release"));
        let done = dir.path().join(format!("{trigger:?}.done"));
        let mut call = unary_envelope(
            "alpha",
            stream_id,
            parent,
            caller(),
            "host.exec",
            json!({
                "command": "sh",
                "args": [
                    "-c",
                    // timing-guard: the child polls for the release file the test writes; sh has no portable file wait.
                    "touch \"$1\"; while [ ! -e \"$2\" ]; do sleep 0.02; done; echo finished > \"$3\"; echo finished",
                    "sh", started, release, done,
                ],
                "timeoutMs": 120_000,
            }),
        );
        if trigger == Trigger::HolderDeadline {
            call.deadline_ms = SHORT_DEADLINE_MS;
        }
        let mut ws = connect_forward_ws(int_port, &mtls, "peer-a").await;
        send_only(&mut ws, &call).await;
        wait_for_file(&started, "the command started").await;
        let probe = unary_envelope(
            "alpha",
            stream_id + 1,
            999,
            caller(),
            "workspace.list",
            json!({}),
        );
        let ws = fire(trigger, ws, stream_id, parent, probe).await;
        std::fs::write(&release, b"").unwrap();
        wait_for_file(
            &done,
            &format!("{trigger:?}: the command ran to completion"),
        )
        .await;
        if let Some(mut ws) = ws {
            match reply_for(&mut ws, stream_id, "host.exec").await {
                ForwardReply::RpcResponse(Some(v)) => assert_eq!(
                    v["result"]["stdout"],
                    json!("finished\n"),
                    "{trigger:?}: the completed command's own reply: {v}"
                ),
                other => panic!("{trigger:?}: expected the host.exec reply, got {other:?}"),
            }
        }
    }

    listener.stop().await;
}

/// Poll until `path` exists.
async fn wait_for_file(path: &Path, what: &str) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async {
            while !path.exists() {
                // timing-guard: poll interval while the holder runs the command
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

/// The next reply frame on the link, or `None` once the holder closed it.
async fn next_frame<S>(ws: &mut WebSocketStream<S>, what: &str) -> Option<ForwardReplyFrame>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async {
            loop {
                match ws.next().await {
                    Some(Ok(Message::Text(text))) => {
                        return Some(serde_json::from_str(&text).expect("ForwardReplyFrame"));
                    }
                    Some(Ok(Message::Ping(p))) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Close(_)) | Err(_)) | None => return None,
                    Some(Ok(_)) => {}
                }
            }
        },
    )
    .await
    .unwrap_or_else(|_| panic!("no frame: {what}"))
}

/// A forwarded `host.exec` that touches `started`, then waits until the test
/// writes `release` before it finishes.
fn held_host_exec(
    stream_id: u64,
    caller: ForwardedCaller,
    started: &Path,
    release: &Path,
) -> ForwardEnvelope {
    unary_envelope(
        "alpha",
        stream_id,
        10,
        caller,
        "host.exec",
        json!({
            "command": "sh",
            "args": [
                "-c",
                // timing-guard: the child polls for the release file the test writes; sh has no portable file wait.
                "touch \"$1\"; while [ ! -e \"$2\" ]; do sleep 0.02; done; echo finished",
                "sh", started, release,
            ],
            "timeoutMs": 120_000,
        }),
    )
}

/// A forwarded `host.exec` that creates `marker`: a side effect the test can see.
fn touch_host_exec(stream_id: u64, caller: ForwardedCaller, marker: &Path) -> ForwardEnvelope {
    unary_envelope(
        "alpha",
        stream_id,
        10,
        caller,
        "host.exec",
        json!({ "command": "touch", "args": [marker] }),
    )
}

/// A listener serving tenant `alpha` with forwarding on, its tenant parts
/// (kept alive for the test), and an owner caller.
async fn forwarding_holder(
    dir: &Path,
    mtls: &MtlsBundle,
) -> (
    MultiTenantListener,
    (Services, EventBus, ClientConnections),
    ForwardedCaller,
) {
    let listener = MultiTenantListener::start(listen_config(dir, mtls, None, true))
        .await
        .unwrap();
    let (svc, bus, rev) = sqlite_tenant(dir, "alpha").await;
    let conn = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &svc,
            bus: &bus,
            reverse: rev,
            connections: &conn,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    let token = owner_token(&svc);
    let caller = ForwardedCaller::LegacyOwner {
        principal_id: svc.primary_principal_id().await.unwrap(),
        token_hash: hash_token(&token),
    };
    (listener, (svc, bus, conn), caller)
}

/// A stopping process drains its peer links: a link dispatches nothing new
/// (an opening envelope gets `NotHolder` and never runs), still writes the
/// replies of calls it dispatched before, and once none is left sends a
/// `Goaway` naming nothing, then closes.
#[tokio::test]
async fn draining_link_refuses_new_calls_and_answers_dispatched_ones() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let (listener, _tenant, caller) = forwarding_holder(dir.path(), &mtls).await;
    let mut ws = connect_forward_ws(listener.internal_port().unwrap(), &mtls, "peer-a").await;

    let started = dir.path().join("a.started");
    let release = dir.path().join("a.release");
    send_only(
        &mut ws,
        &held_host_exec(1, caller.clone(), &started, &release),
    )
    .await;
    wait_for_file(&started, "the dispatched call started").await;

    // A long grace: the link keeps reading while the dispatched call runs.
    let drain = listener.peer_link_drain();
    drain.begin(intentd_test_support::test_timeout(
        std::time::Duration::from_secs(60),
    ));

    let marker = dir.path().join("b.ran");
    send_only(&mut ws, &touch_host_exec(2, caller, &marker)).await;
    assert_eq!(
        reply_for(&mut ws, 2, "the call sent after the drain began").await,
        ForwardReply::NotHolder,
    );

    std::fs::write(&release, b"").unwrap();
    let reply = next_frame(&mut ws, "the dispatched call's reply")
        .await
        .expect("the link stays open until the dispatched call is answered");
    assert_eq!(reply.stream_id, 1, "{reply:?}");
    match reply.outcome {
        ForwardReply::RpcResponse(Some(v)) => {
            assert_eq!(v["result"]["stdout"], json!("finished\n"), "{v}");
        }
        other => panic!("expected the dispatched call's own reply, got {other:?}"),
    }
    let goaway = next_frame(&mut ws, "the Goaway").await.expect("a Goaway");
    assert_eq!(goaway.stream_id, 0);
    assert_eq!(
        goaway.outcome,
        ForwardReply::Goaway {
            may_have_run: Vec::new()
        },
        "every dispatched call was answered"
    );
    assert!(
        next_frame(&mut ws, "the close").await.is_none(),
        "the holder closes the link after its Goaway"
    );
    assert!(
        drain
            .wait_closed(intentd_test_support::test_timeout(
                std::time::Duration::from_secs(20)
            ))
            .await
    );
    assert!(!marker.exists(), "a refused call never ran");

    listener.stop().await;
}

/// A dispatched call still unanswered when the drain's grace ends is named in
/// the `Goaway` (it may have run). A link opened after the drain began
/// dispatches nothing and closes with an empty `Goaway`.
#[tokio::test]
async fn goaway_names_dispatched_calls_still_running_at_the_grace() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let (listener, _tenant, caller) = forwarding_holder(dir.path(), &mtls).await;
    let port = listener.internal_port().unwrap();
    let mut ws = connect_forward_ws(port, &mtls, "peer-a").await;

    let started = dir.path().join("a.started");
    let release = dir.path().join("a.release");
    send_only(
        &mut ws,
        &held_host_exec(7, caller.clone(), &started, &release),
    )
    .await;
    wait_for_file(&started, "the dispatched call started").await;

    let drain = listener.peer_link_drain();
    // A short grace the held call outlasts: it is released only below.
    drain.begin(std::time::Duration::from_millis(100));
    let goaway = next_frame(&mut ws, "the Goaway").await.expect("a Goaway");
    assert_eq!(goaway.stream_id, 0);
    assert_eq!(
        goaway.outcome,
        ForwardReply::Goaway {
            may_have_run: vec![7]
        },
        "the unanswered dispatched call may have run"
    );
    assert!(next_frame(&mut ws, "the close").await.is_none());

    // A link opened during the drain: its call is refused or never read.
    let mut late = connect_forward_ws(port, &mtls, "peer-b").await;
    let marker = dir.path().join("c.ran");
    send_only(&mut late, &touch_host_exec(8, caller, &marker)).await;
    let mut frames = Vec::new();
    while let Some(frame) = next_frame(&mut late, "the late link's frames").await {
        frames.push(frame);
    }
    let goaway = ForwardReply::Goaway {
        may_have_run: Vec::new(),
    };
    let shapes: Vec<(u64, &ForwardReply)> =
        frames.iter().map(|f| (f.stream_id, &f.outcome)).collect();
    assert!(
        shapes == [(0, &goaway)] || shapes == [(8, &ForwardReply::NotHolder), (0, &goaway)],
        "the late call is refused or left unread, then an empty Goaway: {frames:?}"
    );
    assert!(
        drain
            .wait_closed(intentd_test_support::test_timeout(
                std::time::Duration::from_secs(20)
            ))
            .await
    );

    std::fs::write(&release, b"").unwrap();
    assert!(!marker.exists(), "a call on a draining link never ran");
    listener.stop().await;
}

/// A call the replica gave up on (its client left, or it timed out) may still
/// run on the holder: a forwarded write is detached, not aborted. The replica
/// can also have a call of that connection still pending that it sent just
/// before its `ParentConnDropped`. So the `Goaway` still names every such
/// call: it may have run.
#[tokio::test]
async fn goaway_still_names_calls_the_replica_abandoned() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let (listener, _tenant, caller) = forwarding_holder(dir.path(), &mtls).await;
    let mut ws = connect_forward_ws(listener.internal_port().unwrap(), &mtls, "peer-a").await;

    let mut started = Vec::new();
    let release = dir.path().join("release");
    for (stream_id, trigger) in [
        (3, ForwardKind::ParentConnDropped),
        (4, ForwardKind::Cancel),
    ] {
        let marker = dir.path().join(format!("{stream_id}.started"));
        let mut call = held_host_exec(stream_id, caller.clone(), &marker, &release);
        call.parent_conn_id = stream_id * 10;
        send_only(&mut ws, &call).await;
        wait_for_file(&marker, "the dispatched write started").await;
        let control = if trigger == ForwardKind::Cancel {
            control_envelope(ForwardKind::Cancel, "alpha", stream_id, call.parent_conn_id)
        } else {
            control_envelope(
                ForwardKind::ParentConnDropped,
                "alpha",
                0,
                call.parent_conn_id,
            )
        };
        send_only(&mut ws, &control).await;
        started.push(marker);
    }
    // The link handles frames in order: once the probe is answered, both
    // triggers were processed.
    let probe = unary_envelope("alpha", 5, 99, caller, "workspace.list", json!({}));
    send_only(&mut ws, &probe).await;
    reply_for(&mut ws, 5, "probe").await;

    let drain = listener.peer_link_drain();
    drain.begin(std::time::Duration::from_millis(100));
    let goaway = next_frame(&mut ws, "the Goaway").await.expect("a Goaway");
    assert_eq!(
        goaway.outcome,
        ForwardReply::Goaway {
            may_have_run: vec![3, 4]
        },
        "abandoned writes still running may have run"
    );
    assert!(
        drain
            .wait_closed(intentd_test_support::test_timeout(
                std::time::Duration::from_secs(20)
            ))
            .await
    );
    std::fs::write(&release, b"").unwrap();
    listener.stop().await;
}

/// Prove desktop `intentd` never links `intentd-server` or `intentd-router`.
#[test]
fn desktop_intentd_never_links_server_forwarding() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let workspace_root = manifest_dir.parent().unwrap().parent().unwrap();
    let intentd_toml = std::fs::read_to_string(workspace_root.join("crates/intentd/Cargo.toml"))
        .expect("read desktop intentd Cargo.toml");
    assert!(
        !intentd_toml.contains("intentd-server"),
        "desktop intentd must never depend on intentd-server"
    );
    assert!(
        !intentd_toml.contains("intentd-router"),
        "desktop intentd must never depend on intentd-router"
    );
}

/// A3b: a cloud tenant's holder refuses a forwarded legacy owner or
/// per-principal caller (`AuthRevoked`) before dispatch, even when the
/// credential it names is still in the tenant's store: neither credential
/// path exists for a cloud tenant (monorepo cloud accounts design §6.8).
#[tokio::test]
async fn a_cloud_holder_refuses_forwarded_legacy_and_principal_callers() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, None, true))
        .await
        .unwrap();
    let int_port = listener.internal_port().unwrap();

    let (svc, bus, rev) = sqlite_tenant(dir.path(), "alpha").await;
    let svc = svc.with_tenant_kind(intent_core::TenantKind::Cloud);
    let legacy = "c".repeat(64);
    SecretTokenStore::new(svc.secret_source())
        .store_token(&legacy)
        .unwrap();
    let member = PrincipalId::new();
    svc.store()
        .upsert_principal(&intent_core::Principal {
            id: member.clone(),
            identity: None,
            github_user_id: None,
            login: None,
            display_name: None,
            avatar_url: None,
            is_primary: false,
            created_at: intent_core::now_iso(),
            updated_at: intent_core::now_iso(),
        })
        .await
        .unwrap();
    let member_token = "d".repeat(64);
    svc.store()
        .insert_principal_credential(&member, &hash_token(&member_token))
        .await
        .unwrap();
    let conn = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "alpha",
            services: &svc,
            bus: &bus,
            reverse: rev,
            connections: &conn,
            router_fingerprint: None,
        })
        .await
        .unwrap();
    let primary_id = svc.primary_principal_id().await.unwrap();
    let mut ws = connect_forward_ws(int_port, &mtls, "peer-a").await;
    for (stream, caller) in [
        (
            1,
            ForwardedCaller::LegacyOwner {
                principal_id: primary_id,
                token_hash: hash_token(&legacy),
            },
        ),
        (
            2,
            ForwardedCaller::Principal {
                principal_id: member.clone(),
                host_role: intent_core::HostRole::Guest,
                token_hash: hash_token(&member_token),
            },
        ),
    ] {
        let env = unary_envelope("alpha", stream, 10, caller, "workspace.list", json!({}));
        let reply = send_envelope(&mut ws, &env).await;
        assert!(
            matches!(reply.outcome, ForwardReply::AuthRevoked { .. }),
            "stream {stream}: {:?}",
            reply.outcome
        );
    }
    listener.stop().await;
}

/// A3a red-first (A0 §12): the holder re-checks a forwarded cloud caller on
/// every call. It runs while the session is live, and is refused
/// (`AuthRevoked`) once the account API removed the member, and on a
/// tenant that is not a cloud tenant.
#[tokio::test]
async fn holder_refuses_a_forwarded_cloud_caller_after_revocation() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, None, true))
        .await
        .unwrap();
    let int_port = listener.internal_port().unwrap();
    let fixture = cloud_fixture::CloudFixture::new();
    let (cloud, cloud_bus, cloud_rev) = sqlite_tenant(dir.path(), "cloud").await;
    let cloud = cloud
        .with_tenant_kind(intent_core::TenantKind::Cloud)
        .with_cloud_authority(fixture.authority(), "cloud");
    let (plain, plain_bus, plain_rev) = sqlite_tenant(dir.path(), "plain").await;
    let conn = ClientConnections::default();
    for (tenant, services, bus, reverse) in [
        ("cloud", &cloud, &cloud_bus, cloud_rev),
        ("plain", &plain, &plain_bus, plain_rev),
    ] {
        listener
            .mount_tenant(TenantMount {
                tenant,
                services,
                bus,
                reverse,
                connections: &conn,
                router_fingerprint: None,
            })
            .await
            .unwrap();
    }

    // Admitted on a replica, as its upgrade does.
    let admission = cloud
        .cloud_admit(
            fixture.token("cloud", "u-member", "s-member", false),
            "cloud".to_owned(),
        )
        .await
        .expect("admitted");
    let caller = || ForwardedCaller::Cloud {
        principal_id: admission.principal_id.clone(),
        host_role: admission.host_role,
        session: admission.session.clone(),
    };
    let mut ws = connect_forward_ws(int_port, &mtls, "peer-a").await;

    let call = |tenant: &str, stream: u64| {
        unary_envelope(tenant, stream, 10, caller(), "workspace.list", json!({}))
    };
    let reply = send_envelope(&mut ws, &call("cloud", 1)).await;
    assert!(
        matches!(reply.outcome, ForwardReply::RpcResponse(Some(_))),
        "a live cloud session runs: {:?}",
        reply.outcome
    );
    let reply = send_envelope(&mut ws, &call("plain", 2)).await;
    assert!(
        matches!(reply.outcome, ForwardReply::AuthRevoked { .. }),
        "a cloud caller on a tenant that is not a cloud tenant: {:?}",
        reply.outcome
    );

    fixture.remove_member("cloud", "u-member");
    let reply = send_envelope(&mut ws, &call("cloud", 3)).await;
    assert!(
        matches!(reply.outcome, ForwardReply::AuthRevoked { .. }),
        "a removed member's forwarded call: {:?}",
        reply.outcome
    );

    listener.stop().await;
}
