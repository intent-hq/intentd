//! End-to-end and contract tests for PR 1b: replica unary forwarding,
//! `ServerForwarder`, pooled `/internal/forward` mux, error contract (§13.4),
//! pre-dispatch `NotHolder` single retry vs post-dispatch `HolderChanged` (§13.3),
//! holder crash without retry, forward concurrency cap, `ParentConnDropped`,
//! Postgres two-process forwarding + holder-gap + credential/membership revocation,
//! and per-call credential-check cost benchmark (§13.5).

#![cfg(unix)]

use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_app::tenant::ClientConnections;
use intent_core::tenant_fence::TenantFence;
use intent_core::WorkspaceApi as _;
use intent_services::{EventBus, Services};
use intent_transport::http_head::{parse_upgrade_head, read_request_head};
use intent_transport::{
    build_mtls_server_tls_config, PrimaryReverseRegistry, SecretTokenStore, TokenStore as _,
};
use intentd_server::forward::{
    ForwardEnvelope, ForwardKind, ForwardReply, ForwardReplyFrame, HolderLookupFn, PeerLinkPool,
    PeerPoolConfig, PeerTarget, ServerForwarder, MAX_PEER_FRAME_BYTES,
};
use intentd_server::listen::{
    InternalMtlsConfig, ListenConfig, MultiTenantListenConfig, MultiTenantListener,
    PublicRouterConfig, TenantMount,
};
use intentd_test_support::mtls::{generate_mtls_bundle, try_connect_tls_client, MtlsBundle};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Notify};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::client_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::http::header::{AUTHORIZATION, HOST};
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{Message, Role, WebSocketConfig};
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
            peer_ca_pem: None,
        }),
        forwarding_enabled,
        health_listen: None,
    }
}

fn owner_token(svc: &Services) -> String {
    SecretTokenStore::new(svc.secret_source())
        .load_token()
        .expect("tenant owner token created on mount")
}

async fn connect_client_wss(
    port: u16,
    tenant_host: &str,
    token: &str,
    extra_headers: &[(&str, &str)],
) -> WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>> {
    let (tls, _) = try_connect_tls_client(port, tenant_host).await.unwrap();
    let uri = format!("ws://{tenant_host}/ws");
    let mut req = uri.into_client_request().unwrap();
    req.headers_mut()
        .insert(HOST, HeaderValue::from_str(tenant_host).unwrap());
    req.headers_mut().insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    for (k, v) in extra_headers {
        req.headers_mut().insert(
            tokio_tungstenite::tungstenite::http::header::HeaderName::from_bytes(k.as_bytes())
                .unwrap(),
            HeaderValue::from_str(v).unwrap(),
        );
    }
    let (ws, _) = client_async(req, tls).await.expect("client WSS upgrade");
    ws
}

async fn rpc_call(
    ws: &mut WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>,
    id: u64,
    method: &str,
    params: Value,
) -> Value {
    let frame = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    })
    .to_string();
    ws.send(Message::Text(frame.into())).await.unwrap();
    loop {
        match ws.next().await.expect("ws frame").unwrap() {
            Message::Text(text) => {
                let v: Value = serde_json::from_str(&text).unwrap();
                if v.get("id") == Some(&json!(id)) {
                    return v;
                }
            }
            Message::Ping(p) => {
                ws.send(Message::Pong(p)).await.unwrap();
            }
            _ => {}
        }
    }
}

/// Scripted mTLS `/internal/forward` peer server for deterministic fault injection
/// (mid-flight crash, slow/hung holder, `HolderChanged`, `Cancel`, `ParentConnDropped`).
enum MockPeerAction {
    /// Reply with an explicit `ForwardReply`.
    Reply(ForwardReply),
    /// Drop the TCP connection immediately after receiving the envelope (mid-flight crash).
    CrashAfterReceive,
    /// Park forever until notified or cancelled (for timeout, cap, and `ParentConnDropped` tests).
    Hold(Arc<Notify>),
}

async fn spawn_scripted_peer(
    mtls: &MtlsBundle,
    action: Arc<dyn Fn(ForwardEnvelope) -> MockPeerAction + Send + Sync>,
    seen_envelopes: Arc<Mutex<Vec<ForwardEnvelope>>>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let tls_cfg =
        build_mtls_server_tls_config(&mtls.server_cert, &mtls.server_key, &mtls.ca).unwrap();
    let acceptor = TlsAcceptor::from(tls_cfg);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let task = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            let action = action.clone();
            let seen = seen_envelopes.clone();
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let Ok(raw) = read_request_head(&mut tls).await else {
                    return;
                };
                let Some(head) = parse_upgrade_head(&raw) else {
                    return;
                };
                let Some(key) = head.ws_key.as_deref() else {
                    return;
                };
                let accept = derive_accept_key(key.as_bytes());
                let resp = format!(
                    "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
                );
                if tls.write_all(resp.as_bytes()).await.is_err() {
                    return;
                }
                let mut cfg = WebSocketConfig::default();
                cfg.max_message_size = Some(MAX_PEER_FRAME_BYTES);
                cfg.max_frame_size = Some(MAX_PEER_FRAME_BYTES);
                let ws = WebSocketStream::from_raw_socket(tls, Role::Server, Some(cfg)).await;
                let (mut sink, mut stream) = ws.split();
                let (out_tx, mut out_rx) = mpsc::channel::<ForwardReplyFrame>(64);

                loop {
                    tokio::select! {
                        Some(reply) = out_rx.recv() => {
                            let text = serde_json::to_string(&reply).unwrap();
                            if sink.send(Message::Text(text.into())).await.is_err() {
                                break;
                            }
                        }
                        incoming = stream.next() => match incoming {
                            Some(Ok(Message::Text(text))) => {
                                let Ok(env) = serde_json::from_str::<ForwardEnvelope>(&text) else {
                                    break;
                                };
                                seen.lock().unwrap().push(env.clone());
                                if env.kind != ForwardKind::Unary {
                                    continue;
                                }
                                let sid = env.stream_id;
                                match action(env) {
                                    MockPeerAction::Reply(outcome) => {
                                        let _ = out_tx
                                            .send(ForwardReplyFrame {
                                                stream_id: sid,
                                                outcome,
                                            })
                                            .await;
                                    }
                                    MockPeerAction::CrashAfterReceive => {
                                        // Drop the socket immediately without sending a reply.
                                        break;
                                    }
                                    MockPeerAction::Hold(notify) => {
                                        let out_tx = out_tx.clone();
                                        tokio::spawn(async move {
                                            notify.notified().await;
                                            let _ = out_tx
                                                .send(ForwardReplyFrame {
                                                    stream_id: sid,
                                                    outcome: ForwardReply::RpcResponse(Some(json!({
                                                        "jsonrpc": "2.0",
                                                        "id": sid,
                                                        "result": { "ok": true }
                                                    }))),
                                                })
                                                .await;
                                        });
                                    }
                                }
                            }
                            Some(Ok(Message::Ping(p))) => {
                                let _ = sink.send(Message::Pong(p)).await;
                            }
                            Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                            _ => {}
                        }
                    }
                }
            });
        }
    });
    (port, task)
}

fn make_peer_pool(instance_id: &str, mtls: &MtlsBundle) -> Arc<PeerLinkPool> {
    let cfg = PeerPoolConfig::from_pem(
        instance_id.to_owned(),
        &mtls.server_cert,
        &mtls.server_key,
        &mtls.ca,
        Some("localhost".to_owned()),
    )
    .unwrap();
    Arc::new(PeerLinkPool::new(cfg))
}

/// Client cannot inject caller context via JSON-RPC `params` or HTTP `X-Intent-*`
/// headers on public WS: forwarded envelope carries ONLY the connection-bound
/// caller and clamped `is_tcp: true`.
#[tokio::test]
async fn client_cannot_inject_caller_context_via_params_or_headers() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let seen = Arc::new(Mutex::new(Vec::<ForwardEnvelope>::new()));
    let (peer_port, peer_task) = spawn_scripted_peer(
        &mtls,
        Arc::new(|env| {
            MockPeerAction::Reply(ForwardReply::RpcResponse(Some(json!({
                "jsonrpc": "2.0",
                "id": env.rpc_id,
                "result": { "forwarded": true }
            }))))
        }),
        seen.clone(),
    )
    .await;

    let replica_listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, true))
        .await
        .unwrap();
    let (svc, bus, rev) = sqlite_tenant(dir.path(), "alpha").await;
    // Seed owner token so replica can authenticate the client.
    let token = intent_transport::get_or_create_token(&intent_transport::AsyncTokenStore::new(
        Arc::new(SecretTokenStore::new(svc.secret_source())),
    ))
    .await
    .unwrap();
    let primary_id = svc.primary_principal_id().await.unwrap();

    let (_tx, rx) = tokio::sync::watch::channel(Some("holder-1".to_owned()));
    let replica_svc = svc.with_replica(intent_services::replica::ReplicaState::new(rx));
    let conn = ClientConnections::default();

    let pool = make_peer_pool("replica-1", &mtls);
    let lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-1".to_owned(),
                internal_addr: format!("127.0.0.1:{peer_port}"),
            }))
        })
    });
    let forwarder = Arc::new(ServerForwarder::new(
        "alpha".to_owned(),
        "replica-1".to_owned(),
        pool,
        lookup,
    ));

    replica_listener
        .mount_tenant_with(
            TenantMount {
                tenant: "alpha",
                services: &replica_svc,
                bus: &bus,
                reverse: rev,
                connections: &conn,
                router_fingerprint: None,
            },
            None,
            Some(forwarder),
        )
        .await
        .unwrap();

    let mut ws = connect_client_wss(
        replica_listener.ws_port(),
        "alpha.intent.test",
        &token,
        &[
            ("X-Intent-Tenant", "victim-tenant"),
            ("X-Forwarded-For", "203.0.113.99"),
        ],
    )
    .await;

    let resp = rpc_call(
        &mut ws,
        1,
        "agent.list",
        json!({
            "caller": { "hostRole": "owner", "principalId": "forged-principal" },
            "principalId": "forged-principal",
            "isTcp": false,
            "tenantId": "victim-tenant"
        }),
    )
    .await;
    assert_eq!(resp["result"]["forwarded"], json!(true));

    {
        let captured = seen.lock().unwrap();
        assert_eq!(captured.len(), 1);
        let env = &captured[0];
        assert_eq!(
            env.tenant_id, "alpha",
            "public X-Intent-Tenant must be ignored"
        );
        assert_eq!(
            env.client_ip,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            "public X-Forwarded-For must be ignored"
        );
        assert!(env.is_tcp, "WSS client must always have is_tcp=true");
        assert_eq!(
            env.caller.principal_id(),
            Some(&primary_id),
            "caller principal must come from admission, never params"
        );
    }

    peer_task.abort();
    replica_listener.stop().await;
}

/// §13.3: Pre-dispatch `NotHolder` triggers a single retry against the newly
/// resolved holder; post-dispatch `HolderChanged` NEVER retries and returns
/// `retryable: false, outcome: "unknown"`.
#[tokio::test]
async fn pre_dispatch_not_holder_retries_once_and_post_dispatch_holder_changed_does_not_retry() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();

    // Holder 1 (fenced pre-dispatch -> NotHolder) and Holder 2 (healthy).
    let dir_h1 = tempfile::tempdir().unwrap();
    let dir_h2 = tempfile::tempdir().unwrap();
    let h1 = MultiTenantListener::start(listen_config(dir_h1.path(), &mtls, true))
        .await
        .unwrap();
    let h2 = MultiTenantListener::start(listen_config(dir_h2.path(), &mtls, true))
        .await
        .unwrap();

    let (svc_h1, bus_h1, rev_h1) = sqlite_tenant(dir_h1.path(), "alpha").await;
    let (svc_h2, bus_h2, rev_h2) = sqlite_tenant(dir_h2.path(), "alpha").await;
    let conn_h1 = ClientConnections::default();
    let conn_h2 = ClientConnections::default();
    let fence_h1 = TenantFence::new();
    fence_h1.fire("handed off");

    h1.mount_tenant_with_fence(
        TenantMount {
            tenant: "alpha",
            services: &svc_h1,
            bus: &bus_h1,
            reverse: rev_h1,
            connections: &conn_h1,
            router_fingerprint: None,
        },
        Some(fence_h1),
    )
    .await
    .unwrap();
    h2.mount_tenant(TenantMount {
        tenant: "alpha",
        services: &svc_h2,
        bus: &bus_h2,
        reverse: rev_h2,
        connections: &conn_h2,
        router_fingerprint: None,
    })
    .await
    .unwrap();

    // Replica shares H2's owner token & primary principal so H2 verifies it.
    let token_h2 = owner_token(&svc_h2);
    let primary_h2 = svc_h2.primary_principal_id().await.unwrap();
    let h1_port = h1.internal_port().unwrap();
    let h2_port = h2.internal_port().unwrap();

    let lookup_calls = Arc::new(AtomicUsize::new(0));
    let lookup_calls_clone = lookup_calls.clone();
    let lookup: HolderLookupFn = Arc::new(move |_| {
        let n = lookup_calls_clone.fetch_add(1, Ordering::SeqCst);
        let target = if n == 0 {
            PeerTarget {
                instance_id: "holder-1".to_owned(),
                internal_addr: format!("127.0.0.1:{h1_port}"),
            }
        } else {
            PeerTarget {
                instance_id: "holder-2".to_owned(),
                internal_addr: format!("127.0.0.1:{h2_port}"),
            }
        };
        Box::pin(async move { Ok(Some(target)) })
    });

    let pool = make_peer_pool("replica-1", &mtls);
    let forwarder = ServerForwarder::new("alpha".to_owned(), "replica-1".to_owned(), pool, lookup);

    // Direct forward_unary call using H2's LegacyOwner credential:
    // attempt 0 hits fenced H1 -> NotHolder -> invalidates cache -> attempt 1 hits H2 -> succeeds!
    let token_store = intent_transport::AsyncTokenStore::new(Arc::new(SecretTokenStore::new(
        svc_h2.secret_source(),
    )));
    let req = intent_transport::ForwardUnaryRequest {
        parent_conn_id: 1,
        raw_request: String::new(),
        method: "system.capabilities".to_owned(),
        params: json!({}),
        rpc_id: Some(json!(42)),
        caller: Some(intent_core::Caller::Wire {
            principal_id: primary_h2.clone(),
            host_role: intent_core::HostRole::Owner,
        }),
        credential: Some(intent_core::caller::WireCredential::Legacy {
            principal_id: primary_h2.clone(),
            authority: token_store.legacy_authority(token_h2.clone()),
        }),
        desktop: None,
        client_id: None,
        hello: None,
        is_tcp: true,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
    };
    let outcome = intent_transport::ReplicaForwarder::forward_unary(&forwarder, req).await;
    assert_eq!(
        lookup_calls.load(Ordering::SeqCst),
        2,
        "NotHolder must trigger exactly one fresh lookup retry"
    );
    match outcome {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert!(
                v.get("result").is_some(),
                "retry on H2 must succeed: {frame}"
            );
        }
        other => panic!("expected success after single NotHolder retry, got {other:?}"),
    }

    // Part B: Post-dispatch `HolderChanged` must NEVER retry and must return
    // `retryable: false, outcome: "unknown"`.
    let seen = Arc::new(Mutex::new(Vec::<ForwardEnvelope>::new()));
    let (changed_port, hc_task) = spawn_scripted_peer(
        &mtls,
        Arc::new(|_| MockPeerAction::Reply(ForwardReply::HolderChanged)),
        seen.clone(),
    )
    .await;
    let hc_lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-hc".to_owned(),
                internal_addr: format!("127.0.0.1:{changed_port}"),
            }))
        })
    });
    let hc_forwarder = ServerForwarder::new(
        "alpha".to_owned(),
        "replica-1".to_owned(),
        make_peer_pool("replica-1", &mtls),
        hc_lookup,
    );
    let req2 = intent_transport::ForwardUnaryRequest {
        parent_conn_id: 1,
        raw_request: String::new(),
        method: "agent.list".to_owned(),
        params: json!({}),
        rpc_id: Some(json!(43)),
        caller: Some(intent_core::Caller::Wire {
            principal_id: primary_h2.clone(),
            host_role: intent_core::HostRole::Owner,
        }),
        credential: Some(intent_core::caller::WireCredential::Legacy {
            principal_id: primary_h2,
            authority: token_store.legacy_authority(token_h2),
        }),
        desktop: None,
        client_id: None,
        hello: None,
        is_tcp: true,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
    };
    let outcome2 = intent_transport::ReplicaForwarder::forward_unary(&hc_forwarder, req2).await;
    assert_eq!(
        seen.lock().unwrap().len(),
        1,
        "HolderChanged must NEVER retry"
    );
    match outcome2 {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(v["error"]["code"], json!(-32603));
            assert_eq!(v["error"]["data"]["code"], json!("holder-changed"));
            assert_eq!(v["error"]["data"]["retryable"], json!(false));
            assert_eq!(v["error"]["data"]["outcome"], json!("unknown"));
        }
        other => panic!("expected holder-changed error, got {other:?}"),
    }

    hc_task.abort();
    h1.stop().await;
    h2.stop().await;
    drop(dir);
}

/// §11 & §13.4: Holder crash mid-unary (peer socket drops after send) returns
/// `-32603 { code: "holder-changed", retryable: false, outcome: "unknown" }`
/// and NEVER retries.
#[tokio::test]
async fn holder_crash_mid_unary_returns_holder_changed_without_retry() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let seen = Arc::new(Mutex::new(Vec::<ForwardEnvelope>::new()));
    let (peer_port, peer_task) = spawn_scripted_peer(
        &mtls,
        Arc::new(|_| MockPeerAction::CrashAfterReceive),
        seen.clone(),
    )
    .await;

    let (svc, _, _) = sqlite_tenant(dir.path(), "alpha").await;
    let token_store = intent_transport::AsyncTokenStore::new(Arc::new(SecretTokenStore::new(
        svc.secret_source(),
    )));
    let token = intent_transport::get_or_create_token(&token_store)
        .await
        .unwrap();
    let primary_id = svc.primary_principal_id().await.unwrap();

    let lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-crash".to_owned(),
                internal_addr: format!("127.0.0.1:{peer_port}"),
            }))
        })
    });
    let forwarder = ServerForwarder::new(
        "alpha".to_owned(),
        "replica-1".to_owned(),
        make_peer_pool("replica-1", &mtls),
        lookup,
    );

    let req = intent_transport::ForwardUnaryRequest {
        parent_conn_id: 1,
        raw_request: String::new(),
        method: "system.capabilities".to_owned(),
        params: json!({}),
        rpc_id: Some(json!(7)),
        caller: Some(intent_core::Caller::Wire {
            principal_id: primary_id.clone(),
            host_role: intent_core::HostRole::Owner,
        }),
        credential: Some(intent_core::caller::WireCredential::Legacy {
            principal_id: primary_id,
            authority: token_store.legacy_authority(token),
        }),
        desktop: None,
        client_id: None,
        hello: None,
        is_tcp: true,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
    };
    let outcome = intent_transport::ReplicaForwarder::forward_unary(&forwarder, req).await;
    assert_eq!(
        seen.lock().unwrap().len(),
        1,
        "mid-unary crash must NEVER auto-retry"
    );
    match outcome {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(v["error"]["code"], json!(-32603));
            assert_eq!(v["error"]["data"]["code"], json!("holder-changed"));
            assert_eq!(v["error"]["data"]["retryable"], json!(false));
            assert_eq!(v["error"]["data"]["outcome"], json!("unknown"));
        }
        other => panic!("expected holder-changed, got {other:?}"),
    }
    peer_task.abort();
}

/// §13.4: a forwarded call in flight when the holder hands the tenant off
/// (its drain cuts the call off before the fence fires) is a post-send loss:
/// `holder-changed`, `outcome: "unknown"`, never a bare "daemon shutting
/// down". A call the drain did not touch still returns its own reply, and one
/// arriving after the drain began is refused before dispatch.
#[tokio::test]
async fn clean_hand_off_mid_unary_returns_holder_changed() {
    let mtls = generate_mtls_bundle();
    let dir = tempfile::tempdir().unwrap();
    let holder = MultiTenantListener::start(listen_config(dir.path(), &mtls, true))
        .await
        .unwrap();
    let (svc, bus, rev) = sqlite_tenant(dir.path(), "alpha").await;
    let conn = ClientConnections::default();
    let fence = TenantFence::new();
    holder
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
    let primary = svc.primary_principal_id().await.unwrap();
    let token_store = intent_transport::AsyncTokenStore::new(Arc::new(SecretTokenStore::new(
        svc.secret_source(),
    )));
    let port = holder.internal_port().unwrap();
    let lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-handoff".to_owned(),
                internal_addr: format!("127.0.0.1:{port}"),
            }))
        })
    });
    let forwarder = Arc::new(ServerForwarder::new(
        "alpha".to_owned(),
        "replica-1".to_owned(),
        make_peer_pool("replica-1", &mtls),
        lookup,
    ));
    let make_req = |id: u64, method: &str, params: Value| intent_transport::ForwardUnaryRequest {
        parent_conn_id: 1,
        raw_request: String::new(),
        method: method.to_owned(),
        params,
        rpc_id: Some(json!(id)),
        caller: Some(intent_core::Caller::Wire {
            principal_id: primary.clone(),
            host_role: intent_core::HostRole::Owner,
        }),
        credential: Some(intent_core::caller::WireCredential::Legacy {
            principal_id: primary.clone(),
            authority: token_store.legacy_authority(token.clone()),
        }),
        desktop: None,
        client_id: None,
        hello: None,
        is_tcp: true,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
    };

    // Control: before any drain, a forwarded call that fails on its own keeps
    // its own error (the mapping is only for a holder that is stopping).
    let bad = intent_transport::ReplicaForwarder::forward_unary(
        &*forwarder,
        make_req(1, "host.exec", json!({ "command": "" })),
    )
    .await;
    match bad {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert!(v["error"].is_object(), "invalid host.exec errors: {frame}");
            assert_ne!(
                v["error"]["data"]["code"],
                json!("holder-changed"),
                "{frame}"
            );
        }
        other => panic!("expected a plain error reply, got {other:?}"),
    }

    let started = dir.path().join("started");
    let long_req = make_req(
        2,
        "host.exec",
        json!({
            "command": "sh",
            // timing-guard: the holder command must still run when the drain cuts it off
            "args": ["-c", "touch \"$1\"; sleep 30", "sh", started.to_str().unwrap()],
            "timeoutMs": 60_000,
        }),
    );
    let in_flight = Arc::clone(&forwarder);
    let call = tokio::spawn(async move {
        intent_transport::ReplicaForwarder::forward_unary(&*in_flight, long_req).await
    });
    let guard = intentd_test_support::test_timeout(Duration::from_secs(20));
    tokio::time::timeout(guard, async {
        while !started.exists() {
            // timing-guard: poll interval for the command's start marker, under the hang guard
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the forwarded host.exec started on the holder");

    // The hand-off's drain, in its order: connections close, host commands
    // stop; the fence has not fired yet.
    let _ = conn.close_all();
    let runtime = svc.host_exec_runtime();
    runtime.begin_shutdown();
    runtime.shutdown().await;
    assert!(!fence.is_fenced());

    let outcome = tokio::time::timeout(guard, call)
        .await
        .expect("the forwarded call returns once the drain cut it off")
        .unwrap();
    match outcome {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(v["id"], json!(2), "{frame}");
            assert_eq!(v["error"]["code"], json!(-32603), "{frame}");
            assert_eq!(
                v["error"]["data"]["code"],
                json!("holder-changed"),
                "{frame}"
            );
            assert_eq!(v["error"]["data"]["retryable"], json!(false), "{frame}");
            assert_eq!(v["error"]["data"]["outcome"], json!("unknown"), "{frame}");
        }
        other => panic!("expected holder-changed, got {other:?}"),
    }

    // A call that reaches the holder after the drain began is refused before
    // dispatch (`NotHolder`): nothing runs, and the replica answers with the
    // retryable `holder-unavailable` once no other holder appears.
    let late = dir.path().join("late");
    let refused = intent_transport::ReplicaForwarder::forward_unary(
        &*forwarder,
        make_req(
            3,
            "host.exec",
            json!({ "command": "touch", "args": [late.to_str().unwrap()] }),
        ),
    )
    .await;
    match refused {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(
                v["error"]["data"]["code"],
                json!("holder-unavailable"),
                "{frame}"
            );
            assert_eq!(v["error"]["data"]["retryable"], json!(true), "{frame}");
        }
        other => panic!("expected holder-unavailable, got {other:?}"),
    }
    assert!(
        !late.exists(),
        "a call refused before dispatch has no side effects"
    );

    holder.stop().await;
}

/// §13.4: Timeout before send keeps `retryable: true`; timeout after send
/// returns `retryable: false, outcome: "unknown"` and sends `ForwardKind::Cancel`.
#[tokio::test]
async fn forward_timeout_before_send_is_retryable_and_after_send_is_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let (svc, _, _) = sqlite_tenant(dir.path(), "alpha").await;
    let token_store = intent_transport::AsyncTokenStore::new(Arc::new(SecretTokenStore::new(
        svc.secret_source(),
    )));
    let token = intent_transport::get_or_create_token(&token_store)
        .await
        .unwrap();
    let primary_id = svc.primary_principal_id().await.unwrap();

    // 1. Pre-send timeout (no holder appears before short call deadline < grace).
    let none_lookup: HolderLookupFn = Arc::new(|_| Box::pin(async { Ok(None) }));
    let pre_fwd = ServerForwarder::with_limits(
        "alpha".to_owned(),
        "replica-1".to_owned(),
        make_peer_pool("replica-1", &mtls),
        none_lookup,
        16,
        Duration::from_millis(80), // call timeout
        Duration::from_secs(2),    // grace > timeout
        Duration::from_millis(20),
    );
    let make_req = |id: u64| intent_transport::ForwardUnaryRequest {
        parent_conn_id: 1,
        raw_request: String::new(),
        method: "agent.list".to_owned(),
        params: json!({}),
        rpc_id: Some(json!(id)),
        caller: Some(intent_core::Caller::Wire {
            principal_id: primary_id.clone(),
            host_role: intent_core::HostRole::Owner,
        }),
        credential: Some(intent_core::caller::WireCredential::Legacy {
            principal_id: primary_id.clone(),
            authority: token_store.legacy_authority(token.clone()),
        }),
        desktop: None,
        client_id: None,
        hello: None,
        is_tcp: true,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
    };
    match intent_transport::ReplicaForwarder::forward_unary(&pre_fwd, make_req(1)).await {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(v["error"]["code"], json!(-32603));
            assert_eq!(v["error"]["data"]["code"], json!("forward-timeout"));
            assert_eq!(v["error"]["data"]["retryable"], json!(true));
            assert!(
                v["error"]["data"].get("outcome").is_none(),
                "pre-send timeout must not be marked outcome: unknown"
            );
        }
        other => panic!("expected pre-send forward-timeout, got {other:?}"),
    }

    // 2. Post-send timeout (warm link first, then peer holds without replying)
    //    -> retryable: false, outcome: "unknown" + Cancel.
    let hold = Arc::new(Notify::new());
    let seen = Arc::new(Mutex::new(Vec::<ForwardEnvelope>::new()));
    let hold_clone = hold.clone();
    let (peer_port, peer_task) = spawn_scripted_peer(
        &mtls,
        Arc::new(move |env| {
            if env.rpc_id == Some(json!(2)) {
                MockPeerAction::Reply(ForwardReply::RpcResponse(Some(json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "result": { "warm": true }
                }))))
            } else {
                MockPeerAction::Hold(hold_clone.clone())
            }
        }),
        seen.clone(),
    )
    .await;
    let post_lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-slow".to_owned(),
                internal_addr: format!("127.0.0.1:{peer_port}"),
            }))
        })
    });
    let post_fwd = ServerForwarder::with_limits(
        "alpha".to_owned(),
        "replica-1".to_owned(),
        make_peer_pool("replica-1", &mtls),
        post_lookup,
        16,
        Duration::from_millis(1500),
        Duration::from_secs(2),
        Duration::from_millis(20),
    );
    // Warm the pooled mTLS link so call #3 sends immediately without racing
    // the call timeout against TLS/WS handshake under heavy CPU/stall load.
    match intent_transport::ReplicaForwarder::forward_unary(&post_fwd, make_req(2)).await {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(v["result"]["warm"], json!(true));
        }
        other => panic!("expected warm-up reply, got {other:?}"),
    }
    match intent_transport::ReplicaForwarder::forward_unary(&post_fwd, make_req(3)).await {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(v["error"]["code"], json!(-32603));
            assert_eq!(v["error"]["data"]["code"], json!("forward-timeout"));
            assert_eq!(v["error"]["data"]["retryable"], json!(false));
            assert_eq!(v["error"]["data"]["outcome"], json!("unknown"));
        }
        other => panic!("expected post-send forward-timeout, got {other:?}"),
    }
    // Confirm Cancel frame arrived at the peer.
    let cancel_seen = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        async {
            loop {
                if seen
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|e| e.kind == ForwardKind::Cancel)
                {
                    return true;
                }
                // timing-guard: poll scripted peer envelope buffer inside test_timeout
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .unwrap_or(false);
    assert!(
        cancel_seen,
        "post-send timeout must send ForwardKind::Cancel"
    );
    peer_task.abort();
}

/// Forward concurrency cap returns `-32011 Server overloaded` without blocking
/// local replica reads on the same WebSocket, and dropping the client WS emits
/// `ForwardKind::ParentConnDropped` to the peer.
#[tokio::test]
async fn forward_concurrency_cap_and_parent_conn_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let hold = Arc::new(Notify::new());
    let hold_clone = hold.clone();
    let seen = Arc::new(Mutex::new(Vec::<ForwardEnvelope>::new()));
    let (peer_port, peer_task) = spawn_scripted_peer(
        &mtls,
        Arc::new(move |_| MockPeerAction::Hold(hold_clone.clone())),
        seen.clone(),
    )
    .await;

    let replica_listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, true))
        .await
        .unwrap();
    let (svc, bus, rev) = sqlite_tenant(dir.path(), "alpha").await;
    let token = intent_transport::get_or_create_token(&intent_transport::AsyncTokenStore::new(
        Arc::new(SecretTokenStore::new(svc.secret_source())),
    ))
    .await
    .unwrap();
    let (_tx, rx) = tokio::sync::watch::channel(Some("holder-1".to_owned()));
    let replica_svc = svc.with_replica(intent_services::replica::ReplicaState::new(rx));
    let conn = ClientConnections::default();

    let lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-1".to_owned(),
                internal_addr: format!("127.0.0.1:{peer_port}"),
            }))
        })
    });
    // Cap = 1 in-flight forwarded call.
    let forwarder = Arc::new(ServerForwarder::with_limits(
        "alpha".to_owned(),
        "replica-1".to_owned(),
        make_peer_pool("replica-1", &mtls),
        lookup,
        1,
        Duration::from_secs(10),
        Duration::from_secs(2),
        Duration::from_millis(50),
    ));

    replica_listener
        .mount_tenant_with(
            TenantMount {
                tenant: "alpha",
                services: &replica_svc,
                bus: &bus,
                reverse: rev,
                connections: &conn,
                router_fingerprint: None,
            },
            None,
            Some(forwarder),
        )
        .await
        .unwrap();

    let mut ws =
        connect_client_wss(replica_listener.ws_port(), "alpha.intent.test", &token, &[]).await;

    // 1. Send first forwarded unary call (occupies the single forward permit).
    ws.send(Message::Text(
        json!({"jsonrpc":"2.0","id":1,"method":"agent.list","params":{}})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    // Wait until peer receives envelope #1.
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if !seen.lock().unwrap().is_empty() {
                    break;
                }
                // timing-guard: poll scripted peer envelope buffer inside test_timeout
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("peer receives first forwarded call");

    // 2. Second forwarded call immediately gets -32011 Server overloaded.
    let overloaded = rpc_call(&mut ws, 2, "agent.list", json!({})).await;
    assert_eq!(overloaded["error"]["code"], json!(-32011));

    // 3. Local replica read (`system.capabilities`) still succeeds!
    let local = rpc_call(&mut ws, 3, "system.capabilities", json!({})).await;
    assert!(
        local.get("result").is_some(),
        "local replica read must not be blocked by forward concurrency cap: {local}"
    );

    // 4. Drop client WS -> peer receives ParentConnDropped.
    drop(ws);
    let dropped_seen = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if seen
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|e| e.kind == ForwardKind::ParentConnDropped)
                {
                    return true;
                }
                // timing-guard: poll scripted peer envelope buffer inside test_timeout
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .unwrap_or(false);
    assert!(
        dropped_seen,
        "dropping client WS on replica must emit ForwardKind::ParentConnDropped"
    );

    hold.notify_waiters();
    peer_task.abort();
    replica_listener.stop().await;
}

/// When the holder returns `ForwardReply::AuthRevoked` (e.g. credential revoked
/// between the replica's local check and holder re-check), the replica closes
/// the client WebSocket with `1008 Policy Violation` and emits no RPC reply.
#[tokio::test]
async fn holder_auth_revoked_closes_client_ws_with_1008_policy() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let seen = Arc::new(Mutex::new(Vec::<ForwardEnvelope>::new()));
    let (peer_port, peer_task) = spawn_scripted_peer(
        &mtls,
        Arc::new(|_| {
            MockPeerAction::Reply(ForwardReply::AuthRevoked {
                reason: "revoked on holder".to_owned(),
            })
        }),
        seen.clone(),
    )
    .await;

    let replica_listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, true))
        .await
        .unwrap();
    let (svc, bus, rev) = sqlite_tenant(dir.path(), "alpha").await;
    let token = intent_transport::get_or_create_token(&intent_transport::AsyncTokenStore::new(
        Arc::new(SecretTokenStore::new(svc.secret_source())),
    ))
    .await
    .unwrap();
    let (_tx, rx) = tokio::sync::watch::channel(Some("holder-1".to_owned()));
    let replica_svc = svc.with_replica(intent_services::replica::ReplicaState::new(rx));
    let conn = ClientConnections::default();

    let lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-1".to_owned(),
                internal_addr: format!("127.0.0.1:{peer_port}"),
            }))
        })
    });
    let forwarder = Arc::new(ServerForwarder::with_limits(
        "alpha".to_owned(),
        "replica-1".to_owned(),
        make_peer_pool("replica-1", &mtls),
        lookup,
        16,
        Duration::from_secs(10),
        Duration::from_secs(2),
        Duration::from_millis(50),
    ));

    replica_listener
        .mount_tenant_with(
            TenantMount {
                tenant: "alpha",
                services: &replica_svc,
                bus: &bus,
                reverse: rev,
                connections: &conn,
                router_fingerprint: None,
            },
            None,
            Some(forwarder),
        )
        .await
        .unwrap();

    let mut ws =
        connect_client_wss(replica_listener.ws_port(), "alpha.intent.test", &token, &[]).await;
    ws.send(Message::Text(
        json!({"jsonrpc":"2.0","id":1,"method":"agent.list","params":{}})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();

    let close_code = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while let Some(msg) = ws.next().await {
                match msg {
                    Ok(Message::Text(t)) => {
                        panic!("AuthRevoked must not emit a JSON-RPC reply: {t}")
                    }
                    Ok(Message::Close(Some(frame))) => return Some(frame.code),
                    Ok(Message::Close(None)) => return Some(CloseCode::Normal),
                    Err(_) => return Some(CloseCode::Abnormal),
                    _ => {}
                }
            }
            None
        },
    )
    .await
    .unwrap();
    assert_eq!(
        close_code,
        Some(CloseCode::Policy),
        "holder AuthRevoked must close client WS with 1008 Policy Violation"
    );

    peer_task.abort();
    replica_listener.stop().await;
}

/// The replica gives each forwarded unary call the deadline of its method: a
/// method whose holder-side work can outlast the default (`git.fetch`'s
/// 100 s shell fetch) gets its holder budget plus the margin in
/// `deadline_ms`, while other methods keep the configured default.
#[tokio::test]
async fn forwarded_deadline_follows_the_holder_budget_of_the_method() {
    use intent_transport::forward_deadline::{holder_budget, FORWARD_DEADLINE_MARGIN};

    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let (svc, _, _) = sqlite_tenant(dir.path(), "alpha").await;
    let token_store = intent_transport::AsyncTokenStore::new(Arc::new(SecretTokenStore::new(
        svc.secret_source(),
    )));
    let token = intent_transport::get_or_create_token(&token_store)
        .await
        .unwrap();
    let primary_id = svc.primary_principal_id().await.unwrap();

    let seen = Arc::new(Mutex::new(Vec::<ForwardEnvelope>::new()));
    let (peer_port, peer_task) = spawn_scripted_peer(
        &mtls,
        Arc::new(|env| {
            MockPeerAction::Reply(ForwardReply::RpcResponse(Some(json!({
                "jsonrpc": "2.0",
                "id": env.rpc_id,
                "result": {},
            }))))
        }),
        seen.clone(),
    )
    .await;
    let lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-1".to_owned(),
                internal_addr: format!("127.0.0.1:{peer_port}"),
            }))
        })
    });
    let default = Duration::from_secs(10);
    let forwarder = ServerForwarder::with_limits(
        "alpha".to_owned(),
        "replica-1".to_owned(),
        make_peer_pool("replica-1", &mtls),
        lookup,
        16,
        default,
        Duration::from_secs(2),
        Duration::from_millis(20),
    );
    let call = |id: u64, method: &str| intent_transport::ForwardUnaryRequest {
        parent_conn_id: 1,
        raw_request: String::new(),
        method: method.to_owned(),
        params: json!({}),
        rpc_id: Some(json!(id)),
        caller: Some(intent_core::Caller::Wire {
            principal_id: primary_id.clone(),
            host_role: intent_core::HostRole::Owner,
        }),
        credential: Some(intent_core::caller::WireCredential::Legacy {
            principal_id: primary_id.clone(),
            authority: token_store.legacy_authority(token.clone()),
        }),
        desktop: None,
        client_id: None,
        is_tcp: true,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        hello: None,
    };
    for (id, method) in [(1, "agent.list"), (2, "git.fetch"), (3, "host.exec")] {
        match intent_transport::ReplicaForwarder::forward_unary(&forwarder, call(id, method)).await
        {
            intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
                let v: Value = serde_json::from_str(&frame).unwrap();
                assert!(v.get("result").is_some(), "{method}: {v}");
            }
            other => panic!("{method}: expected a reply, got {other:?}"),
        }
    }

    let deadline_of = |method: &str| {
        seen.lock()
            .unwrap()
            .iter()
            .find(|e| e.kind == ForwardKind::Unary && e.method == method)
            .map_or_else(
                || panic!("{method} reached the holder"),
                |e| Duration::from_millis(e.deadline_ms),
            )
    };
    assert!(
        deadline_of("agent.list") <= default,
        "a method with no longer holder budget keeps the default"
    );
    for method in ["git.fetch", "host.exec"] {
        let budget = holder_budget(method).unwrap().duration();
        // `deadline_ms` is what remains at send time, so allow the time the
        // call spent resolving and connecting (bounded by the default).
        assert!(
            deadline_of(method) + default > budget + FORWARD_DEADLINE_MARGIN,
            "{method}: deadline_ms {:?} must cover the holder budget {budget:?} plus the margin",
            deadline_of(method)
        );
        assert!(deadline_of(method) > budget, "{method}");
    }
    peer_task.abort();
}

/// A long holder budget covers only the wait for the holder's reply. Before
/// anything is sent (resolve, dial, queueing) the call keeps the default
/// timeout: a holder that accepts TCP but never finishes the handshake must
/// cost a forwarded `host.exec` a retryable `forward-timeout` after the
/// default, not its 1610 s deadline.
#[tokio::test]
async fn forwarded_long_method_keeps_the_default_timeout_before_send() {
    let dir = tempfile::tempdir().unwrap();
    let (svc, _, _) = sqlite_tenant(dir.path(), "alpha").await;
    let token_store = intent_transport::AsyncTokenStore::new(Arc::new(SecretTokenStore::new(
        svc.secret_source(),
    )));
    let token = intent_transport::get_or_create_token(&token_store)
        .await
        .unwrap();
    let primary_id = svc.primary_principal_id().await.unwrap();

    // Accepts TCP and holds every socket open without ever speaking TLS.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let peer_port = listener.local_addr().unwrap().port();
    let silent_peer = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = listener.accept().await {
            held.push(sock);
        }
    });
    let lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-1".to_owned(),
                internal_addr: format!("127.0.0.1:{peer_port}"),
            }))
        })
    });
    let mtls = generate_mtls_bundle();
    let forwarder = ServerForwarder::with_limits(
        "alpha".to_owned(),
        "replica-1".to_owned(),
        make_peer_pool("replica-1", &mtls),
        lookup,
        16,
        Duration::from_millis(300),
        Duration::from_millis(100),
        Duration::from_millis(20),
    );
    let request = intent_transport::ForwardUnaryRequest {
        parent_conn_id: 1,
        raw_request: String::new(),
        method: "host.exec".to_owned(),
        params: json!({}),
        rpc_id: Some(json!(1)),
        caller: Some(intent_core::Caller::Wire {
            principal_id: primary_id.clone(),
            host_role: intent_core::HostRole::Owner,
        }),
        credential: Some(intent_core::caller::WireCredential::Legacy {
            principal_id: primary_id.clone(),
            authority: token_store.legacy_authority(token),
        }),
        desktop: None,
        client_id: None,
        is_tcp: true,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        hello: None,
    };
    let outcome = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(60)),
        intent_transport::ReplicaForwarder::forward_unary(&forwarder, request),
    )
    .await
    .expect(
        "a dial that never completes must end at the default timeout, not the method's deadline",
    );
    match outcome {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(v["error"]["data"]["code"], json!("forward-timeout"), "{v}");
            assert_eq!(
                v["error"]["data"]["retryable"],
                json!(true),
                "nothing was sent: {v}"
            );
        }
        other => panic!("expected a forward-timeout reply, got {other:?}"),
    }
    silent_peer.abort();
}

/// Resolves the tenant to `first` until a call was refused there
/// (`exclude_instance`), then to `second`: a hand-off seen by the retry.
struct HandOffResolver {
    first: PeerTarget,
    second: PeerTarget,
}

impl intentd_server::forward::ResourceHolderResolver for HandOffResolver {
    fn resolve(
        &self,
        _tenant_id: &str,
        _key: &intent_transport::replica_resource::ResourceKey,
        _bypass_cache: bool,
        exclude_instance: Option<&str>,
    ) -> intent_core::BoxFuture<'_, Result<Option<PeerTarget>, String>> {
        let target = if exclude_instance == Some(self.first.instance_id.as_str()) {
            self.second.clone()
        } else {
            self.first.clone()
        };
        Box::pin(async move { Ok(Some(target)) })
    }

    fn invalidate(&self, _tenant_id: &str, _key: &intent_transport::replica_resource::ResourceKey) {
    }
}

fn hand_off_forwarder(
    mtls: &MtlsBundle,
    first_port: u16,
    second_port: u16,
) -> Arc<ServerForwarder> {
    let lookup: HolderLookupFn = Arc::new(|_| Box::pin(async { Ok(None) }));
    Arc::new(
        ServerForwarder::new(
            "alpha".to_owned(),
            "replica-1".to_owned(),
            make_peer_pool("replica-1", mtls),
            lookup,
        )
        .with_resource_resolver(Arc::new(HandOffResolver {
            first: PeerTarget {
                instance_id: "holder-1".to_owned(),
                internal_addr: format!("127.0.0.1:{first_port}"),
            },
            second: PeerTarget {
                instance_id: "holder-2".to_owned(),
                internal_addr: format!("127.0.0.1:{second_port}"),
            },
        })),
    )
}

/// An owner `ForwardUnaryRequest` for `svc`'s primary principal.
async fn owner_request(
    svc: &Services,
    rpc_id: u64,
    method: &str,
    params: Value,
) -> intent_transport::ForwardUnaryRequest {
    let token_store = intent_transport::AsyncTokenStore::new(Arc::new(SecretTokenStore::new(
        svc.secret_source(),
    )));
    let token = intent_transport::get_or_create_token(&token_store)
        .await
        .unwrap();
    let primary = svc.primary_principal_id().await.unwrap();
    intent_transport::ForwardUnaryRequest {
        parent_conn_id: 1,
        raw_request: String::new(),
        method: method.to_owned(),
        params,
        rpc_id: Some(json!(rpc_id)),
        caller: Some(intent_core::Caller::Wire {
            principal_id: primary.clone(),
            host_role: intent_core::HostRole::Owner,
        }),
        credential: Some(intent_core::caller::WireCredential::Legacy {
            principal_id: primary,
            authority: token_store.legacy_authority(token),
        }),
        desktop: None,
        client_id: None,
        hello: None,
        is_tcp: true,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
    }
}

/// A holder that reads `count` unary envelopes without answering any, then
/// closes its link with a `Goaway` naming the ones `ran` selects. The frame is
/// raw JSON, so this peer also runs against a replica that predates it.
async fn spawn_goaway_peer(
    mtls: &MtlsBundle,
    count: usize,
    ran: fn(&ForwardEnvelope) -> bool,
    seen_envelopes: Arc<Mutex<Vec<ForwardEnvelope>>>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let tls_cfg =
        build_mtls_server_tls_config(&mtls.server_cert, &mtls.server_key, &mtls.ca).unwrap();
    let acceptor = TlsAcceptor::from(tls_cfg);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let Ok((tcp, _)) = listener.accept().await else {
            return;
        };
        let Ok(mut tls) = acceptor.accept(tcp).await else {
            return;
        };
        let Ok(raw) = read_request_head(&mut tls).await else {
            return;
        };
        let Some(key) = parse_upgrade_head(&raw).and_then(|h| h.ws_key) else {
            return;
        };
        let accept = derive_accept_key(key.as_bytes());
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        if tls.write_all(resp.as_bytes()).await.is_err() {
            return;
        }
        let mut cfg = WebSocketConfig::default();
        cfg.max_message_size = Some(MAX_PEER_FRAME_BYTES);
        cfg.max_frame_size = Some(MAX_PEER_FRAME_BYTES);
        let mut ws = WebSocketStream::from_raw_socket(tls, Role::Server, Some(cfg)).await;
        let mut may_have_run = Vec::new();
        let mut read = 0;
        while read < count {
            match ws.next().await {
                Some(Ok(Message::Text(text))) => {
                    let env: ForwardEnvelope = serde_json::from_str(&text).unwrap();
                    if env.kind != ForwardKind::Unary {
                        continue;
                    }
                    read += 1;
                    if ran(&env) {
                        may_have_run.push(env.stream_id);
                    }
                    seen_envelopes.lock().unwrap().push(env);
                }
                Some(Ok(Message::Ping(p))) => {
                    let _ = ws.send(Message::Pong(p)).await;
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return,
            }
        }
        let goaway =
            json!({ "stream_id": 0, "outcome": { "Goaway": { "may_have_run": may_have_run } } });
        let _ = ws.send(Message::Text(goaway.to_string().into())).await;
        let _ = ws.close(None).await;
    });
    (port, task)
}

fn assert_holder_changed(outcome: &intent_transport::ForwardUnaryOutcome, id: u64) {
    match outcome {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(frame).unwrap();
            assert_eq!(v["id"], json!(id), "{frame}");
            assert_eq!(
                v["error"]["data"]["code"],
                json!("holder-changed"),
                "{frame}"
            );
            assert_eq!(v["error"]["data"]["retryable"], json!(false), "{frame}");
            assert_eq!(v["error"]["data"]["outcome"], json!("unknown"), "{frame}");
        }
        other => panic!("expected holder-changed, got {other:?}"),
    }
}

/// A holder that exits closes its peer link with a `Goaway`. A call it read
/// and may have run (named) stays `holder-changed` / outcome unknown and is
/// never retried. A call it never read (not named) never ran: the replica
/// treats it as `NotHolder` and retries it once on the new holder. Before, the
/// replica lost both with the link, so a call that never ran ended with an
/// unknown outcome.
#[tokio::test]
async fn goaway_retries_unread_calls_and_keeps_dispatched_ones_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let seen_old = Arc::new(Mutex::new(Vec::<ForwardEnvelope>::new()));
    let seen_new = Arc::new(Mutex::new(Vec::<ForwardEnvelope>::new()));
    let (old_port, old_task) = spawn_goaway_peer(
        &mtls,
        2,
        |env| env.method == "test.dispatched",
        seen_old.clone(),
    )
    .await;
    let (new_port, new_task) = spawn_scripted_peer(
        &mtls,
        Arc::new(|env| {
            MockPeerAction::Reply(ForwardReply::RpcResponse(Some(json!({
                "jsonrpc": "2.0",
                "id": env.rpc_id,
                "result": { "holder": "new" },
            }))))
        }),
        seen_new.clone(),
    )
    .await;
    let (svc, _, _) = sqlite_tenant(dir.path(), "alpha").await;
    let forwarder = hand_off_forwarder(&mtls, old_port, new_port);

    let dispatched = owner_request(&svc, 1, "test.dispatched", json!({})).await;
    let unread = owner_request(&svc, 2, "test.unread", json!({})).await;
    let calls = [dispatched, unread].map(|req| {
        let forwarder = Arc::clone(&forwarder);
        tokio::spawn(async move {
            intent_transport::ReplicaForwarder::forward_unary(&*forwarder, req).await
        })
    });
    let guard = intentd_test_support::test_timeout(Duration::from_secs(20));
    let [dispatched, unread] = calls;
    let dispatched = tokio::time::timeout(guard, dispatched)
        .await
        .expect("the dispatched call returns")
        .unwrap();
    let unread = tokio::time::timeout(guard, unread)
        .await
        .expect("the unread call returns")
        .unwrap();

    assert_holder_changed(&dispatched, 1);
    match &unread {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(frame).unwrap();
            assert_eq!(v["id"], json!(2), "{frame}");
            assert_eq!(v["result"]["holder"], json!("new"), "{frame}");
        }
        other => panic!("expected the new holder's reply, got {other:?}"),
    }
    let methods = |seen: &Mutex<Vec<ForwardEnvelope>>| {
        let mut methods: Vec<String> = seen
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.method.clone())
            .collect();
        methods.sort();
        methods
    };
    assert_eq!(methods(&seen_old), ["test.dispatched", "test.unread"]);
    assert_eq!(
        methods(&seen_new),
        ["test.unread"],
        "only the call the old holder never read is retried, once"
    );
    old_task.abort();
    new_task.abort();
}

/// End to end on real holders: a holder draining its links refuses a call
/// that arrives after the drain began, the replica retries it on the next
/// holder (it runs once, there), and a call the draining holder dispatched
/// before keeps its post-send loss (`holder-changed`) when the stop cuts it
/// off. The drained link then closes with an empty `Goaway`.
#[tokio::test]
async fn drained_holder_hands_new_calls_to_the_next_holder() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let dir_old = tempfile::tempdir().unwrap();
    let dir_new = tempfile::tempdir().unwrap();
    let old = MultiTenantListener::start(listen_config(dir_old.path(), &mtls, true))
        .await
        .unwrap();
    let new = MultiTenantListener::start(listen_config(dir_new.path(), &mtls, true))
        .await
        .unwrap();
    // One tenant state behind both holders, so each verifies the caller.
    let (svc, bus, rev) = sqlite_tenant(dir.path(), "alpha").await;
    let conn_old = ClientConnections::default();
    let conn_new = ClientConnections::default();
    let fence_old = TenantFence::new();
    old.mount_tenant_with_fence(
        TenantMount {
            tenant: "alpha",
            services: &svc,
            bus: &bus,
            reverse: rev.clone(),
            connections: &conn_old,
            router_fingerprint: None,
        },
        Some(fence_old.clone()),
    )
    .await
    .unwrap();
    new.mount_tenant(TenantMount {
        tenant: "alpha",
        services: &svc,
        bus: &bus,
        reverse: rev,
        connections: &conn_new,
        router_fingerprint: None,
    })
    .await
    .unwrap();
    let forwarder = hand_off_forwarder(
        &mtls,
        old.internal_port().unwrap(),
        new.internal_port().unwrap(),
    );

    let started = dir.path().join("held.started");
    let held = owner_request(
        &svc,
        1,
        "host.exec",
        json!({
            "command": "sh",
            // timing-guard: the holder command must still run when the stop cuts it off
            "args": ["-c", "touch \"$1\"; sleep 30", "sh", started.to_str().unwrap()],
            "timeoutMs": 60_000,
        }),
    )
    .await;
    let in_flight = Arc::clone(&forwarder);
    let held_call = tokio::spawn(async move {
        intent_transport::ReplicaForwarder::forward_unary(&*in_flight, held).await
    });
    let guard = intentd_test_support::test_timeout(Duration::from_secs(20));
    tokio::time::timeout(guard, async {
        while !started.exists() {
            // timing-guard: poll interval for the command's start marker, under the hang guard
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the held call started on the old holder");

    // The old holder's links drain; the held call keeps the link open.
    let drain = old.peer_link_drain();
    drain.begin(intentd_test_support::test_timeout(Duration::from_secs(60)));

    let ran = dir.path().join("ran");
    let late = owner_request(
        &svc,
        2,
        "host.exec",
        json!({ "command": "sh", "args": ["-c", "echo once >> \"$1\"", "sh", ran.to_str().unwrap()] }),
    )
    .await;
    let late = tokio::time::timeout(
        guard,
        intent_transport::ReplicaForwarder::forward_unary(&*forwarder, late),
    )
    .await
    .expect("the late call returns");
    match &late {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(frame).unwrap();
            assert_eq!(v["id"], json!(2), "{frame}");
            assert_eq!(v["result"]["exitCode"], json!(0), "{frame}");
        }
        other => panic!("expected the next holder's reply, got {other:?}"),
    }
    assert_eq!(
        std::fs::read_to_string(&ran).unwrap(),
        "once\n",
        "the refused call ran once, on the next holder"
    );

    // The stop, in its order: clients close, host commands stop, the fence fires.
    let _ = conn_old.close_all();
    let runtime = svc.host_exec_runtime();
    runtime.begin_shutdown();
    runtime.shutdown().await;
    fence_old.fire("handed off");
    let held = tokio::time::timeout(guard, held_call)
        .await
        .expect("the held call returns once the stop cut it off")
        .unwrap();
    assert_holder_changed(&held, 1);
    assert!(
        drain.wait_closed(guard).await,
        "the drained link closes once its dispatched call was answered"
    );

    old.stop().await;
    new.stop().await;
}

/// Disconnecting a client on tenant A must NOT cancel tenant B's in-flight
/// forwarded call on the same shared `PeerLinkPool` (even if `parent_conn_id`
/// values match) and must NOT evict the healthy shared `PeerLink`.
#[tokio::test]
async fn cross_tenant_disconnect_preserves_other_tenant_inflight_and_shared_peer_link() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let (svc, _, _) = sqlite_tenant(dir.path(), "alpha").await;
    let token_store = intent_transport::AsyncTokenStore::new(Arc::new(SecretTokenStore::new(
        svc.secret_source(),
    )));
    let token = intent_transport::get_or_create_token(&token_store)
        .await
        .unwrap();
    let primary_id = svc.primary_principal_id().await.unwrap();

    let alpha_hold = Arc::new(Notify::new());
    let beta_hold = Arc::new(Notify::new());
    let seen = Arc::new(Mutex::new(Vec::<ForwardEnvelope>::new()));

    let alpha_hold_c = alpha_hold.clone();
    let beta_hold_c = beta_hold.clone();
    let seen_c = seen.clone();

    let tls_cfg =
        build_mtls_server_tls_config(&mtls.server_cert, &mtls.server_key, &mtls.ca).unwrap();
    let acceptor = TlsAcceptor::from(tls_cfg);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_port = listener.local_addr().unwrap().port();
    let peer_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let tls = acceptor.accept(tcp).await.unwrap();
        let ws = tokio_tungstenite::accept_async(tls).await.unwrap();
        let (mut sink, mut stream) = ws.split();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<ForwardReplyFrame>(16);
        let writer = tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                let text = serde_json::to_string(&frame).unwrap();
                if sink.send(Message::Text(text.into())).await.is_err() {
                    break;
                }
            }
        });
        while let Some(Ok(msg)) = stream.next().await {
            let Message::Text(text) = msg else {
                continue;
            };
            let env: ForwardEnvelope = serde_json::from_str(&text).unwrap();
            seen_c.lock().unwrap().push(env.clone());
            if env.kind == ForwardKind::Unary {
                let tx = tx.clone();
                let a = alpha_hold_c.clone();
                let b = beta_hold_c.clone();
                tokio::spawn(async move {
                    if env.tenant_id == "alpha" {
                        a.notified().await;
                    } else {
                        b.notified().await;
                        let _ = tx
                            .send(ForwardReplyFrame {
                                stream_id: env.stream_id,
                                outcome: ForwardReply::RpcResponse(Some(json!({
                                    "jsonrpc": "2.0",
                                    "id": env.rpc_id,
                                    "result": { "tenant": "beta" }
                                }))),
                            })
                            .await;
                    }
                });
            }
        }
        writer.abort();
    });

    let shared_pool = make_peer_pool("replica-shared", &mtls);
    let lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-shared".to_owned(),
                internal_addr: format!("127.0.0.1:{peer_port}"),
            }))
        })
    });
    let fwd_alpha = Arc::new(ServerForwarder::with_limits(
        "alpha".to_owned(),
        "replica-shared".to_owned(),
        shared_pool.clone(),
        lookup.clone(),
        16,
        Duration::from_secs(10),
        Duration::from_secs(2),
        Duration::from_millis(50),
    ));
    let fwd_beta = Arc::new(ServerForwarder::with_limits(
        "beta".to_owned(),
        "replica-shared".to_owned(),
        shared_pool,
        lookup,
        16,
        Duration::from_secs(10),
        Duration::from_secs(2),
        Duration::from_millis(50),
    ));

    let make_req = |id: u64| intent_transport::ForwardUnaryRequest {
        parent_conn_id: 1, // Deliberately identical across both tenants.
        raw_request: String::new(),
        method: "agent.list".to_owned(),
        params: json!({}),
        rpc_id: Some(json!(id)),
        caller: Some(intent_core::Caller::Wire {
            principal_id: primary_id.clone(),
            host_role: intent_core::HostRole::Owner,
        }),
        credential: Some(intent_core::caller::WireCredential::Legacy {
            principal_id: primary_id.clone(),
            authority: token_store.legacy_authority(token.clone()),
        }),
        desktop: None,
        client_id: None,
        hello: None,
        is_tcp: true,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
    };

    let alpha_call = tokio::spawn({
        let fwd_alpha = fwd_alpha.clone();
        let req = make_req(1);
        async move { intent_transport::ReplicaForwarder::forward_unary(fwd_alpha.as_ref(), req).await }
    });
    let beta_call = tokio::spawn({
        let fwd_beta = fwd_beta.clone();
        let req = make_req(2);
        async move { intent_transport::ReplicaForwarder::forward_unary(fwd_beta.as_ref(), req).await }
    });

    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if seen
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|e| e.kind == ForwardKind::Unary)
                    .count()
                    >= 2
                {
                    break;
                }
                // timing-guard: poll scripted peer envelope buffer inside test_timeout
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("both alpha and beta envelopes received");

    // Disconnect tenant alpha's client #1.
    intent_transport::ReplicaForwarder::notify_conn_dropped(fwd_alpha.as_ref(), 1).await;

    let alpha_outcome = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        alpha_call,
    )
    .await
    .expect("alpha call exits on disconnect")
    .unwrap();
    assert!(
        matches!(
            alpha_outcome,
            intent_transport::ForwardUnaryOutcome::Response(None)
        ),
        "dropped alpha client should exit cleanly with Response(None), got {alpha_outcome:?}"
    );

    // Release beta's reply -> must succeed on the same shared PeerLink!
    beta_hold.notify_waiters();
    let beta_outcome = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        beta_call,
    )
    .await
    .expect("beta call completes unaffected")
    .unwrap();
    match beta_outcome {
        intent_transport::ForwardUnaryOutcome::Response(Some(frame)) => {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(
                v["result"]["tenant"],
                json!("beta"),
                "unexpected beta reply: {v}"
            );
        }
        other => panic!("beta call must not be cancelled by alpha disconnect: {other:?}"),
    }

    alpha_hold.notify_waiters();
    peer_task.abort();
}

#[cfg(feature = "postgres")]
mod postgres_e2e {
    use super::*;
    use intent_core::HostRole;
    use intent_store::postgres::{
        connect, live_tenant_holder_process, SecretKeyring, ServerProcessKeeper, TenantId,
        PROCESS_HEARTBEAT_INTERVAL, PROCESS_HEARTBEAT_TTL,
    };
    use intent_store::OrchestratorOnly;
    use intent_transport::ROUTER_PROTOCOL_VERSION;
    use intentd_server::serve::{serve_replica, serve_tenant, LeaseTiming};

    fn postgres_url() -> Option<String> {
        std::env::var("INTENTD_TEST_POSTGRES_URL")
            .ok()
            .filter(|s| !s.trim().is_empty())
    }

    fn keyring() -> Arc<SecretKeyring> {
        Arc::new(SecretKeyring::new("test-k1", &[0x5Au8; 32]).unwrap())
    }

    async fn setup_holder_and_replica(
        url: &str,
        tenant: &str,
        mtls: &MtlsBundle,
        holder_gap_grace: Duration,
    ) -> (
        intent_store::postgres::PgPool,
        tempfile::TempDir,
        intentd_server::serve::ServedTenant,
        intentd_server::serve::ServedReplica,
        MultiTenantListener,
        MultiTenantListener,
        ServerProcessKeeper,
        ServerProcessKeeper,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let pool = connect(url, 8).await.unwrap();
        intent_store::postgres::migrate(&pool).await.unwrap();
        let ring = keyring();
        let holder_dir = dir.path().join("holder");
        let replica_dir = dir.path().join("replica");
        std::fs::create_dir_all(&holder_dir).unwrap();
        std::fs::create_dir_all(&replica_dir).unwrap();

        let holder_instance = format!("holder-{tenant}");
        let replica_instance = format!("replica-{tenant}");

        let served = serve_tenant(
            pool.clone(),
            tenant,
            &holder_dir,
            &holder_instance,
            LeaseTiming::default(),
            ring.clone(),
            OrchestratorOnly::for_tests(),
        )
        .await
        .unwrap();

        let replica = serve_replica(
            pool.clone(),
            tenant,
            &replica_dir,
            &replica_instance,
            ring,
            OrchestratorOnly::for_tests(),
        )
        .await
        .unwrap();

        let holder_listener = MultiTenantListener::start(listen_config(&holder_dir, mtls, true))
            .await
            .unwrap();
        let replica_listener = MultiTenantListener::start(listen_config(&replica_dir, mtls, true))
            .await
            .unwrap();

        let val_pool = pool.clone();
        holder_listener.set_peer_instance_validator(Arc::new(move |inst| {
            let pool = val_pool.clone();
            Box::pin(async move {
                intent_store::postgres::live_server_process(&pool, &inst)
                    .await
                    .ok()
                    .flatten()
                    .is_some()
            })
        }));

        holder_listener
            .mount_tenant_with_fence(
                TenantMount {
                    tenant,
                    services: served.services(),
                    bus: served.bus(),
                    reverse: served.reverse().clone(),
                    connections: served.connections(),
                    router_fingerprint: None,
                },
                Some(served.fence().clone()),
            )
            .await
            .unwrap();

        let lookup_pool = pool.clone();
        let lookup: HolderLookupFn = Arc::new(move |tid_str| {
            let pool = lookup_pool.clone();
            Box::pin(async move {
                let tid = TenantId::new(&tid_str).map_err(|e| e.to_string())?;
                let info = live_tenant_holder_process(&pool, tid)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(info.map(|p| PeerTarget {
                    instance_id: p.instance_id,
                    internal_addr: p.internal_addr,
                }))
            })
        });
        let forwarder = Arc::new(ServerForwarder::with_limits(
            tenant.to_owned(),
            replica_instance.clone(),
            make_peer_pool(&replica_instance, mtls),
            lookup,
            64,
            Duration::from_secs(10),
            holder_gap_grace,
            Duration::from_millis(50),
        ));

        replica_listener
            .mount_tenant_with(
                TenantMount {
                    tenant,
                    services: replica.services(),
                    bus: replica.bus(),
                    reverse: replica.reverse().clone(),
                    connections: replica.connections(),
                    router_fingerprint: None,
                },
                None,
                Some(forwarder),
            )
            .await
            .unwrap();

        let holder_keeper = ServerProcessKeeper::register_and_spawn(
            pool.clone(),
            &holder_instance,
            &format!("127.0.0.1:{}", holder_listener.internal_port().unwrap()),
            ROUTER_PROTOCOL_VERSION,
            "test-commit",
            PROCESS_HEARTBEAT_TTL,
            PROCESS_HEARTBEAT_INTERVAL,
        )
        .await
        .unwrap();
        let replica_keeper = ServerProcessKeeper::register_and_spawn(
            pool.clone(),
            &replica_instance,
            &format!("127.0.0.1:{}", replica_listener.internal_port().unwrap()),
            ROUTER_PROTOCOL_VERSION,
            "test-commit",
            PROCESS_HEARTBEAT_TTL,
            PROCESS_HEARTBEAT_INTERVAL,
        )
        .await
        .unwrap();

        (
            pool,
            dir,
            served,
            replica,
            holder_listener,
            replica_listener,
            holder_keeper,
            replica_keeper,
        )
    }

    /// §11: Forwarded unary call succeeds end-to-end across Postgres holder +
    /// replica, and a holder gap returns `-32603 { code: "holder-unavailable", retryable: true }`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn forwarded_unary_succeeds_and_holder_gap_returns_holder_unavailable() {
        let Some(url) = postgres_url() else {
            return;
        };
        let mtls = generate_mtls_bundle();
        let tenant = format!("p1fwd{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let (
            _pool,
            _dir,
            mut served,
            replica,
            holder_listener,
            replica_listener,
            holder_keeper,
            replica_keeper,
        ) = setup_holder_and_replica(&url, &tenant, &mtls, Duration::from_millis(250)).await;

        let token = owner_token(served.services());
        let host = format!("{tenant}.intent.test");
        let mut ws = connect_client_wss(replica_listener.ws_port(), &host, &token, &[]).await;

        // 1. Forwarded unary call (`agent.getCreationPreferences`) forwards to holder and succeeds!
        let resp = rpc_call(&mut ws, 1, "host.executionContext", json!({})).await;
        assert!(
            resp.get("result").is_some(),
            "forwarded unary agent.getCreationPreferences must succeed on replica: {resp}"
        );

        // 2. Deregister holder's server_process row + stop holder listener to create a holder gap.
        let _ = holder_keeper.deregister().await;
        holder_listener.stop().await;

        let gap_resp = rpc_call(&mut ws, 2, "host.executionContext", json!({})).await;
        assert_eq!(gap_resp["error"]["code"], json!(-32603));
        assert_eq!(
            gap_resp["error"]["data"]["code"],
            json!("holder-unavailable")
        );
        assert_eq!(gap_resp["error"]["data"]["retryable"], json!(true));

        drop(ws);
        let _ = replica_keeper.deregister().await;
        replica_listener.stop().await;
        replica.shutdown().await;
        served.fence().fire("test done");
        let _ = served.stopped().await;
    }

    async fn add_member_with_token(
        store: &intent_store::Store,
        primary_id: &intent_core::PrincipalId,
        name: &str,
        raw_token: &str,
    ) -> (intent_core::PrincipalId, String) {
        let ext_id = uuid::Uuid::new_v4().simple().to_string();
        let pin_identity = intent_core::PrincipalIdentity {
            provider: intent_core::PrincipalIdentity::GITHUB_PROVIDER.to_owned(),
            host: intent_core::PrincipalIdentity::GITHUB_HOST.to_owned(),
            external_user_id: ext_id.clone(),
        };
        let invite_id = format!("inv-{ext_id}");
        let invite = intent_core::HostInvite::new(
            invite_id.clone(),
            primary_id.clone(),
            pin_identity.clone(),
            format!("user-{ext_id}"),
            intent_transport::hash_token(&format!("secret-{ext_id}")),
            None,
        )
        .unwrap();
        store.insert_host_invite(&invite).await.unwrap();
        let principal_id = intent_core::PrincipalId::from(format!("p-{ext_id}"));
        let principal = intent_core::Principal {
            id: principal_id.clone(),
            display_name: Some(name.to_owned()),
            avatar_url: None,
            identity: Some(pin_identity),
            github_user_id: None,
            login: Some(format!("user-{ext_id}")),
            is_primary: false,
            created_at: "2026-01-01T00:00:00Z".to_owned(),
            updated_at: "2026-01-01T00:00:00Z".to_owned(),
        };
        let hash = intent_transport::hash_token(raw_token);
        let state = store.host_membership_state().await.unwrap();
        let outcome = store
            .join_host_by_invite(
                &invite_id,
                &principal,
                intent_store::HostJoinCredential::Proof {
                    token_hash: &hash,
                    authorization_generation: state.authorization_generation,
                },
            )
            .await
            .unwrap();
        match outcome {
            intent_store::HostInviteJoinOutcome::Joined { principal, .. } => (principal.id, hash),
            other => panic!("expected HostInviteJoinOutcome::Joined, got {other:?}"),
        }
    }

    /// §11: Revoked credential and removed host member are refused immediately
    /// at the holder (`AuthRevoked`), closing the client WS with `1008 Policy Violation`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn revoked_credential_and_removed_member_are_refused_at_holder() {
        let Some(url) = postgres_url() else {
            return;
        };
        let mtls = generate_mtls_bundle();
        let tenant = format!("p1rev{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let (
            _pool,
            _dir,
            mut served,
            replica,
            holder_listener,
            replica_listener,
            holder_keeper,
            replica_keeper,
        ) = setup_holder_and_replica(&url, &tenant, &mtls, Duration::from_millis(250)).await;

        let store = served.services().store().clone();
        let primary_id = served.services().primary_principal_id().await.unwrap();
        let host = format!("{tenant}.intent.test");

        // Case A: Revoke credential -> holder returns AuthRevoked -> replica closes WS with 1008.
        let tok_a = format!("member-a-{}", uuid::Uuid::new_v4().simple());
        let (_pid_a, hash_a) = add_member_with_token(&store, &primary_id, "Member A", &tok_a).await;
        let mut ws_a = connect_client_wss(replica_listener.ws_port(), &host, &tok_a, &[]).await;
        let ok_a = rpc_call(&mut ws_a, 1, "host.executionContext", json!({})).await;
        assert!(
            ok_a.get("result").is_some(),
            "member A should succeed before revoke: {ok_a}"
        );

        store.revoke_principal_credential(&hash_a).await.unwrap();
        ws_a.send(Message::Text(
            json!({"jsonrpc":"2.0","id":2,"method":"host.executionContext","params":{}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let closed_a = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                while let Some(msg) = ws_a.next().await {
                    match msg {
                        Ok(Message::Text(t)) => {
                            panic!("revoked credential must not receive a JSON-RPC reply: {t}")
                        }
                        Ok(Message::Close(Some(frame))) => return Some(frame.code),
                        Ok(Message::Close(None)) => return Some(CloseCode::Normal),
                        Err(_) => return Some(CloseCode::Abnormal),
                        _ => {}
                    }
                }
                None
            },
        )
        .await
        .unwrap();
        assert!(
            matches!(closed_a, Some(CloseCode::Policy | CloseCode::Normal)),
            "revoked credential must close client WS without executing RPC (got {closed_a:?})"
        );

        // Case B: Remove host member -> replica/holder closes WS without executing RPC.
        let tok_b = format!("member-b-{}", uuid::Uuid::new_v4().simple());
        let (pid_b, _hash_b) = add_member_with_token(&store, &primary_id, "Member B", &tok_b).await;
        let mut ws_b = connect_client_wss(replica_listener.ws_port(), &host, &tok_b, &[]).await;
        let ok_b = rpc_call(&mut ws_b, 1, "host.executionContext", json!({})).await;
        assert!(
            ok_b.get("result").is_some(),
            "member B should succeed before removal: {ok_b}"
        );

        store.remove_host_member(&pid_b).await.unwrap();
        ws_b.send(Message::Text(
            json!({"jsonrpc":"2.0","id":2,"method":"host.executionContext","params":{}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let closed_b = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                while let Some(msg) = ws_b.next().await {
                    match msg {
                        Ok(Message::Text(t)) => {
                            panic!("removed member must not receive a JSON-RPC reply: {t}")
                        }
                        Ok(Message::Close(Some(frame))) => return Some(frame.code),
                        Ok(Message::Close(None)) => return Some(CloseCode::Normal),
                        Err(_) => return Some(CloseCode::Abnormal),
                        _ => {}
                    }
                }
                None
            },
        )
        .await
        .unwrap();
        assert!(
            matches!(closed_b, Some(CloseCode::Policy | CloseCode::Normal)),
            "removed host member must close client WS without executing RPC (got {closed_b:?})"
        );

        let _ = holder_keeper.deregister().await;
        let _ = replica_keeper.deregister().await;
        holder_listener.stop().await;
        replica_listener.stop().await;
        replica.shutdown().await;
        served.fence().fire("test done");
        let _ = served.stopped().await;
    }

    /// §13.5: Measure per-call `replica_credential_current` indexed Postgres read
    /// latency (p50/p99) for recording in the PR body (no wall-clock assertions).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn credential_recheck_latency_benchmark() {
        let Some(url) = postgres_url() else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let pool = connect(&url, 8).await.unwrap();
        intent_store::postgres::migrate(&pool).await.unwrap();
        let tenant = format!("p1ben{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let mut served = serve_tenant(
            pool.clone(),
            &tenant,
            dir.path(),
            &format!("bench-{tenant}"),
            LeaseTiming::default(),
            keyring(),
            OrchestratorOnly::for_tests(),
        )
        .await
        .unwrap();

        let store = served.services().store().clone();
        let primary_id = served.services().primary_principal_id().await.unwrap();
        let (principal_id, token_hash) =
            add_member_with_token(&store, &primary_id, "Bench User", "bench-token").await;

        // Warmup
        assert!(served
            .services()
            .replica_credential_current(principal_id.clone(), token_hash.clone(), HostRole::Member)
            .await
            .unwrap());

        let mut samples_us = Vec::with_capacity(200);
        for _ in 0..200 {
            let t0 = std::time::Instant::now();
            let ok = served
                .services()
                .replica_credential_current(
                    principal_id.clone(),
                    token_hash.clone(),
                    HostRole::Member,
                )
                .await
                .unwrap();
            let us = t0.elapsed().as_micros();
            assert!(ok);
            samples_us.push(us);
        }
        samples_us.sort_unstable();
        let p50 = samples_us[samples_us.len() / 2];
        let p99 = samples_us[(samples_us.len() * 99) / 100];
        println!("credential_recheck_latency: n=200 p50={p50}us p99={p99}us");

        served.fence().fire("test done");
        let _ = served.stopped().await;
    }

    // -----------------------------------------------------------------------
    // P6-fix: a replica-connected desktop's connection-bound identity
    // (`client.hello`) reaches the holder for forwarded calls.

    type ClientWs = WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

    /// A holder + replica pair with one seeded workspace, for the
    /// forwarded-identity tests.
    struct TabPair {
        served: intentd_server::serve::ServedTenant,
        replica: intentd_server::serve::ServedReplica,
        holder_listener: MultiTenantListener,
        replica_listener: MultiTenantListener,
        holder_keeper: ServerProcessKeeper,
        replica_keeper: ServerProcessKeeper,
        bridges: [Arc<intentd_server::forward::ClusterReverseRegistry>; 2],
        _dir: tempfile::TempDir,
        host: String,
        token: String,
        ws: intent_core::WorkspaceId,
    }

    impl TabPair {
        async fn start(url: &str, prefix: &str) -> Self {
            let mtls = generate_mtls_bundle();
            let tenant = format!(
                "{prefix}{}",
                &uuid::Uuid::new_v4().simple().to_string()[..8]
            );
            let (
                pool,
                dir,
                served,
                replica,
                holder_listener,
                replica_listener,
                holder_keeper,
                replica_keeper,
            ) = setup_holder_and_replica(url, &tenant, &mtls, Duration::from_millis(250)).await;
            // The cluster reverse bridges the binary installs: each side
            // publishes its hello'd desktops and caches the other's, which
            // is where tab host presence for a replica desktop comes from.
            let bridge = |instance: String, store: intent_store::Store| {
                intentd_server::forward::ClusterReverseRegistry::start_with_timings(
                    tenant.clone(),
                    instance.clone(),
                    store,
                    pool.clone(),
                    make_peer_pool(&instance, &mtls),
                    intent_store::postgres::DESKTOP_CONNECTION_TTL,
                    Duration::from_secs(10),
                    Duration::from_millis(200),
                )
            };
            let holder_bridge = bridge(
                format!("holder-{tenant}"),
                served.services().store().clone(),
            );
            let replica_bridge = bridge(
                format!("replica-{tenant}"),
                replica.services().store().clone(),
            );
            served
                .reverse()
                .set_cluster_bridge(Some(holder_bridge.clone()));
            replica
                .reverse()
                .set_cluster_bridge(Some(replica_bridge.clone()));
            let ws = intent_core::WorkspaceId::new();
            served
                .services()
                .store()
                .insert_workspace(&intent_services::test_support::fixtures::workspace(&ws))
                .await
                .unwrap();
            let token = owner_token(served.services());
            let pair = Self {
                served,
                replica,
                holder_listener,
                replica_listener,
                holder_keeper,
                replica_keeper,
                bridges: [holder_bridge, replica_bridge],
                _dir: dir,
                host: format!("{tenant}.intent.test"),
                token,
                ws,
            };
            pair.wait_forwarding_live().await;
            pair
        }

        /// Wait until the replica reaches the holder: right after start-up a
        /// forwarded call can still get the retryable `holder-unavailable`
        /// while the holder's process row and peer link come up.
        async fn wait_forwarding_live(&self) {
            let mut ws = self.connect(true, &self.token, None).await;
            let deadline = tokio::time::Instant::now()
                + intentd_test_support::test_timeout(Duration::from_secs(15));
            for n in 1.. {
                let reply = rpc_call(
                    &mut ws,
                    n,
                    "browser.listTabs",
                    json!({ "workspaceId": self.ws }),
                )
                .await;
                if reply["error"]["data"]["code"] != "holder-unavailable" {
                    assert!(reply.get("error").is_none(), "warm-up listTabs: {reply}");
                    return;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "replica never reached the holder: {reply}"
                );
            }
        }

        /// A connection to the replica (`forwarded`) or straight to the
        /// holder, hello'd as `client_id` with browser capabilities
        /// (`None`: no hello).
        async fn connect(&self, forwarded: bool, token: &str, client_id: Option<&str>) -> ClientWs {
            let port = if forwarded {
                self.replica_listener.ws_port()
            } else {
                self.holder_listener.ws_port()
            };
            let mut ws = connect_client_wss(port, &self.host, token, &[]).await;
            if let Some(id) = client_id {
                let hello = rpc_call(
                    &mut ws,
                    900,
                    "client.hello",
                    json!({
                        "clientId": id,
                        "name": format!("{id} laptop"),
                        "capabilities": { "browserExec": true, "browserNavigation": true },
                    }),
                )
                .await;
                assert!(hello.get("error").is_none(), "client.hello: {hello}");
            }
            ws
        }

        fn upsert(&self, tab_id: &str, extra: &Value) -> Value {
            let mut params = json!({
                "workspaceId": self.ws,
                "tab": { "tabId": tab_id, "url": "https://example.com/", "title": "P6" },
            });
            if let (Some(p), Some(e)) = (params.as_object_mut(), extra.as_object()) {
                for (k, v) in e {
                    p.insert(k.clone(), v.clone());
                }
            }
            params
        }

        /// `hostClientId` of `tab_id` as the holder stores it.
        async fn stored_host(&self, tab_id: &str) -> Option<String> {
            self.served
                .services()
                .store()
                .list_browser_tabs(&self.ws)
                .await
                .unwrap()
                .into_iter()
                .find(|t| t.tab_id == tab_id)
                .map(|t| t.host_client_id.as_str().to_owned())
        }

        async fn stop(mut self) {
            for bridge in &self.bridges {
                bridge.stop().await;
            }
            let _ = self.holder_keeper.deregister().await;
            let _ = self.replica_keeper.deregister().await;
            self.holder_listener.stop().await;
            self.replica_listener.stop().await;
            self.replica.shutdown().await;
            self.served.fence().fire("test done");
            let _ = self.served.stopped().await;
        }
    }

    /// A desktop connected to a replica reports, lists, syncs and removes its
    /// tabs through forwarding, under its own hello'd `clientId`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replica_desktop_hosts_tabs_through_forwarding() {
        let Some(url) = postgres_url() else {
            return;
        };
        let pair = TabPair::start(&url, "p6tab").await;
        let desk = format!("desk-{}", uuid::Uuid::new_v4().simple());
        let mut ws = pair.connect(true, &pair.token, Some(&desk)).await;

        let up = rpc_call(
            &mut ws,
            1,
            "browser.upsertTab",
            pair.upsert("tab-1", &json!({})),
        )
        .await;
        assert!(up.get("error").is_none(), "forwarded upsertTab: {up}");
        assert_eq!(
            pair.stored_host("tab-1").await.as_deref(),
            Some(desk.as_str())
        );

        let hosted = rpc_call(&mut ws, 2, "browser.listTabs", json!({ "hosted": true })).await;
        assert!(
            hosted.get("error").is_none(),
            "forwarded listTabs hosted: {hosted}"
        );
        assert!(
            hosted["result"].to_string().contains("tab-1"),
            "hosted list names the desktop's tab: {hosted}"
        );

        // Presence is the cluster view from the holder's live registry: the
        // replica desktop shows as a connected host (hosted and per-workspace
        // lists alike) once the holder's remote-desktop cache has it.
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(15));
        let mut n = 100;
        loop {
            let mut tabs = Vec::new();
            for params in [json!({ "hosted": true }), json!({ "workspaceId": pair.ws })] {
                n += 1;
                let list = rpc_call(&mut ws, n, "browser.listTabs", params).await;
                assert!(list.get("error").is_none(), "listTabs: {list}");
                tabs.extend(
                    list["result"]["tabs"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|tab| tab["tabId"] == "tab-1"),
                );
            }
            let connected = tabs.len() == 2
                && tabs.iter().all(|tab| {
                    tab["hostConnected"] == json!(true)
                        && tab["hostName"] == json!(format!("{desk} laptop"))
                });
            if connected {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "replica desktop never shown as a connected host: {tabs:?}"
            );
            // timing-guard: poll the holder's 200 ms remote-desktop cache refresh inside test_timeout
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let synced = rpc_call(
            &mut ws,
            3,
            "browser.syncTabs",
            json!({ "tabs": [
                { "tabId": "tab-1", "workspaceId": pair.ws, "url": "https://example.com/a" },
                { "tabId": "tab-2", "workspaceId": pair.ws, "url": "https://example.com/b" },
            ] }),
        )
        .await;
        assert!(
            synced.get("error").is_none(),
            "forwarded syncTabs: {synced}"
        );
        assert_eq!(
            pair.stored_host("tab-2").await.as_deref(),
            Some(desk.as_str())
        );

        let removed = rpc_call(&mut ws, 4, "browser.removeTab", json!({ "tabId": "tab-1" })).await;
        assert!(
            removed.get("error").is_none(),
            "forwarded removeTab: {removed}"
        );
        assert_eq!(pair.stored_host("tab-1").await, None);

        // backends.report reads the same connection-bound identity.
        let report = rpc_call(&mut ws, 5, "backends.report", json!({ "backends": [] })).await;
        assert!(
            report.get("error").is_none(),
            "forwarded backends.report: {report}"
        );

        // A re-hello under another id moves later forwarded calls to it.
        let desk2 = format!("desk2-{}", uuid::Uuid::new_v4().simple());
        let hello = rpc_call(
            &mut ws,
            6,
            "client.hello",
            json!({ "clientId": desk2, "capabilities": { "browserExec": true } }),
        )
        .await;
        assert!(hello.get("error").is_none(), "re-hello: {hello}");
        let up = rpc_call(
            &mut ws,
            7,
            "browser.upsertTab",
            pair.upsert("tab-3", &json!({})),
        )
        .await;
        assert!(up.get("error").is_none(), "upsertTab after re-hello: {up}");
        assert_eq!(
            pair.stored_host("tab-3").await.as_deref(),
            Some(desk2.as_str())
        );

        drop(ws);
        pair.stop().await;
    }

    /// The forwarded tab host is the replica connection's own hello'd
    /// `clientId`; host ids in the call's params are ignored, and a
    /// connection that never said hello cannot name one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn forwarded_tab_host_ignores_params_supplied_host() {
        let Some(url) = postgres_url() else {
            return;
        };
        let pair = TabPair::start(&url, "p6prm").await;
        let desk = format!("desk-{}", uuid::Uuid::new_v4().simple());
        let mut ws = pair.connect(true, &pair.token, Some(&desk)).await;
        let spoof = json!({ "clientId": "evil", "hostClientId": "evil", "host": "evil" });
        let mut params = pair.upsert("tab-p", &spoof);
        params["tab"]["hostClientId"] = json!("evil");
        let up = rpc_call(&mut ws, 1, "browser.upsertTab", params).await;
        assert!(up.get("error").is_none(), "forwarded upsertTab: {up}");
        assert_eq!(
            pair.stored_host("tab-p").await.as_deref(),
            Some(desk.as_str()),
            "the host is the hello'd connection, not a params value"
        );

        // No hello: refused exactly as on a direct connection, params or not.
        let mut direct = pair.connect(false, &pair.token, None).await;
        let mut forwarded = pair.connect(true, &pair.token, None).await;
        let d = rpc_call(
            &mut direct,
            1,
            "browser.upsertTab",
            pair.upsert("tab-n", &spoof),
        )
        .await;
        let f = rpc_call(
            &mut forwarded,
            1,
            "browser.upsertTab",
            pair.upsert("tab-n", &spoof),
        )
        .await;
        assert!(
            d.get("error").is_some(),
            "direct without hello is refused: {d}"
        );
        assert_eq!(f["error"], d["error"], "forwarded refusal matches direct");
        assert_eq!(pair.stored_host("tab-n").await, None);

        drop((ws, direct, forwarded));
        pair.stop().await;
    }

    /// Per-step outcome of one connection's tab-hosting session: each call's
    /// error (or `null`), the host its tab was stored under (if any), and
    /// whether `listTabs { hosted: true }` named it.
    async fn hosting_outcomes(pair: &TabPair, ws: &mut ClientWs, tab: &str) -> Vec<Value> {
        let up = rpc_call(ws, 1, "browser.upsertTab", pair.upsert(tab, &json!({}))).await;
        let stored = pair.stored_host(tab).await;
        let hosted = rpc_call(ws, 2, "browser.listTabs", json!({ "hosted": true })).await;
        let synced = rpc_call(ws, 3, "browser.syncTabs", json!({ "tabs": [] })).await;
        let removed = rpc_call(ws, 4, "browser.removeTab", json!({ "tabId": tab })).await;
        let backends = rpc_call(ws, 5, "backends.report", json!({ "backends": [] })).await;
        vec![
            up.get("error").cloned().unwrap_or(Value::Null),
            json!(stored),
            hosted.get("error").cloned().unwrap_or(Value::Null),
            json!(hosted["result"].to_string().contains(tab)),
            synced.get("error").cloned().unwrap_or(Value::Null),
            removed.get("error").cloned().unwrap_or(Value::Null),
            backends.get("error").cloned().unwrap_or(Value::Null),
        ]
    }

    /// Forwarding grants no hosting a direct connection lacks, and keeps the
    /// hosting a direct connection has: a host member and a workspace guest
    /// (who may host tabs in their workspace) and an authenticated principal
    /// with no access to the workspace (who may not) each get the same
    /// outcome, step by step, through the replica as straight to the holder.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn forwarded_tab_hosting_follows_direct_rules() {
        let Some(url) = postgres_url() else {
            return;
        };
        let pair = TabPair::start(&url, "p6rul").await;
        let store = pair.served.services().store().clone();
        let primary_id = pair.served.services().primary_principal_id().await.unwrap();
        let member_tok = format!("member-{}", uuid::Uuid::new_v4().simple());
        let _ = add_member_with_token(&store, &primary_id, "Member", &member_tok).await;

        let guest = intent_core::Principal {
            id: intent_core::PrincipalId::new(),
            identity: None,
            github_user_id: None,
            login: Some("guest".into()),
            display_name: Some("guest".into()),
            avatar_url: None,
            is_primary: false,
            created_at: intent_core::now_iso(),
            updated_at: intent_core::now_iso(),
        };
        store.upsert_principal(&guest).await.unwrap();
        store
            .add_workspace_member(
                &pair.ws,
                &guest.id,
                intent_core::WorkspaceRole::Collaborator,
            )
            .await
            .unwrap();
        let guest_tok = format!("guest-{}", uuid::Uuid::new_v4().simple());
        store
            .insert_principal_credential(&guest.id, &intent_transport::hash_token(&guest_tok))
            .await
            .unwrap();
        let outsider = intent_core::Principal {
            id: intent_core::PrincipalId::new(),
            login: Some("outsider".into()),
            display_name: Some("outsider".into()),
            ..guest.clone()
        };
        store.upsert_principal(&outsider).await.unwrap();
        let outsider_tok = format!("outsider-{}", uuid::Uuid::new_v4().simple());
        store
            .insert_principal_credential(&outsider.id, &intent_transport::hash_token(&outsider_tok))
            .await
            .unwrap();

        let mut seen = Vec::new();
        for (role, tok) in [
            ("member", &member_tok),
            ("guest", &guest_tok),
            ("outsider", &outsider_tok),
        ] {
            let desk = format!("{role}-desk-{}", uuid::Uuid::new_v4().simple());
            let mut direct = pair.connect(false, tok, Some(&desk)).await;
            let d = hosting_outcomes(&pair, &mut direct, &format!("{role}-direct")).await;
            drop(direct);
            let mut forwarded = pair.connect(true, tok, Some(&desk)).await;
            let f = hosting_outcomes(&pair, &mut forwarded, &format!("{role}-fwd")).await;
            drop(forwarded);
            assert_eq!(f, d, "{role}: forwarded hosting outcomes match direct");
            seen.push(d[1].is_string());
        }
        // The roles really differ, so the comparison covers both rules.
        assert_eq!(
            seen,
            [true, true, false],
            "member and guest host, outsider does not"
        );

        pair.stop().await;
    }
}
