//! End-to-end and contract tests for P3a: channel forwarding over `/internal/forward`
//! (`agent.subscribe`, `agent.workers.subscribe`, `chat.subscribe`, `workspace.subscribe`,
//! `app.session.open` / `app.session.attach`), holder crash mid-channel (`1001`),
//! slow-client backpressure isolation, `(tenant_id, parent_conn_id, stream_id)` isolation
//! including `stream_id` reuse, and live credential revocation / membership removal.

#![cfg(unix)]

use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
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
    FORWARD_CHANNEL_QUEUE_CAPACITY,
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
use tokio::sync::mpsc;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::client_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::http::header::{AUTHORIZATION, HOST};
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{Message, Role, WebSocketConfig};
use tokio_tungstenite::WebSocketStream;

type ClientWs = WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

fn hang_guard() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(10))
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
    let store = SecretTokenStore::new(svc.secret_source());
    if let Some(tok) = store.load_token() {
        return tok;
    }
    let tok = format!("test-owner-{}", uuid::Uuid::new_v4().simple());
    store.store_token(&tok).expect("save test owner token");
    tok
}

async fn connect_client_wss_with_recv_buf(
    port: u16,
    tenant_host: &str,
    token: &str,
    recv_buf_bytes: Option<u32>,
) -> ClientWs {
    let tls = if let Some(buf) = recv_buf_bytes {
        let sock = tokio::net::TcpSocket::new_v4().unwrap();
        let _ = sock.set_recv_buffer_size(buf);
        let tcp = sock
            .connect(std::net::SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
            .await
            .unwrap();
        intentd_test_support::mtls::try_connect_tls_client_on_stream(tcp, tenant_host)
            .await
            .unwrap()
            .0
    } else {
        try_connect_tls_client(port, tenant_host).await.unwrap().0
    };
    let uri = format!("ws://{tenant_host}/ws");
    let mut req = uri.into_client_request().unwrap();
    req.headers_mut()
        .insert(HOST, HeaderValue::from_str(tenant_host).unwrap());
    req.headers_mut().insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    let (ws, _) = client_async(req, tls).await.expect("client WSS upgrade");
    ws
}

async fn connect_client_wss(port: u16, tenant_host: &str, token: &str) -> ClientWs {
    connect_client_wss_with_recv_buf(port, tenant_host, token, None).await
}

async fn rpc_call_collecting_notifications(
    ws: &mut ClientWs,
    id: u64,
    method: &str,
    params: Value,
) -> (Value, Vec<Value>) {
    let frame = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    })
    .to_string();
    ws.send(Message::Text(frame.into())).await.unwrap();
    let mut notifications = Vec::new();
    loop {
        let msg = tokio::time::timeout(hang_guard(), ws.next())
            .await
            .expect("timed out waiting for RPC reply")
            .expect("ws closed before RPC reply")
            .expect("ws frame error");
        match msg {
            Message::Text(text) => {
                let v: Value = serde_json::from_str(&text).unwrap();
                if v.get("id") == Some(&json!(id)) {
                    return (v, notifications);
                }
                notifications.push(v);
            }
            Message::Ping(p) => {
                ws.send(Message::Pong(p)).await.unwrap();
            }
            _ => {}
        }
    }
}

async fn next_notification(ws: &mut ClientWs) -> Value {
    loop {
        let msg = tokio::time::timeout(hang_guard(), ws.next())
            .await
            .expect("timed out waiting for notification")
            .expect("ws closed before notification")
            .expect("ws frame error");
        match msg {
            Message::Text(text) => {
                let v: Value = serde_json::from_str(&text).unwrap();
                if v.get("id").is_none() {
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

async fn wait_close_code(ws: &mut ClientWs) -> CloseCode {
    loop {
        let msg = tokio::time::timeout(hang_guard(), ws.next())
            .await
            .expect("timed out waiting for WS close");
        match msg {
            Some(Ok(Message::Close(Some(frame)))) => return frame.code,
            Some(Ok(Message::Close(None))) => return CloseCode::Normal,
            Some(Ok(Message::Ping(p))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Some(Ok(_)) => {}
            Some(Err(_)) | None => panic!("WS closed without Close frame"),
        }
    }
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

struct TwoNodeHarness {
    tmp: tempfile::TempDir,
    holder_listener: MultiTenantListener,
    replica_listener: MultiTenantListener,
    holder_svc: Services,
    holder_fence: TenantFence,
    _replica_holder_tx: tokio::sync::watch::Sender<Option<String>>,
    token: String,
    tenant_host: String,
}

impl TwoNodeHarness {
    async fn start(tenant_id: &str) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let mtls = generate_mtls_bundle();

        let (holder_svc, holder_bus, holder_rev) = sqlite_tenant(tmp.path(), "holder").await;
        let holder_listener =
            MultiTenantListener::start(listen_config(&tmp.path().join("h"), &mtls, true))
                .await
                .unwrap();
        let holder_fence = TenantFence::new();
        let holder_conns = ClientConnections::default();
        holder_listener
            .mount_tenant_with_fence(
                TenantMount {
                    tenant: tenant_id,
                    services: &holder_svc,
                    bus: &holder_bus,
                    reverse: holder_rev,
                    connections: &holder_conns,
                    router_fingerprint: None,
                },
                Some(holder_fence.clone()),
            )
            .await
            .unwrap();
        let token = owner_token(&holder_svc);
        let holder_port = holder_listener.internal_port().unwrap();

        let replica_bus = EventBus::new(holder_svc.store().clone());
        let replica_rev = Arc::new(PrimaryReverseRegistry::new());
        let (holder_tx, holder_rx) = tokio::sync::watch::channel(Some("holder-1".to_owned()));
        let replica_svc = holder_svc
            .clone()
            .with_event_bus(replica_bus.clone())
            .with_reverse_dispatch(replica_rev.clone())
            .with_replica(intent_services::replica::ReplicaState::new(holder_rx));
        let replica_listener =
            MultiTenantListener::start(listen_config(&tmp.path().join("r"), &mtls, true))
                .await
                .unwrap();

        let pool_cfg = PeerPoolConfig::from_pem(
            "replica-1".to_owned(),
            &mtls.server_cert,
            &mtls.server_key,
            &mtls.ca,
            Some("localhost".to_owned()),
        )
        .unwrap();
        let pool = Arc::new(PeerLinkPool::new(pool_cfg));
        let target = PeerTarget {
            instance_id: "holder-1".to_owned(),
            internal_addr: format!("127.0.0.1:{holder_port}"),
        };
        let lookup: HolderLookupFn = Arc::new(move |_tid| {
            let t = target.clone();
            Box::pin(async move { Ok(Some(t)) })
        });
        let forwarder = Arc::new(ServerForwarder::new(
            tenant_id.to_owned(),
            "replica-1".to_owned(),
            pool,
            lookup,
        ));
        let replica_conns = ClientConnections::default();
        replica_listener
            .mount_tenant_with(
                TenantMount {
                    tenant: tenant_id,
                    services: &replica_svc,
                    bus: &replica_bus,
                    reverse: replica_rev,
                    connections: &replica_conns,
                    router_fingerprint: None,
                },
                None,
                Some(forwarder),
            )
            .await
            .unwrap();

        Self {
            tmp,
            holder_listener,
            replica_listener,
            holder_svc,
            holder_fence,
            _replica_holder_tx: holder_tx,
            token,
            tenant_host: format!("{tenant_id}.intent.test"),
        }
    }

    async fn stop(self) {
        self.replica_listener.stop().await;
        self.holder_listener.stop().await;
    }
}

/// Scripted mTLS `/internal/forward` peer for deterministic fault injection
/// (mid-channel crash, slow-client blast, and `(tenant_id, parent_conn_id, stream_id)` isolation).
struct ScriptedPeerHandle {
    port: u16,
    incoming_rx: mpsc::Receiver<ForwardEnvelope>,
    outgoing_tx: mpsc::Sender<ForwardReplyFrame>,
    drop_tx: mpsc::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

async fn spawn_scripted_channel_peer(mtls: &MtlsBundle) -> ScriptedPeerHandle {
    let server_tls =
        build_mtls_server_tls_config(&mtls.server_cert, &mtls.server_key, &mtls.ca).unwrap();
    let acceptor = TlsAcceptor::from(server_tls);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (incoming_tx, incoming_rx) = mpsc::channel::<ForwardEnvelope>(1024);
    let (outgoing_tx, mut outgoing_rx) = mpsc::channel::<ForwardReplyFrame>(2048);
    let (drop_tx, mut drop_rx) = mpsc::channel::<()>(4);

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
        let Some(head) = parse_upgrade_head(&raw) else {
            return;
        };
        let key = head.ws_key.unwrap_or_default();
        let accept = derive_accept_key(key.as_bytes());
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        if tls.write_all(resp.as_bytes()).await.is_err() || tls.flush().await.is_err() {
            return;
        }
        let mut cfg = WebSocketConfig::default();
        cfg.max_message_size = Some(MAX_PEER_FRAME_BYTES);
        cfg.max_frame_size = Some(MAX_PEER_FRAME_BYTES);
        let ws = WebSocketStream::from_raw_socket(tls, Role::Server, Some(cfg)).await;
        let (mut sink, mut stream) = ws.split();
        loop {
            tokio::select! {
                _ = drop_rx.recv() => {
                    // Simulate abrupt holder crash (TCP drop without WS Close).
                    break;
                }
                Some(reply) = outgoing_rx.recv() => {
                    let text = serde_json::to_string(&reply).unwrap();
                    if sink.send(Message::Text(text.into())).await.is_err() {
                        break;
                    }
                }
                msg = stream.next() => match msg {
                    Some(Ok(Message::Text(text))) => {
                        let env: ForwardEnvelope = serde_json::from_str(&text).unwrap();
                        if incoming_tx.send(env).await.is_err() {
                            break;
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

    ScriptedPeerHandle {
        port,
        incoming_rx,
        outgoing_tx,
        drop_tx,
        task,
    }
}

#[tokio::test]
async fn forwarded_workspace_subscribe_streams_snapshot_and_updates_and_unsubscribes() {
    let h = TwoNodeHarness::start("t-ws-sub").await;
    let mut ws = connect_client_wss(h.replica_listener.ws_port(), &h.tenant_host, &h.token).await;

    let (ack, mut notifs) =
        rpc_call_collecting_notifications(&mut ws, 1, "workspace.subscribe", json!({})).await;
    assert!(
        ack.get("error").is_none(),
        "workspace.subscribe should forward on replica, got: {ack}"
    );
    let sub_id = ack["result"]["subscriptionId"]
        .as_str()
        .expect("subscriptionId")
        .to_owned();

    // Seq-0 snapshot must arrive.
    let snapshot = if let Some(n) = notifs.drain(..).next() {
        n
    } else {
        next_notification(&mut ws).await
    };
    assert_eq!(snapshot["params"]["subscriptionId"], sub_id);

    // Mutate on holder via forwarded unary call; live workspace notification must arrive.
    let (created, mut after_create) = rpc_call_collecting_notifications(
        &mut ws,
        2,
        "workspace.create",
        json!({ "title": "P3a live ws" }),
    )
    .await;
    assert!(
        created.get("error").is_none(),
        "workspace.create failed: {created}"
    );
    let live_update = if let Some(n) = after_create
        .drain(..)
        .find(|n| n["params"]["subscriptionId"] == sub_id)
    {
        n
    } else {
        loop {
            let n = next_notification(&mut ws).await;
            if n["params"]["subscriptionId"] == sub_id {
                break n;
            }
        }
    };
    assert_eq!(live_update["params"]["subscriptionId"], sub_id);

    // Unsubscribe cleanly.
    let (unsub, _) = rpc_call_collecting_notifications(
        &mut ws,
        3,
        "workspace.unsubscribe",
        json!({ "subscriptionId": sub_id }),
    )
    .await;
    assert!(unsub.get("error").is_none(), "unsubscribe failed: {unsub}");

    h.stop().await;
}

#[tokio::test]
async fn forwarded_chat_subscribe_streams_snapshot_and_replace_group() {
    let h = TwoNodeHarness::start("t-chat-sub").await;
    let mut ws = connect_client_wss(h.replica_listener.ws_port(), &h.tenant_host, &h.token).await;

    // Create a workspace + agent session on the holder.
    let (created_ws, _) = rpc_call_collecting_notifications(
        &mut ws,
        1,
        "workspace.create",
        json!({ "title": "Chat sub ws" }),
    )
    .await;
    let ws_id = created_ws["result"]["workspace"]["id"]
        .as_str()
        .unwrap_or_else(|| panic!("workspace id missing in {created_ws}"))
        .to_owned();
    let (created_agent, _) = rpc_call_collecting_notifications(
        &mut ws,
        2,
        "agent.create",
        json!({
            "workspaceId": ws_id,
            "name": "chat-agent",
            "provider": "claude-code",
            "model": "claude-sonnet-4-6"
        }),
    )
    .await;
    assert!(
        created_agent.get("error").is_none(),
        "agent.create failed: {created_agent}"
    );
    let agent_id = created_agent["result"]["agentId"]
        .as_str()
        .or_else(|| created_agent["result"]["agent"]["id"].as_str())
        .or_else(|| created_agent["result"]["id"].as_str())
        .unwrap_or_else(|| panic!("agent id missing in {created_agent}"))
        .to_owned();

    // First chat.subscribe with replaceGroup.
    let (ack1, mut n1) = rpc_call_collecting_notifications(
        &mut ws,
        3,
        "chat.subscribe",
        json!({ "agentId": agent_id, "replaceGroup": "main-chat" }),
    )
    .await;
    assert!(ack1.get("error").is_none(), "chat.subscribe failed: {ack1}");
    let sub1 = ack1["result"]["subscriptionId"]
        .as_str()
        .expect("sub1")
        .to_owned();
    let snap1 = if let Some(n) = n1.drain(..).next() {
        n
    } else {
        next_notification(&mut ws).await
    };
    assert_eq!(snap1["params"]["subscriptionId"], sub1);

    // Second chat.subscribe in the same replaceGroup replaces sub1.
    let (ack2, mut n2) = rpc_call_collecting_notifications(
        &mut ws,
        4,
        "chat.subscribe",
        json!({ "agentId": agent_id, "replaceGroup": "main-chat" }),
    )
    .await;
    assert!(
        ack2.get("error").is_none(),
        "chat.subscribe #2 failed: {ack2}"
    );
    let sub2 = ack2["result"]["subscriptionId"]
        .as_str()
        .expect("sub2")
        .to_owned();
    assert_ne!(sub1, sub2);
    let snap2 = if let Some(n) = n2.drain(..).find(|n| n["params"]["subscriptionId"] == sub2) {
        n
    } else {
        loop {
            let n = next_notification(&mut ws).await;
            if n["params"]["subscriptionId"] == sub2 {
                break n;
            }
        }
    };
    assert_eq!(snap2["params"]["subscriptionId"], sub2);

    // Unsubscribe sub2.
    let (unsub, _) = rpc_call_collecting_notifications(
        &mut ws,
        5,
        "chat.unsubscribe",
        json!({ "subscriptionId": sub2 }),
    )
    .await;
    assert!(
        unsub.get("error").is_none(),
        "chat.unsubscribe failed: {unsub}"
    );

    h.stop().await;
}

#[tokio::test]
async fn forwarded_agent_subscribe_channel_streams_snapshot_and_unsubscribes() {
    let h = TwoNodeHarness::start("t-agent-sub").await;
    let mut ws = connect_client_wss(h.replica_listener.ws_port(), &h.tenant_host, &h.token).await;

    let (created_ws, _) = rpc_call_collecting_notifications(
        &mut ws,
        1,
        "workspace.create",
        json!({ "title": "Agent channel ws" }),
    )
    .await;
    let ws_id = created_ws["result"]["workspace"]["id"]
        .as_str()
        .unwrap_or_else(|| panic!("workspace id missing in {created_ws}"))
        .to_owned();

    // Channel form of `agent.subscribe` (no `eventTypes`).
    let (ack, mut notifs) = rpc_call_collecting_notifications(
        &mut ws,
        2,
        "agent.subscribe",
        json!({ "workspaceId": ws_id }),
    )
    .await;
    assert!(
        ack.get("error").is_none(),
        "agent.subscribe channel failed: {ack}"
    );
    let sub_id = ack["result"]["subscriptionId"]
        .as_str()
        .expect("subscriptionId")
        .to_owned();
    let snap = if let Some(n) = notifs.drain(..).next() {
        n
    } else {
        next_notification(&mut ws).await
    };
    assert_eq!(snap["params"]["subscriptionId"], sub_id);

    let (unsub, _) = rpc_call_collecting_notifications(
        &mut ws,
        3,
        "agent.unsubscribe",
        json!({ "subscriptionId": sub_id }),
    )
    .await;
    assert!(
        unsub.get("error").is_none(),
        "agent.unsubscribe failed: {unsub}"
    );

    h.stop().await;
}

#[tokio::test]
async fn forwarded_agent_workers_subscribe_enforces_cap_and_unsubscribes_via_events_unsubscribe() {
    let h = TwoNodeHarness::start("t-workers-sub").await;
    let mut ws = connect_client_wss(h.replica_listener.ws_port(), &h.tenant_host, &h.token).await;

    let (created_ws, _) = rpc_call_collecting_notifications(
        &mut ws,
        1,
        "workspace.create",
        json!({ "title": "Workers sub ws" }),
    )
    .await;
    let ws_id = created_ws["result"]["workspace"]["id"]
        .as_str()
        .unwrap_or_else(|| panic!("workspace id missing in {created_ws}"))
        .to_owned();
    let (created_agent, _) = rpc_call_collecting_notifications(
        &mut ws,
        2,
        "agent.create",
        json!({
            "workspaceId": ws_id,
            "name": "workers-agent",
            "provider": "claude-code",
            "model": "claude-sonnet-4-6"
        }),
    )
    .await;
    assert!(
        created_agent.get("error").is_none(),
        "agent.create failed: {created_agent}"
    );
    let agent_id = created_agent["result"]["agentId"]
        .as_str()
        .or_else(|| created_agent["result"]["agent"]["id"].as_str())
        .or_else(|| created_agent["result"]["id"].as_str())
        .unwrap_or_else(|| panic!("agent id missing in {created_agent}"))
        .to_owned();

    // Open MAX_WORKER_SUBSCRIPTIONS (8) worker subscriptions.
    let mut sub_ids = Vec::new();
    for i in 0..8u64 {
        let (ack, notifs) = rpc_call_collecting_notifications(
            &mut ws,
            10 + i,
            "agent.workers.subscribe",
            json!({ "workspaceId": ws_id, "agentId": agent_id }),
        )
        .await;
        assert!(
            ack.get("error").is_none(),
            "agent.workers.subscribe #{i} failed: {ack}"
        );
        let sid = ack["result"]["subscriptionId"]
            .as_str()
            .expect("subscriptionId")
            .to_owned();
        if !notifs.iter().any(|n| n["params"]["subscriptionId"] == sid) {
            loop {
                let n = next_notification(&mut ws).await;
                if n["params"]["subscriptionId"] == sid {
                    break;
                }
            }
        }
        sub_ids.push(sid);
    }

    // 9th must fail locally on the replica with capacity error (-32602).
    let (over, _) = rpc_call_collecting_notifications(
        &mut ws,
        20,
        "agent.workers.subscribe",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    assert_eq!(over["error"]["code"], -32602);
    assert_eq!(over["error"]["data"]["code"], "capacity");

    // Unsubscribe one via `events.unsubscribe` and verify slot is freed.
    let (unsub, _) = rpc_call_collecting_notifications(
        &mut ws,
        21,
        "events.unsubscribe",
        json!({ "subscriptionId": sub_ids[0] }),
    )
    .await;
    assert!(
        unsub.get("error").is_none(),
        "events.unsubscribe failed: {unsub}"
    );

    let (ninth, _) = rpc_call_collecting_notifications(
        &mut ws,
        22,
        "agent.workers.subscribe",
        json!({ "workspaceId": ws_id, "agentId": agent_id }),
    )
    .await;
    assert!(
        ninth.get("error").is_none(),
        "9th agent.workers.subscribe should succeed after unsubscribe: {ninth}"
    );

    h.stop().await;
}

#[tokio::test]
async fn forwarded_app_session_open_and_attach_whole_socket_proxy_and_cleanup() {
    let h = TwoNodeHarness::start("t-app-sub").await;
    let mut admin_ws =
        connect_client_wss(h.replica_listener.ws_port(), &h.tenant_host, &h.token).await;

    // Create a workspace folder with a tiny valid Intent App bundle inside it.
    let ws_dir = h.tmp.path().join("app-ws-dir");
    let app_dir = ws_dir.join("demo-app");
    std::fs::create_dir_all(&app_dir).unwrap();
    std::fs::write(
        app_dir.join("intent-app.json"),
        serde_json::to_string(&json!({
            "manifestVersion": 1,
            "id": "demo-app",
            "name": "Demo App",
            "version": "1.0.0",
            "entry": "index.html",
            "permissions": {
                "level": 1
            }
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(app_dir.join("index.html"), "<html><body>demo</body></html>").unwrap();

    let (created_ws, _) = rpc_call_collecting_notifications(
        &mut admin_ws,
        1,
        "workspace.create",
        json!({
            "title": "App bundle ws",
            "worktreePath": ws_dir.to_string_lossy(),
            "repositoryPath": ws_dir.to_string_lossy()
        }),
    )
    .await;
    let ws_id = created_ws["result"]["workspace"]["id"]
        .as_str()
        .unwrap_or_else(|| panic!("workspace id missing in {created_ws}"))
        .to_owned();

    let (installed, _) = rpc_call_collecting_notifications(
        &mut admin_ws,
        2,
        "app.install",
        json!({ "workspaceId": ws_id, "path": "demo-app" }),
    )
    .await;
    assert!(
        installed.get("error").is_none(),
        "app.install failed: {installed}"
    );
    let bundle_hash = installed["result"]["bundleHash"]
        .as_str()
        .or_else(|| installed["result"]["app"]["bundleHash"].as_str())
        .unwrap_or_else(|| panic!("bundleHash missing in {installed}"))
        .to_owned();

    let (approved, _) = rpc_call_collecting_notifications(
        &mut admin_ws,
        3,
        "app.approve",
        json!({
            "appId": "demo-app",
            "bundleHash": bundle_hash,
            "level": 1,
            "features": []
        }),
    )
    .await;
    assert!(
        approved.get("error").is_none(),
        "app.approve failed: {approved}"
    );

    // Open app session through replica (`app.session.open`).
    let (opened, _) = rpc_call_collecting_notifications(
        &mut admin_ws,
        4,
        "app.session.open",
        json!({ "appId": "demo-app" }),
    )
    .await;
    assert!(
        opened.get("error").is_none(),
        "app.session.open failed: {opened}"
    );
    let app_token = opened["result"]["token"]
        .as_str()
        .expect("session token")
        .to_owned();

    // First test attach-not-first on a separate WS: frame 0 is system.status, frame 1 is attach.
    let mut bad_ws =
        connect_client_wss(h.replica_listener.ws_port(), &h.tenant_host, &h.token).await;
    let (status_resp, _) =
        rpc_call_collecting_notifications(&mut bad_ws, 1, "system.status", json!({})).await;
    assert!(status_resp.get("error").is_none());
    let (not_first, _) = rpc_call_collecting_notifications(
        &mut bad_ws,
        2,
        "app.session.attach",
        json!({ "token": app_token }),
    )
    .await;
    assert_eq!(not_first["error"]["data"]["code"], "attach-not-first");
    assert_eq!(wait_close_code(&mut bad_ws).await, CloseCode::Policy);

    // Now attach as frame 0 on a fresh WS through the replica.
    let mut app_ws =
        connect_client_wss(h.replica_listener.ws_port(), &h.tenant_host, &h.token).await;
    let (attached, _) = rpc_call_collecting_notifications(
        &mut app_ws,
        1,
        "app.session.attach",
        json!({ "token": app_token }),
    )
    .await;
    assert!(
        attached.get("error").is_none(),
        "app.session.attach failed: {attached}"
    );

    // Subsequent allowed `app.storage.set` / `app.storage.get` proxy over AppSessionFrame.
    let (set_resp, _) = rpc_call_collecting_notifications(
        &mut app_ws,
        2,
        "app.storage.set",
        json!({ "key": "greeting", "value": "hello-p3a" }),
    )
    .await;
    assert!(
        set_resp.get("error").is_none(),
        "app.storage.set over forwarded app session failed: {set_resp}"
    );
    let (get_resp, _) = rpc_call_collecting_notifications(
        &mut app_ws,
        3,
        "app.storage.get",
        json!({ "key": "greeting" }),
    )
    .await;
    assert_eq!(get_resp["result"]["value"], "hello-p3a");

    // Disallowed method must be refused with -32003 (never falls through to replica local dispatch!).
    let (denied, _) =
        rpc_call_collecting_notifications(&mut app_ws, 4, "system.status", json!({})).await;
    assert_eq!(denied["error"]["code"], -32003);

    // Closing the opening admin WS triggers ParentConnDropped -> holder ends app session ->
    // attached app WS closes with 1008 Policy Violation ("app session ended").
    let _ = admin_ws.close(None).await;
    drop(admin_ws);
    assert_eq!(wait_close_code(&mut app_ws).await, CloseCode::Policy);

    h.stop().await;
}

#[tokio::test]
async fn holder_crash_mid_channel_and_mid_app_session_closes_client_ws_with_1001() {
    // Part A: Holder fence fires mid-channel -> client WS closes with 1001 Going Away.
    let h = TwoNodeHarness::start("t-fence-1001").await;
    let mut ws = connect_client_wss(h.replica_listener.ws_port(), &h.tenant_host, &h.token).await;
    let (ack, notifs) =
        rpc_call_collecting_notifications(&mut ws, 1, "workspace.subscribe", json!({})).await;
    assert!(ack.get("error").is_none(), "subscribe failed: {ack}");
    if notifs.is_empty() {
        let _ = next_notification(&mut ws).await;
    }
    h.holder_fence.fire("simulated takeover");
    assert_eq!(wait_close_code(&mut ws).await, CloseCode::Away);
    h.stop().await;

    // Part B & C: Abrupt peer mTLS drop (holder crash) mid-channel AND mid-app-session -> 1001.
    let tmp = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let (svc, bus, rev) = sqlite_tenant(tmp.path(), "replica").await;
    let (_tx, rx) = tokio::sync::watch::channel(Some("holder-1".to_owned()));
    let replica_svc = svc.with_replica(intent_services::replica::ReplicaState::new(rx));

    let mut peer = spawn_scripted_channel_peer(&mtls).await;
    let replica_listener =
        MultiTenantListener::start(listen_config(&tmp.path().join("r"), &mtls, true))
            .await
            .unwrap();
    let pool_cfg = PeerPoolConfig::from_pem(
        "replica-1".to_owned(),
        &mtls.server_cert,
        &mtls.server_key,
        &mtls.ca,
        Some("localhost".to_owned()),
    )
    .unwrap();
    let pool = Arc::new(PeerLinkPool::new(pool_cfg));
    let peer_port = peer.port;
    let lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-1".to_owned(),
                internal_addr: format!("127.0.0.1:{peer_port}"),
            }))
        })
    });
    let forwarder = Arc::new(ServerForwarder::new(
        "crash-t".to_owned(),
        "replica-1".to_owned(),
        pool,
        lookup,
    ));
    let conns = ClientConnections::default();
    replica_listener
        .mount_tenant_with(
            TenantMount {
                tenant: "crash-t",
                services: &replica_svc,
                bus: &bus,
                reverse: rev,
                connections: &conns,
                router_fingerprint: None,
            },
            None,
            Some(forwarder),
        )
        .await
        .unwrap();
    let token = owner_token(&replica_svc);

    // Open a channel on client 1 and an app session on client 2, sharing the peer link.
    let mut ws_chan =
        connect_client_wss(replica_listener.ws_port(), "crash-t.intent.test", &token).await;
    let mut ws_app =
        connect_client_wss(replica_listener.ws_port(), "crash-t.intent.test", &token).await;

    ws_chan
        .send(Message::Text(
            json!({"jsonrpc":"2.0","id":1,"method":"workspace.subscribe","params":{}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let env_chan = tokio::time::timeout(hang_guard(), peer.incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(env_chan.kind, ForwardKind::ChannelOpen);
    peer.outgoing_tx
        .send(ForwardReplyFrame {
            stream_id: env_chan.stream_id,
            outcome: ForwardReply::ChannelOpened {
                tenant_id: env_chan.tenant_id.clone(),
                parent_conn_id: env_chan.parent_conn_id,
                ack: json!({"jsonrpc":"2.0","id":1,"result":{"subscriptionId":"sub-crash"}}),
                subscription_id: "sub-crash".to_owned(),
            },
        })
        .await
        .unwrap();
    // Drain ack on ws_chan.
    let _ = tokio::time::timeout(hang_guard(), ws_chan.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    ws_app
        .send(Message::Text(
            json!({"jsonrpc":"2.0","id":1,"method":"app.session.attach","params":{"token":"tok"}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let env_app = tokio::time::timeout(hang_guard(), peer.incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(env_app.kind, ForwardKind::AppSessionAttach);
    peer.outgoing_tx
        .send(ForwardReplyFrame {
            stream_id: env_app.stream_id,
            outcome: ForwardReply::AppSessionAttached {
                tenant_id: env_app.tenant_id.clone(),
                parent_conn_id: env_app.parent_conn_id,
                ack: json!({"jsonrpc":"2.0","id":1,"result":{"sessionId":"as-1","appId":"demo"}}),
            },
        })
        .await
        .unwrap();
    let _ = tokio::time::timeout(hang_guard(), ws_app.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Crash the peer link! Both clients must receive WS Close 1001 Going Away.
    let _ = peer.drop_tx.send(()).await;
    let _ = peer.task.await;
    assert_eq!(wait_close_code(&mut ws_chan).await, CloseCode::Away);
    assert_eq!(wait_close_code(&mut ws_app).await, CloseCode::Away);

    replica_listener.stop().await;
}

#[tokio::test]
async fn slow_channel_client_does_not_block_other_clients_on_peer_link() {
    let tmp = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let (svc, bus, rev) = sqlite_tenant(tmp.path(), "replica").await;
    let (_tx, rx) = tokio::sync::watch::channel(Some("holder-1".to_owned()));
    let replica_svc = svc.with_replica(intent_services::replica::ReplicaState::new(rx));

    let mut peer = spawn_scripted_channel_peer(&mtls).await;
    let replica_listener =
        MultiTenantListener::start(listen_config(&tmp.path().join("r"), &mtls, true))
            .await
            .unwrap();
    let pool_cfg = PeerPoolConfig::from_pem(
        "replica-1".to_owned(),
        &mtls.server_cert,
        &mtls.server_key,
        &mtls.ca,
        Some("localhost".to_owned()),
    )
    .unwrap();
    let pool = Arc::new(PeerLinkPool::new(pool_cfg));
    let peer_port = peer.port;
    let lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-1".to_owned(),
                internal_addr: format!("127.0.0.1:{peer_port}"),
            }))
        })
    });
    let forwarder = Arc::new(ServerForwarder::new(
        "slow-t".to_owned(),
        "replica-1".to_owned(),
        pool,
        lookup,
    ));
    let conns = ClientConnections::default();
    replica_listener
        .mount_tenant_with(
            TenantMount {
                tenant: "slow-t",
                services: &replica_svc,
                bus: &bus,
                reverse: rev,
                connections: &conns,
                router_fingerprint: None,
            },
            None,
            Some(forwarder),
        )
        .await
        .unwrap();
    let token = owner_token(&replica_svc);

    let mut slow_ws = connect_client_wss_with_recv_buf(
        replica_listener.ws_port(),
        "slow-t.intent.test",
        &token,
        Some(4096),
    )
    .await;
    let mut fast_ws =
        connect_client_wss(replica_listener.ws_port(), "slow-t.intent.test", &token).await;

    // Open channel for slow client.
    slow_ws
        .send(Message::Text(
            json!({"jsonrpc":"2.0","id":1,"method":"workspace.subscribe","params":{}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let slow_env = tokio::time::timeout(hang_guard(), peer.incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    peer.outgoing_tx
        .send(ForwardReplyFrame {
            stream_id: slow_env.stream_id,
            outcome: ForwardReply::ChannelOpened {
                tenant_id: slow_env.tenant_id.clone(),
                parent_conn_id: slow_env.parent_conn_id,
                ack: json!({"jsonrpc":"2.0","id":1,"result":{"subscriptionId":"sub-slow"}}),
                subscription_id: "sub-slow".to_owned(),
            },
        })
        .await
        .unwrap();
    // Read ack, then stop reading slow_ws so its outbound & per-channel queues fill up.
    let _ = tokio::time::timeout(hang_guard(), slow_ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Open channel for fast client on the exact same peer link.
    fast_ws
        .send(Message::Text(
            json!({"jsonrpc":"2.0","id":1,"method":"workspace.subscribe","params":{}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let fast_env = tokio::time::timeout(hang_guard(), peer.incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    peer.outgoing_tx
        .send(ForwardReplyFrame {
            stream_id: fast_env.stream_id,
            outcome: ForwardReply::ChannelOpened {
                tenant_id: fast_env.tenant_id.clone(),
                parent_conn_id: fast_env.parent_conn_id,
                ack: json!({"jsonrpc":"2.0","id":1,"result":{"subscriptionId":"sub-fast"}}),
                subscription_id: "sub-fast".to_owned(),
            },
        })
        .await
        .unwrap();
    let _ = tokio::time::timeout(hang_guard(), fast_ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Blast notifications to slow_ws until its small TCP recv buffer + outbound
    // bulk queue + FORWARD_CHANNEL_QUEUE_CAPACITY (256) overflow and the replica
    // emits ChannelClose for slow_env (never blocking the shared peer link).
    let payload = "x".repeat(4 * 1024);
    let mut got_channel_close = false;
    for seq in 0..(FORWARD_CHANNEL_QUEUE_CAPACITY + 2000) {
        while let Ok(env) = peer.incoming_rx.try_recv() {
            if env.kind == ForwardKind::ChannelClose && env.stream_id == slow_env.stream_id {
                assert_eq!(env.parent_conn_id, slow_env.parent_conn_id);
                got_channel_close = true;
            }
        }
        if got_channel_close {
            break;
        }
        peer.outgoing_tx
            .send(ForwardReplyFrame {
                stream_id: slow_env.stream_id,
                outcome: ForwardReply::ChannelNotify {
                    tenant_id: slow_env.tenant_id.clone(),
                    parent_conn_id: slow_env.parent_conn_id,
                    frame: json!({
                        "jsonrpc": "2.0",
                        "method": "workspace.event",
                        "params": { "subscriptionId": "sub-slow", "seq": seq, "pad": payload }
                    }),
                },
            })
            .await
            .unwrap();
    }

    // Send a notification to fast_ws AFTER the slow blast: must arrive promptly without blocking!
    peer.outgoing_tx
        .send(ForwardReplyFrame {
            stream_id: fast_env.stream_id,
            outcome: ForwardReply::ChannelNotify {
                tenant_id: fast_env.tenant_id.clone(),
                parent_conn_id: fast_env.parent_conn_id,
                frame: json!({
                    "jsonrpc": "2.0",
                    "method": "workspace.event",
                    "params": { "subscriptionId": "sub-fast", "marker": "fast-ok" }
                }),
            },
        })
        .await
        .unwrap();
    let fast_notif = next_notification(&mut fast_ws).await;
    assert_eq!(fast_notif["params"]["marker"], "fast-ok");

    // Holder must have received ChannelClose for slow_env.
    if !got_channel_close {
        let closed_env = loop {
            let env = tokio::time::timeout(hang_guard(), peer.incoming_rx.recv())
                .await
                .expect("timed out waiting for ChannelClose on slow client")
                .expect("peer incoming closed");
            if env.kind == ForwardKind::ChannelClose && env.stream_id == slow_env.stream_id {
                break env;
            }
        };
        assert_eq!(closed_env.parent_conn_id, slow_env.parent_conn_id);
    }

    // Draining slow_ws must terminate with CloseCode::Away (1001).
    assert_eq!(wait_close_code(&mut slow_ws).await, CloseCode::Away);

    peer.task.abort();
    replica_listener.stop().await;
}

#[tokio::test]
async fn shared_peer_link_channel_isolation_and_stream_id_reuse() {
    let tmp = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let (svc_a, bus_a, rev_a) = sqlite_tenant(tmp.path(), "tenant-a").await;
    let (svc_b, bus_b, rev_b) = sqlite_tenant(tmp.path(), "tenant-b").await;
    let (_tx_a, rx_a) = tokio::sync::watch::channel(Some("holder-1".to_owned()));
    let (_tx_b, rx_b) = tokio::sync::watch::channel(Some("holder-1".to_owned()));
    let replica_a = svc_a.with_replica(intent_services::replica::ReplicaState::new(rx_a));
    let replica_b = svc_b.with_replica(intent_services::replica::ReplicaState::new(rx_b));

    let mut peer = spawn_scripted_channel_peer(&mtls).await;
    let replica_listener =
        MultiTenantListener::start(listen_config(&tmp.path().join("r"), &mtls, true))
            .await
            .unwrap();

    // Both tenants share the EXACT SAME PeerLinkPool to the same holder peer!
    let pool_cfg = PeerPoolConfig::from_pem(
        "replica-1".to_owned(),
        &mtls.server_cert,
        &mtls.server_key,
        &mtls.ca,
        Some("localhost".to_owned()),
    )
    .unwrap();
    let shared_pool = Arc::new(PeerLinkPool::new(pool_cfg));
    let peer_port = peer.port;
    let lookup: HolderLookupFn = Arc::new(move |_| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-1".to_owned(),
                internal_addr: format!("127.0.0.1:{peer_port}"),
            }))
        })
    });
    let fwd_a = Arc::new(ServerForwarder::new(
        "iso-a".to_owned(),
        "replica-1".to_owned(),
        shared_pool.clone(),
        lookup.clone(),
    ));
    let fwd_b = Arc::new(ServerForwarder::new(
        "iso-b".to_owned(),
        "replica-1".to_owned(),
        shared_pool,
        lookup,
    ));
    let conns_a = ClientConnections::default();
    let conns_b = ClientConnections::default();
    replica_listener
        .mount_tenant_with(
            TenantMount {
                tenant: "iso-a",
                services: &replica_a,
                bus: &bus_a,
                reverse: rev_a,
                connections: &conns_a,
                router_fingerprint: None,
            },
            None,
            Some(fwd_a),
        )
        .await
        .unwrap();
    replica_listener
        .mount_tenant_with(
            TenantMount {
                tenant: "iso-b",
                services: &replica_b,
                bus: &bus_b,
                reverse: rev_b,
                connections: &conns_b,
                router_fingerprint: None,
            },
            None,
            Some(fwd_b),
        )
        .await
        .unwrap();
    let tok_a = owner_token(&replica_a);
    let tok_b = owner_token(&replica_b);

    let mut client_a1 =
        connect_client_wss(replica_listener.ws_port(), "iso-a.intent.test", &tok_a).await;
    let mut client_a2 =
        connect_client_wss(replica_listener.ws_port(), "iso-a.intent.test", &tok_a).await;
    let mut tenant_b_client =
        connect_client_wss(replica_listener.ws_port(), "iso-b.intent.test", &tok_b).await;

    // Open channels on A1, A2, B1.
    let open_sub = |id: u64| {
        json!({"jsonrpc":"2.0","id":id,"method":"workspace.subscribe","params":{}}).to_string()
    };
    client_a1
        .send(Message::Text(open_sub(1).into()))
        .await
        .unwrap();
    let open_a1 = tokio::time::timeout(hang_guard(), peer.incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    peer.outgoing_tx
        .send(ForwardReplyFrame {
            stream_id: open_a1.stream_id,
            outcome: ForwardReply::ChannelOpened {
                tenant_id: open_a1.tenant_id.clone(),
                parent_conn_id: open_a1.parent_conn_id,
                ack: json!({"jsonrpc":"2.0","id":1,"result":{"subscriptionId":"sub-a1"}}),
                subscription_id: "sub-a1".to_owned(),
            },
        })
        .await
        .unwrap();
    let _ = tokio::time::timeout(hang_guard(), client_a1.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    client_a2
        .send(Message::Text(open_sub(1).into()))
        .await
        .unwrap();
    let open_a2 = tokio::time::timeout(hang_guard(), peer.incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    peer.outgoing_tx
        .send(ForwardReplyFrame {
            stream_id: open_a2.stream_id,
            outcome: ForwardReply::ChannelOpened {
                tenant_id: open_a2.tenant_id.clone(),
                parent_conn_id: open_a2.parent_conn_id,
                ack: json!({"jsonrpc":"2.0","id":1,"result":{"subscriptionId":"sub-a2"}}),
                subscription_id: "sub-a2".to_owned(),
            },
        })
        .await
        .unwrap();
    let _ = tokio::time::timeout(hang_guard(), client_a2.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    tenant_b_client
        .send(Message::Text(open_sub(1).into()))
        .await
        .unwrap();
    let tenant_b_open = tokio::time::timeout(hang_guard(), peer.incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    peer.outgoing_tx
        .send(ForwardReplyFrame {
            stream_id: tenant_b_open.stream_id,
            outcome: ForwardReply::ChannelOpened {
                tenant_id: tenant_b_open.tenant_id.clone(),
                parent_conn_id: tenant_b_open.parent_conn_id,
                ack: json!({"jsonrpc":"2.0","id":1,"result":{"subscriptionId":"sub-b1"}}),
                subscription_id: "sub-b1".to_owned(),
            },
        })
        .await
        .unwrap();
    let _ = tokio::time::timeout(hang_guard(), tenant_b_client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Unsubscribe A1 so its (iso-a, a1_conn, a1_stream_id) is closed.
    let (unsub, _) = rpc_call_collecting_notifications(
        &mut client_a1,
        2,
        "workspace.unsubscribe",
        json!({ "subscriptionId": "sub-a1" }),
    )
    .await;
    assert!(unsub.get("error").is_none());
    let _ = loop {
        let env = tokio::time::timeout(hang_guard(), peer.incoming_rx.recv())
            .await
            .unwrap()
            .unwrap();
        if env.kind == ForwardKind::ChannelClose && env.stream_id == open_a1.stream_id {
            break env;
        }
    };

    // Inject cross-tenant, cross-connection, and stale/reused stream_id notifications:
    // NONE of these may ever reach client_a2 or tenant_b_client!
    for (sid, tid, cid, bad_marker) in [
        (
            open_a2.stream_id,
            "iso-b",
            open_a2.parent_conn_id,
            "wrong-tenant-on-a2-sid",
        ),
        (
            open_a2.stream_id,
            "iso-a",
            open_a1.parent_conn_id,
            "wrong-conn-on-a2-sid",
        ),
        (
            tenant_b_open.stream_id,
            "iso-a",
            tenant_b_open.parent_conn_id,
            "wrong-tenant-on-b1-sid",
        ),
        (
            open_a1.stream_id,
            "iso-a",
            open_a1.parent_conn_id,
            "stale-closed-a1",
        ),
        (
            open_a1.stream_id,
            "iso-a",
            open_a2.parent_conn_id,
            "reused-a1-sid-for-a2",
        ),
    ] {
        peer.outgoing_tx
            .send(ForwardReplyFrame {
                stream_id: sid,
                outcome: ForwardReply::ChannelNotify {
                    tenant_id: tid.to_owned(),
                    parent_conn_id: cid,
                    frame: json!({
                        "jsonrpc": "2.0",
                        "method": "workspace.event",
                        "params": { "marker": bad_marker }
                    }),
                },
            })
            .await
            .unwrap();
    }

    // Now send one legitimate sentinel to A2 and one to B1.
    peer.outgoing_tx
        .send(ForwardReplyFrame {
            stream_id: open_a2.stream_id,
            outcome: ForwardReply::ChannelNotify {
                tenant_id: open_a2.tenant_id.clone(),
                parent_conn_id: open_a2.parent_conn_id,
                frame: json!({
                    "jsonrpc": "2.0",
                    "method": "workspace.event",
                    "params": { "marker": "legit-a2" }
                }),
            },
        })
        .await
        .unwrap();
    peer.outgoing_tx
        .send(ForwardReplyFrame {
            stream_id: tenant_b_open.stream_id,
            outcome: ForwardReply::ChannelNotify {
                tenant_id: tenant_b_open.tenant_id.clone(),
                parent_conn_id: tenant_b_open.parent_conn_id,
                frame: json!({
                    "jsonrpc": "2.0",
                    "method": "workspace.event",
                    "params": { "marker": "legit-b1" }
                }),
            },
        })
        .await
        .unwrap();

    // Because frames on the peer link are ordered, the FIRST notification received by
    // A2 and B1 MUST be their own legit sentinel (proving every injected bad frame was dropped).
    let recv_a2 = next_notification(&mut client_a2).await;
    assert_eq!(recv_a2["params"]["marker"], "legit-a2");
    let tenant_b_recv = next_notification(&mut tenant_b_client).await;
    assert_eq!(tenant_b_recv["params"]["marker"], "legit-b1");

    peer.task.abort();
    replica_listener.stop().await;
}

#[tokio::test]
async fn revoked_credential_and_removed_member_close_open_forwarded_channel() {
    let h = TwoNodeHarness::start("t-revoke-chan").await;
    let primary_id = h.holder_svc.primary_principal_id().await.unwrap();

    // Case 1: Non-admin host member opens workspace.subscribe; while open and idle,
    // their credential is revoked on the holder -> holder closes channel with AuthRevoked ->
    // replica closes client WS with 1008 Policy Violation.
    let tok_a = format!("member-a-{}", uuid::Uuid::new_v4().simple());
    let (member_a, _) =
        add_member_with_token(h.holder_svc.store(), &primary_id, "Member A", &tok_a).await;
    let mut ws_a = connect_client_wss(h.replica_listener.ws_port(), &h.tenant_host, &tok_a).await;
    let (ack_a, n_a) =
        rpc_call_collecting_notifications(&mut ws_a, 1, "workspace.subscribe", json!({})).await;
    assert!(
        ack_a.get("error").is_none(),
        "member A subscribe failed: {ack_a}"
    );
    if n_a.is_empty() {
        let _ = next_notification(&mut ws_a).await;
    }

    // Revoke member A's credentials on the holder while the channel is open.
    intent_core::caller::with_caller(
        intent_core::Caller::Wire {
            principal_id: member_a.clone(),
            host_role: intent_core::HostRole::Member,
        },
        h.holder_svc.principal_revoke_self(),
    )
    .await
    .unwrap();
    assert_eq!(wait_close_code(&mut ws_a).await, CloseCode::Policy);

    // Case 2: Non-admin host member B opens workspace.subscribe; while open and idle,
    // owner removes member B from the host (`host.members.remove`) -> HOST_MEMBERS_CHANGED
    // fires -> holder re-checks `replica_credential_current` -> closes channel with AuthRevoked ->
    // replica closes client WS with 1008 Policy Violation.
    let tok_b = format!("member-b-{}", uuid::Uuid::new_v4().simple());
    let (member_b, _) =
        add_member_with_token(h.holder_svc.store(), &primary_id, "Member B", &tok_b).await;
    let mut ws_b = connect_client_wss(h.replica_listener.ws_port(), &h.tenant_host, &tok_b).await;
    let (ack_b, n_b) =
        rpc_call_collecting_notifications(&mut ws_b, 1, "workspace.subscribe", json!({})).await;
    assert!(
        ack_b.get("error").is_none(),
        "member B subscribe failed: {ack_b}"
    );
    if n_b.is_empty() {
        let _ = next_notification(&mut ws_b).await;
    }

    // Remove member B via owner RPC on holder.
    let mut owner_ws =
        connect_client_wss(h.replica_listener.ws_port(), &h.tenant_host, &h.token).await;
    let (removed, _) = rpc_call_collecting_notifications(
        &mut owner_ws,
        1,
        "host.members.remove",
        json!({ "principalId": member_b.as_str() }),
    )
    .await;
    assert!(
        removed.get("error").is_none(),
        "host.members.remove failed: {removed}"
    );
    assert_eq!(wait_close_code(&mut ws_b).await, CloseCode::Policy);

    let _ = Arc::new(Mutex::new(())); // keep imports clean if needed
    h.stop().await;
}
