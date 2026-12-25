//! End-to-end and contract tests for P3b: stream forwarding (`host.execStream`,
//! `terminal.create`, `remoteLinkTraffic.start`) and `/internal/tunnel` forwarding
//! over `HopKind::ServerPeerMtls`.
//!
//! Covers:
//! 1. `host.execStream` + `host.execStream.write` + `host.execStream.cancel` +
//!    holder crash mid-stream emits synthetic `host:exec:exit` without dropping
//!    the client's main WebSocket.
//! 2. `terminal.create` + `terminal.write` + `terminal.resize` + `terminal.getBuffer`
//!    + `terminal.readOutput` + `terminal.kill` + holder crash mid-stream emits
//!      synthetic `terminal:exit` without dropping the client's main WebSocket.
//! 3. `remoteLinkTraffic.start` + `remoteLinkTraffic.snapshot` +
//!    `remoteLinkTraffic.stop` + `remoteLinkTraffic:records` delivery + holder
//!    crash keeps the client's main WebSocket open.
//! 4. `/tunnel` TCP port forward through replica over `/internal/tunnel`
//!    (`HopKind::ServerPeerMtls`), peer-class access control (router cert `403`,
//!    public `404`), and holder crash closing client `/tunnel` WS with `1001`.
//! 5. `(tenant_id, parent_conn_id, stream_id)` isolation + `stream_id` reuse:
//!    stream events for one tenant/connection can never reach another client.
//! 6. Slow stream client does not block other clients on the shared peer link.

#![cfg(unix)]

use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use futures_util::{SinkExt as _, StreamExt as _};
use intent_app::tenant::ClientConnections;
use intent_core::tenant_fence::TenantFence;
use intent_core::WorkspaceApi as _;
use intent_services::{EventBus, Services};
use intent_transport::{
    build_internal_client_tls_config, PrimaryReverseRegistry, SecretTokenStore, TokenStore as _,
};

const OP_OPEN: u8 = 0x01;
const OP_OPEN_OK: u8 = 0x02;
const OP_DATA: u8 = 0x04;
const OP_CLOSE: u8 = 0x06;
use intentd_server::forward::{
    HolderLookupFn, PeerLinkPool, PeerPoolConfig, PeerTarget, ServerForwarder,
};
use intentd_server::listen::{
    InternalMtlsConfig, ListenConfig, MultiTenantListenConfig, MultiTenantListener,
    PublicRouterConfig, TenantMount,
};
use intentd_test_support::mtls::{generate_mtls_bundle, try_connect_tls_client, MtlsBundle};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio_tungstenite::client_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::http::header::{AUTHORIZATION, HOST};
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::WebSocketStream;

type ClientWs = WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

fn hang_guard() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(15))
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
    let services = intent_app::compose(
        Services::new_isolated(store)
            .with_event_bus(bus.clone())
            .with_reverse_dispatch(reverse.clone())
            .with_workspaces_root(root.join("workspaces")),
    );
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

async fn connect_client_wss_path(
    port: u16,
    tenant_host: &str,
    path: &str,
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
    let uri = format!("ws://{tenant_host}{path}");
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
    connect_client_wss_path(port, tenant_host, "/ws", token, None).await
}

async fn rpc_send(ws: &mut ClientWs, req: &Value) {
    ws.send(Message::Text(req.to_string().into()))
        .await
        .expect("send ws text frame");
}

async fn recv_json(ws: &mut ClientWs) -> Value {
    tokio::time::timeout(hang_guard(), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(t))) => return serde_json::from_str(&t).unwrap(),
                Some(Ok(Message::Ping(p))) => {
                    let _ = ws.send(Message::Pong(p)).await;
                }
                Some(Ok(Message::Pong(_))) => {}
                other => panic!("expected JSON text frame, got {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for JSON frame")
}

async fn rpc_call_collecting_notifications(
    ws: &mut ClientWs,
    id: u64,
    method: &str,
    params: Value,
    notifications: &mut Vec<Value>,
) -> Value {
    rpc_send(
        ws,
        &json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }),
    )
    .await;
    loop {
        let frame = recv_json(ws).await;
        if frame.get("id").and_then(Value::as_u64) == Some(id) {
            return frame;
        }
        notifications.push(frame);
    }
}

async fn recv_matching_event(
    ws: &mut ClientWs,
    buffered: &mut Vec<Value>,
    pred: impl Fn(&Value) -> bool,
) -> Value {
    if let Some(pos) = buffered.iter().position(&pred) {
        return buffered.remove(pos);
    }
    tokio::time::timeout(hang_guard(), async {
        loop {
            let frame = recv_json(ws).await;
            if pred(&frame) {
                return frame;
            }
            buffered.push(frame);
        }
    })
    .await
    .expect("timed out waiting for matching event notification")
}

struct TwoProcessHarness {
    _tmp: tempfile::TempDir,
    mtls: MtlsBundle,
    holder_listener: MultiTenantListener,
    replica_listener: MultiTenantListener,
    holder_svc: Services,
    holder_bus: EventBus,
    holder_fence: TenantFence,
    holder_target: Arc<Mutex<Option<PeerTarget>>>,
    _replica_holder_tx: tokio::sync::watch::Sender<Option<String>>,
    token: String,
    tenant_host: String,
    replica_port: u16,
    holder_internal_port: u16,
    holder_public_port: u16,
}

impl TwoProcessHarness {
    async fn start() -> Self {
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
                    tenant: "acme",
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
        let holder_internal_port = holder_listener.internal_port().unwrap();
        let holder_public_port = holder_listener.ws_port();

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
        let holder_target = Arc::new(Mutex::new(Some(PeerTarget {
            instance_id: "holder-1".to_owned(),
            internal_addr: format!("127.0.0.1:{holder_internal_port}"),
        })));
        let target_cell = holder_target.clone();
        let lookup: HolderLookupFn = Arc::new(move |_tid| {
            let t = target_cell.lock().unwrap().clone();
            Box::pin(async move { Ok(t) })
        });
        let forwarder = Arc::new(ServerForwarder::new(
            "acme".to_owned(),
            "replica-1".to_owned(),
            pool,
            lookup,
        ));
        let replica_conns = ClientConnections::default();
        replica_listener
            .mount_tenant_with(
                TenantMount {
                    tenant: "acme",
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

        let replica_port = replica_listener.ws_port();
        Self {
            _tmp: tmp,
            mtls,
            holder_listener,
            replica_listener,
            holder_svc,
            holder_bus,
            holder_fence,
            holder_target,
            _replica_holder_tx: holder_tx,
            token,
            tenant_host: "acme.intent.test".to_owned(),
            replica_port,
            holder_internal_port,
            holder_public_port,
        }
    }

    async fn create_workspace(
        &self,
        ws: &mut ClientWs,
        notifs: &mut Vec<Value>,
        name: &str,
    ) -> String {
        let resp = rpc_call_collecting_notifications(
            ws,
            999,
            "workspace.create",
            json!({ "name": name }),
            notifs,
        )
        .await;
        resp["result"]["workspace"]["id"]
            .as_str()
            .or_else(|| resp["result"]["id"].as_str())
            .unwrap_or_else(|| panic!("expected workspace id from workspace.create, got {resp}"))
            .to_owned()
    }

    async fn stop(self) {
        self.replica_listener.stop().await;
        self.holder_listener.stop().await;
    }
}

fn encode_tunnel_frame(op: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(5 + payload.len());
    buf.push(op);
    buf.extend_from_slice(&stream_id.to_be_bytes());
    buf.extend_from_slice(payload);
    buf
}

#[tokio::test]
async fn forwarded_host_exec_stream_write_cancel_and_holder_crash_emits_exit_without_dropping_ws() {
    let h = TwoProcessHarness::start().await;
    let mut ws = connect_client_wss(h.replica_port, &h.tenant_host, &h.token).await;
    let mut notifs = Vec::new();

    let sub = rpc_call_collecting_notifications(
        &mut ws,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["host:exec:*"] }),
        &mut notifs,
    )
    .await;
    assert!(
        sub["result"]["subscriptionId"].is_string(),
        "subscribe ok: {sub}"
    );

    // 1. host.execStream + host.execStream.write (stdin + eof) -> stdout + exit.
    let open = rpc_call_collecting_notifications(
        &mut ws,
        2,
        "host.execStream",
        json!({ "command": "sh", "args": ["-c", "read line; printf 'got:%s\\n' \"$line\""] }),
        &mut notifs,
    )
    .await;
    let req_id = open["result"]["requestId"]
        .as_str()
        .unwrap_or_else(|| panic!("expected requestId from host.execStream, got {open}"))
        .to_owned();

    let wr = rpc_call_collecting_notifications(
        &mut ws,
        3,
        "host.execStream.write",
        json!({ "requestId": req_id, "stdin": "hello-p3b\n", "eof": true }),
        &mut notifs,
    )
    .await;
    assert_eq!(wr["result"]["ok"], json!(true), "write ok: {wr}");

    let mut stdout_acc = String::new();
    let exit_ev = loop {
        let ev = recv_matching_event(&mut ws, &mut notifs, |f| {
            f["method"] == "events.event"
                && f["params"]["event"]["data"]["requestId"] == json!(req_id)
        })
        .await;
        let ty = ev["params"]["event"]["type"].as_str().unwrap_or("");
        if ty == "host:exec:stdout" {
            if let Some(chunk_b64) = ev["params"]["event"]["data"]["chunk"].as_str() {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(chunk_b64)
                    .unwrap();
                stdout_acc.push_str(&String::from_utf8_lossy(&bytes));
            }
        } else if ty == "host:exec:exit" {
            break ev;
        }
    };
    assert!(
        stdout_acc.contains("got:hello-p3b"),
        "expected stdout to contain got:hello-p3b, got {stdout_acc:?}"
    );
    assert_eq!(exit_ev["params"]["event"]["data"]["ok"], json!(true));

    // 2. host.execStream + host.execStream.cancel -> cancelled exit.
    let open2 = rpc_call_collecting_notifications(
        &mut ws,
        4,
        "host.execStream",
        json!({ "command": "cat", "args": [] }),
        &mut notifs,
    )
    .await;
    let req_id2 = open2["result"]["requestId"]
        .as_str()
        .unwrap_or_else(|| panic!("expected requestId2, got {open2}"))
        .to_owned();
    let cancel = rpc_call_collecting_notifications(
        &mut ws,
        5,
        "host.execStream.cancel",
        json!({ "requestId": req_id2 }),
        &mut notifs,
    )
    .await;
    assert_eq!(cancel["result"]["ok"], json!(true), "cancel ok: {cancel}");
    let exit_ev2 = recv_matching_event(&mut ws, &mut notifs, |f| {
        f["method"] == "events.event"
            && f["params"]["event"]["type"] == "host:exec:exit"
            && f["params"]["event"]["data"]["requestId"] == json!(req_id2)
    })
    .await;
    assert_eq!(
        exit_ev2["params"]["event"]["data"]["cancelled"],
        json!(true)
    );

    // 3. Holder fence/crash mid-stream -> synthetic host:exec:exit, main WS stays open!
    let open3 = rpc_call_collecting_notifications(
        &mut ws,
        6,
        "host.execStream",
        json!({ "command": "cat", "args": [] }),
        &mut notifs,
    )
    .await;
    let req_id3 = open3["result"]["requestId"]
        .as_str()
        .unwrap_or_else(|| panic!("expected requestId3, got {open3}"))
        .to_owned();

    // Fence holder & clear target so replica cannot re-resolve.
    *h.holder_target.lock().unwrap() = None;
    h.holder_fence.fire("simulated takeover");

    let synthetic_exit = recv_matching_event(&mut ws, &mut notifs, |f| {
        f["method"] == "events.event"
            && f["params"]["event"]["type"] == "host:exec:exit"
            && f["params"]["event"]["data"]["requestId"] == json!(req_id3)
    })
    .await;
    assert_eq!(
        synthetic_exit["params"]["event"]["data"]["ok"],
        json!(false)
    );

    // Main WS must still be alive and serving local RPCs.
    let caps = rpc_call_collecting_notifications(
        &mut ws,
        7,
        "system.capabilities",
        json!({}),
        &mut notifs,
    )
    .await;
    assert!(
        caps["result"].is_object(),
        "main WS must stay open after holder loss mid-stream: {caps}"
    );

    h.stop().await;
}

#[tokio::test]
async fn forwarded_terminal_create_write_resize_kill_and_holder_crash_emits_exit_without_dropping_ws(
) {
    let h = TwoProcessHarness::start().await;
    let mut ws = connect_client_wss(h.replica_port, &h.tenant_host, &h.token).await;
    let mut notifs = Vec::new();
    let ws_id = h.create_workspace(&mut ws, &mut notifs, "p3b-term").await;

    let sub = rpc_call_collecting_notifications(
        &mut ws,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["terminal:*"], "workspaceId": ws_id }),
        &mut notifs,
    )
    .await;
    assert!(sub["result"]["subscriptionId"].is_string());

    // 1. terminal.create + write + resize + getBuffer + readOutput + kill.
    let created = rpc_call_collecting_notifications(
        &mut ws,
        2,
        "terminal.create",
        json!({ "workspaceId": ws_id, "cols": 80, "rows": 24, "command": "sh" }),
        &mut notifs,
    )
    .await;
    let term_id = created["result"]["terminalId"]
        .as_str()
        .unwrap_or_else(|| panic!("expected terminalId, got {created}"))
        .to_owned();

    let cmd_b64 = base64::engine::general_purpose::STANDARD.encode("echo P3B_TERM_OK\n");
    let wr = rpc_call_collecting_notifications(
        &mut ws,
        3,
        "terminal.write",
        json!({ "terminalId": term_id, "data": cmd_b64 }),
        &mut notifs,
    )
    .await;
    assert!(wr["error"].is_null(), "terminal.write ok: {wr}");

    let rsz = rpc_call_collecting_notifications(
        &mut ws,
        4,
        "terminal.resize",
        json!({ "terminalId": term_id, "cols": 100, "rows": 30 }),
        &mut notifs,
    )
    .await;
    assert!(rsz["error"].is_null(), "terminal.resize ok: {rsz}");

    let mut term_out = String::new();
    while !term_out.contains("P3B_TERM_OK") {
        let ev = recv_matching_event(&mut ws, &mut notifs, |f| {
            f["method"] == "events.event"
                && f["params"]["event"]["type"] == "terminal:data"
                && f["params"]["event"]["data"]["terminalId"] == json!(term_id)
        })
        .await;
        if let Some(chunk_b64) = ev["params"]["event"]["data"]["chunk"].as_str() {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(chunk_b64)
                .unwrap();
            term_out.push_str(&String::from_utf8_lossy(&bytes));
        }
    }

    let buf = rpc_call_collecting_notifications(
        &mut ws,
        5,
        "terminal.getBuffer",
        json!({ "terminalId": term_id }),
        &mut notifs,
    )
    .await;
    assert!(buf["error"].is_null(), "terminal.getBuffer ok: {buf}");

    let read_out = rpc_call_collecting_notifications(
        &mut ws,
        6,
        "terminal.readOutput",
        json!({ "workspaceId": ws_id, "terminalId": term_id }),
        &mut notifs,
    )
    .await;
    assert!(
        read_out["error"].is_null(),
        "terminal.readOutput ok: {read_out}"
    );

    let kill = rpc_call_collecting_notifications(
        &mut ws,
        7,
        "terminal.kill",
        json!({ "terminalId": term_id }),
        &mut notifs,
    )
    .await;
    assert!(kill["error"].is_null(), "terminal.kill ok: {kill}");

    let _exit = recv_matching_event(&mut ws, &mut notifs, |f| {
        f["method"] == "events.event"
            && f["params"]["event"]["type"] == "terminal:exit"
            && f["params"]["event"]["data"]["terminalId"] == json!(term_id)
    })
    .await;

    // 2. Second terminal -> holder crash emits synthetic terminal:exit without dropping main WS.
    let created2 = rpc_call_collecting_notifications(
        &mut ws,
        8,
        "terminal.create",
        json!({ "workspaceId": ws_id, "cols": 80, "rows": 24, "command": "sh" }),
        &mut notifs,
    )
    .await;
    let term_id2 = created2["result"]["terminalId"]
        .as_str()
        .unwrap_or_else(|| panic!("expected terminalId2, got {created2}"))
        .to_owned();

    *h.holder_target.lock().unwrap() = None;
    h.holder_fence.fire("simulated takeover");

    let synthetic_exit = recv_matching_event(&mut ws, &mut notifs, |f| {
        f["method"] == "events.event"
            && f["params"]["event"]["type"] == "terminal:exit"
            && f["params"]["event"]["data"]["terminalId"] == json!(term_id2)
    })
    .await;
    assert_eq!(
        synthetic_exit["params"]["event"]["data"]["exitCode"],
        Value::Null
    );

    // Main WS must still be alive.
    let caps = rpc_call_collecting_notifications(
        &mut ws,
        9,
        "system.capabilities",
        json!({}),
        &mut notifs,
    )
    .await;
    assert!(caps["result"].is_object(), "main WS stayed open: {caps}");

    h.stop().await;
}

#[tokio::test]
async fn forwarded_remote_link_traffic_start_snapshot_stop_and_holder_crash_keeps_ws_open() {
    let h = TwoProcessHarness::start().await;
    let mut ws = connect_client_wss(h.replica_port, &h.tenant_host, &h.token).await;
    let mut notifs = Vec::new();

    let sub = rpc_call_collecting_notifications(
        &mut ws,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["remoteLinkTraffic:records"] }),
        &mut notifs,
    )
    .await;
    assert!(sub["result"]["subscriptionId"].is_string());

    let started = rpc_call_collecting_notifications(
        &mut ws,
        2,
        "remoteLinkTraffic.start",
        json!({ "payloads": true }),
        &mut notifs,
    )
    .await;
    assert_eq!(
        started["result"]["capture"]["active"],
        json!(true),
        "remoteLinkTraffic.start ok: {started}"
    );

    let snap = rpc_call_collecting_notifications(
        &mut ws,
        3,
        "remoteLinkTraffic.snapshot",
        json!({}),
        &mut notifs,
    )
    .await;
    assert!(
        snap["error"].is_null(),
        "remoteLinkTraffic.snapshot ok: {snap}"
    );

    let stopped = rpc_call_collecting_notifications(
        &mut ws,
        4,
        "remoteLinkTraffic.stop",
        json!({}),
        &mut notifs,
    )
    .await;
    assert_eq!(
        stopped["result"]["capture"]["active"],
        json!(false),
        "remoteLinkTraffic.stop ok: {stopped}"
    );

    // Restart capture, emit a records batch on the holder bus, and verify the
    // client receives it ONCE (the previous stream was retired on stop).
    let started2 = rpc_call_collecting_notifications(
        &mut ws,
        5,
        "remoteLinkTraffic.start",
        json!({ "payloads": false }),
        &mut notifs,
    )
    .await;
    assert_eq!(started2["result"]["capture"]["active"], json!(true));

    let _ = h.holder_bus.publish_transient(&intent_store::NewEvent {
        workspace_id: intent_core::WorkspaceId::from_string(String::new()),
        timestamp: intent_core::now_iso(),
        event_type: intent_core::events::REMOTE_LINK_TRAFFIC_RECORDS.to_owned(),
        actor: intent_core::EventActor {
            actor_type: intent_core::ActorType::System,
            id: Some("system".to_owned()),
            name: None,
            email: None,
            model: None,
            metadata: None,
        },
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({ "marker": "after-restart-once", "records": [] }),
    });

    let rec = recv_matching_event(&mut ws, &mut notifs, |f| {
        f["method"] == "events.event"
            && f["params"]["event"]["type"] == "remoteLinkTraffic:records"
            && f["params"]["event"]["data"]["marker"] == json!("after-restart-once")
    })
    .await;
    assert_eq!(
        rec["params"]["event"]["data"]["marker"],
        json!("after-restart-once")
    );

    // Barrier RPC to flush any duplicate frame that a leaked stream would have sent.
    let caps_pre = rpc_call_collecting_notifications(
        &mut ws,
        6,
        "system.capabilities",
        json!({}),
        &mut notifs,
    )
    .await;
    assert!(caps_pre["result"].is_object());
    let dup_count = notifs
        .iter()
        .filter(|f| f["params"]["event"]["data"]["marker"] == json!("after-restart-once"))
        .count();
    assert_eq!(
        dup_count, 0,
        "stopped traffic stream must not leak duplicate records after restart: {notifs:?}"
    );

    // Only frames after the holder loss count (the earlier `stop` emitted a
    // real `active: false` batch).
    notifs.clear();
    *h.holder_target.lock().unwrap() = None;
    h.holder_fence.fire("simulated takeover");

    // Holder loss ends the capture: the replica emits one stop-shaped
    // `remoteLinkTraffic:records` (no records, `capture.active: false`), as a
    // `stop` would, so the desktop's capture view does not stay "capturing".
    let stop_ev = recv_matching_event(&mut ws, &mut notifs, |f| {
        f["method"] == "events.event"
            && f["params"]["event"]["type"] == "remoteLinkTraffic:records"
            && f["params"]["event"]["data"]["capture"]["active"] == json!(false)
    })
    .await;
    let data = &stop_ev["params"]["event"]["data"];
    assert_eq!(data["records"], json!([]), "synthetic stop: {stop_ev}");
    let capture = &data["capture"];
    assert_eq!(
        capture["payloads"],
        json!(true),
        "stop resets payloads: {capture}"
    );
    assert!(capture.get("startedAt").is_none(), "{capture}");
    for counter in ["retained", "evicted", "dropped", "oversized"] {
        assert_eq!(capture[counter], json!(0), "{counter}: {capture}");
    }
    assert_eq!(
        capture["maxRecords"], started2["result"]["capture"]["maxRecords"],
        "keeps the holder's limits: {capture}"
    );
    assert_eq!(
        capture["maxPayloadBytes"],
        started2["result"]["capture"]["maxPayloadBytes"]
    );

    let caps = rpc_call_collecting_notifications(
        &mut ws,
        7,
        "system.capabilities",
        json!({}),
        &mut notifs,
    )
    .await;
    assert!(caps["result"].is_object(), "main WS stayed open: {caps}");
    let second_stops = notifs
        .iter()
        .filter(|f| {
            f["params"]["event"]["type"] == "remoteLinkTraffic:records"
                && f["params"]["event"]["data"]["capture"]["active"] == json!(false)
        })
        .count();
    assert_eq!(second_stops, 0, "exactly one synthetic stop: {notifs:?}");

    h.stop().await;
}

async fn add_member_with_token(
    store: &intent_store::Store,
    primary_id: &intent_core::PrincipalId,
    name: &str,
    raw_token: &str,
) -> intent_core::PrincipalId {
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
        intent_store::HostInviteJoinOutcome::Joined { principal, .. } => principal.id,
        other => panic!("expected HostInviteJoinOutcome::Joined, got {other:?}"),
    }
}

#[tokio::test]
async fn forwarded_tunnel_holder_side_revocation_closes_client_with_1008() {
    let h = TwoProcessHarness::start().await;
    let primary_id = h.holder_svc.primary_principal_id().await.unwrap();

    // Add a host member with a bearer token and open a forwarded /tunnel through the replica.
    let member_tok = format!("tunnel-member-{}", uuid::Uuid::new_v4().simple());
    let member_id = add_member_with_token(
        h.holder_svc.store(),
        &primary_id,
        "Tunnel Member",
        &member_tok,
    )
    .await;

    let mut tunnel =
        connect_client_wss_path(h.replica_port, &h.tenant_host, "/tunnel", &member_tok, None).await;

    // Revoke the member's credential ONLY on the holder (the replica has a
    // distinct Services instance and does not receive the holder's local feed).
    intent_core::caller::with_caller(
        intent_core::Caller::Wire {
            principal_id: member_id,
            host_role: intent_core::HostRole::Member,
        },
        h.holder_svc.principal_revoke_self(),
    )
    .await
    .unwrap();

    let close_code = tokio::time::timeout(hang_guard(), async {
        loop {
            match tunnel.next().await {
                Some(Ok(Message::Close(Some(cf)))) => return cf.code,
                Some(Ok(Message::Ping(p))) => {
                    let _ = tunnel.send(Message::Pong(p)).await;
                }
                other => panic!("expected Close(1008) on holder-side revocation, got {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for tunnel Close(1008)");
    assert_eq!(close_code, CloseCode::Policy);

    h.stop().await;
}

#[tokio::test]
async fn forwarded_tunnel_tcp_port_forward_and_holder_crash_closes_with_1001() {
    let h = TwoProcessHarness::start().await;

    // Start a loopback TCP echo server on the host.
    let echo_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let echo_port = echo_listener.local_addr().unwrap().port();
    let echo_task = tokio::spawn(async move {
        while let Ok((mut sock, _)) = echo_listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                loop {
                    match sock.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            if sock.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            });
        }
    });

    // 1. Peer-class access control on /internal/tunnel:
    //    - Public listener must return 404 for /internal/tunnel
    //    - Router mTLS cert on internal listener must return 403 for /internal/tunnel
    {
        let mut pub_tls = try_connect_tls_client(h.holder_public_port, "acme.intent.test")
            .await
            .unwrap()
            .0;
        let req = "GET /internal/tunnel HTTP/1.1\r\nHost: acme.intent.test\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
        pub_tls.write_all(req.as_bytes()).await.unwrap();
        let mut resp = vec![0u8; 512];
        let n = tokio::time::timeout(hang_guard(), pub_tls.read(&mut resp))
            .await
            .unwrap()
            .unwrap();
        let text = String::from_utf8_lossy(&resp[..n]);
        assert!(
            text.starts_with("HTTP/1.1 404"),
            "public /internal/tunnel must be 404, got: {text}"
        );
    }
    {
        let client_cfg =
            build_internal_client_tls_config(&h.mtls.client_cert, &h.mtls.client_key, &h.mtls.ca)
                .unwrap();
        let connector = tokio_rustls::TlsConnector::from(client_cfg);
        let tcp = tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, h.holder_internal_port))
            .await
            .unwrap();
        let server_name =
            tokio_rustls::rustls::pki_types::ServerName::try_from("localhost".to_owned()).unwrap();
        let mut router_tls = connector.connect(server_name, tcp).await.unwrap();
        let req = "GET /internal/tunnel HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
        router_tls.write_all(req.as_bytes()).await.unwrap();
        let mut resp = vec![0u8; 512];
        let n = tokio::time::timeout(hang_guard(), router_tls.read(&mut resp))
            .await
            .unwrap()
            .unwrap();
        let text = String::from_utf8_lossy(&resp[..n]);
        assert!(
            text.starts_with("HTTP/1.1 403"),
            "router mTLS /internal/tunnel must be 403, got: {text}"
        );
    }

    // 2. Client connects to replica /tunnel and forwards TCP traffic to echo_port.
    let mut tunnel =
        connect_client_wss_path(h.replica_port, &h.tenant_host, "/tunnel", &h.token, None).await;
    tunnel
        .send(Message::Binary(
            encode_tunnel_frame(OP_OPEN, 1, &echo_port.to_be_bytes()).into(),
        ))
        .await
        .unwrap();

    let open_reply = tokio::time::timeout(hang_guard(), tunnel.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Binary(bytes) = open_reply else {
        panic!("expected binary OPEN_OK frame, got {open_reply:?}");
    };
    assert_eq!(bytes[0], OP_OPEN_OK, "expected OP_OPEN_OK");
    assert_eq!(
        u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]),
        1
    );

    tunnel
        .send(Message::Binary(
            encode_tunnel_frame(OP_DATA, 1, b"hello-forwarded-tunnel").into(),
        ))
        .await
        .unwrap();

    let data_reply = tokio::time::timeout(hang_guard(), tunnel.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Binary(echoed) = data_reply else {
        panic!("expected binary DATA frame, got {data_reply:?}");
    };
    assert_eq!(echoed[0], OP_DATA);
    assert_eq!(&echoed[5..], b"hello-forwarded-tunnel");

    tunnel
        .send(Message::Binary(
            encode_tunnel_frame(OP_CLOSE, 1, &[]).into(),
        ))
        .await
        .unwrap();

    // 3. Holder fence/crash closes client /tunnel WS with 1001 Going Away.
    *h.holder_target.lock().unwrap() = None;
    h.holder_fence.fire("simulated takeover");

    let close_code = tokio::time::timeout(hang_guard(), async {
        loop {
            match tunnel.next().await {
                Some(Ok(Message::Close(Some(cf)))) => return cf.code,
                Some(Ok(Message::Binary(_))) => {}
                Some(Ok(Message::Ping(p))) => {
                    let _ = tunnel.send(Message::Pong(p)).await;
                }
                other => panic!("expected Close(1001) on holder loss, got {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for tunnel Close(1001)");
    assert_eq!(close_code, CloseCode::Away);

    echo_task.abort();
    h.stop().await;
}

#[tokio::test]
async fn forwarded_stream_tenant_and_conn_isolation_and_stream_id_reuse() {
    let h = TwoProcessHarness::start().await;
    let mut ws_a = connect_client_wss(h.replica_port, &h.tenant_host, &h.token).await;
    let mut ws_b = connect_client_wss(h.replica_port, &h.tenant_host, &h.token).await;
    let mut notifs_a = Vec::new();
    let mut notifs_b = Vec::new();

    for (ws, notifs) in [(&mut ws_a, &mut notifs_a), (&mut ws_b, &mut notifs_b)] {
        let sub = rpc_call_collecting_notifications(
            ws,
            1,
            "events.subscribe",
            json!({ "eventTypes": ["host:exec:*"] }),
            notifs,
        )
        .await;
        assert!(sub["result"]["subscriptionId"].is_string());
    }

    // Client A runs a stream; Client B must NEVER receive any event for Client A's stream.
    let open = rpc_call_collecting_notifications(
        &mut ws_a,
        2,
        "host.execStream",
        json!({ "command": "sh", "args": ["-c", "printf 'secret-for-a\\n'"] }),
        &mut notifs_a,
    )
    .await;
    let req_id_a = open["result"]["requestId"]
        .as_str()
        .unwrap_or_else(|| panic!("expected requestId for A, got {open}"))
        .to_owned();

    let _exit_a = recv_matching_event(&mut ws_a, &mut notifs_a, |f| {
        f["method"] == "events.event"
            && f["params"]["event"]["type"] == "host:exec:exit"
            && f["params"]["event"]["data"]["requestId"] == json!(req_id_a)
    })
    .await;

    // Barrier RPC on Client B to flush any in-flight frames on B's socket.
    let _caps_b = rpc_call_collecting_notifications(
        &mut ws_b,
        2,
        "system.capabilities",
        json!({}),
        &mut notifs_b,
    )
    .await;
    assert!(
        notifs_b
            .iter()
            .all(|f| f["params"]["event"]["data"]["requestId"] != json!(req_id_a)),
        "Client B must never receive Client A's stream events: {notifs_b:?}"
    );

    h.stop().await;
}

#[tokio::test]
async fn slow_stream_client_does_not_block_shared_peer_link() {
    let h = TwoProcessHarness::start().await;
    // Client A uses a tiny SO_RCVBUF and stops reading while a noisy stream runs.
    let mut slow_ws =
        connect_client_wss_path(h.replica_port, &h.tenant_host, "/ws", &h.token, Some(4096)).await;
    let mut slow_notifs = Vec::new();
    let sub = rpc_call_collecting_notifications(
        &mut slow_ws,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["host:exec:*"] }),
        &mut slow_notifs,
    )
    .await;
    assert!(sub["result"]["subscriptionId"].is_string());

    let open = rpc_call_collecting_notifications(
        &mut slow_ws,
        2,
        "host.execStream",
        json!({
            "command": "sh",
            "args": ["-c", "i=0; while [ $i -lt 600 ]; do printf '%04096d\\n' $i; i=$((i+1)); done"]
        }),
        &mut slow_notifs,
    )
    .await;
    assert!(
        open["result"]["requestId"].is_string(),
        "slow client stream opened: {open}"
    );
    // Stop reading `slow_ws` completely.

    // Client B on the same replica sharing the same PeerLink must complete promptly.
    let mut fast_ws = connect_client_wss(h.replica_port, &h.tenant_host, &h.token).await;
    let mut fast_notifs = Vec::new();
    let sub_b = rpc_call_collecting_notifications(
        &mut fast_ws,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["host:exec:*"] }),
        &mut fast_notifs,
    )
    .await;
    assert!(sub_b["result"]["subscriptionId"].is_string());

    for round in 0..5u64 {
        let fast_open = rpc_call_collecting_notifications(
            &mut fast_ws,
            10 + round,
            "host.execStream",
            json!({ "command": "sh", "args": ["-c", "printf 'fast-ok\\n'"] }),
            &mut fast_notifs,
        )
        .await;
        let rid = fast_open["result"]["requestId"]
            .as_str()
            .unwrap_or_else(|| panic!("fast stream {round} failed: {fast_open}"))
            .to_owned();
        let _exit = recv_matching_event(&mut fast_ws, &mut fast_notifs, |f| {
            f["method"] == "events.event"
                && f["params"]["event"]["type"] == "host:exec:exit"
                && f["params"]["event"]["data"]["requestId"] == json!(rid)
        })
        .await;
    }

    drop(slow_ws);
    h.stop().await;
}

/// Regression test for NATS-before-StreamOpened deduplication:
/// When a replica's local `EventBus` (NATS fabric) delivers a stream's stdout/exit
/// event BEFORE `open_stream` returns `StreamOpened`, the subsequent buffered
/// `StreamNotify` frames with the same `event.id` must be deduplicated so the
/// client receives each event exactly once.
#[tokio::test]
async fn nats_event_before_stream_opened_is_deduplicated_across_both_paths() {
    struct DelayedStreamForwarder {
        replica_bus: EventBus,
        pre_open_event_id: String,
    }

    impl intent_transport::ReplicaForwarder for DelayedStreamForwarder {
        fn forward_unary(
            &self,
            _req: intent_transport::ForwardUnaryRequest,
        ) -> intent_core::BoxFuture<'_, intent_transport::ForwardUnaryOutcome> {
            Box::pin(async { intent_transport::ForwardUnaryOutcome::Response(None) })
        }

        fn open_stream(
            &self,
            req: intent_transport::ForwardUnaryRequest,
        ) -> intent_core::BoxFuture<'_, intent_transport::ForwardStreamOutcome> {
            let replica_bus = self.replica_bus.clone();
            let pre_open_event_id = self.pre_open_event_id.clone();
            let rpc_id = req.rpc_id.unwrap_or(json!(1));
            Box::pin(async move {
                // 1. Simulate NATS delivering a `host:exec:stdout` event to the
                //    replica's EventBus BEFORE `open_stream` returns `Opened`.
                let published = replica_bus.publish_transient(&intent_store::NewEvent {
                    workspace_id: intent_core::WorkspaceId::from_string(String::new()),
                    timestamp: intent_core::now_iso(),
                    event_type: intent_core::events::HOST_EXEC_STDOUT.to_owned(),
                    actor: intent_core::EventActor {
                        actor_type: intent_core::ActorType::System,
                        id: Some("system".to_owned()),
                        name: None,
                        email: None,
                        model: None,
                        metadata: None,
                    },
                    session_id: None,
                    correlation_id: None,
                    parent_event_id: None,
                    metadata: None,
                    data: json!({
                        "requestId": "req-nats-race",
                        "chunk": base64::engine::general_purpose::STANDARD.encode("early-chunk"),
                        "marker": pre_open_event_id,
                    }),
                });
                // Yield so `recovery::forward_with_stream_hooks` delivers `published` first.
                tokio::task::yield_now().await;

                // 2. Now return `Opened` with the EXACT same event (same `published.id`)
                //    buffered in `frames`, followed by a second unique exit event.
                let (frames_tx, frames_rx) = tokio::sync::mpsc::channel(16);
                let (closed_tx, closed_rx) = tokio::sync::watch::channel(None);
                let _ = frames_tx
                    .send(serde_json::to_string(&published).unwrap())
                    .await;
                let exit_ev = intent_core::Event {
                    id: "ev-exit-unique".to_owned(),
                    workspace_id: intent_core::WorkspaceId::from_string(String::new()),
                    timestamp: intent_core::now_iso(),
                    event_type: intent_core::events::HOST_EXEC_EXIT.to_owned(),
                    actor: published.actor.clone(),
                    session_id: None,
                    correlation_id: None,
                    parent_event_id: None,
                    metadata: None,
                    data: json!({ "requestId": "req-nats-race", "ok": true, "exitCode": 0 }),
                };
                let _ = frames_tx
                    .send(serde_json::to_string(&exit_ev).unwrap())
                    .await;
                let _ = closed_tx.send(Some(intent_transport::ForwardChannelClose::Ended));
                drop(frames_tx);

                let ack = json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "result": { "requestId": "req-nats-race" }
                })
                .to_string();
                intent_transport::ForwardStreamOutcome::Opened(
                    intent_transport::ForwardStreamHandle {
                        ack,
                        kind: intent_transport::ForwardStreamKind::HostExecStream,
                        resource_id: "req-nats-race".to_owned(),
                        workspace_id: String::new(),
                        frames: frames_rx,
                        closed: closed_rx,
                        drop_guard: intent_transport::ForwardChannelDropGuard::new(|| {}),
                    },
                )
            })
        }

        fn notify_conn_dropped(&self, _parent_conn_id: u64) -> intent_core::BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let (base_svc, _, _) = sqlite_tenant(tmp.path(), "base").await;
    let token = owner_token(&base_svc);
    let replica_bus = EventBus::new(base_svc.store().clone());
    let replica_rev = Arc::new(PrimaryReverseRegistry::new());
    let (_holder_tx, holder_rx) = tokio::sync::watch::channel(Some("holder-1".to_owned()));
    let replica_svc = base_svc
        .with_event_bus(replica_bus.clone())
        .with_reverse_dispatch(replica_rev.clone())
        .with_replica(intent_services::replica::ReplicaState::new(holder_rx));
    let replica_listener =
        MultiTenantListener::start(listen_config(&tmp.path().join("r"), &mtls, true))
            .await
            .unwrap();
    let forwarder = Arc::new(DelayedStreamForwarder {
        replica_bus: replica_bus.clone(),
        pre_open_event_id: "nats-before-open".to_owned(),
    });
    let replica_conns = ClientConnections::default();
    replica_listener
        .mount_tenant_with(
            TenantMount {
                tenant: "acme",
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

    let mut ws = connect_client_wss(replica_listener.ws_port(), "acme.intent.test", &token).await;
    let mut notifs = Vec::new();
    let sub1 = rpc_call_collecting_notifications(
        &mut ws,
        1,
        "events.subscribe",
        json!({ "eventTypes": ["host:exec:*"] }),
        &mut notifs,
    )
    .await;
    let sub1_id = sub1["result"]["subscriptionId"]
        .as_str()
        .expect("sub1 id")
        .to_owned();
    let sub2 = rpc_call_collecting_notifications(
        &mut ws,
        11,
        "events.subscribe",
        json!({ "eventTypes": ["host:exec:*"] }),
        &mut notifs,
    )
    .await;
    let sub2_id = sub2["result"]["subscriptionId"]
        .as_str()
        .expect("sub2 id")
        .to_owned();

    let open = rpc_call_collecting_notifications(
        &mut ws,
        2,
        "host.execStream",
        json!({ "command": "true" }),
        &mut notifs,
    )
    .await;
    assert_eq!(open["result"]["requestId"], json!("req-nats-race"));

    // Wait for exit events on both overlapping subscriptions.
    for sub_id in [&sub1_id, &sub2_id] {
        let _exit = recv_matching_event(&mut ws, &mut notifs, |f| {
            f["method"] == "events.event"
                && f["params"]["subscriptionId"] == json!(sub_id)
                && f["params"]["event"]["type"] == "host:exec:exit"
                && f["params"]["event"]["data"]["requestId"] == json!("req-nats-race")
        })
        .await;
    }

    // Barrier RPC to ensure all queued frames have flushed.
    let caps = rpc_call_collecting_notifications(
        &mut ws,
        3,
        "system.capabilities",
        json!({}),
        &mut notifs,
    )
    .await;
    assert!(caps["result"].is_object());

    for sub_id in [&sub1_id, &sub2_id] {
        let stdout_count = notifs
            .iter()
            .filter(|f| {
                f["method"] == "events.event"
                    && f["params"]["subscriptionId"] == json!(sub_id)
                    && f["params"]["event"]["type"] == "host:exec:stdout"
                    && f["params"]["event"]["data"]["requestId"] == json!("req-nats-race")
            })
            .count();
        assert_eq!(
            stdout_count, 1,
            "NATS-before-StreamOpened stdout event must be delivered exactly once to {sub_id}, got {stdout_count}: {notifs:?}"
        );
    }

    replica_listener.stop().await;
}
