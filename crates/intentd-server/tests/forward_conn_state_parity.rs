//! Direct-vs-replica parity test for every method whose handler reads or
//! mutates per-connection state (`intent_transport::forward_conn_state::CONN_STATE_METHODS`).
//!
//! Spins up a real holder + replica `MultiTenantListener` pair connected over
//! mTLS `/internal/forward` (SQLite-backed, no Postgres required) with an
//! in-memory `ClusterReverseBridge` sharing live desktop registrations between
//! the two listeners. Iterates over `CONN_STATE_METHODS` and runs one call per
//! listed method both directly on the holder WSS and through the replica WSS,
//! asserting direct == forwarded parity (or the exact documented divergence for
//! `ForwardTreatment::Unbridged` methods).
//!
//! Adding a new method to `CONN_STATE_METHODS` without adding a parity case
//! here fails this test. Reverting intentd#4560 (`bind_forwarded_hello`) fails
//! the `CarriedHello` cases (`browser.upsertTab`, `browser.listTabs`,
//! `browser.syncTabs`, `browser.removeTab`, `backends.report`, and
//! `agent.queueMessage` browser-sender provenance).

#![cfg(unix)]

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_app::tenant::ClientConnections;
use intent_core::tenant_fence::TenantFence;
use intent_core::{ActorType, AgentId, BoxFuture, ClientId, EventActor, NoteId, WorkspaceId};
use intent_services::{EventBus, Services};
use intent_store::NewEvent;
use intent_transport::forward_conn_state::{ForwardTreatment, CONN_STATE_METHODS};
use intent_transport::{
    ClusterReverseBridge, LocalDesktopEntry, PrimaryReverseRegistry, RemoteDesktopEntry,
    RemoteReverseError, SecretTokenStore, TokenStore as _,
};
use intentd_server::forward::{
    HolderLookupFn, PeerLinkPool, PeerPoolConfig, PeerTarget, ServerForwarder,
};
use intentd_server::listen::{
    InternalMtlsConfig, ListenConfig, MultiTenantListenConfig, MultiTenantListener,
    PublicRouterConfig, TenantMount,
};
use intentd_test_support::mtls::{generate_mtls_bundle, try_connect_tls_client, MtlsBundle};
use serde_json::{json, Value};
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

/// In-memory `ClusterReverseBridge` shared by the holder and replica
/// `PrimaryReverseRegistry` instances so both see each other's live desktops
/// (matching `ClusterReverseRegistry` in multi-process Postgres deployments).
struct InMemoryClusterBridge {
    instance_id: String,
    entries: Arc<Mutex<Vec<RemoteDesktopEntry>>>,
    peer_registry: OnceLock<Weak<PrimaryReverseRegistry>>,
}

impl InMemoryClusterBridge {
    fn pair(holder_id: &str, replica_id: &str) -> (Arc<Self>, Arc<Self>) {
        let entries = Arc::new(Mutex::new(Vec::new()));
        (
            Arc::new(Self {
                instance_id: holder_id.to_owned(),
                entries: Arc::clone(&entries),
                peer_registry: OnceLock::new(),
            }),
            Arc::new(Self {
                instance_id: replica_id.to_owned(),
                entries,
                peer_registry: OnceLock::new(),
            }),
        )
    }

    fn set_peer(&self, peer: &Arc<PrimaryReverseRegistry>) {
        let _ = self.peer_registry.set(Arc::downgrade(peer));
    }
}

impl ClusterReverseBridge for InMemoryClusterBridge {
    fn on_local_bound(&self, entry: LocalDesktopEntry) {
        let mut guard = self.entries.lock().unwrap();
        guard.retain(|e| e.connection_epoch != entry.connection_epoch);
        guard.push(RemoteDesktopEntry {
            instance_id: self.instance_id.clone(),
            client_id: entry.client_id,
            principal_id: entry.principal_id,
            host_role: entry.host_role,
            connection_epoch: entry.connection_epoch,
            hello_seq: entry.hello_seq,
            device_name: entry.device_name,
            capabilities: entry.capabilities,
            connected_at: entry.connected_at,
        });
    }

    fn on_local_removed(&self, connection_epoch: String) {
        let mut guard = self.entries.lock().unwrap();
        guard.retain(|e| e.connection_epoch != connection_epoch);
    }

    fn cached_remote_entries(&self) -> Vec<RemoteDesktopEntry> {
        self.entries
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.instance_id != self.instance_id)
            .cloned()
            .collect()
    }

    fn fetch_remote_entries(&self) -> BoxFuture<'_, Vec<RemoteDesktopEntry>> {
        let entries = self.cached_remote_entries();
        Box::pin(async move { entries })
    }

    fn dispatch_remote<'a>(
        &'a self,
        target: &'a RemoteDesktopEntry,
        method: &'a str,
        params: Value,
        timeout: Duration,
    ) -> BoxFuture<'a, Result<Value, RemoteReverseError>> {
        Box::pin(async move {
            let Some(peer) = self.peer_registry.get().and_then(Weak::upgrade) else {
                return Err(RemoteReverseError::TargetGone);
            };
            peer.dispatch_local_to_epoch(
                &target.connection_epoch,
                &target.client_id,
                &target.principal_id,
                method,
                params,
                timeout,
            )
            .await
        })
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
    let tok = format!("parity-owner-{}", uuid::Uuid::new_v4().simple());
    store.store_token(&tok).expect("save parity owner token");
    tok
}

async fn connect_wss(port: u16, tenant_host: &str, token: &str) -> ClientWs {
    let (tls, _) = try_connect_tls_client(port, tenant_host).await.unwrap();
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

async fn rpc_call(ws: &mut ClientWs, id: u64, method: &str, params: Value) -> Value {
    rpc_call_with_reverse(ws, id, method, params, None).await
}

/// Send one JSON-RPC request and wait for its reply. If `reverse_reply` is
/// `Some(result)`, automatically answer any incoming daemon-initiated reverse
/// request (`id: "rev-..."`) with `result` so direct reverse-RPC methods
/// complete deterministically without waiting for a timeout.
async fn rpc_call_with_reverse(
    ws: &mut ClientWs,
    id: u64,
    method: &str,
    params: Value,
    reverse_reply: Option<Value>,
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
        let msg = tokio::time::timeout(hang_guard(), ws.next())
            .await
            .expect("timed out waiting for RPC reply")
            .expect("ws closed before RPC reply")
            .expect("ws frame error");
        match msg {
            Message::Text(text) => {
                let v: Value = serde_json::from_str(&text).unwrap();
                if v.get("id") == Some(&json!(id)) {
                    return v;
                }
                if let Some(reply) = &reverse_reply {
                    if let Some(rev_id) = v.get("id").and_then(Value::as_str) {
                        if rev_id.starts_with("rev-") {
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": rev_id,
                                "result": reply,
                            })
                            .to_string();
                            ws.send(Message::Text(resp.into())).await.unwrap();
                        }
                    }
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

struct ParityHarness {
    tmp: tempfile::TempDir,
    holder_listener: MultiTenantListener,
    replica_listener: MultiTenantListener,
    holder_svc: Services,
    holder_fence: TenantFence,
    _replica_holder_tx: tokio::sync::watch::Sender<Option<String>>,
    token: String,
    tenant_host: String,
    ws_id: WorkspaceId,
    note_id: NoteId,
    direct_agent_id: AgentId,
    forwarded_agent_id: AgentId,
    demo_app_id: String,
    next_id: u64,
}

impl ParityHarness {
    async fn start() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let mtls = generate_mtls_bundle();
        let tenant_id = "parity";

        let (holder_svc, holder_bus, holder_rev) = sqlite_tenant(tmp.path(), "holder").await;
        let replica_bus = EventBus::new(holder_svc.store().clone());
        let replica_rev = Arc::new(PrimaryReverseRegistry::new());
        let (holder_bridge, replica_bridge) = InMemoryClusterBridge::pair("holder-1", "replica-1");
        holder_bridge.set_peer(&replica_rev);
        replica_bridge.set_peer(&holder_rev);
        holder_rev.set_cluster_bridge(Some(holder_bridge));
        replica_rev.set_cluster_bridge(Some(replica_bridge));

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

        let tenant_host = format!("{tenant_id}.intent.test");

        // Seed a real directory-backed workspace with a tiny Intent App bundle,
        // one note, and two idle agents (one per side for browser-sender checks).
        let ws_dir = tmp.path().join("ws-parity");
        let app_dir = ws_dir.join("demo-app");
        std::fs::create_dir_all(&app_dir).unwrap();
        std::fs::write(
            app_dir.join("intent-app.json"),
            json!({
                "manifestVersion": 1,
                "id": "demo-app",
                "name": "Demo App",
                "version": "1.0.0",
                "entry": "index.html",
                "permissions": {
                    "level": 1
                }
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(app_dir.join("index.html"), "<!doctype html><h1>ok</h1>").unwrap();

        let ws_id = WorkspaceId::new();
        let mut ws = intent_services::test_support::fixtures::workspace(&ws_id);
        ws.repository_path = Some(ws_dir.to_string_lossy().into_owned());
        ws.worktree_path = Some(ws_dir.to_string_lossy().into_owned());
        holder_svc.store().insert_workspace(&ws).await.unwrap();

        let note =
            intent_services::test_support::fixtures::note(&ws_id, "parity-note", "hello parity");
        let note_id = note.id.clone();
        holder_svc.store().insert_note(&note).await.unwrap();

        let direct_agent_id = AgentId::new();
        let forwarded_agent_id = AgentId::new();
        for (aid, name) in [
            (&direct_agent_id, "Direct Agent"),
            (&forwarded_agent_id, "Forwarded Agent"),
        ] {
            let mut session = intent_services::test_support::fixtures::session(aid, &ws_id);
            session.name = name.to_owned();
            session.provider = Some("claude-code".to_owned());
            holder_svc
                .store()
                .insert_agent_session(&session)
                .await
                .unwrap();
        }

        // Install and approve demo-app on the holder for app.session.open / attach.
        let mut setup_ws = connect_wss(holder_listener.ws_port(), &tenant_host, &token).await;
        let installed = rpc_call(
            &mut setup_ws,
            1,
            "app.install",
            json!({ "workspaceId": ws_id, "path": "demo-app" }),
        )
        .await;
        assert!(
            installed.get("error").is_none(),
            "setup app.install failed: {installed}"
        );
        let bundle_hash = installed["result"]["bundleHash"]
            .as_str()
            .or_else(|| installed["result"]["app"]["bundleHash"].as_str())
            .expect("bundleHash in app.install")
            .to_owned();
        let approved = rpc_call(
            &mut setup_ws,
            2,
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
            "setup app.approve failed: {approved}"
        );
        drop(setup_ws);

        Self {
            tmp,
            holder_listener,
            replica_listener,
            holder_svc,
            holder_fence,
            _replica_holder_tx: holder_tx,
            token,
            tenant_host,
            ws_id,
            note_id,
            direct_agent_id,
            forwarded_agent_id,
            demo_app_id: "demo-app".to_owned(),
            next_id: 100,
        }
    }

    fn next_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    async fn connect_direct(&self) -> ClientWs {
        connect_wss(
            self.holder_listener.ws_port(),
            &self.tenant_host,
            &self.token,
        )
        .await
    }

    async fn connect_replica(&self) -> ClientWs {
        connect_wss(
            self.replica_listener.ws_port(),
            &self.tenant_host,
            &self.token,
        )
        .await
    }

    async fn stop(self) {
        self.holder_fence.fire("parity test done");
        self.replica_listener.stop().await;
        self.holder_listener.stop().await;
    }
}

/// Normalize response frames so direct and forwarded replies can be compared
/// structurally (matching success-vs-error, error code/data, and top-level
/// result keys; ignoring per-call IDs/timestamps/connection-specific names).
#[track_caller]
fn assert_outcome_parity(method: &str, direct: &Value, forwarded: &Value) {
    assert_eq!(
        direct.get("error").is_some(),
        forwarded.get("error").is_some(),
        "{method}: direct vs forwarded success/error mismatch:\n  direct:    {direct}\n  forwarded: {forwarded}"
    );
    if let (Some(d_err), Some(f_err)) = (direct.get("error"), forwarded.get("error")) {
        assert_eq!(
            d_err.get("code"),
            f_err.get("code"),
            "{method}: error code mismatch:\n  direct:    {direct}\n  forwarded: {forwarded}"
        );
        assert_eq!(
            d_err.get("data").and_then(|d| d.get("code")),
            f_err.get("data").and_then(|d| d.get("code")),
            "{method}: error data.code mismatch:\n  direct:    {direct}\n  forwarded: {forwarded}"
        );
    } else if let (Some(d_res), Some(f_res)) = (direct.get("result"), forwarded.get("result")) {
        if let (Some(d_obj), Some(f_obj)) = (d_res.as_object(), f_res.as_object()) {
            let d_keys: BTreeSet<&String> = d_obj.keys().collect();
            let f_keys: BTreeSet<&String> = f_obj.keys().collect();
            assert_eq!(
                d_keys, f_keys,
                "{method}: result key set mismatch:\n  direct:    {direct}\n  forwarded: {forwarded}"
            );
        }
    }
}

#[track_caller]
fn assert_ok_both(method: &str, direct: &Value, forwarded: &Value) {
    assert!(
        direct.get("error").is_none(),
        "{method}: direct call unexpectedly failed: {direct}"
    );
    assert!(
        forwarded.get("error").is_none(),
        "{method}: forwarded call unexpectedly failed (direct succeeded): {forwarded}"
    );
    assert_outcome_parity(method, direct, forwarded);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forward_conn_state_parity_all_methods() {
    let mut h = ParityHarness::start().await;
    let mut executed: BTreeSet<&'static str> = BTreeSet::new();
    let mut record = |m: &'static str| {
        assert!(
            executed.insert(m),
            "parity test executed `{m}` more than once"
        );
    };

    let mut direct = h.connect_direct().await;
    let mut replica = h.connect_replica().await;

    // -----------------------------------------------------------------------
    // 0. Pre-hello refusal parity (backends.report, browser.upsertTab, desktop.getState)
    // -----------------------------------------------------------------------
    {
        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "backends.report",
            json!({ "backends": [] }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "backends.report",
            json!({ "backends": [] }),
        )
        .await;
        assert_eq!(d["error"]["data"]["code"], json!("hello-required"));
        assert_outcome_parity("backends.report (pre-hello)", &d, &f);

        let id = h.next_id();
        let tab_params = json!({
            "workspaceId": h.ws_id,
            "tab": { "tabId": "pre-hello-tab", "url": "https://example.com/", "title": "Pre" }
        });
        let d = rpc_call(&mut direct, id, "browser.upsertTab", tab_params.clone()).await;
        let f = rpc_call(&mut replica, id, "browser.upsertTab", tab_params).await;
        assert!(d.get("error").is_some(), "pre-hello upsertTab must fail");
        assert_eq!(d["error"], f["error"], "pre-hello upsertTab parity");

        let id = h.next_id();
        let desk_params = json!({ "workspaceId": h.ws_id, "agentId": h.direct_agent_id });
        let d = rpc_call(&mut direct, id, "desktop.getState", desk_params.clone()).await;
        let f = rpc_call(&mut replica, id, "desktop.getState", desk_params).await;
        assert!(
            d.get("error").is_some(),
            "pre-hello desktop.getState must fail"
        );
        assert_eq!(d["error"], f["error"], "pre-hello desktop.getState parity");
    }

    // -----------------------------------------------------------------------
    // 1. client.hello (Local) — establishes hello, client_id, desktop, presence
    // -----------------------------------------------------------------------
    let direct_client = "desk-parity-direct";
    let replica_client = "desk-parity-replica";
    {
        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "client.hello",
            json!({
                "clientId": direct_client,
                "name": "Direct Laptop",
                "capabilities": { "browserExec": true, "browserNavigation": true, "desktopControl": 1 }
            }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "client.hello",
            json!({
                "clientId": replica_client,
                "name": "Replica Laptop",
                "capabilities": { "browserExec": true, "browserNavigation": true, "desktopControl": 1 }
            }),
        )
        .await;
        assert_ok_both("client.hello", &d, &f);
        assert_eq!(d["result"]["clientId"], json!(direct_client));
        assert_eq!(f["result"]["clientId"], json!(replica_client));
        record("client.hello");
    }

    // -----------------------------------------------------------------------
    // 2. backends.report (CarriedHello)
    // -----------------------------------------------------------------------
    {
        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "backends.report",
            json!({ "backends": [] }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "backends.report",
            json!({ "backends": [] }),
        )
        .await;
        assert_ok_both("backends.report", &d, &f);
        record("backends.report");
    }

    // -----------------------------------------------------------------------
    // 3. browser.* tab registry (CarriedHello)
    // -----------------------------------------------------------------------
    {
        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "browser.upsertTab",
            json!({
                "workspaceId": h.ws_id,
                "tab": { "tabId": "tab-direct-1", "url": "https://example.com/d", "title": "D" }
            }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "browser.upsertTab",
            json!({
                "workspaceId": h.ws_id,
                "tab": { "tabId": "tab-replica-1", "url": "https://example.com/r", "title": "R" }
            }),
        )
        .await;
        assert_ok_both("browser.upsertTab", &d, &f);
        assert_eq!(d["result"]["tab"]["hostClientId"], json!(direct_client));
        assert_eq!(f["result"]["tab"]["hostClientId"], json!(replica_client));
        record("browser.upsertTab");

        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "browser.listTabs",
            json!({ "hosted": true }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "browser.listTabs",
            json!({ "hosted": true }),
        )
        .await;
        assert_ok_both("browser.listTabs", &d, &f);
        let d_tab = d["result"]["tabs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["tabId"] == "tab-direct-1")
            .expect("direct hosted tab listed");
        let f_tab = f["result"]["tabs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["tabId"] == "tab-replica-1")
            .expect("replica hosted tab listed");
        assert_eq!(d_tab["hostConnected"], json!(true));
        assert_eq!(f_tab["hostConnected"], json!(true));
        assert_eq!(d_tab["hostName"], json!("Direct Laptop"));
        assert_eq!(f_tab["hostName"], json!("Replica Laptop"));
        record("browser.listTabs");

        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "browser.syncTabs",
            json!({ "tabs": [{ "tabId": "tab-direct-1", "workspaceId": h.ws_id, "url": "https://example.com/d2" }] }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "browser.syncTabs",
            json!({ "tabs": [{ "tabId": "tab-replica-1", "workspaceId": h.ws_id, "url": "https://example.com/r2" }] }),
        )
        .await;
        assert_ok_both("browser.syncTabs", &d, &f);
        assert_eq!(d["result"], f["result"]);
        record("browser.syncTabs");

        let id = h.next_id();
        let d = rpc_call_with_reverse(
            &mut direct,
            id,
            "browser.closeTab",
            json!({ "tabId": "tab-direct-1", "force": true }),
            Some(json!({ "ok": true })),
        )
        .await;
        let f = rpc_call_with_reverse(
            &mut replica,
            id,
            "browser.closeTab",
            json!({ "tabId": "tab-replica-1", "force": true }),
            Some(json!({ "ok": true })),
        )
        .await;
        assert_ok_both("browser.closeTab", &d, &f);
        assert_eq!(d["result"], f["result"]);
        record("browser.closeTab");

        // Re-upsert to test removeTab cleanly.
        let id = h.next_id();
        let _ = rpc_call(
            &mut direct,
            id,
            "browser.upsertTab",
            json!({
                "workspaceId": h.ws_id,
                "tab": { "tabId": "tab-direct-2", "url": "https://example.com/d", "title": "D2" }
            }),
        )
        .await;
        let _ = rpc_call(
            &mut replica,
            id,
            "browser.upsertTab",
            json!({
                "workspaceId": h.ws_id,
                "tab": { "tabId": "tab-replica-2", "url": "https://example.com/r", "title": "R2" }
            }),
        )
        .await;
        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "browser.removeTab",
            json!({ "tabId": "tab-direct-2" }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "browser.removeTab",
            json!({ "tabId": "tab-replica-2" }),
        )
        .await;
        assert_ok_both("browser.removeTab", &d, &f);
        assert_eq!(d["result"], f["result"]);
        record("browser.removeTab");

        let id = h.next_id();
        let nav_params = json!({ "tabId": "tab-does-not-exist", "url": "https://example.com/" });
        let d = rpc_call(&mut direct, id, "browser.navigateTab", nav_params.clone()).await;
        let f = rpc_call(&mut replica, id, "browser.navigateTab", nav_params).await;
        assert_outcome_parity("browser.navigateTab", &d, &f);
        record("browser.navigateTab");
    }

    // -----------------------------------------------------------------------
    // 4. browser_message_ingress methods (CarriedHello)
    // -----------------------------------------------------------------------
    {
        // agent.queueMessage persists browser_sender provenance in the store.
        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "agent.queueMessage",
            json!({
                "workspaceId": h.ws_id,
                "agentId": h.direct_agent_id,
                "content": "queued direct parity"
            }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "agent.queueMessage",
            json!({
                "workspaceId": h.ws_id,
                "agentId": h.forwarded_agent_id,
                "content": "queued replica parity"
            }),
        )
        .await;
        assert_ok_both("agent.queueMessage", &d, &f);
        assert_eq!(
            h.holder_svc
                .store()
                .latest_browser_sender(&h.direct_agent_id)
                .await
                .unwrap(),
            Some(ClientId::from_string(direct_client)),
            "direct agent.queueMessage must record direct client's browser sender"
        );
        assert_eq!(
            h.holder_svc
                .store()
                .latest_browser_sender(&h.forwarded_agent_id)
                .await
                .unwrap(),
            Some(ClientId::from_string(replica_client)),
            "forwarded agent.queueMessage must record replica client's browser sender (intentd#4560)"
        );
        record("agent.queueMessage");

        for (method, params) in [
            (
                "agent.sendMessage",
                json!({ "workspaceId": h.ws_id, "agentId": "missing-agent", "content": "hi" }),
            ),
            (
                "agent.sendToTask",
                json!({ "workspaceId": h.ws_id, "taskNoteId": "missing-task", "message": "hi" }),
            ),
            (
                "agent.editAndRegenerate",
                json!({ "workspaceId": h.ws_id, "agentId": "missing-agent", "messageId": "m1", "content": "hi" }),
            ),
            (
                "agent.compact",
                json!({
                    "workspaceId": h.ws_id,
                    "agentId": "missing-agent",
                    "thenMessage": { "content": "continue" }
                }),
            ),
            (
                "workspace.create",
                json!({
                    "title": "Parity Created Direct",
                    "repositoryPath": h.tmp.path().join("nonexistent-repo").to_string_lossy(),
                    "initialAgent": { "name": "Init", "provider": "claude-code" }
                }),
            ),
        ] {
            let id = h.next_id();
            let d = rpc_call(&mut direct, id, method, params.clone()).await;
            let f = rpc_call(&mut replica, id, method, params).await;
            assert_outcome_parity(method, &d, &f);
            record(method);
        }
    }

    // -----------------------------------------------------------------------
    // 5. desktop.* (CarriedDesktop)
    // -----------------------------------------------------------------------
    {
        let direct_prepare = json!({
            "platform": "macos",
            "computerId": direct_client,
            "computerName": "Direct Laptop",
        });
        let replica_prepare = json!({
            "platform": "macos",
            "computerId": replica_client,
            "computerName": "Replica Laptop",
        });

        let id = h.next_id();
        let d = rpc_call_with_reverse(
            &mut direct,
            id,
            "desktop.getState",
            json!({ "workspaceId": h.ws_id, "agentId": h.direct_agent_id }),
            Some(direct_prepare.clone()),
        )
        .await;
        let f = rpc_call_with_reverse(
            &mut replica,
            id,
            "desktop.getState",
            json!({ "workspaceId": h.ws_id, "agentId": h.forwarded_agent_id }),
            Some(replica_prepare.clone()),
        )
        .await;
        assert_ok_both("desktop.getState", &d, &f);
        assert_eq!(
            d["result"]["permission"]["computerId"],
            json!(direct_client)
        );
        assert_eq!(
            f["result"]["permission"]["computerId"],
            json!(replica_client)
        );
        record("desktop.getState");

        let id = h.next_id();
        let d = rpc_call_with_reverse(
            &mut direct,
            id,
            "desktop.setPermission",
            json!({
                "workspaceId": h.ws_id,
                "agentId": h.direct_agent_id,
                "computerId": direct_client,
                "allowed": true
            }),
            Some(direct_prepare),
        )
        .await;
        let f = rpc_call_with_reverse(
            &mut replica,
            id,
            "desktop.setPermission",
            json!({
                "workspaceId": h.ws_id,
                "agentId": h.forwarded_agent_id,
                "computerId": replica_client,
                "allowed": true
            }),
            Some(replica_prepare),
        )
        .await;
        assert_ok_both("desktop.setPermission", &d, &f);
        assert_eq!(d["result"]["permission"]["allowed"], json!(true));
        assert_eq!(f["result"]["permission"]["allowed"], json!(true));
        record("desktop.setPermission");

        for (method, params) in [
            (
                "desktop.respondPermission",
                json!({ "workspaceId": h.ws_id, "requestId": "req-none", "decision": "deny" }),
            ),
            (
                "desktop.revoke",
                json!({ "workspaceId": h.ws_id, "sessionId": "sess-none" }),
            ),
            (
                "desktop.pushFrame",
                json!({ "workspaceId": h.ws_id, "sessionId": "sess-none", "frame": {} }),
            ),
        ] {
            let id = h.next_id();
            let d = rpc_call(&mut direct, id, method, params.clone()).await;
            let f = rpc_call(&mut replica, id, method, params).await;
            assert_ne!(
                f["error"]["message"],
                json!("Desktop client.hello is required"),
                "{method}: forwarded call lost DesktopConnection"
            );
            assert_outcome_parity(method, &d, &f);
            record(method);
        }

        // Event queries & event search filter `desktop:*` rows by
        // `desktop::current_connection()`. `desktop.setPermission` above
        // already persisted one connection-scoped `desktop:permission_changed`
        // event per connection; verify `event.query` isolates each epoch, then
        // seed one `ActorType::Agent` `desktop:parity_probe` event per epoch so
        // `event.agentActivity`, `event.workspaceSummary`, and `search.events`
        // each prove `ForwardEnvelope.desktop` filtering directly.
        let id = h.next_id();
        let eq_params = json!({
            "workspaceId": h.ws_id,
            "eventType": "desktop:permission-changed"
        });
        let d_eq = rpc_call(&mut direct, id, "event.query", eq_params.clone()).await;
        let f_eq = rpc_call(&mut replica, id, "event.query", eq_params).await;
        assert_ok_both("event.query", &d_eq, &f_eq);
        let d_rows = d_eq["result"].as_array().expect("direct event.query array");
        let f_rows = f_eq["result"]
            .as_array()
            .expect("replica event.query array");
        assert_eq!(
            d_rows.len(),
            1,
            "direct event.query must see only its own desktop:permission_changed row: {d_eq}"
        );
        assert_eq!(
            f_rows.len(),
            1,
            "replica event.query must see only its own desktop:permission_changed row: {f_eq}"
        );
        assert_eq!(
            d_rows[0]["data"]["permission"]["computerId"],
            json!(direct_client)
        );
        assert_eq!(
            f_rows[0]["data"]["permission"]["computerId"],
            json!(replica_client)
        );
        let direct_epoch = d_rows[0]["metadata"]["desktopConnectionEpoch"]
            .as_str()
            .expect("direct desktopConnectionEpoch")
            .to_owned();
        let replica_epoch = f_rows[0]["metadata"]["desktopConnectionEpoch"]
            .as_str()
            .expect("replica desktopConnectionEpoch")
            .to_owned();
        assert_ne!(
            direct_epoch, replica_epoch,
            "direct and replica connections must have distinct desktopConnectionEpoch values"
        );
        let desktop_principal = d_rows[0]["metadata"]["desktopPrincipalId"]
            .as_str()
            .expect("desktopPrincipalId")
            .to_owned();
        record("event.query");

        let probe_direct_agent = "parity-desktop-direct-agent";
        let probe_replica_agent = "parity-desktop-replica-agent";
        let mut probe_ids = Vec::new();
        for (agent_id, epoch, side) in [
            (probe_direct_agent, &direct_epoch, "direct"),
            (probe_replica_agent, &replica_epoch, "replica"),
        ] {
            let ev = h
                .holder_svc
                .store()
                .insert_event(&NewEvent {
                    workspace_id: h.ws_id.clone(),
                    timestamp: intent_core::now_iso(),
                    event_type: "desktop:parity_probe".to_owned(),
                    actor: EventActor {
                        actor_type: ActorType::Agent,
                        id: Some(agent_id.to_owned()),
                        name: Some(format!("Parity {side}")),
                        ..Default::default()
                    },
                    session_id: None,
                    correlation_id: None,
                    parent_event_id: None,
                    metadata: Some(json!({
                        "desktopPrincipalId": desktop_principal,
                        "desktopConnectionEpoch": epoch,
                    })),
                    data: json!({
                        "probe": "parity-desktop-scope",
                        "side": side,
                    }),
                })
                .await
                .unwrap();
            probe_ids.push(ev.id);
        }
        let direct_probe_id = &probe_ids[0];
        let replica_probe_id = &probe_ids[1];

        let id = h.next_id();
        let act_params = json!({ "workspaceId": h.ws_id, "minutesAgo": 30 });
        let d_act = rpc_call(&mut direct, id, "event.agentActivity", act_params.clone()).await;
        let f_act = rpc_call(&mut replica, id, "event.agentActivity", act_params).await;
        assert_ok_both("event.agentActivity", &d_act, &f_act);
        let d_agents: BTreeSet<&str> = d_act["result"]
            .as_array()
            .expect("direct event.agentActivity array")
            .iter()
            .filter_map(|a| a["agentId"].as_str())
            .collect();
        let f_agents: BTreeSet<&str> = f_act["result"]
            .as_array()
            .expect("replica event.agentActivity array")
            .iter()
            .filter_map(|a| a["agentId"].as_str())
            .collect();
        assert!(
            d_agents.contains(probe_direct_agent) && !d_agents.contains(probe_replica_agent),
            "direct event.agentActivity must include direct epoch's desktop event and exclude replica's: {d_act}"
        );
        assert!(
            f_agents.contains(probe_replica_agent) && !f_agents.contains(probe_direct_agent),
            "replica event.agentActivity must include replica epoch's desktop event and exclude direct's: {f_act}"
        );
        record("event.agentActivity");

        let id = h.next_id();
        let sum_params = json!({ "workspaceId": h.ws_id, "minutesAgo": 60 });
        let d_sum = rpc_call(
            &mut direct,
            id,
            "event.workspaceSummary",
            sum_params.clone(),
        )
        .await;
        let f_sum = rpc_call(&mut replica, id, "event.workspaceSummary", sum_params).await;
        assert_ok_both("event.workspaceSummary", &d_sum, &f_sum);
        let d_sum_agents: BTreeSet<&str> = d_sum["result"]["activeAgents"]
            .as_array()
            .expect("direct activeAgents")
            .iter()
            .filter_map(|a| a["agentId"].as_str())
            .collect();
        let f_sum_agents: BTreeSet<&str> = f_sum["result"]["activeAgents"]
            .as_array()
            .expect("replica activeAgents")
            .iter()
            .filter_map(|a| a["agentId"].as_str())
            .collect();
        assert!(
            d_sum_agents.contains(probe_direct_agent)
                && !d_sum_agents.contains(probe_replica_agent),
            "direct event.workspaceSummary must include direct epoch's desktop event and exclude replica's: {d_sum}"
        );
        assert!(
            f_sum_agents.contains(probe_replica_agent)
                && !f_sum_agents.contains(probe_direct_agent),
            "replica event.workspaceSummary must include replica epoch's desktop event and exclude direct's: {f_sum}"
        );
        record("event.workspaceSummary");

        let id = h.next_id();
        let search_params = json!({ "workspaceId": h.ws_id, "query": "parity-desktop-scope" });
        let d_srch = rpc_call(&mut direct, id, "search.events", search_params.clone()).await;
        let f_srch = rpc_call(&mut replica, id, "search.events", search_params).await;
        assert_ok_both("search.events", &d_srch, &f_srch);
        let d_matches = d_srch["result"]["matches"]
            .as_array()
            .expect("direct search.events matches");
        let f_matches = f_srch["result"]["matches"]
            .as_array()
            .expect("replica search.events matches");
        assert_eq!(
            d_matches.len(),
            1,
            "direct search.events must return only direct epoch's desktop event: {d_srch}"
        );
        assert_eq!(
            f_matches.len(),
            1,
            "replica search.events must return only replica epoch's desktop event: {f_srch}"
        );
        assert_eq!(d_matches[0]["eventId"], json!(direct_probe_id));
        assert_eq!(f_matches[0]["eventId"], json!(replica_probe_id));
        record("search.events");
    }

    // -----------------------------------------------------------------------
    // 6. drafts.* (Local)
    // -----------------------------------------------------------------------
    {
        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "drafts.set",
            json!({ "workspaceId": h.ws_id, "agentId": h.direct_agent_id, "text": "hello draft" }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "drafts.set",
            json!({ "workspaceId": h.ws_id, "agentId": h.forwarded_agent_id, "text": "hello draft" }),
        )
        .await;
        assert_ok_both("drafts.set", &d, &f);
        record("drafts.set");

        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "drafts.get",
            json!({ "workspaceId": h.ws_id, "agentId": h.direct_agent_id }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "drafts.get",
            json!({ "workspaceId": h.ws_id, "agentId": h.forwarded_agent_id }),
        )
        .await;
        assert_ok_both("drafts.get", &d, &f);
        assert_eq!(d["result"]["text"], json!("hello draft"));
        assert_eq!(f["result"]["text"], json!("hello draft"));
        record("drafts.get");

        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "drafts.clear",
            json!({ "workspaceId": h.ws_id, "agentId": h.direct_agent_id }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "drafts.clear",
            json!({ "workspaceId": h.ws_id, "agentId": h.forwarded_agent_id }),
        )
        .await;
        assert_ok_both("drafts.clear", &d, &f);
        record("drafts.clear");
    }

    // -----------------------------------------------------------------------
    // 7. app.session.open (TrackedSessions) & app.session.attach (DedicatedAppSession)
    // -----------------------------------------------------------------------
    {
        // At most one live session per appId: open + attach + verify direct
        // first, then open + attach + verify through the replica.
        let id = h.next_id();
        let d_open = rpc_call(
            &mut direct,
            id,
            "app.session.open",
            json!({ "appId": h.demo_app_id }),
        )
        .await;
        assert!(
            d_open.get("error").is_none(),
            "direct app.session.open failed: {d_open}"
        );
        let d_tok = d_open["result"]["token"]
            .as_str()
            .expect("direct app token")
            .to_owned();
        let mut d_app = h.connect_direct().await;
        let d_att = rpc_call(
            &mut d_app,
            1,
            "app.session.attach",
            json!({ "token": d_tok }),
        )
        .await;
        let d_st = rpc_call(&mut d_app, 2, "app.storage.list", json!({})).await;
        drop(d_app);

        let f_open = rpc_call(
            &mut replica,
            id,
            "app.session.open",
            json!({ "appId": h.demo_app_id }),
        )
        .await;
        assert_ok_both("app.session.open", &d_open, &f_open);
        let f_tok = f_open["result"]["token"]
            .as_str()
            .expect("replica app token")
            .to_owned();
        record("app.session.open");

        let mut f_app = h.connect_replica().await;
        let f_att = rpc_call(
            &mut f_app,
            1,
            "app.session.attach",
            json!({ "token": f_tok }),
        )
        .await;
        let f_st = rpc_call(&mut f_app, 2, "app.storage.list", json!({})).await;
        drop(f_app);

        assert_ok_both("app.session.attach", &d_att, &f_att);
        assert_ok_both("app.session.attach -> app.storage.list", &d_st, &f_st);

        // Verify attach-not-first parity on fresh sockets.
        let mut d_bad = h.connect_direct().await;
        let mut f_bad = h.connect_replica().await;
        let _ = rpc_call(&mut d_bad, 1, "system.status", json!({})).await;
        let _ = rpc_call(&mut f_bad, 1, "system.status", json!({})).await;
        let d_nf = rpc_call(&mut d_bad, 2, "app.session.attach", json!({ "token": "x" })).await;
        let f_nf = rpc_call(&mut f_bad, 2, "app.session.attach", json!({ "token": "x" })).await;
        assert_eq!(d_nf["error"]["data"]["code"], json!("attach-not-first"));
        assert_outcome_parity("app.session.attach (not-first)", &d_nf, &f_nf);
        assert_eq!(wait_close_code(&mut d_bad).await, CloseCode::Policy);
        assert_eq!(wait_close_code(&mut f_bad).await, CloseCode::Policy);
        record("app.session.attach");
    }

    // -----------------------------------------------------------------------
    // 8. Presence + Subscriptions & Channels (Local + DedicatedChannel)
    // -----------------------------------------------------------------------
    {
        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "presence.update",
            json!({ "focus": [{ "workspaceId": h.ws_id }] }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "presence.update",
            json!({ "focus": [{ "workspaceId": h.ws_id }] }),
        )
        .await;
        assert_ok_both("presence.update", &d, &f);
        record("presence.update");

        // events.subscribe (with lossRecovery: 1) -> events.fence -> events.unsubscribe
        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "events.subscribe",
            json!({ "eventTypes": ["workspace:updated"], "lossRecovery": 1 }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "events.subscribe",
            json!({ "eventTypes": ["workspace:updated"], "lossRecovery": 1 }),
        )
        .await;
        assert_ok_both("events.subscribe", &d, &f);
        let d_ev_sub = d["result"]["subscriptionId"].as_str().unwrap().to_owned();
        let f_ev_sub = f["result"]["subscriptionId"].as_str().unwrap().to_owned();
        record("events.subscribe");

        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "events.fence",
            json!({ "subscriptionIds": [d_ev_sub] }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "events.fence",
            json!({ "subscriptionIds": [f_ev_sub] }),
        )
        .await;
        assert_ok_both("events.fence", &d, &f);
        record("events.fence");

        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "events.unsubscribe",
            json!({ "subscriptionId": d_ev_sub }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "events.unsubscribe",
            json!({ "subscriptionId": f_ev_sub }),
        )
        .await;
        assert_ok_both("events.unsubscribe", &d, &f);
        assert_eq!(d["result"], f["result"]);
        record("events.unsubscribe");

        // note.presence.subscribe -> note.presence.update -> note.presence.unsubscribe
        let id = h.next_id();
        let np_params = json!({ "workspaceId": h.ws_id, "noteId": h.note_id });
        let d = rpc_call(
            &mut direct,
            id,
            "note.presence.subscribe",
            np_params.clone(),
        )
        .await;
        let f = rpc_call(&mut replica, id, "note.presence.subscribe", np_params).await;
        assert_ok_both("note.presence.subscribe", &d, &f);
        let d_np_sub = d["result"]["subscriptionId"].as_str().unwrap().to_owned();
        let f_np_sub = f["result"]["subscriptionId"].as_str().unwrap().to_owned();
        record("note.presence.subscribe");

        let id = h.next_id();
        let upd_params = json!({
            "workspaceId": h.ws_id,
            "noteId": h.note_id,
            "rev": 1,
            "anchor": 0,
            "head": 0
        });
        let d = rpc_call(&mut direct, id, "note.presence.update", upd_params.clone()).await;
        let f = rpc_call(&mut replica, id, "note.presence.update", upd_params).await;
        assert_ok_both("note.presence.update", &d, &f);
        record("note.presence.update");

        let id = h.next_id();
        let d = rpc_call(
            &mut direct,
            id,
            "note.presence.unsubscribe",
            json!({ "subscriptionId": d_np_sub }),
        )
        .await;
        let f = rpc_call(
            &mut replica,
            id,
            "note.presence.unsubscribe",
            json!({ "subscriptionId": f_np_sub }),
        )
        .await;
        assert_ok_both("note.presence.unsubscribe", &d, &f);
        record("note.presence.unsubscribe");

        let id = h.next_id();
        let me = rpc_call(&mut direct, id, "principal.me", json!({})).await;
        let owner_principal_id = me["result"]["id"]
            .as_str()
            .expect("principal.me id")
            .to_owned();

        // All remaining subscribe / unsubscribe channel pairs.
        let channel_pairs: &[(&'static str, &'static str, Value)] = &[
            (
                "agent.subscribe",
                "agent.unsubscribe",
                json!({ "workspaceId": h.ws_id }),
            ),
            (
                "chat.subscribe",
                "chat.unsubscribe",
                json!({ "workspaceId": h.ws_id, "agentId": h.direct_agent_id }),
            ),
            (
                "comment.subscribe",
                "comment.unsubscribe",
                json!({ "workspaceId": h.ws_id, "noteId": h.note_id }),
            ),
            (
                "note.subscribe",
                "note.unsubscribe",
                json!({ "workspaceId": h.ws_id }),
            ),
            (
                "presence.focus.subscribe",
                "presence.focus.unsubscribe",
                json!({ "workspaceId": h.ws_id, "principalId": owner_principal_id }),
            ),
            (
                "task.subscribe",
                "task.unsubscribe",
                json!({ "workspaceId": h.ws_id }),
            ),
            ("workspace.subscribe", "workspace.unsubscribe", json!({})),
        ];
        for (sub_method, unsub_method, params) in channel_pairs {
            let id = h.next_id();
            let d = rpc_call(&mut direct, id, sub_method, params.clone()).await;
            let f = rpc_call(&mut replica, id, sub_method, params.clone()).await;
            assert_ok_both(sub_method, &d, &f);
            let d_sid = d["result"]["subscriptionId"].as_str().unwrap().to_owned();
            let f_sid = f["result"]["subscriptionId"].as_str().unwrap().to_owned();
            record(sub_method);

            let id = h.next_id();
            let d_u = rpc_call(
                &mut direct,
                id,
                unsub_method,
                json!({ "subscriptionId": d_sid }),
            )
            .await;
            let f_u = rpc_call(
                &mut replica,
                id,
                unsub_method,
                json!({ "subscriptionId": f_sid }),
            )
            .await;
            assert_ok_both(unsub_method, &d_u, &f_u);
            assert_eq!(d_u["result"], f_u["result"]);
            record(unsub_method);
        }

        // agent.workers.subscribe (DedicatedChannel; unsubscribed via events.unsubscribe)
        let id = h.next_id();
        let w_params = json!({ "workspaceId": h.ws_id, "agentId": h.direct_agent_id });
        let d = rpc_call(&mut direct, id, "agent.workers.subscribe", w_params.clone()).await;
        let f = rpc_call(&mut replica, id, "agent.workers.subscribe", w_params).await;
        assert_ok_both("agent.workers.subscribe", &d, &f);
        let d_wid = d["result"]["subscriptionId"].as_str().unwrap().to_owned();
        let f_wid = f["result"]["subscriptionId"].as_str().unwrap().to_owned();
        let id = h.next_id();
        let _ = rpc_call(
            &mut direct,
            id,
            "events.unsubscribe",
            json!({ "subscriptionId": d_wid }),
        )
        .await;
        let _ = rpc_call(
            &mut replica,
            id,
            "events.unsubscribe",
            json!({ "subscriptionId": f_wid }),
        )
        .await;
        record("agent.workers.subscribe");
    }

    // -----------------------------------------------------------------------
    // 9. Streams (DedicatedStream)
    // -----------------------------------------------------------------------
    {
        let id = h.next_id();
        let exec_params = json!({
            "workspaceId": h.ws_id,
            "command": "echo",
            "args": ["parity"]
        });
        let d = rpc_call(&mut direct, id, "host.execStream", exec_params.clone()).await;
        let f = rpc_call(&mut replica, id, "host.execStream", exec_params).await;
        assert_ok_both("host.execStream", &d, &f);
        record("host.execStream");

        let id = h.next_id();
        let term_params = json!({ "workspaceId": h.ws_id });
        let d = rpc_call(&mut direct, id, "terminal.create", term_params.clone()).await;
        let f = rpc_call(&mut replica, id, "terminal.create", term_params).await;
        assert_ok_both("terminal.create", &d, &f);
        let d_tid = d["result"]["terminalId"].as_str().unwrap().to_owned();
        let f_tid = f["result"]["terminalId"].as_str().unwrap().to_owned();
        let id = h.next_id();
        let _ = rpc_call(
            &mut direct,
            id,
            "terminal.kill",
            json!({ "terminalId": d_tid }),
        )
        .await;
        let _ = rpc_call(
            &mut replica,
            id,
            "terminal.kill",
            json!({ "terminalId": f_tid }),
        )
        .await;
        record("terminal.create");

        let id = h.next_id();
        let d = rpc_call(&mut direct, id, "remoteLinkTraffic.start", json!({})).await;
        let f = rpc_call(&mut replica, id, "remoteLinkTraffic.start", json!({})).await;
        assert_ok_both("remoteLinkTraffic.start", &d, &f);
        assert_eq!(d["result"]["capture"]["active"], json!(true));
        assert_eq!(f["result"]["capture"]["active"], json!(true));
        record("remoteLinkTraffic.start");

        let id = h.next_id();
        let d = rpc_call(&mut direct, id, "remoteLinkTraffic.stop", json!({})).await;
        let f = rpc_call(&mut replica, id, "remoteLinkTraffic.stop", json!({})).await;
        assert_ok_both("remoteLinkTraffic.stop", &d, &f);
        assert_eq!(d["result"]["capture"]["active"], json!(false));
        assert_eq!(f["result"]["capture"]["active"], json!(false));
        record("remoteLinkTraffic.stop");
    }

    // -----------------------------------------------------------------------
    // 10. Unbridged methods: pin exact documented divergence so a future fix
    //     forces upgrading ForwardTreatment::Unbridged in forward_conn_state.rs.
    // -----------------------------------------------------------------------
    {
        // pairing.getSelfInfo: direct succeeds with admitted bearer; forwarded
        // runs with subs.pairing.admitted == None -> -32003 access-revoked.
        let id = h.next_id();
        let d = rpc_call(&mut direct, id, "pairing.getSelfInfo", json!({})).await;
        let f = rpc_call(&mut replica, id, "pairing.getSelfInfo", json!({})).await;
        assert!(
            d.get("error").is_none() && d["result"]["token"] == json!(h.token),
            "pairing.getSelfInfo must succeed on direct WSS: {d}"
        );
        assert_eq!(
            f["error"]["code"],
            json!(-32003),
            "pairing.getSelfInfo is listed Unbridged (subs.pairing.admitted is None on forwarded); \
             if fixed, upgrade it in forward_conn_state.rs and assert_ok_both here: {f}"
        );
        assert_eq!(f["error"]["data"]["code"], json!("access-revoked"));
        record("pairing.getSelfInfo");

        // browser.exec: direct calls reverse.request on the calling socket;
        // forwarded runs with a closed dummy ReverseChannel -> -32603.
        let id = h.next_id();
        let b_params = json!({ "actions": [{ "action": "getUrl" }] });
        let d = rpc_call_with_reverse(
            &mut direct,
            id,
            "browser.exec",
            b_params.clone(),
            Some(json!({ "results": [{ "ok": true, "url": "https://example.com/" }] })),
        )
        .await;
        let f = rpc_call_with_reverse(
            &mut replica,
            id,
            "browser.exec",
            b_params,
            Some(json!({ "results": [{ "ok": true, "url": "https://example.com/" }] })),
        )
        .await;
        assert!(
            d.get("error").is_none(),
            "browser.exec must succeed on direct WSS with reverse responder: {d}"
        );
        assert_eq!(
            f["error"]["code"],
            json!(-32603),
            "browser.exec is listed Unbridged (closed dummy ReverseChannel on forwarded); \
             if bridged, upgrade it in forward_conn_state.rs: {f}"
        );
        record("browser.exec");

        // host.openInEditor: on remote (!is_local), direct calls reverse.request;
        // forwarded runs with a closed dummy ReverseChannel -> -32603.
        let id = h.next_id();
        let editor_path = h
            .tmp
            .path()
            .join("parity.txt")
            .to_string_lossy()
            .into_owned();
        let e_params = json!({ "editorId": "vscode", "path": editor_path });
        let d = rpc_call_with_reverse(
            &mut direct,
            id,
            "host.openInEditor",
            e_params.clone(),
            Some(json!({ "ok": true })),
        )
        .await;
        let f = rpc_call_with_reverse(
            &mut replica,
            id,
            "host.openInEditor",
            e_params,
            Some(json!({ "ok": true })),
        )
        .await;
        assert!(
            d.get("error").is_none(),
            "host.openInEditor must succeed on direct WSS with reverse responder: {d}"
        );
        assert_eq!(
            f["error"]["code"],
            json!(-32603),
            "host.openInEditor is listed Unbridged (closed dummy ReverseChannel on forwarded); \
             if bridged, upgrade it in forward_conn_state.rs: {f}"
        );
        record("host.openInEditor");
    }

    // -----------------------------------------------------------------------
    // 11. Completeness: every row in CONN_STATE_METHODS must be executed here.
    // -----------------------------------------------------------------------
    let expected: BTreeSet<&'static str> = CONN_STATE_METHODS.iter().map(|e| e.method).collect();
    let missing: Vec<&&'static str> = expected.difference(&executed).collect();
    let extra: Vec<&&'static str> = executed.difference(&expected).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "Parity test coverage drift vs CONN_STATE_METHODS:\n  missing: {missing:?}\n  extra:   {extra:?}"
    );
    // Double-check every Unbridged entry really matched our Unbridged section.
    let unbridged: BTreeSet<&str> = CONN_STATE_METHODS
        .iter()
        .filter(|e| e.treatment == ForwardTreatment::Unbridged)
        .map(|e| e.method)
        .collect();
    assert_eq!(
        unbridged,
        BTreeSet::from(["browser.exec", "host.openInEditor", "pairing.getSelfInfo"]),
        "Unexpected ForwardTreatment::Unbridged set — update section 10 of forward_conn_state_parity.rs"
    );

    drop((direct, replica));
    h.stop().await;
}
