//! End-to-end tests for P4: reverse calls to desktops on other processes over
//! `/internal/forward` (`browser.exec`, `desktop.control`, `host.openExternal`),
//! receiving-side authority + `connection_epoch` re-checks, and stale registry
//! fallback.

#![cfg(all(unix, feature = "postgres"))]

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_core::desktop::DesktopConnection;
use intent_core::{
    AgentReverseDispatch as _, ClientId, HostRole, PrincipalId, ReverseDispatchError,
    ReverseTarget, WorkspaceApi as _, WorkspaceId,
};
use intent_services::Services;
use intent_store::postgres::{
    connect, DesktopConnectionUpsert, SecretKeyring, ServerProcessKeeper, DESKTOP_CONNECTION_TTL,
    PROCESS_HEARTBEAT_INTERVAL, PROCESS_HEARTBEAT_TTL,
};
use intent_store::OrchestratorOnly;
use intent_transport::{SecretTokenStore, TokenStore as _, ROUTER_PROTOCOL_VERSION};
use intentd_server::forward::{
    ClusterReverseRegistry, ForwardEnvelope, ForwardKind, ForwardReply, ForwardedCaller,
    ForwardedDesktopConnection, PeerLinkPool, PeerPoolConfig, PeerTarget,
};
use intentd_server::listen::{
    InternalMtlsConfig, ListenConfig, MultiTenantListenConfig, MultiTenantListener,
    PublicRouterConfig, TenantMount,
};
use intentd_server::serve::{
    serve_replica, serve_tenant, LeaseTiming, ServedReplica, ServedTenant,
};
use intentd_test_support::mtls::{generate_mtls_bundle, try_connect_tls_client, MtlsBundle};
use serde_json::{json, Value};
use tokio_tungstenite::client_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::http::header::{AUTHORIZATION, HOST};
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::WebSocketStream;

type ClientWs = WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

fn postgres_url() -> Option<String> {
    std::env::var("INTENTD_TEST_POSTGRES_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
}

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("test-k1", &[0x5Au8; 32]).unwrap())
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

fn make_peer_pool(instance_id: &str, mtls: &MtlsBundle) -> Arc<PeerLinkPool> {
    let cfg = PeerPoolConfig::from_pem(
        instance_id.to_owned(),
        &mtls.server_cert,
        &mtls.server_key,
        &mtls.ca,
        Some("localhost".to_owned()),
    )
    .expect("peer pool config");
    Arc::new(PeerLinkPool::new(cfg))
}

async fn add_member_with_token(
    store: &intent_store::Store,
    primary_id: &PrincipalId,
    name: &str,
    raw_token: &str,
) -> PrincipalId {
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
    let principal_id = PrincipalId::from(format!("p-{ext_id}"));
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

fn owner_token(svc: &Services) -> String {
    SecretTokenStore::new(svc.secret_source())
        .load_token()
        .expect("tenant owner token created on mount")
}

async fn connect_client_wss(port: u16, tenant_host: &str, token: &str) -> ClientWs {
    let (tls, _) = try_connect_tls_client(port, tenant_host).await.unwrap();
    let uri = format!("ws://{tenant_host}/ws");
    let mut req = uri.into_client_request().unwrap();
    req.headers_mut()
        .insert(HOST, HeaderValue::from_str(tenant_host).unwrap());
    req.headers_mut().insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    let (ws, _) = client_async(req, tls).await.unwrap();
    ws
}

async fn send_rpc(ws: &mut ClientWs, id: &str, method: &str, params: Value) -> Value {
    let frame = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    });
    ws.send(Message::Text(frame.to_string().into()))
        .await
        .unwrap();
    loop {
        let msg = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            ws.next(),
        )
        .await
        .expect("timed out waiting for RPC response")
        .expect("WS closed")
        .expect("WS error");
        if let Message::Text(text) = msg {
            let val: Value = serde_json::from_str(&text).unwrap();
            if val.get("id").and_then(Value::as_str) == Some(id) {
                return val;
            }
        }
    }
}

/// Wait for one reverse JSON-RPC request (`rev-*`) on `ws`, assert its method,
/// and reply with `result`. Returns the received request frame.
async fn expect_reverse_request_and_reply(
    ws: &mut ClientWs,
    expected_method: &str,
    result: Value,
) -> Value {
    loop {
        let msg = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            ws.next(),
        )
        .await
        .expect("timed out waiting for reverse request on desktop WS")
        .expect("desktop WS closed")
        .expect("desktop WS error");
        if let Message::Text(text) = msg {
            let val: Value = serde_json::from_str(&text).unwrap();
            let is_reverse = val
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|id| id.starts_with("rev-"));
            if is_reverse {
                assert_eq!(
                    val.get("method").and_then(Value::as_str),
                    Some(expected_method),
                    "unexpected reverse method: {val}"
                );
                let rev_id = val["id"].as_str().unwrap().to_owned();
                let reply = json!({
                    "jsonrpc": "2.0",
                    "id": rev_id,
                    "result": result,
                });
                ws.send(Message::Text(reply.to_string().into()))
                    .await
                    .unwrap();
                return val;
            }
        }
    }
}

/// Assert that `ws` receives no reverse (`rev-*`) request within a short window.
/// When `allow_close` is true (e.g. after revoking host membership, which may
/// proactively kick the socket), closing/EOF is accepted as long as no `rev-*`
/// frame was ever delivered.
async fn assert_no_reverse_request_inner(ws: &mut ClientWs, allow_close: bool) {
    let deadline = tokio::time::Instant::now()
        + intentd_test_support::test_timeout(Duration::from_millis(250));
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, ws.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                let val: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
                let is_reverse = val
                    .get("id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| id.starts_with("rev-"));
                assert!(
                    !is_reverse,
                    "non-admin desktop unexpectedly received reverse request: {val}"
                );
            }
            Ok(Some(Ok(Message::Close(_))) | None) => {
                if allow_close {
                    return;
                }
                panic!("desktop WS closed unexpectedly");
            }
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(e))) => {
                if allow_close {
                    return;
                }
                panic!("unexpected WS error: {e}");
            }
            Err(_) => return,
        }
    }
}

async fn assert_no_reverse_request(ws: &mut ClientWs) {
    assert_no_reverse_request_inner(ws, false).await;
}

async fn assert_no_reverse_request_or_closed(ws: &mut ClientWs) {
    assert_no_reverse_request_inner(ws, true).await;
}

struct TwoProcessRig {
    tenant: String,
    _dir: tempfile::TempDir,
    holder_instance: String,
    replica_instance: String,
    holder_peer_pool: Arc<PeerLinkPool>,
    served: ServedTenant,
    replica: ServedReplica,
    holder_listener: MultiTenantListener,
    replica_listener: MultiTenantListener,
    holder_cluster: Arc<ClusterReverseRegistry>,
    replica_cluster: Arc<ClusterReverseRegistry>,
    _holder_keeper: ServerProcessKeeper,
    _replica_keeper: ServerProcessKeeper,
}

impl TwoProcessRig {
    async fn start(url: &str, label: &str) -> Self {
        let mtls = generate_mtls_bundle();
        let tenant = format!("p4-{label}-{}", uuid::Uuid::new_v4().simple());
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
            &tenant,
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
            &tenant,
            &replica_dir,
            &replica_instance,
            ring,
            OrchestratorOnly::for_tests(),
        )
        .await
        .unwrap();

        let holder_peer_pool = make_peer_pool(&holder_instance, &mtls);
        let replica_peer_pool = make_peer_pool(&replica_instance, &mtls);

        let holder_cluster = ClusterReverseRegistry::start_with_timings(
            tenant.clone(),
            holder_instance.clone(),
            served.services().store().clone(),
            pool.clone(),
            holder_peer_pool.clone(),
            DESKTOP_CONNECTION_TTL,
            Duration::from_secs(10),
            Duration::from_millis(200),
        );
        let replica_cluster = ClusterReverseRegistry::start_with_timings(
            tenant.clone(),
            replica_instance.clone(),
            replica.services().store().clone(),
            pool.clone(),
            replica_peer_pool,
            DESKTOP_CONNECTION_TTL,
            Duration::from_secs(10),
            Duration::from_millis(200),
        );

        served
            .reverse()
            .set_cluster_bridge(Some(holder_cluster.clone()));
        replica
            .reverse()
            .set_cluster_bridge(Some(replica_cluster.clone()));

        let holder_listener = MultiTenantListener::start(listen_config(&holder_dir, &mtls, true))
            .await
            .unwrap();
        let replica_listener = MultiTenantListener::start(listen_config(&replica_dir, &mtls, true))
            .await
            .unwrap();

        for listener in [&holder_listener, &replica_listener] {
            let val_pool = pool.clone();
            listener.set_peer_instance_validator(Arc::new(move |inst| {
                let pool = val_pool.clone();
                Box::pin(async move {
                    intent_store::postgres::live_server_process(&pool, &inst)
                        .await
                        .ok()
                        .flatten()
                        .is_some()
                })
            }));
        }

        holder_listener
            .mount_tenant_with_fence(
                TenantMount {
                    tenant: &tenant,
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

        replica_listener
            .mount_tenant(TenantMount {
                tenant: &tenant,
                services: replica.services(),
                bus: replica.bus(),
                reverse: replica.reverse().clone(),
                connections: replica.connections(),
                router_fingerprint: None,
            })
            .await
            .unwrap();

        let holder_keeper = ServerProcessKeeper::register_and_spawn(
            pool.clone(),
            &holder_instance,
            &format!("127.0.0.1:{}", holder_listener.internal_port().unwrap()),
            ROUTER_PROTOCOL_VERSION,
            "test-p4",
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
            "test-p4",
            PROCESS_HEARTBEAT_TTL,
            PROCESS_HEARTBEAT_INTERVAL,
        )
        .await
        .unwrap();

        Self {
            tenant,
            _dir: dir,
            holder_instance,
            replica_instance,
            holder_peer_pool,
            served,
            replica,
            holder_listener,
            replica_listener,
            holder_cluster,
            replica_cluster,
            _holder_keeper: holder_keeper,
            _replica_keeper: replica_keeper,
        }
    }

    async fn wait_for_remote_client(&self, client_id: &str) {
        for _ in 0..100 {
            let entries = self.holder_cluster.refresh_remote_cache().await;
            if entries.iter().any(|e| e.client_id.as_str() == client_id) {
                return;
            }
            // timing-guard: poll interval waiting for async desktop_connection write in Postgres
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for desktop_connection row for {client_id}");
    }

    async fn wait_for_remote_client_gone(&self, client_id: &str) {
        for _ in 0..100 {
            let entries = self.holder_cluster.refresh_remote_cache().await;
            if !entries.iter().any(|e| e.client_id.as_str() == client_id) {
                return;
            }
            // timing-guard: poll interval waiting for async desktop_connection write in Postgres
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for desktop_connection removal for {client_id}");
    }

    async fn shutdown(mut self) {
        self.replica_cluster.stop().await;
        self.holder_cluster.stop().await;
        self.replica_listener.stop().await;
        self.holder_listener.stop().await;
        self.replica.shutdown().await;
        self.served.fence().fire("test done");
        let _ = self.served.stopped().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_on_holder_runs_browser_exec_and_desktop_control_on_desktop_connected_to_replica() {
    let Some(url) = postgres_url() else {
        return;
    };
    let rig = TwoProcessRig::start(&url, "happy").await;
    let token = owner_token(rig.served.services());
    let owner_principal = rig.served.services().primary_principal_id().await.unwrap();
    let tenant_host = format!("{}.intent.test", rig.tenant);
    let mut desktop_ws =
        connect_client_wss(rig.replica_listener.ws_port(), &tenant_host, &token).await;

    let hello = send_rpc(
        &mut desktop_ws,
        "h1",
        "client.hello",
        json!({
            "clientId": "desktop-on-replica",
            "name": "Replica Desktop",
            "capabilities": {
                "browserExec": true,
                "desktopControl": 1
            }
        }),
    )
    .await;
    assert!(hello.get("result").is_some(), "hello failed: {hello}");

    rig.wait_for_remote_client("desktop-on-replica").await;

    // Presence decoration (`host_presence`) and `desktop_candidates` see the
    // remote desktop connected to the replica.
    let target_cid = ClientId::from("desktop-on-replica");
    let hosts: HashSet<&ClientId> = HashSet::from([&target_cid]);
    let presence = rig.served.reverse().host_presence(&hosts);
    let p = presence
        .get(&target_cid)
        .expect("remote desktop must appear in host_presence");
    assert_eq!(p.name.as_deref(), Some("Replica Desktop"));
    assert_eq!(p.connections, 1);

    let candidates = rig.served.reverse().desktop_candidates(&owner_principal);
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].client_id, target_cid);
    assert_eq!(candidates[0].principal_id, owner_principal);

    let resolved_desktop = rig
        .served
        .reverse()
        .desktop_resolve(&ReverseTarget::Default, &owner_principal)
        .expect("desktop_resolve must find desktop on replica");
    assert_eq!(resolved_desktop, candidates[0]);

    // 1. Holder dispatches `browser.exec` to the desktop on the replica.
    let holder_reverse = rig.served.reverse().clone();
    let browser_task = tokio::spawn(async move {
        holder_reverse
            .dispatch(
                "browser.exec",
                json!({ "actions": [{ "action": "listTabs" }] }),
                ReverseTarget::Default,
            )
            .await
    });
    let req_frame = expect_reverse_request_and_reply(
        &mut desktop_ws,
        "browser.exec",
        json!({ "tabs": [{ "id": "tab-1", "url": "https://example.com" }] }),
    )
    .await;
    assert_eq!(req_frame["params"]["actions"][0]["action"], "listTabs");
    let browser_res = browser_task.await.unwrap().expect("browser.exec succeeded");
    assert_eq!(browser_res["tabs"][0]["id"], "tab-1");

    // 2. Holder dispatches `desktop.control` to the desktop on the replica.
    let holder_reverse = rig.served.reverse().clone();
    let conn_for_dispatch = resolved_desktop.clone();
    let desktop_params = json!({
        "operation": "screenshot",
        "connectionEpoch": conn_for_dispatch.connection_epoch,
        "principalId": conn_for_dispatch.principal_id.as_str(),
    });
    let desktop_task = tokio::spawn(async move {
        holder_reverse
            .desktop_dispatch(conn_for_dispatch, desktop_params)
            .await
    });
    let desktop_req = expect_reverse_request_and_reply(
        &mut desktop_ws,
        "desktop.control",
        json!({ "ok": true, "width": 1280 }),
    )
    .await;
    assert_eq!(desktop_req["params"]["operation"], "screenshot");
    let desktop_reply = desktop_task
        .await
        .unwrap()
        .expect("desktop.control succeeded");
    assert_eq!(desktop_reply["ok"], true);
    assert_eq!(desktop_reply["width"], 1280);

    // 3. Holder dispatches `host.openExternal` to the desktop on the replica.
    let holder_reverse = rig.served.reverse().clone();
    let ext_task = tokio::spawn(async move {
        holder_reverse
            .dispatch(
                "host.openExternal",
                json!({ "url": "https://intent.app" }),
                ReverseTarget::Default,
            )
            .await
    });
    expect_reverse_request_and_reply(&mut desktop_ws, "host.openExternal", json!({ "ok": true }))
        .await;
    assert_eq!(ext_task.await.unwrap().unwrap()["ok"], true);

    // 3b. ReverseTarget::Preferred([remote]) selects the preferred remote desktop
    //     even when a local desktop is also connected on the holder.
    let mut local_ws =
        connect_client_wss(rig.holder_listener.ws_port(), &tenant_host, &token).await;
    let local_hello = send_rpc(
        &mut local_ws,
        "lh-local",
        "client.hello",
        json!({
            "clientId": "desktop-on-holder",
            "name": "Holder Desktop",
            "capabilities": { "browserExec": true, "desktopControl": 1 }
        }),
    )
    .await;
    assert!(local_hello.get("result").is_some());
    let holder_reverse = rig.served.reverse().clone();
    let pref_task = tokio::spawn(async move {
        holder_reverse
            .dispatch(
                "browser.exec",
                json!({ "actions": [{ "action": "listTabs" }] }),
                ReverseTarget::Preferred(vec![ClientId::from("desktop-on-replica")]),
            )
            .await
    });
    expect_reverse_request_and_reply(
        &mut desktop_ws,
        "browser.exec",
        json!({ "tabs": [{ "id": "preferred-remote-tab" }] }),
    )
    .await;
    let pref_res = pref_task
        .await
        .unwrap()
        .expect("preferred remote desktop must win over local default");
    assert_eq!(pref_res["tabs"][0]["id"], "preferred-remote-tab");
    let _ = local_ws.close(None).await;
    drop(local_ws);

    // 4. Closing the desktop WS removes its `desktop_connection` row and future
    //    dispatches fail cleanly.
    let _ = desktop_ws.close(None).await;
    drop(desktop_ws);
    rig.wait_for_remote_client_gone("desktop-on-replica").await;

    let after_close = rig
        .served
        .reverse()
        .dispatch(
            "browser.exec",
            json!({ "actions": [{ "action": "listTabs" }] }),
            ReverseTarget::Default,
        )
        .await;
    assert!(
        matches!(after_close, Err(ReverseDispatchError::NoClient)),
        "expected NoClient after disconnect, got {after_close:?}"
    );

    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_admin_member_on_replica_cannot_receive_desktop_control_or_unscoped_reverse_call() {
    let Some(url) = postgres_url() else {
        return;
    };
    let rig = TwoProcessRig::start(&url, "member-auth").await;
    let store = rig.served.services().store().clone();
    let owner_principal = rig.served.services().primary_principal_id().await.unwrap();

    // Provision a non-admin HostRole::Member principal with a bearer token.
    let member_token = format!("tok-member-p4-{}", uuid::Uuid::new_v4().simple());
    let member_id =
        add_member_with_token(&store, &owner_principal, "Member User", &member_token).await;

    // Create a workspace in the store so the host member can access it.
    let tenant_host = format!("{}.intent.test", rig.tenant);
    let ws_member = WorkspaceId::from("ws-member-allowed");
    store
        .insert_workspace(&intent_services::test_support::fixtures::workspace(
            &ws_member,
        ))
        .await
        .unwrap();

    // Non-admin member connects to the replica and advertises browserExec + desktopControl.
    let mut member_ws =
        connect_client_wss(rig.replica_listener.ws_port(), &tenant_host, &member_token).await;
    let hello = send_rpc(
        &mut member_ws,
        "mh1",
        "client.hello",
        json!({
            "clientId": "member-desktop",
            "name": "Member Laptop",
            "capabilities": {
                "browserExec": true,
                "desktopControl": 1
            }
        }),
    )
    .await;
    assert!(
        hello.get("result").is_some(),
        "member hello failed: {hello}"
    );
    let member_client_id = hello["result"]["clientId"]
        .as_str()
        .expect("hello returned resolved clientId")
        .to_owned();

    rig.wait_for_remote_client(&member_client_id).await;
    let remote = rig.holder_cluster.refresh_remote_cache().await;
    let member_entry = remote
        .iter()
        .find(|e| e.client_id.as_str() == member_client_id)
        .expect("member desktop_connection row present");
    assert_eq!(member_entry.host_role, HostRole::Member);

    // 1. Holder's desktop_resolve / desktop_candidates never select a non-admin member.
    assert!(rig
        .served
        .reverse()
        .desktop_candidates(&member_id)
        .is_empty());
    assert_eq!(
        rig.served
            .reverse()
            .desktop_resolve(
                &ReverseTarget::Client(ClientId::from(member_client_id.as_str())),
                &member_id
            )
            .unwrap_err()
            .code,
        "desktop-offline"
    );

    // 2. Direct forged `/internal/forward` ReverseCall attempts to the replica
    //    must be rejected by the receiving process BEFORE sending anything to
    //    the member's desktop WS.
    let replica_peer = PeerTarget {
        instance_id: rig.replica_instance.clone(),
        internal_addr: format!(
            "127.0.0.1:{}",
            rig.replica_listener.internal_port().unwrap()
        ),
    };
    let send_raw_reverse = |method: &str, params: Value| {
        let pool = rig.holder_peer_pool.clone();
        let peer = replica_peer.clone();
        let env = ForwardEnvelope {
            tenant_id: rig.tenant.clone(),
            source_instance_id: rig.holder_instance.clone(),
            stream_id: 0,
            parent_conn_id: 0,
            kind: ForwardKind::ReverseCall,
            caller: ForwardedCaller::UnauthenticatedInvite,
            client_id: Some(member_client_id.clone()),
            device_name: None,
            hello: None,
            is_tcp: true,
            desktop: Some(ForwardedDesktopConnection {
                client_id: member_client_id.clone(),
                principal_id: member_id.clone(),
                connection_epoch: member_entry.connection_epoch.clone(),
            }),
            client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
            rpc_id: None,
            method: method.to_owned(),
            params,
            deadline_ms: 5_000,
        };
        async move {
            pool.send_reverse_call(&peer, env, Duration::from_secs(5))
                .await
        }
    };

    // 2a. Forged `desktop.control` (even WITH workspaceId) -> -32003 Forbidden!
    let reply = send_raw_reverse(
        "desktop.control",
        json!({
            "operation": "screenshot",
            "workspaceId": ws_member.as_str(),
            "connectionEpoch": member_entry.connection_epoch,
            "principalId": member_id.as_str(),
        }),
    )
    .await
    .unwrap();
    assert!(
        matches!(reply, ForwardReply::ReverseErr { code: -32003, .. }),
        "expected -32003 for non-admin desktop.control, got {reply:?}"
    );

    // 2b. Unscoped `browser.exec` (missing workspaceId) -> -32003 Forbidden!
    let reply = send_raw_reverse(
        "browser.exec",
        json!({ "actions": [{ "action": "listTabs" }] }),
    )
    .await
    .unwrap();
    assert!(
        matches!(reply, ForwardReply::ReverseErr { code: -32003, .. }),
        "expected -32003 for unscoped browser.exec, got {reply:?}"
    );

    // 2c. Chief-scoped `browser.exec` -> -32003 Forbidden!
    let reply = send_raw_reverse(
        "browser.exec",
        json!({ "workspaceId": "chief", "actions": [{ "action": "listTabs" }] }),
    )
    .await
    .unwrap();
    assert!(
        matches!(reply, ForwardReply::ReverseErr { code: -32003, .. }),
        "expected -32003 for chief browser.exec, got {reply:?}"
    );

    // 2d. `host.openExternal` -> -32003 Forbidden!
    let reply = send_raw_reverse("host.openExternal", json!({ "url": "https://example.com" }))
        .await
        .unwrap();
    assert!(
        matches!(reply, ForwardReply::ReverseErr { code: -32003, .. }),
        "expected -32003 for non-admin host.openExternal, got {reply:?}"
    );

    // 2e. Workspace-scoped `browser.exec` for a nonexistent workspace -> -32003!
    let reply = send_raw_reverse(
        "browser.exec",
        json!({ "workspaceId": "ws-nonexistent-forbidden", "actions": [{ "action": "listTabs" }] }),
    )
    .await
    .unwrap();
    assert!(
        matches!(reply, ForwardReply::ReverseErr { code: -32003, .. }),
        "expected -32003 for unauthorized workspace browser.exec, got {reply:?}"
    );

    // Confirm ZERO reverse frames reached the member's desktop WS!
    assert_no_reverse_request(&mut member_ws).await;

    // 3. Legitimate workspace-scoped `browser.exec` for `ws_member` SUCCEEDS.
    let holder_reverse = rig.served.reverse().clone();
    let ws_member_str = ws_member.as_str().to_owned();
    let member_cid_for_dispatch = ClientId::from(member_client_id.as_str());
    let ok_task = tokio::spawn(async move {
        holder_reverse
            .dispatch(
                "browser.exec",
                json!({
                    "workspaceId": ws_member_str,
                    "actions": [{ "action": "listTabs" }]
                }),
                ReverseTarget::Client(member_cid_for_dispatch),
            )
            .await
    });
    expect_reverse_request_and_reply(&mut member_ws, "browser.exec", json!({ "tabs": [] })).await;
    assert_eq!(ok_task.await.unwrap().unwrap()["tabs"], json!([]));

    // 4. After removing host membership in Postgres, the receiving replica's
    //    live store re-check refuses even the previously-valid workspace call
    //    (or its revocation watcher has already dropped the connection).
    store.remove_host_member(&member_id).await.unwrap();
    let reply = send_raw_reverse(
        "browser.exec",
        json!({ "workspaceId": ws_member.as_str(), "actions": [{ "action": "listTabs" }] }),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            reply,
            ForwardReply::ReverseErr { code: -32003, .. } | ForwardReply::ReverseTargetGone
        ),
        "expected -32003 or ReverseTargetGone after host membership removal, got {reply:?}"
    );
    assert_no_reverse_request_or_closed(&mut member_ws).await;

    let _ = member_ws.close(None).await;
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_desktop_connection_row_fails_cleanly_and_falls_back_to_next_candidate() {
    let Some(url) = postgres_url() else {
        return;
    };
    let rig = TwoProcessRig::start(&url, "stale").await;
    let store = rig.served.services().store().clone();
    let owner_principal = rig.served.services().primary_principal_id().await.unwrap();

    // Insert two stale `desktop_connection` rows BEFORE connecting a real desktop
    // so they sort first in Default candidate order (`connected_at ASC, hello_seq ASC`).
    store
        .upsert_desktop_connection(
            &DesktopConnectionUpsert {
                connection_epoch: "stale-epoch-on-live-replica".to_owned(),
                client_id: "stale-client-1".to_owned(),
                principal_id: owner_principal.0.clone(),
                host_role: "owner".to_owned(),
                instance_id: rig.replica_instance.clone(),
                device_name: Some("Stale Live Replica".to_owned()),
                capabilities_json: json!({ "browserExec": true, "desktopControl": 1 }),
                hello_seq: 1,
            },
            DESKTOP_CONNECTION_TTL,
        )
        .await
        .unwrap();
    store
        .upsert_desktop_connection(
            &DesktopConnectionUpsert {
                connection_epoch: "stale-epoch-on-dead-instance".to_owned(),
                client_id: "stale-client-2".to_owned(),
                principal_id: owner_principal.0.clone(),
                host_role: "owner".to_owned(),
                instance_id: "dead-replica-never-registered".to_owned(),
                device_name: Some("Dead Replica".to_owned()),
                capabilities_json: json!({ "browserExec": true, "desktopControl": 1 }),
                hello_seq: 2,
            },
            DESKTOP_CONNECTION_TTL,
        )
        .await
        .unwrap();

    // Connect a real live desktop on the replica.
    let token = owner_token(rig.served.services());
    let tenant_host = format!("{}.intent.test", rig.tenant);
    let mut live_ws =
        connect_client_wss(rig.replica_listener.ws_port(), &tenant_host, &token).await;
    let hello = send_rpc(
        &mut live_ws,
        "lh1",
        "client.hello",
        json!({
            "clientId": "live-desktop",
            "name": "Live Desktop",
            "capabilities": { "browserExec": true, "desktopControl": 1 }
        }),
    )
    .await;
    assert!(hello.get("result").is_some(), "hello failed: {hello}");
    rig.wait_for_remote_client("live-desktop").await;

    // 1. Holder skips both stale candidates and succeeds on `live-desktop`.
    let holder_reverse = rig.served.reverse().clone();
    let fallback_task = tokio::spawn(async move {
        holder_reverse
            .dispatch(
                "browser.exec",
                json!({ "actions": [{ "action": "listTabs" }] }),
                ReverseTarget::Default,
            )
            .await
    });
    expect_reverse_request_and_reply(
        &mut live_ws,
        "browser.exec",
        json!({ "tabs": [{ "id": "live-tab" }] }),
    )
    .await;
    let res = fallback_task
        .await
        .unwrap()
        .expect("fallback to live candidate must succeed");
    assert_eq!(res["tabs"][0]["id"], "live-tab");

    // 2. Stale `desktop.control` epoch fails cleanly with `desktop-offline`.
    let stale_conn = DesktopConnection {
        client_id: ClientId::from("stale-client-1"),
        principal_id: owner_principal.clone(),
        connection_epoch: "stale-epoch-on-live-replica".to_owned(),
    };
    let stale_desktop_err = rig
        .served
        .reverse()
        .desktop_dispatch(
            stale_conn,
            json!({
                "operation": "screenshot",
                "connectionEpoch": "stale-epoch-on-live-replica",
                "principalId": owner_principal.as_str(),
            }),
        )
        .await
        .expect_err("stale epoch must fail cleanly");
    assert_eq!(stale_desktop_err.code, "desktop-offline");

    // 3. Re-hello on the live desktop rotates `connection_epoch`; the old epoch
    //    fails cleanly with `desktop-offline` without sending anything to the WS.
    let old_conn = rig
        .served
        .reverse()
        .desktop_resolve(
            &ReverseTarget::Client(ClientId::from("live-desktop")),
            &owner_principal,
        )
        .expect("resolve live-desktop");
    let rehello = send_rpc(
        &mut live_ws,
        "lh2",
        "client.hello",
        json!({
            "clientId": "live-desktop",
            "name": "Live Desktop Rehello",
            "capabilities": { "browserExec": true, "desktopControl": 1 }
        }),
    )
    .await;
    assert!(rehello.get("result").is_some());
    // Wait until the new epoch lands in Postgres.
    let mut rotated = false;
    for _ in 0..100 {
        let entries = rig.holder_cluster.refresh_remote_cache().await;
        if entries.iter().any(|e| {
            e.client_id.as_str() == "live-desktop"
                && e.connection_epoch != old_conn.connection_epoch
        }) {
            rotated = true;
            break;
        }
        // timing-guard: poll interval waiting for rotated connection_epoch write in Postgres
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(rotated, "timed out waiting for rotated connection_epoch");
    let rotated_err = rig
        .served
        .reverse()
        .desktop_dispatch(
            old_conn.clone(),
            json!({
                "operation": "screenshot",
                "connectionEpoch": old_conn.connection_epoch,
                "principalId": owner_principal.as_str(),
            }),
        )
        .await
        .expect_err("old connection_epoch must fail cleanly after re-hello");
    assert_eq!(rotated_err.code, "desktop-offline");
    assert_no_reverse_request(&mut live_ws).await;

    // 4. Close the live desktop so ONLY stale rows remain; Default dispatch
    //    fails cleanly with `NoClient`.
    let _ = live_ws.close(None).await;
    drop(live_ws);
    rig.wait_for_remote_client_gone("live-desktop").await;

    let only_stale = rig
        .served
        .reverse()
        .dispatch(
            "browser.exec",
            json!({ "actions": [{ "action": "listTabs" }] }),
            ReverseTarget::Default,
        )
        .await;
    assert!(
        matches!(only_stale, Err(ReverseDispatchError::NoClient)),
        "expected NoClient when only stale rows remain, got {only_stale:?}"
    );

    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn post_send_peer_drop_preserves_unknown_outcome_without_fallback() {
    let Some(url) = postgres_url() else {
        return;
    };
    let mut rig = TwoProcessRig::start(&url, "post-send-drop").await;
    let token = owner_token(rig.served.services());
    let owner_principal = rig.served.services().primary_principal_id().await.unwrap();
    let tenant_host = format!("{}.intent.test", rig.tenant);

    // Connect primary desktop on the replica (oldest -> Default target) and a
    // second desktop directly on the holder (would be a fallback candidate if
    // the holder wrongly treated a post-send drop as TargetGone).
    let mut replica_desktop_ws =
        connect_client_wss(rig.replica_listener.ws_port(), &tenant_host, &token).await;
    let h1 = send_rpc(
        &mut replica_desktop_ws,
        "h1",
        "client.hello",
        json!({
            "clientId": "desktop-on-replica",
            "name": "Replica Desktop",
            "capabilities": { "browserExec": true, "desktopControl": 1 }
        }),
    )
    .await;
    assert!(h1.get("result").is_some());
    rig.wait_for_remote_client("desktop-on-replica").await;

    let mut fallback_ws =
        connect_client_wss(rig.holder_listener.ws_port(), &tenant_host, &token).await;
    let h2 = send_rpc(
        &mut fallback_ws,
        "h2",
        "client.hello",
        json!({
            "clientId": "desktop-on-holder",
            "name": "Holder Fallback",
            "capabilities": { "browserExec": true, "desktopControl": 1 }
        }),
    )
    .await;
    assert!(h2.get("result").is_some());

    // Resolve the replica desktop for `desktop.control` (operation: "execute").
    let replica_conn = rig
        .served
        .reverse()
        .desktop_resolve(
            &ReverseTarget::Client(ClientId::from("desktop-on-replica")),
            &owner_principal,
        )
        .expect("resolve desktop on replica");

    // Start both a `Preferred([replica, holder])` browser.exec AND a
    // `desktop.control` execute against the replica desktop.
    let holder_reverse_a = rig.served.reverse().clone();
    let browser_task = tokio::spawn(async move {
        holder_reverse_a
            .dispatch(
                "browser.exec",
                json!({ "actions": [{ "action": "click", "selector": "#submit" }] }),
                ReverseTarget::Preferred(vec![
                    ClientId::from("desktop-on-replica"),
                    ClientId::from("desktop-on-holder"),
                ]),
            )
            .await
    });

    let holder_reverse_b = rig.served.reverse().clone();
    let conn_clone = replica_conn.clone();
    let desktop_task = tokio::spawn(async move {
        holder_reverse_b
            .desktop_dispatch(
                conn_clone,
                json!({
                    "operation": "execute",
                    "connectionEpoch": replica_conn.connection_epoch,
                    "principalId": replica_conn.principal_id.as_str(),
                }),
            )
            .await
    });

    // Wait until BOTH reverse requests have actually arrived on the replica
    // desktop (proving post-send delivery) without replying.
    let mut saw_browser = false;
    let mut saw_desktop = false;
    while !(saw_browser && saw_desktop) {
        let msg = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            replica_desktop_ws.next(),
        )
        .await
        .expect("timed out waiting for reverse frames on replica desktop")
        .expect("replica desktop WS closed early")
        .expect("replica desktop WS error");
        if let Message::Text(text) = msg {
            let val: Value = serde_json::from_str(&text).unwrap();
            match val.get("method").and_then(Value::as_str) {
                Some("browser.exec") => saw_browser = true,
                Some("desktop.control") => saw_desktop = true,
                _ => {}
            }
        }
    }

    // Drop the replica listener (severs the /internal/forward peer link after send).
    rig.replica_listener.stop().await;

    // 1. `browser.exec` must return Transport error (unknown outcome) and MUST
    //    NOT fall back to `desktop-on-holder`.
    let browser_err = browser_task
        .await
        .unwrap()
        .expect_err("post-send peer drop must fail");
    assert!(
        matches!(browser_err, ReverseDispatchError::Transport { .. }),
        "expected Transport error preserving unknown outcome, got {browser_err:?}"
    );
    assert_no_reverse_request(&mut fallback_ws).await;

    // 2. `desktop.control` execute must preserve `desktop-outcome-unknown` with
    //    `execution = "unknown"` (never `desktop-offline`).
    let desktop_err = desktop_task
        .await
        .unwrap()
        .expect_err("post-send desktop.control drop must fail");
    assert_eq!(desktop_err.code, "desktop-outcome-unknown");
    assert_eq!(desktop_err.execution.as_deref(), Some("unknown"));

    let _ = fallback_ws.close(None).await;
    rig.replica_cluster.stop().await;
    rig.holder_cluster.stop().await;
    rig.holder_listener.stop().await;
    rig.replica.shutdown().await;
    rig.served.fence().fire("test done");
    let _ = rig.served.stopped().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn renewal_gap_longer_than_ttl_re_registers_live_desktop() {
    let Some(url) = postgres_url() else {
        return;
    };
    let rig = TwoProcessRig::start(&url, "renew-gap").await;
    let pool = connect(&url, 4).await.unwrap();
    let mtls_renew = Duration::from_millis(150);

    // Replace replica's cluster bridge with a fast-renewing one so the test
    // observes re-registration without waiting 10 s.
    rig.replica_cluster.stop().await;
    let fast_replica_cluster = ClusterReverseRegistry::start_with_timings(
        rig.tenant.clone(),
        rig.replica_instance.clone(),
        rig.replica.services().store().clone(),
        pool.clone(),
        rig.holder_peer_pool.clone(),
        DESKTOP_CONNECTION_TTL,
        mtls_renew,
        Duration::from_millis(150),
    );
    rig.replica
        .reverse()
        .set_cluster_bridge(Some(fast_replica_cluster.clone()));

    let token = owner_token(rig.served.services());
    let tenant_host = format!("{}.intent.test", rig.tenant);
    let mut desktop_ws =
        connect_client_wss(rig.replica_listener.ws_port(), &tenant_host, &token).await;
    let hello = send_rpc(
        &mut desktop_ws,
        "rh1",
        "client.hello",
        json!({
            "clientId": "desktop-renew-gap",
            "name": "Renew Gap Desktop",
            "capabilities": { "browserExec": true, "desktopControl": 1 }
        }),
    )
    .await;
    assert!(hello.get("result").is_some());
    rig.wait_for_remote_client("desktop-renew-gap").await;

    let original_epoch = rig
        .holder_cluster
        .refresh_remote_cache()
        .await
        .into_iter()
        .find(|e| e.client_id.as_str() == "desktop-renew-gap")
        .expect("row present before expiry")
        .connection_epoch;

    // Atomically expire the row in Postgres (simulating a DB outage / pause
    // longer than the 30 s TTL) and verify it is invisible to live queries
    // before committing so the background renewal task cannot race the check.
    let mut expire_tx = pool.begin().await.expect("begin expire tx");
    let expired_rows = sqlx::query(
        "UPDATE desktop_connection \
         SET expires_at = clock_timestamp() - interval '60 seconds' \
         WHERE tenant_id = $1 AND connection_epoch = $2",
    )
    .bind(&rig.tenant)
    .bind(&original_epoch)
    .execute(&mut *expire_tx)
    .await
    .expect("expire desktop_connection row")
    .rows_affected();
    assert_eq!(expired_rows, 1, "expected exactly one row to expire");
    let visible_while_expired: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM desktop_connection \
         WHERE tenant_id = $1 AND connection_epoch = $2 AND expires_at > clock_timestamp()",
    )
    .bind(&rig.tenant)
    .bind(&original_epoch)
    .fetch_one(&mut *expire_tx)
    .await
    .expect("count live rows in expire tx");
    assert_eq!(
        visible_while_expired, 0,
        "expired row must not match live query predicate"
    );
    expire_tx.commit().await.expect("commit expire tx");

    // Wait for `drive_batch_renewals` to observe 0 renewed rows and re-upsert
    // the exact same `connection_epoch`.
    let mut recovered = false;
    for _ in 0..100 {
        let entries = rig.holder_cluster.refresh_remote_cache().await;
        if entries.iter().any(|e| e.connection_epoch == original_epoch) {
            recovered = true;
            break;
        }
        // timing-guard: poll interval waiting for renewal self-heal upsert in Postgres
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        recovered,
        "live desktop must re-register with the same connection_epoch after a renewal gap"
    );

    // Confirm holder can still dispatch `browser.exec` to the recovered desktop.
    let holder_reverse = rig.served.reverse().clone();
    let task = tokio::spawn(async move {
        holder_reverse
            .dispatch(
                "browser.exec",
                json!({ "actions": [{ "action": "listTabs" }] }),
                ReverseTarget::Client(ClientId::from("desktop-renew-gap")),
            )
            .await
    });
    expect_reverse_request_and_reply(
        &mut desktop_ws,
        "browser.exec",
        json!({ "tabs": [{ "id": "recovered-tab" }] }),
    )
    .await;
    assert_eq!(
        task.await.unwrap().unwrap()["tabs"][0]["id"],
        "recovered-tab"
    );

    let _ = desktop_ws.close(None).await;
    fast_replica_cluster.stop().await;
    rig.shutdown().await;
}
