//! End-to-end Postgres tests for P2: resource resolver and machine-link routing.
//!
//! Proves:
//! - Machine-link methods (both direct `machineId`/`nodeId` and workspace-bound
//!   `workspaceId`/`targetWorkspaceId` via `workspace_home.node_id`) route to the
//!   live `machine-link` lease holder when it differs from the tenant lease holder.
//! - Unconnected machines (no lease, expired lease, dead `server_process`,
//!   tenant-local workspace, unscoped calls) fall back to the tenant lease holder.
//! - `AgentRuntime`, `Script`, and `Terminal` slots, plus `Tenant` and
//!   `ConnectionAffine` methods, resolve to the tenant lease holder.
//! - Pre-dispatch `NotHolder` from a stale `machine-link` holder invalidates the
//!   per-resource cache and falls back cleanly to the tenant holder on the single retry.

#![cfg(all(unix, feature = "postgres"))]

use std::net::{IpAddr, Ipv4Addr};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_core::caller::WireCredential;
use intent_core::{
    Caller, HomeId, HomeState, HostRole, PrincipalId, Workspace, WorkspaceHome, WorkspaceId,
};
use intent_store::postgres::{
    connect, live_tenant_holder_process, migrate, register_server_process, PgPool, PostgresOptions,
    ServerProcessKeeper, TenantId, ROUTER_PROTOCOL_VERSION,
};
use intent_store::{OrchestratorOnly, Store};
use intent_transport::http_head::{parse_upgrade_head, read_request_head};
use intent_transport::{
    build_mtls_server_tls_config, ForwardUnaryOutcome, ForwardUnaryRequest, ReplicaForwarder as _,
};
use intentd_server::forward::{
    ForwardEnvelope, ForwardKind, ForwardReply, ForwardReplyFrame, HolderLookupFn, PeerLinkPool,
    PeerPoolConfig, PeerTarget, PostgresResourceResolver, ServerForwarder,
    MACHINE_LINK_LEASE_SCOPE, MAX_PEER_FRAME_BYTES,
};
use intentd_test_support::mtls::{generate_mtls_bundle, MtlsBundle};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Message, Role, WebSocketConfig};
use tokio_tungstenite::WebSocketStream;

/// Mock `/internal/forward` mTLS peer that identifies itself in every reply
/// (`{ "handledBy": "<instance_id>", "method": "<method>" }`) and can optionally
/// return pre-dispatch `NotHolder`.
struct MockForwardPeer {
    instance_id: String,
    addr: String,
    handled_count: Arc<AtomicUsize>,
    return_not_holder: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl MockForwardPeer {
    async fn start(instance_id: String, mtls: &MtlsBundle) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let tls_cfg =
            build_mtls_server_tls_config(&mtls.server_cert, &mtls.server_key, &mtls.ca).unwrap();
        let acceptor = TlsAcceptor::from(tls_cfg);
        let handled_count = Arc::new(AtomicUsize::new(0));
        let return_not_holder = Arc::new(AtomicBool::new(false));

        let inst_clone = instance_id.clone();
        let count_clone = handled_count.clone();
        let not_holder_clone = return_not_holder.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                let inst = inst_clone.clone();
                let count = count_clone.clone();
                let not_holder = not_holder_clone.clone();
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let Ok(raw_head) = read_request_head(&mut tls).await else {
                        return;
                    };
                    let Some(head) = parse_upgrade_head(&raw_head) else {
                        return;
                    };
                    let Some(ws_key) = head.ws_key.as_deref() else {
                        return;
                    };
                    let accept = derive_accept_key(ws_key.as_bytes());
                    let resp = format!(
                        "HTTP/1.1 101 Switching Protocols\r\n\
                         Upgrade: websocket\r\n\
                         Connection: Upgrade\r\n\
                         Sec-WebSocket-Accept: {accept}\r\n\r\n"
                    );
                    if tls.write_all(resp.as_bytes()).await.is_err() {
                        return;
                    }
                    let mut cfg = WebSocketConfig::default();
                    cfg.max_message_size = Some(MAX_PEER_FRAME_BYTES);
                    cfg.max_frame_size = Some(MAX_PEER_FRAME_BYTES);
                    let ws = WebSocketStream::from_raw_socket(tls, Role::Server, Some(cfg)).await;
                    let (mut sink, mut stream) = ws.split();
                    while let Some(Ok(msg)) = stream.next().await {
                        match msg {
                            Message::Text(text) => {
                                let Ok(env) = serde_json::from_str::<ForwardEnvelope>(&text) else {
                                    break;
                                };
                                if env.kind != ForwardKind::Unary {
                                    continue;
                                }
                                count.fetch_add(1, Ordering::SeqCst);
                                let outcome = if not_holder.load(Ordering::SeqCst) {
                                    ForwardReply::NotHolder
                                } else {
                                    ForwardReply::RpcResponse(Some(json!({
                                        "jsonrpc": "2.0",
                                        "id": env.rpc_id.unwrap_or(Value::Null),
                                        "result": {
                                            "handledBy": inst,
                                            "method": env.method,
                                        }
                                    })))
                                };
                                let reply = ForwardReplyFrame {
                                    stream_id: env.stream_id,
                                    outcome,
                                };
                                if sink
                                    .send(Message::Text(
                                        serde_json::to_string(&reply).unwrap().into(),
                                    ))
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            Message::Ping(p) => {
                                if sink.send(Message::Pong(p)).await.is_err() {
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
            instance_id,
            addr,
            handled_count,
            return_not_holder,
            task,
        }
    }

    fn stop(self) {
        self.task.abort();
    }
}

#[track_caller]
fn pg_url() -> Option<String> {
    if let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") {
        let trimmed = url.trim().to_owned();
        if !trimmed.is_empty() {
            return Some(trimmed);
        }
    }
    assert!(
        !std::env::var("INTENT_STORE_REQUIRE_PG").is_ok_and(|v| v == "1"),
        "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
    );
    None
}

#[track_caller]
fn make_peer_pool(source_instance_id: &str, mtls: &MtlsBundle) -> Arc<PeerLinkPool> {
    let cfg = PeerPoolConfig::from_pem(
        source_instance_id.to_owned(),
        &mtls.server_cert,
        &mtls.server_key,
        &mtls.ca,
        Some("localhost".to_owned()),
    )
    .expect("peer pool mTLS config");
    Arc::new(PeerLinkPool::new(cfg))
}

fn make_forwarder(
    pool: PgPool,
    tenant: &str,
    replica_instance: &str,
    mtls: &MtlsBundle,
) -> ServerForwarder {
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
    let resolver = Arc::new(PostgresResourceResolver::new(
        pool,
        replica_instance.to_owned(),
    ));
    ServerForwarder::with_limits(
        tenant.to_owned(),
        replica_instance.to_owned(),
        make_peer_pool(replica_instance, mtls),
        lookup,
        64,
        Duration::from_secs(10),
        Duration::from_secs(2),
        Duration::from_millis(50),
    )
    .with_resource_resolver(resolver)
}

async fn forward_and_get_handler(
    forwarder: &ServerForwarder,
    id: u64,
    method: &str,
    params: Value,
) -> String {
    let principal = PrincipalId::new();
    let req = ForwardUnaryRequest {
        parent_conn_id: 1,
        raw_request: String::new(),
        method: method.to_owned(),
        params,
        rpc_id: Some(json!(id)),
        caller: Some(Caller::Wire {
            principal_id: principal.clone(),
            host_role: HostRole::Owner,
        }),
        credential: Some(WireCredential::Principal {
            principal_id: principal,
            token_hash: "hash-1".to_owned(),
        }),
        desktop: None,
        client_id: None,
        is_tcp: true,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
    };
    let outcome = forwarder.forward_unary(req).await;
    let ForwardUnaryOutcome::Response(Some(text)) = outcome else {
        panic!("expected Response(Some) for {method}, got {outcome:?}");
    };
    let parsed: Value = serde_json::from_str(&text).expect("valid JSON-RPC reply");
    parsed["result"]["handledBy"]
        .as_str()
        .unwrap_or_else(|| panic!("expected result.handledBy in {parsed}"))
        .to_owned()
}

struct TwoHolderFixture {
    pool: PgPool,
    tenant: String,
    tenant_holder: MockForwardPeer,
    link_holder: MockForwardPeer,
    tenant_keeper: ServerProcessKeeper,
    link_keeper: ServerProcessKeeper,
    tenant_store: Store,
    link_store: Store,
    forwarder: ServerForwarder,
}

impl TwoHolderFixture {
    /// Set up a tenant where `tenant_holder` (Peer A) owns the tenant lease and
    /// `link_holder` (Peer B) owns the `machine-link` lease for `machine_id`
    /// (simulating a transient takeover overlap or independent link holder).
    async fn start(url: &str, suffix: &str, machine_id: &str) -> Self {
        let pool = connect(url, 8).await.unwrap();
        migrate(&pool).await.unwrap();
        let mtls = generate_mtls_bundle();
        let unique = uuid::Uuid::new_v4().simple().to_string();
        let tenant = format!("p2-{suffix}-{}", &unique[..8]);
        let tid = TenantId::new(&tenant).unwrap();

        let tenant_inst = format!("tenant-holder-{tenant}");
        let link_inst = format!("link-holder-{tenant}");
        let replica_inst = format!("replica-{tenant}");

        let tenant_holder = MockForwardPeer::start(tenant_inst.clone(), &mtls).await;
        let link_holder = MockForwardPeer::start(link_inst.clone(), &mtls).await;

        let tenant_keeper = ServerProcessKeeper::register_and_spawn(
            pool.clone(),
            &tenant_inst,
            &tenant_holder.addr,
            ROUTER_PROTOCOL_VERSION,
            "test",
            Duration::from_secs(60),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
        let link_keeper = ServerProcessKeeper::register_and_spawn(
            pool.clone(),
            &link_inst,
            &link_holder.addr,
            ROUTER_PROTOCOL_VERSION,
            "test",
            Duration::from_secs(60),
            Duration::from_secs(10),
        )
        .await
        .unwrap();

        // Step 1: Peer B owns the tenant, acquires the `machine-link` lease for
        // `machine_id` (recording `holder = link_inst` in `lease`), then releases
        // the tenant lease while keeping the `machine-link` lease alive.
        let (link_store, link_tenant_lease) = Store::open_postgres_owned(
            pool.clone(),
            tid.clone(),
            PostgresOptions::default(),
            &link_inst,
            Duration::from_secs(60),
            OrchestratorOnly::for_tests(),
        )
        .await
        .unwrap();
        let link_lease = link_store
            .acquire_lease(
                MACHINE_LINK_LEASE_SCOPE,
                machine_id,
                Duration::from_secs(60),
            )
            .await
            .unwrap()
            .expect("peer B acquires machine-link lease");
        let _ = link_lease;
        link_store.tenant_fence().unwrap().fire("test handoff");
        link_store
            .release_tenant_lease(link_tenant_lease.epoch)
            .await
            .unwrap();

        // Step 2: Peer A claims the tenant lease (`holder = tenant_inst`).
        // Peer B's `machine-link` lease remains live and owned by `link_inst`.
        let (tenant_store, _tenant_lease) = Store::open_postgres_owned(
            pool.clone(),
            tid.clone(),
            PostgresOptions::default(),
            &tenant_inst,
            Duration::from_secs(60),
            OrchestratorOnly::for_tests(),
        )
        .await
        .unwrap();

        // Seed a remote-homed workspace (`ws-remote` -> `machine_id`) and a
        // tenant-local workspace (`ws-local` -> no home row).
        let ws_remote = Workspace {
            id: WorkspaceId("ws-remote".to_owned()),
            title: "Remote WS".to_owned(),
            branch: "main".to_owned(),
            created_at: "2026-01-01T00:00:00.000Z".to_owned(),
            updated_at: "2026-01-01T00:00:00.000Z".to_owned(),
            ..Default::default()
        };
        tenant_store.insert_workspace(&ws_remote).await.unwrap();
        tenant_store
            .set_workspace_home(
                &WorkspaceId("ws-remote".to_owned()),
                &WorkspaceHome {
                    home_id: HomeId("home-1".to_owned()),
                    node_id: Some(machine_id.to_owned()),
                    cloud_machine_id: None,
                    name: "Machine 1".to_owned(),
                    state: HomeState::Attached,
                    since: "2026-01-01T00:00:00.000Z".to_owned(),
                    last_backup_at: None,
                    backup_warning: false,
                    setup: None,
                },
            )
            .await
            .unwrap();

        let ws_local = Workspace {
            id: WorkspaceId("ws-local".to_owned()),
            title: "Local WS".to_owned(),
            branch: "main".to_owned(),
            created_at: "2026-01-01T00:00:00.000Z".to_owned(),
            updated_at: "2026-01-01T00:00:00.000Z".to_owned(),
            ..Default::default()
        };
        tenant_store.insert_workspace(&ws_local).await.unwrap();

        let forwarder = make_forwarder(pool.clone(), &tenant, &replica_inst, &mtls);

        Self {
            pool,
            tenant,
            tenant_holder,
            link_holder,
            tenant_keeper,
            link_keeper,
            tenant_store,
            link_store,
            forwarder,
        }
    }

    async fn stop(self) {
        let _ = self.tenant_keeper.deregister().await;
        let _ = self.link_keeper.deregister().await;
        self.tenant_holder.stop();
        self.link_holder.stop();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn machine_link_method_routes_to_link_lease_holder_when_distinct_from_tenant_holder() {
    let Some(url) = pg_url() else {
        return;
    };
    let fx = TwoHolderFixture::start(&url, "distinct", "machine-1").await;

    // Direct `machineId` selector -> link holder (Peer B).
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            1,
            "remoteMachines.refresh",
            json!({ "machineId": "machine-1" }),
        )
        .await,
        fx.link_holder.instance_id
    );

    // Direct `nodeId` selector -> link holder (Peer B).
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            2,
            "remoteMachines.models",
            json!({ "nodeId": "machine-1" }),
        )
        .await,
        fx.link_holder.instance_id
    );

    // Cloud machine direct `machineId` selector -> link holder (Peer B).
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            3,
            "cloudMachines.pause",
            json!({ "machineId": "machine-1" }),
        )
        .await,
        fx.link_holder.instance_id
    );

    // Workspace-bound machine-link method (`workspaceId` -> `workspace_home.node_id`) -> link holder (Peer B).
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            4,
            "file.read",
            json!({ "workspaceId": "ws-remote", "path": "README.md" }),
        )
        .await,
        fx.link_holder.instance_id
    );

    // Cross-workspace `targetWorkspaceId` -> link holder (Peer B).
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            5,
            "crossWorkspace.readNote",
            json!({ "workspaceId": "ws-local", "targetWorkspaceId": "ws-remote" }),
        )
        .await,
        fx.link_holder.instance_id
    );

    // Tenant-class method on the same remote workspace still routes to tenant holder (Peer A).
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            6,
            "workspace.archive",
            json!({ "workspaceId": "ws-remote" }),
        )
        .await,
        fx.tenant_holder.instance_id
    );

    fx.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unconnected_machine_falls_back_to_tenant_holder() {
    let Some(url) = pg_url() else {
        return;
    };
    let fx = TwoHolderFixture::start(&url, "fallback", "machine-1").await;

    // 1. Machine with no `machine-link` lease -> tenant holder.
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            1,
            "remoteMachines.refresh",
            json!({ "machineId": "machine-offline" }),
        )
        .await,
        fx.tenant_holder.instance_id
    );

    // 2. Tenant-local workspace (no `workspace_home` row) -> tenant holder.
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            2,
            "file.read",
            json!({ "workspaceId": "ws-local", "path": "README.md" }),
        )
        .await,
        fx.tenant_holder.instance_id
    );

    // 3. Unscoped machine-link method (`host.exec` without `workspaceId`) -> tenant holder.
    assert_eq!(
        forward_and_get_handler(&fx.forwarder, 3, "host.exec", json!({})).await,
        fx.tenant_holder.instance_id
    );

    // 4. Machine whose `machine-link` lease points to a dead / unregistered `server_process` -> tenant holder.
    sqlx::query(
        "INSERT INTO lease (tenant_id, scope, lease_key, holder, lease_id, token, expires_at, acquired_at) \
         VALUES ($1, $2, $3, $4, 'dead-lease', 1, clock_timestamp() + interval '60 seconds', clock_timestamp())",
    )
    .bind(&fx.tenant)
    .bind(MACHINE_LINK_LEASE_SCOPE)
    .bind("machine-dead-proc")
    .bind("unregistered-dead-peer")
    .execute(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            4,
            "remoteMachines.refresh",
            json!({ "machineId": "machine-dead-proc" }),
        )
        .await,
        fx.tenant_holder.instance_id
    );

    // 5. Machine whose `machine-link` lease has expired on the DB clock -> tenant holder.
    let expired_inst = format!("expired-holder-{}", fx.tenant);
    register_server_process(
        &fx.pool,
        &expired_inst,
        "127.0.0.1:1",
        ROUTER_PROTOCOL_VERSION,
        "test",
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO lease (tenant_id, scope, lease_key, holder, lease_id, token, expires_at, acquired_at) \
         VALUES ($1, $2, $3, $4, 'exp-lease', 1, clock_timestamp() - interval '5 seconds', clock_timestamp() - interval '65 seconds')",
    )
    .bind(&fx.tenant)
    .bind(MACHINE_LINK_LEASE_SCOPE)
    .bind("machine-expired")
    .bind(&expired_inst)
    .execute(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            5,
            "remoteMachines.refresh",
            json!({ "machineId": "machine-expired" }),
        )
        .await,
        fx.tenant_holder.instance_id
    );

    // Peer B (link_holder) should never have been contacted for any fallback call.
    assert_eq!(fx.link_holder.handled_count.load(Ordering::SeqCst), 0);

    fx.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agent_script_terminal_slots_resolve_to_tenant_holder() {
    let Some(url) = pg_url() else {
        return;
    };
    let fx = TwoHolderFixture::start(&url, "slots", "machine-1").await;

    // Even if rows exist in future per-resource lease scopes pointing at Peer B,
    // Phase 2 slots (`AgentRuntime`, `Script`, `Terminal`) always resolve to the
    // tenant holder (Peer A).
    for (scope, key) in [
        ("agent-runtime", "ag-1"),
        ("script", "sc-1"),
        ("terminal", "tm-1"),
    ] {
        sqlx::query(
            "INSERT INTO lease (tenant_id, scope, lease_key, holder, lease_id, token, expires_at, acquired_at) \
             VALUES ($1, $2, $3, $4, 'slot-lease', 1, clock_timestamp() + interval '60 seconds', clock_timestamp())",
        )
        .bind(&fx.tenant)
        .bind(scope)
        .bind(key)
        .bind(&fx.link_holder.instance_id)
        .execute(&fx.pool)
        .await
        .unwrap();
    }

    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            1,
            "agent.sendMessage",
            json!({ "agentId": "ag-1" }),
        )
        .await,
        fx.tenant_holder.instance_id
    );
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            2,
            "script.start",
            json!({ "scriptId": "sc-1" }),
        )
        .await,
        fx.tenant_holder.instance_id
    );
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            3,
            "terminal.write",
            json!({ "terminalId": "tm-1" }),
        )
        .await,
        fx.tenant_holder.instance_id
    );
    assert_eq!(
        forward_and_get_handler(&fx.forwarder, 4, "browser.exec", json!({})).await,
        fx.tenant_holder.instance_id
    );
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            5,
            "workspace.update",
            json!({ "workspaceId": "ws-remote", "archived": true }),
        )
        .await,
        fx.tenant_holder.instance_id
    );

    assert_eq!(fx.link_holder.handled_count.load(Ordering::SeqCst), 0);
    fx.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn not_holder_from_stale_link_holder_falls_back_to_tenant_holder() {
    let Some(url) = pg_url() else {
        return;
    };
    let fx = TwoHolderFixture::start(&url, "stale", "machine-moving").await;

    // Warm the resolver cache: call routes to Peer B (link holder).
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            1,
            "remoteMachines.refresh",
            json!({ "machineId": "machine-moving" }),
        )
        .await,
        fx.link_holder.instance_id
    );

    // Now Peer B releases its `machine-link` lease and rejects pre-dispatch with `NotHolder`.
    sqlx::query(
        "UPDATE lease SET holder = NULL, lease_id = NULL, expires_at = clock_timestamp() \
         WHERE tenant_id = $1 AND scope = $2 AND lease_key = $3",
    )
    .bind(&fx.tenant)
    .bind(MACHINE_LINK_LEASE_SCOPE)
    .bind("machine-moving")
    .execute(&fx.pool)
    .await
    .unwrap();
    fx.link_holder
        .return_not_holder
        .store(true, Ordering::SeqCst);

    // Next call hits Peer B from cache -> `NotHolder` -> cache invalidated ->
    // single retry bypasses cache, sees no live link lease, falls back to Peer A!
    assert_eq!(
        forward_and_get_handler(
            &fx.forwarder,
            2,
            "remoteMachines.refresh",
            json!({ "machineId": "machine-moving" }),
        )
        .await,
        fx.tenant_holder.instance_id
    );

    let _ = (&fx.tenant_store, &fx.link_store);
    fx.stop().await;
}
