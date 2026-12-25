//! Integration & E2E tests for PR 5a: self-hosted orchestrators refuse
//! pod-local head execution and `/tunnel` to pod loopback by default, with an
//! explicit opt-in (`INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1`) for
//! single-host operators.
//!
//! 1. `self_hosted_orchestrator_refuses_head_execution_and_tunnel_by_default_and_allows_opt_in`:
//!    - Mounts three tenants on `MultiTenantListener`:
//!      - `sh-default`: `TenantKind::SelfHosted` orchestrator (default opt-out).
//!      - `sh-optin`: `TenantKind::SelfHosted` orchestrator with opt-in `true`.
//!      - `cloud-co`: `TenantKind::Cloud` orchestrator with opt-in `true`
//!        (must remain unconditionally refused with `cloud-managed`).
//!    - Verifies `sh-default` refuses `host.exec`, `host.execStream`,
//!      `terminal.create`, `require_head_execution`, and `/tunnel` (`403` with
//!      plain-text body) naming `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1`.
//!    - Verifies `sh-optin` permits `host.exec` and `/tunnel` (full TCP
//!      loopback echo round-trip).
//!    - Verifies `cloud-co` stays refused even when opt-in is `true`.
//! 2. `forwarded_internal_tunnel_enforces_holder_head_execution_policy`:
//!    - Verifies that even if a replica allows `/tunnel`, the holder's
//!      `/internal/tunnel` handler refuses when the holder has head execution off.
//! 3. `server_binary_head_execution_default_refusal_and_opt_in_e2e` (`postgres`):
//!    - Spawns real `intentd-server` binaries proving:
//!      - Invalid `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=maybe` fails fast.
//!      - Default env refuses `host.exec` (`orchestrator-mode`) and `/tunnel` (`403`).
//!      - `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1` enables both.

#![cfg(unix)]

#[cfg(feature = "postgres")]
mod common;

use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_app::tenant::ClientConnections;
use intent_core::tenant_fence::TenantFence;
use intent_core::{Error, TenantKind, ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV};
use intent_services::{EventBus, Services};
use intent_transport::{PrimaryReverseRegistry, SecretTokenStore, TokenStore as _};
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
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::WebSocketStream;

const OP_OPEN: u8 = 0x01;
const OP_OPEN_OK: u8 = 0x02;
const OP_DATA: u8 = 0x04;
const OP_CLOSE: u8 = 0x06;

type ClientWs = WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

async fn sqlite_orchestrator_tenant(
    dir: &Path,
    name: &str,
    kind: TenantKind,
    allow_head_execution: bool,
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
            .with_workspaces_root(root.join("workspaces"))
            .with_orchestrator_mode(true)
            .with_orchestrator_allow_head_execution(allow_head_execution)
            .with_tenant_kind(kind),
    );
    (services, bus, reverse)
}

fn listen_config(
    dir: &Path,
    mtls: Option<&MtlsBundle>,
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
        internal: mtls.map(|m| InternalMtlsConfig {
            bind_addresses: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
            port: 0,
            server_cert_pem: m.server_cert.clone(),
            server_key_pem: m.server_key.clone(),
            client_ca_pem: m.ca.clone(),
            peer_ca_pem: None,
        }),
        forwarding_enabled,
        health_listen: None,
    }
}

fn owner_token(svc: &Services) -> String {
    SecretTokenStore::new(svc.secret_source())
        .load_token()
        .expect("owner token created on mount")
}

async fn connect_wss(port: u16, host: &str, path: &str, token: Option<&str>) -> ClientWs {
    let (tls, _) = try_connect_tls_client(port, host).await.unwrap();
    let uri = format!("ws://{host}{path}");
    let mut req = uri.into_client_request().unwrap();
    req.headers_mut()
        .insert(HOST, HeaderValue::from_str(host).unwrap());
    if let Some(tok) = token {
        req.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {tok}")).unwrap(),
        );
    }
    let (ws, _) = client_async(req, tls).await.expect("WSS upgrade");
    ws
}

async fn try_tunnel_upgrade_raw(port: u16, host: &str, token: Option<&str>) -> (u16, String) {
    let (mut tls, _) = try_connect_tls_client(port, host).await.unwrap();
    let auth_hdr = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "GET /tunnel HTTP/1.1\r\n\
         Host: {host}\r\n\
         {auth_hdr}\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n\r\n"
    );
    tls.write_all(req.as_bytes()).await.unwrap();
    tls.flush().await.unwrap();
    let mut raw = Vec::new();
    tls.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8(raw).expect("valid UTF-8 HTTP response");
    let (head, body) = text
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("malformed HTTP response: {text:?}"));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or_else(|| panic!("unparseable HTTP status line: {head:?}"));
    (status, body.to_owned())
}

async fn rpc_call(ws: &mut ClientWs, id: u64, method: &str, params: Value) -> Value {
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

#[track_caller]
fn assert_orchestrator_refusal(resp: &Value, label: &str) {
    let err = resp
        .get("error")
        .unwrap_or_else(|| panic!("{label}: expected error, got {resp}"));
    assert_eq!(err["code"], -32003, "{label}: {err}");
    assert_eq!(err["data"]["code"], "orchestrator-mode", "{label}: {err}");
    let detail = err["data"]["detail"].as_str().unwrap_or("");
    assert!(
        detail.contains(ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV),
        "{label}: refusal detail must name {ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV}: {err}"
    );
}

fn encode_tunnel_open(stream_id: u32, port: u16) -> Vec<u8> {
    let mut buf = Vec::with_capacity(7);
    buf.push(OP_OPEN);
    buf.extend_from_slice(&stream_id.to_be_bytes());
    buf.extend_from_slice(&port.to_be_bytes());
    buf
}

fn encode_tunnel_data(stream_id: u32, payload: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(5 + payload.len());
    buf.push(OP_DATA);
    buf.extend_from_slice(&stream_id.to_be_bytes());
    buf.extend_from_slice(payload);
    buf
}

fn encode_tunnel_close(stream_id: u32) -> Vec<u8> {
    let mut buf = Vec::with_capacity(5);
    buf.push(OP_CLOSE);
    buf.extend_from_slice(&stream_id.to_be_bytes());
    buf
}

#[tokio::test]
async fn self_hosted_orchestrator_refuses_head_execution_and_tunnel_by_default_and_allows_opt_in() {
    let dir = tempfile::tempdir().unwrap();
    let listener = MultiTenantListener::start(listen_config(dir.path(), None, false))
        .await
        .expect("start listener");
    let ws_port = listener.ws_port();

    // 1. SelfHosted orchestrator with default policy (allow_head_execution = false).
    let (sh_def_svc, sh_def_bus, sh_def_rev) =
        sqlite_orchestrator_tenant(dir.path(), "sh-default", TenantKind::SelfHosted, false).await;
    assert!(!sh_def_svc.host_isolation_policy().allow_head_execution);
    let sh_def_conns = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "sh-default",
            services: &sh_def_svc,
            bus: &sh_def_bus,
            reverse: sh_def_rev,
            connections: &sh_def_conns,
            router_fingerprint: None,
        })
        .await
        .expect("mount sh-default");

    // 2. SelfHosted orchestrator with single-host opt-in enabled.
    let (sh_opt_svc, sh_opt_bus, sh_opt_rev) =
        sqlite_orchestrator_tenant(dir.path(), "sh-optin", TenantKind::SelfHosted, true).await;
    assert!(sh_opt_svc.host_isolation_policy().allow_head_execution);
    let sh_opt_conns = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "sh-optin",
            services: &sh_opt_svc,
            bus: &sh_opt_bus,
            reverse: sh_opt_rev,
            connections: &sh_opt_conns,
            router_fingerprint: None,
        })
        .await
        .expect("mount sh-optin");

    // 3. Cloud tenant with opt-in passed true — MUST stay isolated (cloud invariant).
    let (cloud_svc, cloud_bus, cloud_rev) =
        sqlite_orchestrator_tenant(dir.path(), "cloud-co", TenantKind::Cloud, true).await;
    assert!(!cloud_svc.host_isolation_policy().allow_head_execution);
    let cloud_conns = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "cloud-co",
            services: &cloud_svc,
            bus: &cloud_bus,
            reverse: cloud_rev,
            connections: &cloud_conns,
            router_fingerprint: None,
        })
        .await
        .expect("mount cloud-co");

    // --- Default self-hosted orchestrator refusals ---
    let def_tok = owner_token(&sh_def_svc);
    let mut def_ws = connect_wss(ws_port, "sh-default.intent.test", "/ws", Some(&def_tok)).await;

    let r_exec = rpc_call(
        &mut def_ws,
        1,
        "host.exec",
        json!({ "command": "echo", "args": ["nope"] }),
    )
    .await;
    assert_orchestrator_refusal(&r_exec, "sh-default host.exec");

    let r_stream = rpc_call(
        &mut def_ws,
        2,
        "host.execStream",
        json!({ "command": "echo", "args": ["nope"] }),
    )
    .await;
    assert_orchestrator_refusal(&r_stream, "sh-default host.execStream");

    let r_term = rpc_call(
        &mut def_ws,
        3,
        "terminal.create",
        json!({ "workspaceId": "__chief__" }),
    )
    .await;
    assert_orchestrator_refusal(&r_term, "sh-default terminal.create");

    // Every `CloudRefusal::HeadExecution` method in `CLOUD_TENANT_REFUSED_METHODS`
    // must be refused at the transport gate on a default self-hosted orchestrator,
    // while non-HeadExecution methods (e.g. `host.invite.list`) stay served.
    let mut next_id = 100u64;
    let mut head_exec_count = 0usize;
    for &(method, class) in intent_transport::catalog::CLOUD_TENANT_REFUSED_METHODS {
        if class != intent_transport::catalog::CloudRefusal::HeadExecution {
            continue;
        }
        head_exec_count += 1;
        let reply = rpc_call(&mut def_ws, next_id, method, json!({})).await;
        next_id += 1;
        assert_orchestrator_refusal(&reply, &format!("sh-default catalog {method}"));
    }
    assert!(
        head_exec_count >= 25,
        "expected full HeadExecution catalog sweep, saw {head_exec_count}"
    );
    let r_invites = rpc_call(&mut def_ws, next_id, "host.invite.list", json!({})).await;
    next_id += 1;
    assert!(
        r_invites.get("error").is_none(),
        "non-HeadExecution method host.invite.list must remain served on sh-default: {r_invites}"
    );

    // Pre-admission script refusal: `script.start`, `script.restart`, and `script.run`
    // must refuse with `orchestrator-mode` before admitting or mutating a run.
    let r_create_script = rpc_call(
        &mut def_ws,
        next_id,
        "script.create",
        json!({
            "workspaceId": "__chief__",
            "name": "local-probe",
            "command": "echo nope",
            "mode": "command",
        }),
    )
    .await;
    next_id += 1;
    let script_id = r_create_script["result"]["id"]
        .as_str()
        .unwrap_or_else(|| panic!("expected script.create id, got {r_create_script}"))
        .to_owned();
    for script_method in ["script.start", "script.restart", "script.run"] {
        let reply = rpc_call(
            &mut def_ws,
            next_id,
            script_method,
            json!({ "workspaceId": "__chief__", "scriptId": script_id }),
        )
        .await;
        next_id += 1;
        assert_orchestrator_refusal(&reply, &format!("sh-default pre-admission {script_method}"));
    }

    // Stdio MCP servers are refused on a default self-hosted orchestrator.
    let r_stdio_mcp = rpc_call(
        &mut def_ws,
        next_id,
        "mcp.servers.create",
        json!({
            "config": {
                "id": "stdio-nope",
                "transport": "stdio",
                "command": "echo",
                "enabled": false,
            }
        }),
    )
    .await;
    assert!(
        r_stdio_mcp.get("error").is_some(),
        "sh-default must refuse stdio MCP server creation: {r_stdio_mcp}"
    );

    // Defense in depth: direct `WorkspaceApi` calls on `sh_def_svc` refuse with
    // `Error::OrchestratorMode` even without going through `conn.rs`.
    {
        use intent_core::WorkspaceApi as _;
        let assert_orch_err = |what: &str, err: Error| match err {
            Error::OrchestratorMode(msg) => assert!(
                msg.contains(ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV),
                "{what}: unexpected message: {msg}"
            ),
            other => panic!("{what}: expected Error::OrchestratorMode, got {other:?}"),
        };
        assert_orch_err(
            "require_head_execution",
            sh_def_svc
                .require_head_execution("app.exec.run")
                .unwrap_err(),
        );
        intent_core::with_caller(intent_core::Caller::Daemon, async {
            assert_orch_err(
                "git_clone",
                sh_def_svc
                    .git_clone(
                        "https://example.com/org/repo.git".into(),
                        dir.path().to_string_lossy().into_owned(),
                        None,
                        None,
                    )
                    .await
                    .unwrap_err(),
            );
            assert_orch_err(
                "initialize_repository",
                sh_def_svc
                    .initialize_repository(
                        dir.path().join("init-nope").to_string_lossy().into_owned(),
                    )
                    .await
                    .unwrap_err(),
            );
            assert_orch_err(
                "find_repositories",
                sh_def_svc
                    .find_repositories(dir.path().to_string_lossy().into_owned())
                    .await
                    .unwrap_err(),
            );
            assert_orch_err("repo_list", sh_def_svc.repo_list().await.unwrap_err());
            assert_orch_err(
                "repo_remove",
                sh_def_svc
                    .repo_remove(dir.path().to_string_lossy().into_owned())
                    .await
                    .unwrap_err(),
            );
            assert_orch_err(
                "app.session.grantPath",
                sh_def_svc
                    .app_call(
                        "app.session.grantPath".into(),
                        json!({
                            "sessionId": "s1",
                            "path": dir.path().to_string_lossy(),
                            "access": "read",
                        })
                        .as_object()
                        .unwrap()
                        .clone(),
                    )
                    .await
                    .unwrap_err(),
            );
        })
        .await;
    }

    // `/tunnel` on default self-hosted orchestrator returns 403 with explanatory body.
    let (tunnel_status, tunnel_body) =
        try_tunnel_upgrade_raw(ws_port, "sh-default.intent.test", Some(&def_tok)).await;
    assert_eq!(tunnel_status, 403, "default /tunnel must be 403");
    assert!(
        tunnel_body.contains(ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV),
        "default /tunnel 403 body must name {ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV}: {tunnel_body:?}"
    );
    let _ = def_ws.close(None).await;

    // --- Opt-in self-hosted orchestrator allows head execution and `/tunnel` ---
    let opt_tok = owner_token(&sh_opt_svc);
    let mut opt_ws = connect_wss(ws_port, "sh-optin.intent.test", "/ws", Some(&opt_tok)).await;
    let r_ok = rpc_call(
        &mut opt_ws,
        10,
        "host.exec",
        json!({ "command": "echo", "args": ["opt-in-ok"] }),
    )
    .await;
    let result = r_ok
        .get("result")
        .unwrap_or_else(|| panic!("expected host.exec result on sh-optin, got {r_ok}"));
    assert_eq!(result["exitCode"], 0);
    assert_eq!(result["stdout"], "opt-in-ok\n");
    let _ = opt_ws.close(None).await;

    // Real TCP loopback echo behind `/tunnel` on `sh-optin`.
    let echo_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let echo_port = echo_listener.local_addr().unwrap().port();
    let echo_task = tokio::spawn(async move {
        if let Ok((mut s, _)) = echo_listener.accept().await {
            let mut buf = [0u8; 64];
            if let Ok(n) = s.read(&mut buf).await {
                let _ = s.write_all(&buf[..n]).await;
            }
        }
    });
    let mut tunnel_ws =
        connect_wss(ws_port, "sh-optin.intent.test", "/tunnel", Some(&opt_tok)).await;
    tunnel_ws
        .send(Message::Binary(encode_tunnel_open(1, echo_port).into()))
        .await
        .unwrap();
    let open_reply = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        tunnel_ws.next(),
    )
    .await
    .expect("tunnel OPEN_OK timeout")
    .expect("tunnel frame")
    .unwrap();
    assert_eq!(
        open_reply,
        Message::Binary(vec![OP_OPEN_OK, 0, 0, 0, 1].into())
    );

    tunnel_ws
        .send(Message::Binary(
            encode_tunnel_data(1, b"ping-loopback").into(),
        ))
        .await
        .unwrap();
    let data_reply = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        tunnel_ws.next(),
    )
    .await
    .expect("tunnel DATA timeout")
    .expect("tunnel frame")
    .unwrap();
    assert_eq!(
        data_reply,
        Message::Binary(encode_tunnel_data(1, b"ping-loopback").into())
    );
    tunnel_ws
        .send(Message::Binary(encode_tunnel_close(1).into()))
        .await
        .unwrap();
    let _ = tunnel_ws.close(None).await;
    echo_task.abort();

    // --- Cloud tenant ignores opt-in and stays unconditionally isolated ---
    let cloud_err = cloud_svc
        .require_head_execution("app.exec.run")
        .unwrap_err();
    match cloud_err {
        Error::CloudManaged(msg) => assert!(
            !msg.contains(ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV),
            "cloud refusal must never mention self-hosted opt-in flag: {msg}"
        ),
        other => panic!("expected Error::CloudManaged, got {other:?}"),
    }
    let (cloud_tunnel_status, cloud_tunnel_body) =
        try_tunnel_upgrade_raw(ws_port, "cloud-co.intent.test", None).await;
    assert_eq!(cloud_tunnel_status, 403);
    assert!(
        !cloud_tunnel_body.contains(ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV),
        "cloud /tunnel 403 must not mention self-hosted opt-in flag: {cloud_tunnel_body:?}"
    );

    listener.stop().await;
}

#[tokio::test]
async fn forwarded_internal_tunnel_enforces_holder_head_execution_policy() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();

    // Holder has head execution DISABLED (default).
    let holder =
        MultiTenantListener::start(listen_config(&dir.path().join("holder"), Some(&mtls), true))
            .await
            .expect("start holder");
    let holder_internal_port = holder.internal_port().expect("holder internal port");
    let (holder_svc, holder_bus, holder_rev) =
        sqlite_orchestrator_tenant(dir.path(), "acme-holder", TenantKind::SelfHosted, false).await;
    let holder_conns = ClientConnections::default();
    let fence = TenantFence::new();
    holder
        .mount_tenant_with_fence(
            TenantMount {
                tenant: "acme",
                services: &holder_svc,
                bus: &holder_bus,
                reverse: holder_rev,
                connections: &holder_conns,
                router_fingerprint: None,
            },
            Some(fence),
        )
        .await
        .expect("mount holder tenant");
    let holder_token = owner_token(&holder_svc);

    // Replica is misconfigured with head execution ENABLED and shares the same
    // owner token, forwarding `/tunnel` to the holder over `/internal/tunnel`.
    let replica = MultiTenantListener::start(listen_config(
        &dir.path().join("replica"),
        Some(&mtls),
        true,
    ))
    .await
    .expect("start replica");
    let replica_ws_port = replica.ws_port();

    let (replica_svc, replica_bus, replica_rev) =
        sqlite_orchestrator_tenant(dir.path(), "acme-replica", TenantKind::SelfHosted, true).await;
    // Mirror the holder's owner token into the replica's secret store so
    // replica admission passes and the upgrade reaches `/internal/tunnel`.
    SecretTokenStore::new(replica_svc.secret_source())
        .store_token(&holder_token)
        .expect("mirror owner token");
    let (_holder_tx, holder_rx) = tokio::sync::watch::channel(Some("holder-1".to_owned()));
    let replica_state = intent_services::replica::ReplicaState::new(holder_rx);
    let replica_svc = replica_svc.with_replica(replica_state);

    let pool_cfg = PeerPoolConfig::from_pem(
        "replica-1".to_owned(),
        &mtls.server_cert,
        &mtls.server_key,
        &mtls.ca,
        Some("localhost".to_owned()),
    )
    .expect("peer pool config");
    let peer_pool = Arc::new(PeerLinkPool::new(pool_cfg));
    let lookup: HolderLookupFn = Arc::new(move |_tenant| {
        Box::pin(async move {
            Ok(Some(PeerTarget {
                instance_id: "holder-1".to_owned(),
                internal_addr: format!("127.0.0.1:{holder_internal_port}"),
            }))
        })
    });
    let forwarder = Arc::new(ServerForwarder::new(
        "acme".to_owned(),
        "replica-1".to_owned(),
        peer_pool,
        lookup,
    ));
    let replica_conns = ClientConnections::default();
    replica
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
        .expect("mount replica tenant");

    let (status, _body) =
        try_tunnel_upgrade_raw(replica_ws_port, "acme.intent.test", Some(&holder_token)).await;
    assert_eq!(
        status, 403,
        "holder must refuse forwarded /internal/tunnel when holder head execution is disabled"
    );

    replica.stop().await;
    holder.stop().await;
}

#[cfg(feature = "postgres")]
fn parse_logged_ws_port(log: &str) -> Option<u16> {
    for line in log.lines().rev() {
        if !line.contains("multi-tenant client listener started") {
            continue;
        }
        if let Some(after) = line.split("ws_port=").nth(1) {
            let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
            if let Ok(port) = digits.parse::<u16>() {
                if port > 0 {
                    return Some(port);
                }
            }
        }
    }
    None
}

#[cfg(feature = "postgres")]
async fn plain_tunnel_upgrade_status(port: u16) -> (u16, String) {
    let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let req = "GET /tunnel HTTP/1.1\r\n\
         Host: 127.0.0.1\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n\r\n";
    tcp.write_all(req.as_bytes()).await.unwrap();
    tcp.flush().await.unwrap();
    let mut buf = [0u8; 4096];
    let n = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        tcp.read(&mut buf),
    )
    .await
    .expect("read /tunnel response")
    .unwrap();
    let text = String::from_utf8_lossy(&buf[..n]).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or_else(|| panic!("unparseable HTTP status line: {head:?}"));
    (status, body.to_owned())
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_binary_head_execution_default_refusal_and_opt_in_e2e() {
    use base64::Engine as _;
    use intentd_server::listen::{INSECURE_ENV, SOCKET_ENV, TLS_DIR_ENV, WS_PORT_ENV};
    use intentd_server::object_storage::{FS_DIR_ENV, ORCHESTRATOR_STORAGE_MODE_ENV};

    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let work = tempfile::tempdir().unwrap();
    let fs_dir = work.path().join("fs-objects");
    let secrets_key_b64 = base64::engine::general_purpose::STANDARD.encode([0x43u8; 32]);

    // 1. Invalid env var value fails closed before connecting.
    let bad_output = std::process::Command::new(env!("CARGO_BIN_EXE_intentd-server"))
        .env("INTENTD_POSTGRES_URL", &db_url)
        .env("INTENTD_SECRETS_KEY", &secrets_key_b64)
        .env("INTENTD_SECRETS_KEY_ID", "k1")
        .env(ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV, "maybe")
        .output()
        .expect("run intentd-server with invalid env");
    assert!(!bad_output.status.success());
    let bad_combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&bad_output.stdout),
        String::from_utf8_lossy(&bad_output.stderr)
    );
    assert!(
        bad_combined.contains(ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV),
        "expected error naming {ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV}, got: {bad_combined}"
    );

    let spawn_one = |instance: &str, allow_env: Option<&str>| {
        let data_dir = work.path().join(format!("{instance}-data"));
        let sock_path = work.path().join(format!("{instance}.sock"));
        let tls_dir = work.path().join(format!("{instance}-tls"));
        let log_path = work.path().join(format!("{instance}.log"));
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&tls_dir).unwrap();
        let log_file = std::fs::File::create(&log_path).unwrap();
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_intentd-server"));
        cmd.env("INTENTD_POSTGRES_URL", &db_url)
            .env_remove("INTENTD_POSTGRES_TENANTS")
            .env_remove(intentd_server::placement::PLACEMENT_ENV)
            .env("INTENTD_SERVER_INSTANCE", instance)
            .env(SOCKET_ENV, &sock_path)
            .env(WS_PORT_ENV, "0")
            .env(TLS_DIR_ENV, &tls_dir)
            .env(INSECURE_ENV, "1")
            .env("INTENTD_DATA_DIR", &data_dir)
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1")
            .env("INTENTD_SECRETS_KEY", &secrets_key_b64)
            .env("INTENTD_SECRETS_KEY_ID", "k1")
            .env(ORCHESTRATOR_STORAGE_MODE_ENV, "object")
            .env(FS_DIR_ENV, &fs_dir)
            .env_remove(intentd_server::object_storage::S3_BUCKET_ENV)
            .env_remove(intentd_server::repos::REPOS_URL_ENV)
            .env_remove(intentd_server::REPLICA_ENV)
            .env_remove(intentd_server::FORWARDING_ENV)
            .env_remove(intentd_server::REQUEST_WRITES_ENV)
            .env(intentd_server::HANDOFF_ENV, "1")
            .env(intentd_server::CLAIM_WAIT_ENV, "30")
            .stdin(std::process::Stdio::null())
            .stdout(log_file.try_clone().unwrap())
            .stderr(log_file);
        match allow_env {
            Some(v) => {
                cmd.env(ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV, v);
            }
            None => {
                cmd.env_remove(ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV);
            }
        }
        let child =
            intentd_test_support::GuardedChild::spawn(&mut cmd).expect("spawn intentd-server");
        (child, sock_path, log_path)
    };

    // 2. Default (env unset): refuses host.exec and /tunnel.
    let (mut child1, sock1, log1) = spawn_one("exec-default", None);
    let epoch1 = common::wait_for_child_lease_claim(
        &pool,
        "default",
        "exec-default",
        0,
        Duration::from_secs(30),
        &mut child1,
        &log1,
    )
    .await;
    let (mut uds1, ws_port1) = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(30)),
        async {
            loop {
                if let Some(status) = child1.try_wait().expect("poll child1") {
                    panic!(
                        "child1 exited early ({status}); log:\n{}",
                        std::fs::read_to_string(&log1).unwrap_or_default()
                    );
                }
                let log = std::fs::read_to_string(&log1).unwrap_or_default();
                if let Some(port) = parse_logged_ws_port(&log) {
                    if sock1.exists() {
                        return (common::Uds::connect(&sock1).await, port);
                    }
                }
                // timing-guard: poll interval waiting for static server UDS + WS startup
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        },
    )
    .await
    .expect("wait for child1");

    let r_def = uds1
        .rpc(1, "host.exec", json!({ "command": "echo", "args": ["no"] }))
        .await;
    assert_orchestrator_refusal(&r_def, "binary default host.exec");
    let (tunnel_st1, tunnel_body1) = plain_tunnel_upgrade_status(ws_port1).await;
    assert_eq!(tunnel_st1, 403);
    assert!(
        tunnel_body1.contains(ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV),
        "binary default /tunnel 403 must name flag: {tunnel_body1:?}"
    );

    // Gracefully stop child1 via SIGTERM (with HANDOFF=1) so it releases its lease cleanly.
    drop(uds1);
    let _ = child1.terminate(Duration::from_secs(15));

    // 3. Opt-in (`INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1`): permits host.exec & /tunnel.
    let (mut child2, sock2, log2) = spawn_one("exec-optin", Some("1"));
    let _epoch2 = common::wait_for_child_lease_claim(
        &pool,
        "default",
        "exec-optin",
        epoch1,
        Duration::from_secs(30),
        &mut child2,
        &log2,
    )
    .await;
    let (mut uds2, ws_port2) = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(30)),
        async {
            loop {
                if let Some(status) = child2.try_wait().expect("poll child2") {
                    panic!(
                        "child2 exited early ({status}); log:\n{}",
                        std::fs::read_to_string(&log2).unwrap_or_default()
                    );
                }
                let log = std::fs::read_to_string(&log2).unwrap_or_default();
                if let Some(port) = parse_logged_ws_port(&log) {
                    if sock2.exists() {
                        return (common::Uds::connect(&sock2).await, port);
                    }
                }
                // timing-guard: poll interval waiting for static server UDS + WS startup
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        },
    )
    .await
    .expect("wait for child2");

    let r_opt = uds2
        .rpc(
            2,
            "host.exec",
            json!({ "command": "echo", "args": ["yes"] }),
        )
        .await;
    let res = common::result(&r_opt);
    assert_eq!(res["exitCode"], 0);
    assert_eq!(res["stdout"], "yes\n");

    let (tunnel_st2, _) = plain_tunnel_upgrade_status(ws_port2).await;
    assert_eq!(
        tunnel_st2, 101,
        "opt-in /tunnel must upgrade to 101 Switching Protocols"
    );

    drop(uds2);
    child2.kill_tree().expect("stop child2");
    let _ = child2.wait();
}
