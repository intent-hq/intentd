//! Integration & E2E tests for PR 4: dedicated opt-in plain-HTTP probe and
//! Prometheus metrics listener (`INTENTD_SERVER_HEALTH_LISTEN`).
//!
//! 1. `dedicated_health_listener_serves_probes_and_metrics_and_blocks_wss_and_mtls`:
//!    - Starts `MultiTenantListener` with `health_listen: Some(127.0.0.1:0)`,
//!      public WSS (TLS), and internal mTLS.
//!    - Verifies plain HTTP `GET`/`HEAD` on `/health`, `/healthz`, `/ready`,
//!      `/readyz`, `/metrics`, and `404` on other paths/methods with
//!      `Cache-Control: no-store`.
//!    - Verifies readiness transition (`503 starting` -> `200 ready`) and
//!      Prometheus metric updates across tenant mount, rejected probes, TLS
//!      role-less rejection, and tenant unmount.
//!    - Verifies WSS (`HopKind::Public`) and internal mTLS (`RouterMtls` ->
//!      `404`, `ServerPeerMtls` -> `403`) refuse `/health`, `/healthz`,
//!      `/ready`, `/readyz`, `/metrics`, and query-string variants like
//!      `/health?probe=1`.
//! 2. `legacy_wss_probes_stay_available_only_when_dedicated_health_listen_is_unset_and_never_on_mtls`:
//!    - Starts `MultiTenantListener` with `health_listen: None`.
//!    - Verifies `health_addr()` / `health_port()` are `None`, legacy WSS
//!      `GET /health` and `GET /ready` remain `200`, WSS `/healthz`/`/readyz`/
//!      `/metrics` return `404`, and internal mTLS never serves any probe path.
//! 3. `server_binary_dedicated_health_listen_e2e` (`postgres` feature):
//!    - Spawns the real `intentd-server` binary with
//!      `INTENTD_SERVER_HEALTH_LISTEN=127.0.0.1:0` against isolated Postgres +
//!      `FsObjectStore`.
//!    - Verifies plain-HTTP `/health`, `/healthz`, `/ready` (`"objectStorage":"ok"`),
//!      `/readyz`, and `/metrics` gauges, and proves WSS refuses `/health`,
//!      `/ready`, and `/metrics` with `404`.

#![cfg(unix)]

#[cfg(feature = "postgres")]
mod common;

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;

use intent_app::tenant::ClientConnections;
use intent_core::TenantKind;
use intent_services::{EventBus, Services};
use intent_transport::{build_internal_client_tls_config, PrimaryReverseRegistry};
use intentd_server::listen::{
    InternalMtlsConfig, ListenConfig, MultiTenantListenConfig, MultiTenantListener,
    PublicRouterConfig, TenantMount,
};
use intentd_test_support::mtls::{generate_mtls_bundle, try_connect_tls_client, MtlsBundle};
use rustls_pki_types::ServerName;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

struct HttpResponse {
    status_code: u16,
    headers: HashMap<String, String>,
    body: String,
}

async fn send_http_request<S>(mut stream: S, method: &str, host: &str, path: &str) -> HttpResponse
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let req = format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8(raw).expect("valid UTF-8 HTTP response");
    let (head, body) = text
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("malformed HTTP response: {text:?}"));
    let mut lines = head.lines();
    let status_line = lines.next().expect("HTTP status line");
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or_else(|| panic!("unparseable HTTP status line: {status_line:?}"));
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    HttpResponse {
        status_code,
        headers,
        body: body.to_owned(),
    }
}

async fn plain_http(port: u16, method: &str, path: &str) -> HttpResponse {
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    send_http_request(tcp, method, "127.0.0.1", path).await
}

async fn wss_http(port: u16, host: &str, method: &str, path: &str) -> HttpResponse {
    let (tls, _) = try_connect_tls_client(port, host).await.unwrap();
    send_http_request(tls, method, host, path).await
}

async fn mtls_http(
    port: u16,
    client_cert_pem: &str,
    client_key_pem: &str,
    ca_pem: &str,
    method: &str,
    path: &str,
) -> HttpResponse {
    let cfg = build_internal_client_tls_config(client_cert_pem, client_key_pem, ca_pem).unwrap();
    let connector = TlsConnector::from(cfg);
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let tls = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .expect("mTLS client handshake");
    send_http_request(tls, method, "localhost", path).await
}

async fn sqlite_tenant(
    dir: &Path,
    name: &str,
    kind: TenantKind,
) -> (Services, EventBus, Arc<PrimaryReverseRegistry>) {
    let root = dir.join(name);
    std::fs::create_dir_all(&root).unwrap();
    let store = intent_store::Store::open(&root.join("db.sqlite"))
        .await
        .unwrap();
    let bus = EventBus::new(store.clone());
    let reverse = Arc::new(PrimaryReverseRegistry::new());
    let services = Services::new_isolated(store)
        .with_tenant_kind(kind)
        .with_event_bus(bus.clone())
        .with_reverse_dispatch(reverse.clone())
        .with_workspaces_root(root.join("workspaces"));
    (services, bus, reverse)
}

fn listen_config(
    dir: &Path,
    mtls: &MtlsBundle,
    health_listen: Option<SocketAddr>,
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
        forwarding_enabled: true,
        health_listen,
    }
}

#[track_caller]
fn metric_value(body: &str, metric: &str) -> u64 {
    for line in body.lines() {
        if line.starts_with('#') || line.trim().is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix(metric) {
            if let Some(val) = rest.strip_prefix(' ') {
                return val
                    .trim()
                    .parse::<u64>()
                    .unwrap_or_else(|e| panic!("bad metric value in {line:?}: {e}"));
            }
        }
    }
    panic!("metric {metric:?} not found in:\n{body}");
}

#[tokio::test]
async fn dedicated_health_listener_serves_probes_and_metrics_and_blocks_wss_and_mtls() {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let health_bind = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, Some(health_bind)))
        .await
        .expect("start listener with dedicated health port");

    let health_port = listener
        .health_port()
        .expect("dedicated health listener must report bound port");
    let ws_port = listener.ws_port();
    let internal_port = listener.internal_port().expect("internal mTLS port");
    assert_ne!(health_port, ws_port);
    assert_ne!(health_port, internal_port);

    // 1. Before any tenant is mounted: /health and /healthz are 200; /ready and /readyz are 503.
    for path in ["/health", "/healthz"] {
        let resp = plain_http(health_port, "GET", path).await;
        assert_eq!(resp.status_code, 200, "GET {path}");
        assert_eq!(
            resp.headers.get("content-type").map(String::as_str),
            Some("application/json")
        );
        assert_eq!(
            resp.headers.get("cache-control").map(String::as_str),
            Some("no-store")
        );
        let json: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(json["status"], "ok");

        let head = plain_http(health_port, "HEAD", path).await;
        assert_eq!(head.status_code, 200, "HEAD {path}");
        assert!(head.body.is_empty(), "HEAD {path} must have empty body");
        assert_eq!(
            head.headers.get("cache-control").map(String::as_str),
            Some("no-store")
        );
    }

    for path in ["/ready", "/readyz"] {
        let resp = plain_http(health_port, "GET", path).await;
        assert_eq!(resp.status_code, 503, "GET {path} before mount");
        assert_eq!(
            resp.headers.get("cache-control").map(String::as_str),
            Some("no-store")
        );
        let json: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(json["status"], "starting");

        let head = plain_http(health_port, "HEAD", path).await;
        assert_eq!(head.status_code, 503, "HEAD {path} before mount");
        assert!(head.body.is_empty());
    }

    // Unknown path & unsupported method on health listener return 404.
    let unknown = plain_http(health_port, "GET", "/ws").await;
    assert_eq!(unknown.status_code, 404);
    let post = plain_http(health_port, "POST", "/health").await;
    assert_eq!(post.status_code, 404);

    // Initial /metrics scrape: ready=0, tenants=0.
    let m0 = plain_http(health_port, "GET", "/metrics").await;
    assert_eq!(m0.status_code, 200);
    assert_eq!(
        m0.headers.get("content-type").map(String::as_str),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    assert_eq!(
        m0.headers.get("cache-control").map(String::as_str),
        Some("no-store")
    );
    assert_eq!(metric_value(&m0.body, "intentd_server_ready"), 0);
    assert_eq!(
        metric_value(&m0.body, r#"intentd_server_tenants_mounted{role="owner"}"#),
        0
    );
    assert_eq!(
        metric_value(
            &m0.body,
            r#"intentd_server_tenants_mounted{role="replica"}"#
        ),
        0
    );
    let m_head = plain_http(health_port, "HEAD", "/metrics").await;
    assert_eq!(m_head.status_code, 200);
    assert!(m_head.body.is_empty());

    // 2. Mount both a SelfHosted tenant and a Cloud tenant.
    let (sh_svc, sh_bus, sh_rev) = sqlite_tenant(dir.path(), "acme", TenantKind::SelfHosted).await;
    let sh_conns = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "acme",
            services: &sh_svc,
            bus: &sh_bus,
            reverse: sh_rev,
            connections: &sh_conns,
            router_fingerprint: None,
        })
        .await
        .expect("mount self-hosted tenant");

    let (cl_svc, cl_bus, cl_rev) = sqlite_tenant(dir.path(), "cloud-co", TenantKind::Cloud).await;
    let cl_conns = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "cloud-co",
            services: &cl_svc,
            bus: &cl_bus,
            reverse: cl_rev.clone(),
            connections: &cl_conns,
            router_fingerprint: None,
        })
        .await
        .expect("mount cloud tenant");

    for path in ["/ready", "/readyz"] {
        let resp = plain_http(health_port, "GET", path).await;
        assert_eq!(resp.status_code, 200, "GET {path} after mount");
        let json: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(json["status"], "ready");
    }

    // 3. Dedicated health port is enabled, so WSS refuses ALL 5 probe/metrics
    // paths (including query-string variants) with 404.
    for path in [
        "/health",
        "/healthz",
        "/ready",
        "/readyz",
        "/metrics",
        "/health?probe=1",
        "/ready?verbose=1",
    ] {
        let resp = wss_http(ws_port, "acme.intent.test", "GET", path).await;
        assert_eq!(
            resp.status_code, 404,
            "WSS must refuse {path} when dedicated health listener is enabled"
        );
    }

    // 4. Internal mTLS NEVER serves probes/metrics: RouterMtls -> 404, ServerPeerMtls -> 403.
    for path in [
        "/health",
        "/healthz",
        "/ready",
        "/readyz",
        "/metrics",
        "/health?probe=1",
    ] {
        let router_resp = mtls_http(
            internal_port,
            &mtls.client_cert,
            &mtls.client_key,
            &mtls.ca,
            "GET",
            path,
        )
        .await;
        assert_eq!(
            router_resp.status_code, 404,
            "RouterMtls must refuse {path} with 404"
        );

        let peer_resp = mtls_http(
            internal_port,
            &mtls.server_cert,
            &mtls.server_key,
            &mtls.ca,
            "GET",
            path,
        )
        .await;
        assert_eq!(
            peer_resp.status_code, 403,
            "ServerPeerMtls must refuse {path} with 403"
        );
    }

    // 5. Scrape /metrics after traffic and verify gauges + counters + zero tenant ID leakage.
    let m1 = plain_http(health_port, "GET", "/metrics").await;
    assert_eq!(m1.status_code, 200);
    assert_eq!(metric_value(&m1.body, "intentd_server_ready"), 1);
    assert_eq!(
        metric_value(&m1.body, r#"intentd_server_tenants_mounted{role="owner"}"#),
        2
    );
    assert_eq!(
        metric_value(&m1.body, "intentd_server_tenant_mounts_total"),
        2
    );
    assert_eq!(
        metric_value(&m1.body, "intentd_server_tenant_unmounts_total"),
        0
    );
    assert!(
        metric_value(
            &m1.body,
            r#"intentd_server_connections_total{hop="public"}"#
        ) >= 7
    );
    assert!(
        metric_value(
            &m1.body,
            r#"intentd_server_connections_total{hop="router_mtls"}"#
        ) >= 6
    );
    assert!(
        metric_value(
            &m1.body,
            r#"intentd_server_connections_total{hop="server_peer_mtls"}"#
        ) >= 6
    );
    assert!(
        metric_value(
            &m1.body,
            r#"intentd_server_upgrades_rejected_total{reason="not_found"}"#
        ) >= 13
    );
    assert!(
        metric_value(
            &m1.body,
            r#"intentd_server_upgrades_rejected_total{reason="forbidden"}"#
        ) >= 6
    );
    assert!(
        metric_value(
            &m1.body,
            r#"intentd_server_health_requests_total{endpoint="health"}"#
        ) >= 4
    );
    assert!(
        metric_value(
            &m1.body,
            r#"intentd_server_health_requests_total{endpoint="ready"}"#
        ) >= 6
    );
    assert!(
        metric_value(
            &m1.body,
            r#"intentd_server_health_requests_total{endpoint="metrics"}"#
        ) >= 3
    );
    assert!(
        metric_value(
            &m1.body,
            r#"intentd_server_health_requests_total{endpoint="other"}"#
        ) >= 2
    );
    assert!(
        !m1.body.contains("acme") && !m1.body.contains("cloud-co"),
        "Prometheus metrics must never leak tenant IDs:\n{}",
        m1.body
    );

    // 6. Replacing an already-mounted tenant records both mount and unmount so
    // `mounts - unmounts == mounted`, and unmounting decrements cleanly.
    listener
        .mount_tenant(TenantMount {
            tenant: "cloud-co",
            services: &cl_svc,
            bus: &cl_bus,
            reverse: cl_rev,
            connections: &cl_conns,
            router_fingerprint: None,
        })
        .await
        .expect("replace cloud tenant");
    let m_rep = plain_http(health_port, "GET", "/metrics").await;
    assert_eq!(
        metric_value(
            &m_rep.body,
            r#"intentd_server_tenants_mounted{role="owner"}"#
        ),
        2
    );
    assert_eq!(
        metric_value(&m_rep.body, "intentd_server_tenant_mounts_total"),
        3
    );
    assert_eq!(
        metric_value(&m_rep.body, "intentd_server_tenant_unmounts_total"),
        1
    );

    listener.unmount_tenant("cloud-co").await;
    let m2 = plain_http(health_port, "GET", "/metrics").await;
    assert_eq!(
        metric_value(&m2.body, r#"intentd_server_tenants_mounted{role="owner"}"#),
        1
    );
    assert_eq!(
        metric_value(&m2.body, "intentd_server_tenant_unmounts_total"),
        2
    );

    // 7. Marking draining flips /ready and /readyz to 503 {"status":"draining"}
    // and intentd_server_ready to 0 while /health and /healthz stay 200.
    listener.mark_draining();
    for path in ["/ready", "/readyz"] {
        let resp = plain_http(health_port, "GET", path).await;
        assert_eq!(resp.status_code, 503, "GET {path} while draining");
        let json: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(json["status"], "draining");
    }
    for path in ["/health", "/healthz"] {
        let resp = plain_http(health_port, "GET", path).await;
        assert_eq!(
            resp.status_code, 200,
            "GET {path} must stay 200 while draining"
        );
        let json: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(json["status"], "ok");
    }
    let m3 = plain_http(health_port, "GET", "/metrics").await;
    assert_eq!(m3.status_code, 200);
    assert_eq!(metric_value(&m3.body, "intentd_server_ready"), 0);

    listener.stop().await;
}

#[tokio::test]
async fn legacy_wss_probes_stay_available_only_when_dedicated_health_listen_is_unset_and_never_on_mtls(
) {
    let dir = tempfile::tempdir().unwrap();
    let mtls = generate_mtls_bundle();
    let listener = MultiTenantListener::start(listen_config(dir.path(), &mtls, None))
        .await
        .expect("start listener without dedicated health port");

    assert_eq!(listener.health_addr(), None);
    assert_eq!(listener.health_port(), None);

    let ws_port = listener.ws_port();
    let internal_port = listener.internal_port().expect("internal mTLS port");

    let (svc, bus, rev) = sqlite_tenant(dir.path(), "acme", TenantKind::SelfHosted).await;
    let conns = ClientConnections::default();
    listener
        .mount_tenant(TenantMount {
            tenant: "acme",
            services: &svc,
            bus: &bus,
            reverse: rev,
            connections: &conns,
            router_fingerprint: None,
        })
        .await
        .expect("mount tenant");

    // Legacy WSS GET /health and GET /ready still return 200 when opt-in port is unset.
    let health = wss_http(ws_port, "acme.intent.test", "GET", "/health").await;
    assert_eq!(health.status_code, 200);
    let ready = wss_http(ws_port, "acme.intent.test", "GET", "/ready").await;
    assert_eq!(ready.status_code, 200);

    // New endpoints (/healthz, /readyz, /metrics) are NEVER served on WSS.
    for path in ["/healthz", "/readyz", "/metrics"] {
        let resp = wss_http(ws_port, "acme.intent.test", "GET", path).await;
        assert_eq!(resp.status_code, 404, "WSS must never serve {path}");
    }

    // Internal mTLS NEVER serves any probe/metrics endpoint, even when opt-in port is unset.
    for path in ["/health", "/healthz", "/ready", "/readyz", "/metrics"] {
        let router_resp = mtls_http(
            internal_port,
            &mtls.client_cert,
            &mtls.client_key,
            &mtls.ca,
            "GET",
            path,
        )
        .await;
        assert_eq!(
            router_resp.status_code, 404,
            "RouterMtls must refuse {path}"
        );

        let peer_resp = mtls_http(
            internal_port,
            &mtls.server_cert,
            &mtls.server_key,
            &mtls.ca,
            "GET",
            path,
        )
        .await;
        assert_eq!(
            peer_resp.status_code, 403,
            "ServerPeerMtls must refuse {path}"
        );
    }

    listener.stop().await;
}

#[cfg(feature = "postgres")]
fn parse_logged_ports(log: &str) -> Option<(u16, u16)> {
    for line in log.lines().rev() {
        if !line.contains("multi-tenant client listener started") {
            continue;
        }
        let ws_port = line
            .split("ws_port=")
            .nth(1)?
            .chars()
            .take_while(char::is_ascii_digit)
            .collect::<String>()
            .parse::<u16>()
            .ok()?;
        let health_part = line.split("health_addr=Some(").nth(1)?;
        let addr_str = health_part.split(')').next()?;
        let health_addr: SocketAddr = addr_str.parse().ok()?;
        if ws_port > 0 && health_addr.port() > 0 {
            return Some((ws_port, health_addr.port()));
        }
    }
    None
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_binary_dedicated_health_listen_e2e() {
    use std::time::Duration;

    use base64::Engine as _;
    use intentd_server::listen::{
        HEALTH_LISTEN_ENV, INSECURE_ENV, SOCKET_ENV, TLS_DIR_ENV, WS_PORT_ENV,
    };
    use intentd_server::object_storage::{FS_DIR_ENV, ORCHESTRATOR_STORAGE_MODE_ENV};

    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let work = tempfile::tempdir().unwrap();
    let data_dir = work.path().join("data");
    let fs_dir = work.path().join("fs-objects");
    let sock_path = work.path().join("server.sock");
    let tls_dir = work.path().join("tls");
    let log_path = work.path().join("server.log");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&tls_dir).unwrap();
    let log_file = std::fs::File::create(&log_path).unwrap();
    let secrets_key_b64 = base64::engine::general_purpose::STANDARD.encode([0x42u8; 32]);

    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_intentd-server"));
    cmd.env("INTENTD_POSTGRES_URL", &db_url)
        .env_remove("INTENTD_POSTGRES_TENANTS")
        .env_remove(intentd_server::placement::PLACEMENT_ENV)
        .env("INTENTD_SERVER_INSTANCE", "probe-e2e-1")
        .env(SOCKET_ENV, &sock_path)
        .env(WS_PORT_ENV, "0")
        .env(TLS_DIR_ENV, &tls_dir)
        .env(INSECURE_ENV, "1")
        .env(HEALTH_LISTEN_ENV, "127.0.0.1:0")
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
        .env_remove(intentd_server::HANDOFF_ENV)
        .env(intentd_server::CLAIM_WAIT_ENV, "0")
        .stdin(std::process::Stdio::null())
        .stdout(log_file.try_clone().unwrap())
        .stderr(log_file);
    let mut child =
        intentd_test_support::GuardedChild::spawn(&mut cmd).expect("spawn intentd-server");

    let _epoch = common::wait_for_child_lease_claim(
        &pool,
        "default",
        "probe-e2e-1",
        0,
        Duration::from_secs(30),
        &mut child,
        &log_path,
    )
    .await;

    let (ws_port, health_port) = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(30)),
        async {
            loop {
                if let Some(status) = child.try_wait().expect("poll child") {
                    panic!(
                        "intentd-server exited early ({status}); log:\n{}",
                        std::fs::read_to_string(&log_path).unwrap_or_default()
                    );
                }
                let log = std::fs::read_to_string(&log_path).unwrap_or_default();
                if let Some(ports) = parse_logged_ports(&log) {
                    if sock_path.exists() {
                        return ports;
                    }
                }
                // timing-guard: poll interval waiting for intentd-server health & WS listener startup
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        },
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for intentd-server health port; log:\n{}",
            std::fs::read_to_string(&log_path).unwrap_or_default()
        )
    });

    // Dedicated plain-HTTP probe port serves all 5 endpoints.
    for path in ["/health", "/healthz"] {
        let resp = plain_http(health_port, "GET", path).await;
        assert_eq!(resp.status_code, 200, "GET {path}");
        let json: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(json["status"], "ok");
    }

    for path in ["/ready", "/readyz"] {
        let resp = plain_http(health_port, "GET", path).await;
        assert_eq!(resp.status_code, 200, "GET {path}");
        let json: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(json["status"], "ready");
        assert_eq!(json["objectStorage"], "ok");
    }

    let metrics = plain_http(health_port, "GET", "/metrics").await;
    assert_eq!(metrics.status_code, 200);
    assert_eq!(metric_value(&metrics.body, "intentd_server_ready"), 1);
    assert_eq!(
        metric_value(&metrics.body, "intentd_server_object_storage_ok"),
        1
    );
    assert_eq!(
        metric_value(
            &metrics.body,
            r#"intentd_server_tenants_mounted{role="owner"}"#
        ),
        1
    );
    assert!(
        metric_value(&metrics.body, "intentd_server_tokio_alive_tasks") >= 1,
        "expected nonzero tokio_alive_tasks gauge"
    );

    // Public WS listener (running insecure plain-HTTP here) refuses probes & metrics with 404.
    for path in ["/health", "/healthz", "/ready", "/readyz", "/metrics"] {
        let resp = plain_http(ws_port, "GET", path).await;
        assert_eq!(
            resp.status_code, 404,
            "WS port must refuse {path} when INTENTD_SERVER_HEALTH_LISTEN is set"
        );
    }

    child.kill_tree().expect("stop intentd-server");
    let _ = child.wait();
}
