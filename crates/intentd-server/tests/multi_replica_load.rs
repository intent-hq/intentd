//! Multi-replica load benchmark (L1): 3 `intentd-server` processes in dynamic
//! placement mode, 1 `intentd-router` in cloud wildcard TLS mode, real NATS,
//! and real Postgres with `N` tenants (default 100, configurable via
//! `L1_TENANTS`) and a steady mix of client WebSocket JSON-RPC traffic.
//!
//! Measures:
//! 1. Postgres connections per process (`srv-1`, `srv-2`, `srv-3`, `router-1`,
//!    and cluster total): peak, mean, p50, p95, active, idle-in-transaction.
//! 2. Lease renew traffic (`pg_stat_user_tables` deltas on `lease`,
//!    `tenant_placement`, `server_process`, `tenant_config`, `jobs`) and
//!    unexpected owner changes during steady state.
//! 3. Client RPC latency (p50 / p95 / p99 / max) by operation class and overall.
//! 4. Cross-connection event delivery lag (`note.add` -> `note:updated` on a
//!    second subscribed WSS client through the router).
//! 5. Failover time after `SIGKILL` of `srv-1`: client disconnect detection,
//!    lease takeover across surviving servers, and client reconnect + first
//!    successful RPC, plus zero dual-ownership log audit.
//!
//! Writes a Markdown summary (`report.md`) and CSV time-series/breakdowns
//! (`pg_connections.csv`, `request_latencies.csv`, `failover_tenants.csv`) when
//! `L1_REPORT_DIR` is set, and always prints `report.md` to stdout.
//!
//! Marked `#[ignore]` so it never runs in default CI. Run via:
//! ```text
//! taskset -c 0-7 cargo test --release -p intentd-server --features postgres \
//!     --test multi_replica_load -- --ignored --nocapture
//! ```
//! (with `intentd-router` built in the same profile and `INTENT_STORE_TEST_PG_URL`
//! set, e.g. via `scripts/run-multi-replica-load.sh`).
#![cfg(all(feature = "postgres", unix))]
#![allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "benchmark percentile and rate reporting uses f64 statistics"
)]

mod common;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::net::Ipv4Addr;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt as _, StreamExt as _};
use intent_core::WorkspaceId;
use intent_store::postgres::{
    add_tenant_placement, PgPool, PlacementKind, PostgresOptions, TenantId,
};
use intent_store::{OrchestratorOnly, Store};
use intentd_server::cloud_auth::ACCOUNTS_INTERNAL_URL_ENV;
use intentd_server::listen::{
    INSECURE_ENV, INTERNAL_BIND_ENV, INTERNAL_CA_ENV, INTERNAL_CERT_ENV, INTERNAL_KEY_ENV,
    INTERNAL_PORT_ENV, PUBLIC_DOMAIN_ENV, TLS_DIR_ENV,
};
use intentd_server::placement::{MAX_TENANTS_ENV, REBALANCE_ENV};
use intentd_server::{INTERNAL_ADDR_ENV, NATS_URL_ENV};
use intentd_test_support::mtls::{generate_mtls_bundle, try_connect_tls_client, MtlsPaths};
use intentd_test_support::nats::NatsServer;
use intentd_test_support::{test_timeout, uncapped_test_timeout, GuardedChild};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Notify, Semaphore};
use tokio::task::JoinHandle;
use tokio_rustls::client::TlsStream;
use tokio_tungstenite::tungstenite::http;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::WebSocketStream;

const CLOUD_DOMAIN: &str = "cloud.test";
const ADMIN_USER: &str = "u-l1-admin";
const SECRETS_KEY_B64: &str = "WlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlo=";
const SECRETS_KEY_ID: &str = "k1";

const PHASE_RAMP_UP: u8 = 0;
const PHASE_STEADY: u8 = 1;
const PHASE_FAILOVER: u8 = 2;
const PHASE_SETTLE: u8 = 3;

fn phase_name(phase: u8) -> &'static str {
    match phase {
        PHASE_RAMP_UP => "ramp_up",
        PHASE_STEADY => "steady",
        PHASE_FAILOVER => "failover",
        PHASE_SETTLE => "settle",
        _ => "unknown",
    }
}

#[derive(Debug, Clone)]
struct LoadConfig {
    tenants: usize,
    replicas: usize,
    max_tenants_per_server: u32,
    active_clients: usize,
    observer_clients: usize,
    steady_secs: u64,
    req_interval_ms: u64,
    skip_failover: bool,
    report_dir: Option<PathBuf>,
    extra_server_env: Vec<(String, String)>,
}

impl LoadConfig {
    fn from_env() -> Self {
        let tenants = env_usize("L1_TENANTS", 100);
        let replicas = env_usize("L1_REPLICAS", 3).max(2);
        let default_max = ((tenants * 2).div_ceil(replicas)).max(50);
        let max_tenants_per_server =
            u32::try_from(env_usize("L1_MAX_TENANTS", default_max)).unwrap_or(u32::MAX);
        let active_clients = env_usize("L1_ACTIVE_CLIENTS", tenants).min(tenants);
        let observer_clients = env_usize("L1_OBSERVER_CLIENTS", 20).min(active_clients);
        let steady_secs = env_u64("L1_STEADY_SECS", 30);
        let req_interval_ms = env_u64("L1_REQ_INTERVAL_MS", 500);
        let skip_failover = std::env::var("L1_SKIP_FAILOVER").as_deref() == Ok("1");
        let report_dir = std::env::var_os("L1_REPORT_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let extra_server_env = std::env::var("L1_EXTRA_SERVER_ENV")
            .ok()
            .map(|raw| {
                raw.split(',')
                    .filter_map(|pair| {
                        let (k, v) = pair.split_once('=')?;
                        let k = k.trim();
                        if k.is_empty() {
                            None
                        } else {
                            Some((k.to_owned(), v.trim().to_owned()))
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();

        Self {
            tenants,
            replicas,
            max_tenants_per_server,
            active_clients,
            observer_clients,
            steady_secs,
            req_interval_ms,
            skip_failover,
            report_dir,
            extra_server_env,
        }
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

#[track_caller]
fn router_bin() -> PathBuf {
    if let Ok(explicit) = std::env::var("INTENTD_ROUTER_BIN") {
        let p = PathBuf::from(explicit);
        assert!(
            p.exists(),
            "INTENTD_ROUTER_BIN={} does not exist",
            p.display()
        );
        return p;
    }
    let server_bin = PathBuf::from(env!("CARGO_BIN_EXE_intentd-server"));
    let sibling = server_bin
        .parent()
        .expect("server binary parent dir")
        .join("intentd-router");
    if sibling.exists() {
        return sibling;
    }
    panic!(
        "intentd-router binary not found at {}; build it in the same profile first: \
         cargo build [--release] -p intentd-router --bin intentd-router --features postgres",
        sibling.display()
    );
}

fn parse_internal_port(log_text: &str) -> Option<u16> {
    let line = log_text
        .lines()
        .find(|l| l.contains("multi-tenant client listener started"))?;
    let at = line.find("internal_port=Some(")?;
    line[at + "internal_port=Some(".len()..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>()
        .parse()
        .ok()
}

fn parse_router_port(log_text: &str) -> Option<u16> {
    let line = log_text
        .lines()
        .find(|l| l.contains("intentd-router listening"))?;
    let at = line.find("port=")?;
    line[at + "port=".len()..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>()
        .parse()
        .ok()
}

struct TcpTap {
    port: u16,
    target_tx: tokio::sync::watch::Sender<Option<u16>>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl TcpTap {
    async fn start() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind tcp tap");
        let port = listener.local_addr().expect("tap local addr").port();
        let (target_tx, target_rx) = tokio::sync::watch::channel::<Option<u16>>(None);
        let (tx, mut rx) = oneshot::channel::<()>();

        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    res = listener.accept() => {
                        let Ok((mut downstream, _)) = res else { break };
                        let mut target_rx = target_rx.clone();
                        tokio::spawn(async move {
                            let _ = downstream.set_nodelay(true);
                            let current = *target_rx.borrow();
                            let target_port = if let Some(p) = current {
                                p
                            } else {
                                let Ok(guard) = target_rx.wait_for(Option::is_some).await else {
                                    return;
                                };
                                let Some(p) = *guard else {
                                    return;
                                };
                                p
                            };
                            let Ok(mut upstream) =
                                TcpStream::connect((Ipv4Addr::LOCALHOST, target_port)).await
                            else {
                                return;
                            };
                            let _ = upstream.set_nodelay(true);
                            let _ = tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await;
                        });
                    }
                }
            }
        });

        Self {
            port,
            target_tx,
            shutdown_tx: Some(tx),
            task,
        }
    }

    fn set_target_port(&self, port: u16) {
        let _ = self.target_tx.send(Some(port));
    }

    fn addr(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.task.await;
    }
}

struct ServerNode {
    instance: String,
    log_path: PathBuf,
    child: GuardedChild,
    tap: Option<TcpTap>,
    killed: bool,
}

impl ServerNode {
    async fn start(
        instance: &str,
        base_db_url: &str,
        work_dir: &Path,
        mtls: &MtlsPaths,
        accounts_url: &str,
        nats_url: &str,
        cfg: &LoadConfig,
    ) -> Self {
        let tap = TcpTap::start().await;
        let tap_addr = tap.addr();
        let data_dir = work_dir.join(format!("{instance}-data"));
        let tls_dir = work_dir.join(format!("{instance}-tls"));
        std::fs::create_dir_all(&tls_dir).expect("create tls dir");
        let log_path = work_dir.join(format!("{instance}.log"));

        let db_url = common::with_pg_param(base_db_url, "application_name", instance);
        let max_tenants_str = cfg.max_tenants_per_server.to_string();
        let tls_str = tls_dir.to_string_lossy().into_owned();
        let cert_str = mtls.server_cert.to_string_lossy().into_owned();
        let key_str = mtls.server_key.to_string_lossy().into_owned();
        let ca_str = mtls.ca.to_string_lossy().into_owned();

        let mut env_pairs: Vec<(String, String)> = vec![
            (MAX_TENANTS_ENV.into(), max_tenants_str),
            (REBALANCE_ENV.into(), "30".into()),
            (INTERNAL_ADDR_ENV.into(), tap_addr),
            (INTERNAL_BIND_ENV.into(), "127.0.0.1".into()),
            (INTERNAL_PORT_ENV.into(), "0".into()),
            (INTERNAL_CERT_ENV.into(), cert_str),
            (INTERNAL_KEY_ENV.into(), key_str),
            (INTERNAL_CA_ENV.into(), ca_str),
            (INSECURE_ENV.into(), "1".into()),
            (PUBLIC_DOMAIN_ENV.into(), CLOUD_DOMAIN.into()),
            (TLS_DIR_ENV.into(), tls_str),
            (ACCOUNTS_INTERNAL_URL_ENV.into(), accounts_url.into()),
            (
                intent_cloud_auth::ISSUER_ENV.into(),
                common::MockCloudAccounts::ISSUER.into(),
            ),
            (NATS_URL_ENV.into(), nats_url.into()),
        ];
        for (k, v) in &cfg.extra_server_env {
            env_pairs.push((k.clone(), v.clone()));
        }
        let extra_env: Vec<(&str, &str)> = env_pairs
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();

        let child = common::spawn_dynamic_server_child(&common::DynamicServerChildConfig {
            db_url: &db_url,
            instance,
            data_dir: &data_dir,
            log_path: &log_path,
            secrets_key_b64: SECRETS_KEY_B64,
            extra_env: &extra_env,
        });

        let mut node = Self {
            instance: instance.to_owned(),
            log_path,
            child,
            tap: Some(tap),
            killed: false,
        };
        node.wait_ready().await;
        node
    }

    async fn wait_ready(&mut self) {
        let port = tokio::time::timeout(test_timeout(Duration::from_secs(60)), async {
            loop {
                if let Some(status) = self.child.try_wait().expect("poll server child") {
                    panic!(
                        "intentd-server {} exited early ({status}):\n{}",
                        self.instance,
                        self.log_text()
                    );
                }
                let log = self.log_text();
                if let Some(port) = parse_internal_port(&log) {
                    if log.contains("registered in server_process") {
                        return port;
                    }
                }
                // timing-guard: poll interval while waiting for intentd-server startup
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "intentd-server {} never became ready:\n{}",
                self.instance,
                self.log_text()
            )
        });
        if let Some(tap) = &self.tap {
            tap.set_target_port(port);
        }
    }

    fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    async fn sigkill(&mut self) {
        self.killed = true;
        let pid = self.child.id().to_string();
        let status = Command::new("kill")
            .args(["-9", &pid])
            .status()
            .expect("send SIGKILL");
        assert!(status.success(), "kill -9 {pid} failed");
        let _ = self.child.wait();
        if let Some(tap) = self.tap.take() {
            tap.stop().await;
        }
    }

    async fn sigterm_and_wait(&mut self) {
        if self.killed {
            return;
        }
        let pid = self.child.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid]).status();
        let _ = tokio::time::timeout(test_timeout(Duration::from_secs(35)), async {
            loop {
                if self.child.try_wait().ok().flatten().is_some() {
                    return;
                }
                // timing-guard: poll interval while waiting for graceful server exit
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        if let Some(tap) = self.tap.take() {
            tap.stop().await;
        }
    }
}

struct RouterNode {
    port: u16,
    log_path: PathBuf,
    child: GuardedChild,
}

impl RouterNode {
    async fn start(
        base_db_url: &str,
        work_dir: &Path,
        mtls: &MtlsPaths,
        cloud_cert: &Path,
        cloud_key: &Path,
        accounts_url: &str,
        nats_url: &str,
    ) -> Self {
        let log_path = work_dir.join("router-1.log");
        let out = std::fs::File::create(&log_path).expect("create router log");
        let db_url = common::with_pg_param(base_db_url, "application_name", "router-1");
        let mut cmd = Command::new(router_bin());
        cmd.env("INTENTD_POSTGRES_URL", db_url)
            .env("INTENTD_ROUTER_BIND", "127.0.0.1")
            .env("INTENTD_ROUTER_PORT", "0")
            .env("INTENTD_ROUTER_CLOUD_DOMAIN", CLOUD_DOMAIN)
            .env("INTENTD_ROUTER_CLOUD_CERT", cloud_cert)
            .env("INTENTD_ROUTER_CLOUD_KEY", cloud_key)
            .env("INTENTD_ROUTER_ACCOUNTS_INTERNAL_URL", accounts_url)
            .env("INTENTD_ACCOUNTS_ISSUER", common::MockCloudAccounts::ISSUER)
            .env("INTENTD_ROUTER_NATS_URL", nats_url)
            .env("INTENTD_ROUTER_INTERNAL_CERT", &mtls.client_cert)
            .env("INTENTD_ROUTER_INTERNAL_KEY", &mtls.client_key)
            .env("INTENTD_ROUTER_INTERNAL_CA", &mtls.ca)
            .env("INTENTD_ROUTER_INTERNAL_SERVER_NAME", "localhost")
            .env("INTENTD_SECRETS_KEY", SECRETS_KEY_B64)
            .env("INTENTD_SECRETS_KEY_ID", SECRETS_KEY_ID)
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1")
            .env_remove("INTENTD_ROUTER_INSECURE")
            .env_remove("INTENTD_ROUTER_INSECURE_INTERNAL")
            .env_remove("INTENTD_ROUTER_MODE")
            .env_remove("INTENTD_ROUTER_PUBLIC_DOMAIN")
            .env_remove("INTENTD_CLOUD_DOMAIN")
            .stdin(Stdio::null())
            .stdout(out.try_clone().expect("clone router log"))
            .stderr(out);

        let mut child = GuardedChild::spawn(&mut cmd).expect("spawn intentd-router");
        let port = tokio::time::timeout(test_timeout(Duration::from_secs(60)), async {
            loop {
                if let Some(status) = child.try_wait().expect("poll router") {
                    panic!(
                        "intentd-router exited early ({status}):\n{}",
                        std::fs::read_to_string(&log_path).unwrap_or_default()
                    );
                }
                let log = std::fs::read_to_string(&log_path).unwrap_or_default();
                if let Some(port) = parse_router_port(&log) {
                    return port;
                }
                // timing-guard: poll interval while waiting for router startup
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "intentd-router never started listening:\n{}",
                std::fs::read_to_string(&log_path).unwrap_or_default()
            )
        });

        Self {
            port,
            log_path,
            child,
        }
    }

    fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    async fn sigterm_and_wait(&mut self) {
        let pid = self.child.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid]).status();
        let _ = tokio::time::timeout(test_timeout(Duration::from_secs(15)), async {
            loop {
                if self.child.try_wait().ok().flatten().is_some() {
                    return;
                }
                // timing-guard: poll interval while waiting for graceful router exit
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
    }
}

type CloudWs = WebSocketStream<TlsStream<TcpStream>>;
type LeaseClaimMap = Arc<Mutex<BTreeMap<String, (f64, String, i64)>>>;

async fn connect_cloud_ws(router_port: u16, tenant: &str, token: &str) -> Result<CloudWs, String> {
    let host = format!("{tenant}.{CLOUD_DOMAIN}");
    let (tls, _) = try_connect_tls_client(router_port, &host)
        .await
        .map_err(|e| format!("tls: {e}"))?;
    let req = http::Request::builder()
        .uri(format!("wss://{host}/ws"))
        .header("Host", &host)
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header(
            "Sec-WebSocket-Key",
            tokio_tungstenite::tungstenite::handshake::client::generate_key(),
        )
        .header("Authorization", format!("Bearer {token}"))
        .body(())
        .map_err(|e| format!("build req: {e}"))?;
    match tokio_tungstenite::client_async(req, tls).await {
        Ok((ws, _)) => Ok(ws),
        Err(WsError::Http(resp)) => Err(format!("http {}", resp.status().as_u16())),
        Err(err) => Err(format!("ws: {err}")),
    }
}

async fn connect_cloud_ws_with_retry(
    router_port: u16,
    tenant: &str,
    token: &str,
    budget: Duration,
) -> Result<CloudWs, String> {
    let mut last_err = String::new();
    tokio::time::timeout(test_timeout(budget), async {
        loop {
            match connect_cloud_ws(router_port, tenant, token).await {
                Ok(ws) => return ws,
                Err(err) => {
                    last_err = err;
                    // timing-guard: backoff while waiting for router/server readiness or failover
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    })
    .await
    .map_err(|_| format!("timed out connecting {tenant} (last_err: {last_err})"))
}

async fn ws_rpc_timed(
    ws: &mut CloudWs,
    id: i64,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<(Value, Duration), String> {
    let start = Instant::now();
    let frame = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
    ws.send(Message::Text(frame.to_string().into()))
        .await
        .map_err(|e| format!("send {method}: {e}"))?;
    let reply = tokio::time::timeout(test_timeout(timeout), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(text))) => {
                    let val: Value =
                        serde_json::from_str(&text).map_err(|e| format!("json: {e}"))?;
                    if val.get("id") == Some(&json!(id)) {
                        return Ok(val);
                    }
                }
                Some(Ok(Message::Ping(payload))) => {
                    let _ = ws.send(Message::Pong(payload)).await;
                }
                Some(Ok(Message::Close(frame))) => {
                    return Err(format!("closed: {frame:?}"));
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(format!("ws err: {e}")),
                None => return Err("ws eof".to_owned()),
            }
        }
    })
    .await
    .map_err(|_| format!("{method} timed out"))??;
    let elapsed = start.elapsed();
    if let Some(err) = reply.get("error") {
        return Err(format!("{method} rpc error: {err}"));
    }
    Ok((reply["result"].clone(), elapsed))
}

#[derive(Debug, Clone)]
struct PgConnSample {
    elapsed_ms: u64,
    phase: u8,
    app: String,
    total: i64,
    active: i64,
    idle: i64,
    idle_in_tx: i64,
    waiting: i64,
}

#[derive(Debug, Clone, Default)]
struct TableStats {
    n_tup_ins: i64,
    n_tup_upd: i64,
    seq_scan: i64,
    idx_scan: i64,
}

#[derive(Debug, Clone, Default)]
struct DbStats {
    xact_commit: i64,
    xact_rollback: i64,
    blks_read: i64,
    blks_hit: i64,
}

async fn snapshot_table_stats(pool: &PgPool) -> BTreeMap<String, TableStats> {
    let rows: Vec<(String, i64, i64, i64, i64)> = sqlx::query_as(
        "SELECT relname, \
                COALESCE(n_tup_ins, 0)::bigint, \
                COALESCE(n_tup_upd, 0)::bigint, \
                COALESCE(seq_scan, 0)::bigint, \
                COALESCE(idx_scan, 0)::bigint \
         FROM pg_stat_user_tables \
         ORDER BY relname",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    rows.into_iter()
        .map(|(name, ins, upd, seq, idx)| {
            (
                name,
                TableStats {
                    n_tup_ins: ins,
                    n_tup_upd: upd,
                    seq_scan: seq,
                    idx_scan: idx,
                },
            )
        })
        .collect()
}

async fn snapshot_db_stats(pool: &PgPool) -> DbStats {
    let row: Option<(i64, i64, i64, i64)> = sqlx::query_as(
        "SELECT COALESCE(xact_commit, 0)::bigint, \
                COALESCE(xact_rollback, 0)::bigint, \
                COALESCE(blks_read, 0)::bigint, \
                COALESCE(blks_hit, 0)::bigint \
         FROM pg_stat_database WHERE datname = current_database()",
    )
    .fetch_optional(pool)
    .await
    .unwrap_or(None);
    row.map_or_else(DbStats::default, |(c, r, br, bh)| DbStats {
        xact_commit: c,
        xact_rollback: r,
        blks_read: br,
        blks_hit: bh,
    })
}

async fn live_tenant_leases(pool: &PgPool) -> BTreeMap<String, (String, i64)> {
    let rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT tenant_id, holder, token FROM lease \
         WHERE scope = 'tenant' AND lease_key = '' \
           AND holder IS NOT NULL AND holder <> '' \
           AND expires_at > clock_timestamp()",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    rows.into_iter().map(|(t, h, tok)| (t, (h, tok))).collect()
}

#[derive(Debug, Clone)]
struct RpcSample {
    phase: u8,
    method: &'static str,
    latency_us: u64,
    ok: bool,
}

#[derive(Debug, Clone)]
struct WriteStamp {
    sent_at: Instant,
    replied_at: Instant,
}

#[derive(Debug, Default)]
struct ObserverTracker {
    writes: HashMap<String, BTreeMap<i64, WriteStamp>>,
    events: HashMap<String, HashMap<i64, Instant>>,
}

#[derive(Debug, Clone)]
struct FailoverTenantResult {
    tenant: String,
    old_holder: String,
    old_epoch: i64,
    new_holder: String,
    new_epoch: i64,
    had_active_client: bool,
    disconnect_ms: Option<f64>,
    lease_claimed_ms: Option<f64>,
    rpc_recovered_ms: Option<f64>,
    error: Option<String>,
}

struct Percentiles {
    count: usize,
    mean: f64,
    p50: f64,
    p95: f64,
    p99: f64,
    max: f64,
}

fn summarize(values: &[f64]) -> Percentiles {
    if values.is_empty() {
        return Percentiles {
            count: 0,
            mean: 0.0,
            p50: 0.0,
            p95: 0.0,
            p99: 0.0,
            max: 0.0,
        };
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mean = sorted.iter().sum::<f64>() / sorted.len() as f64;
    let pct = |p: f64| -> f64 {
        let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
        sorted[idx.min(sorted.len() - 1)]
    };
    Percentiles {
        count: sorted.len(),
        mean,
        p50: pct(0.50),
        p95: pct(0.95),
        p99: pct(0.99),
        max: *sorted.last().unwrap(),
    }
}

struct SeededTenant {
    tenant: String,
    token: String,
    ws: CloudWs,
    workspace_id: String,
    note_id: String,
    note_rev: i64,
    next_id: i64,
    observed: bool,
    phase1_failed: bool,
}

/// Audit server logs for two distinct instances serving the same
/// `(tenant, epoch)` token, or unexpected errors/fences/timeouts.
struct LogAudit {
    dual_ownership_conflicts: Vec<String>,
    server_warns: BTreeMap<String, usize>,
    server_errors: BTreeMap<String, usize>,
    pool_timeouts: BTreeMap<String, usize>,
    fence_events: BTreeMap<String, usize>,
    rebalance_handoffs: BTreeMap<String, usize>,
    hint_timeouts: BTreeMap<String, usize>,
    top_server_warns: Vec<(usize, String)>,
}

fn normalize_warn_line(line: &str) -> String {
    let body = line.split_once(" WARN ").map_or(line, |(_, rest)| rest);
    let trimmed = body.trim();
    if trimmed.chars().count() > 140 {
        let prefix: String = trimmed.chars().take(140).collect();
        format!("{prefix}...")
    } else {
        trimmed.to_owned()
    }
}

fn audit_server_logs(logs: &BTreeMap<String, String>) -> LogAudit {
    let mut seen_epochs: HashMap<(String, i64), String> = HashMap::new();
    let mut dual_ownership_conflicts = Vec::new();
    let mut server_warns = BTreeMap::new();
    let mut server_errors = BTreeMap::new();
    let mut pool_timeouts = BTreeMap::new();
    let mut fence_events = BTreeMap::new();
    let mut rebalance_handoffs = BTreeMap::new();
    let mut hint_timeouts = BTreeMap::new();
    let mut warn_buckets: HashMap<String, usize> = HashMap::new();

    for (instance, text) in logs {
        let mut warns = 0usize;
        let mut errors = 0usize;
        let mut pool_to = 0usize;
        let mut fences = 0usize;
        let mut rebalances = 0usize;
        let mut hint_to = 0usize;

        for line in text.lines() {
            if line.contains(" WARN ") {
                warns += 1;
                let msg = line
                    .rsplit_once(": ")
                    .map_or_else(|| normalize_warn_line(line), |(_, m)| m.trim().to_owned());
                *warn_buckets.entry(msg).or_default() += 1;
            }
            if line.contains(" ERROR ") {
                errors += 1;
            }
            if line.contains("pool timed out") {
                pool_to += 1;
            }
            if line.contains("tenant stopped") || line.contains("self-fence") {
                fences += 1;
            }
            if line.contains("placement: handing a tenant off to rebalance") {
                rebalances += 1;
            }
            if line.contains("recording holder hints timed out") {
                hint_to += 1;
            }
            if line.contains("placement: serving tenant") {
                if let (Some(tenant), Some(epoch)) =
                    (extract_field(line, "tenant="), extract_i64(line, "epoch="))
                {
                    if let Some(prev) =
                        seen_epochs.insert((tenant.clone(), epoch), instance.clone())
                    {
                        if prev != *instance {
                            dual_ownership_conflicts.push(format!(
                                "tenant={tenant} epoch={epoch} served by both {prev} and {instance}"
                            ));
                        }
                    }
                }
            }
        }
        server_warns.insert(instance.clone(), warns);
        server_errors.insert(instance.clone(), errors);
        pool_timeouts.insert(instance.clone(), pool_to);
        fence_events.insert(instance.clone(), fences);
        rebalance_handoffs.insert(instance.clone(), rebalances);
        hint_timeouts.insert(instance.clone(), hint_to);
    }

    let mut top_server_warns: Vec<(usize, String)> =
        warn_buckets.into_iter().map(|(m, c)| (c, m)).collect();
    top_server_warns.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    top_server_warns.truncate(10);

    LogAudit {
        dual_ownership_conflicts,
        server_warns,
        server_errors,
        pool_timeouts,
        fence_events,
        rebalance_handoffs,
        hint_timeouts,
        top_server_warns,
    }
}

fn extract_field(line: &str, key: &str) -> Option<String> {
    let rest = line.split(key).nth(1)?;
    let token = rest.split_whitespace().next()?;
    Some(token.trim_matches('"').to_owned())
}

fn extract_i64(line: &str, key: &str) -> Option<i64> {
    extract_field(line, key)?.parse().ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "multi-replica load benchmark; never run in default CI"]
async fn multi_replica_load_benchmark() {
    let cfg = LoadConfig::from_env();
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };
    let Some(nats) = NatsServer::start().await else {
        common::drop_isolated_db(&db_url, pool).await;
        return;
    };

    let t0 = Instant::now();
    let work_dir = tempfile::tempdir().expect("create L1 workdir");
    let mtls_dir = work_dir.path().join("internal-mtls");
    std::fs::create_dir_all(&mtls_dir).expect("create mtls dir");
    let mtls_bundle = generate_mtls_bundle();
    let mtls_paths = mtls_bundle.write_to(&mtls_dir);

    let wildcard =
        intent_transport::generate_certificate(vec![format!("*.{CLOUD_DOMAIN}")]).unwrap();
    let cloud_cert_path = work_dir.path().join("cloud.crt");
    let cloud_key_path = work_dir.path().join("cloud.key");
    std::fs::write(&cloud_cert_path, &wildcard.cert).expect("write wildcard cert");
    std::fs::write(&cloud_key_path, &wildcard.key).expect("write wildcard key");
    std::fs::set_permissions(&cloud_key_path, std::fs::Permissions::from_mode(0o600))
        .expect("chmod 0600 cloud.key");

    let accounts = common::MockCloudAccounts::start_any_tenant(ADMIN_USER.to_owned()).await;
    let nats_url = nats.url().clone();

    let pg_max_connections: String = sqlx::query_scalar("SHOW max_connections")
        .fetch_one(&pool)
        .await
        .unwrap_or_else(|_| "unknown".to_owned());

    // Start 3 intentd-server processes and 1 intentd-router.
    let mut servers: Vec<ServerNode> = Vec::with_capacity(cfg.replicas);
    for idx in 1..=cfg.replicas {
        let name = format!("srv-{idx}");
        let srv = ServerNode::start(
            &name,
            &db_url,
            work_dir.path(),
            &mtls_paths,
            accounts.base_url(),
            &nats_url,
            &cfg,
        )
        .await;
        servers.push(srv);
    }

    let mut router = RouterNode::start(
        &db_url,
        work_dir.path(),
        &mtls_paths,
        &cloud_cert_path,
        &cloud_key_path,
        accounts.base_url(),
        &nats_url,
    )
    .await;

    // Start Postgres connection sampler and lease stability tracker.
    let phase = Arc::new(AtomicU8::new(PHASE_RAMP_UP));
    let stop_monitor = Arc::new(AtomicBool::new(false));
    let pg_samples: Arc<Mutex<Vec<PgConnSample>>> = Arc::new(Mutex::new(Vec::new()));
    let monitor_pool = intent_store::postgres::connect(
        &common::with_pg_param(&db_url, "application_name", "l1-monitor"),
        2,
    )
    .await
    .expect("connect monitor pool");

    let sampler_handle = {
        let pool = monitor_pool.clone();
        let phase = Arc::clone(&phase);
        let stop = Arc::clone(&stop_monitor);
        let samples = Arc::clone(&pg_samples);
        tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let elapsed_ms = u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX);
                let cur_phase = phase.load(Ordering::Relaxed);
                let rows: Vec<(String, i64, i64, i64, i64, i64)> = sqlx::query_as(
                    "SELECT COALESCE(NULLIF(application_name, ''), '<unnamed>'), \
                            count(*)::bigint, \
                            count(*) FILTER (WHERE state = 'active')::bigint, \
                            count(*) FILTER (WHERE state = 'idle')::bigint, \
                            count(*) FILTER (WHERE state = 'idle in transaction')::bigint, \
                            count(*) FILTER (WHERE state = 'active' AND wait_event_type IS NOT NULL)::bigint \
                     FROM pg_stat_activity \
                     WHERE datname = current_database() AND backend_type = 'client backend' \
                     GROUP BY 1",
                )
                .fetch_all(&pool)
                .await
                .unwrap_or_default();
                {
                    let mut guard = samples.lock().unwrap();
                    for (app, total, active, idle, idle_in_tx, waiting) in rows {
                        guard.push(PgConnSample {
                            elapsed_ms,
                            phase: cur_phase,
                            app,
                            total,
                            active,
                            idle,
                            idle_in_tx,
                            waiting,
                        });
                    }
                }
                // timing-guard: 500ms sampling interval for pg_stat_activity telemetry
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
    };

    // Pre-seed one workspace per tenant before the servers start, so cloud
    // tenants do not need a remote agent machine to create a workspace during
    // warm-up, while all reads/writes/events still run over real WSS + router.
    let tenants: Vec<String> = (1..=cfg.tenants).map(|i| format!("l1-t{i:04}")).collect();
    let mut tenant_workspaces: HashMap<String, String> = HashMap::with_capacity(cfg.tenants);
    for tenant in &tenants {
        let tid = TenantId::new(tenant).expect("valid tenant id");
        let store = Store::open_postgres(
            pool.clone(),
            tid,
            PostgresOptions::default(),
            OrchestratorOnly::for_tests(),
        )
        .await
        .expect("open unclaimed store for workspace seed");
        let ws_id = WorkspaceId::new();
        let ws = intent_services::test_support::fixtures::workspace(&ws_id);
        store
            .insert_workspace(&ws)
            .await
            .expect("seed workspace row");
        tenant_workspaces.insert(tenant.clone(), ws_id.as_str().to_owned());
    }

    // Seed N tenants into tenant_placement and measure ramp-up time.
    let ramp_start = Instant::now();
    for tenant in &tenants {
        let tid = TenantId::new(tenant).expect("valid tenant id");
        add_tenant_placement(&pool, &tid, PlacementKind::Cloud)
            .await
            .expect("add_tenant_placement");
    }

    let placement_timeout = Duration::from_secs(120 + (cfg.tenants as u64 / 2));
    // uncapped-budget: allow — manual #[ignore] load benchmark scales timeout with tenant count
    let initial_leases = tokio::time::timeout(uncapped_test_timeout(placement_timeout), async {
        loop {
            let leases = live_tenant_leases(&pool).await;
            if leases.len() >= cfg.tenants {
                return leases;
            }
            // timing-guard: poll interval waiting for dynamic placement of all N tenants
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let logs: Vec<String> = servers
            .iter()
            .map(|s| format!("=== {} ===\n{}", s.instance, tail_lines(&s.log_text(), 40)))
            .collect();
        panic!(
            "timed out waiting for all {} tenants to be claimed\n{}",
            cfg.tenants,
            logs.join("\n")
        )
    });
    let ramp_elapsed = ramp_start.elapsed();

    let mut initial_dist: BTreeMap<String, usize> = BTreeMap::new();
    for (holder, _) in initial_leases.values() {
        *initial_dist.entry(holder.clone()).or_default() += 1;
    }

    // Warm up active WSS clients through intentd-router in bounded concurrency.
    let warmup_start = Instant::now();
    let connect_sem = Arc::new(Semaphore::new(32));
    let mut seed_tasks = tokio::task::JoinSet::new();
    for (idx, tenant) in tenants.iter().take(cfg.active_clients).enumerate() {
        let sem = Arc::clone(&connect_sem);
        let router_port = router.port;
        let tenant = tenant.clone();
        let workspace_id = tenant_workspaces[&tenant].clone();
        let token = accounts.admin_token(&tenant, ADMIN_USER, &format!("s-main-{idx}"));
        let observed = idx < cfg.observer_clients;
        seed_tasks.spawn(async move {
            let _permit = sem.acquire_owned().await.unwrap();
            let mut ws =
                connect_cloud_ws_with_retry(router_port, &tenant, &token, Duration::from_secs(60))
                    .await?;
            ws_rpc_timed(
                &mut ws,
                1,
                "client.hello",
                json!({ "clientId": format!("l1-cli-{idx}") }),
                Duration::from_secs(30),
            )
            .await?;
            let (created_note, _) = ws_rpc_timed(
                &mut ws,
                2,
                "note.create",
                json!({
                    "workspaceId": workspace_id,
                    "title": "L1 Load Note",
                    "content": "seed"
                }),
                Duration::from_secs(30),
            )
            .await?;
            let note_id = created_note["note"]["id"]
                .as_str()
                .ok_or_else(|| format!("missing note.id for {tenant}: {created_note}"))?
                .to_owned();
            let note_rev = created_note["note"]["rev"]
                .as_i64()
                .ok_or_else(|| format!("missing note.rev for {tenant}: {created_note}"))?;
            Ok::<SeededTenant, String>(SeededTenant {
                tenant,
                token,
                ws,
                workspace_id,
                note_id,
                note_rev,
                next_id: 10,
                observed,
                phase1_failed: false,
            })
        });
    }

    let mut seeded: Vec<SeededTenant> = Vec::with_capacity(cfg.active_clients);
    let mut warmup_errors: Vec<String> = Vec::new();
    while let Some(res) = seed_tasks.join_next().await {
        match res {
            Ok(Ok(client)) => seeded.push(client),
            Ok(Err(err)) => warmup_errors.push(err),
            Err(err) => warmup_errors.push(format!("join: {err}")),
        }
    }
    assert!(
        warmup_errors.is_empty(),
        "warm-up had {} errors (first 5: {:?})",
        warmup_errors.len(),
        &warmup_errors[..warmup_errors.len().min(5)]
    );
    seeded.sort_by(|a, b| a.tenant.cmp(&b.tenant));
    let warmup_elapsed = warmup_start.elapsed();

    // Start second passive observer WSS connections for the first K tenants
    // to measure cross-connection event delivery lag end-to-end.
    let observer_tracker = Arc::new(Mutex::new(ObserverTracker::default()));
    let stop_observers = Arc::new(AtomicBool::new(false));
    let mut observer_handles: Vec<JoinHandle<()>> = Vec::new();
    for (idx, client) in seeded.iter().filter(|c| c.observed).enumerate() {
        let tenant = client.tenant.clone();
        let workspace_id = client.workspace_id.clone();
        let note_id = client.note_id.clone();
        let token = accounts.admin_token(&tenant, ADMIN_USER, &format!("s-obs-{idx}"));
        let router_port = router.port;
        let tracker = Arc::clone(&observer_tracker);
        let stop = Arc::clone(&stop_observers);

        let mut obs_ws =
            connect_cloud_ws_with_retry(router_port, &tenant, &token, Duration::from_secs(30))
                .await
                .unwrap_or_else(|e| panic!("observer connect {tenant}: {e}"));
        ws_rpc_timed(
            &mut obs_ws,
            1,
            "client.hello",
            json!({ "clientId": format!("l1-obs-{idx}") }),
            Duration::from_secs(30),
        )
        .await
        .expect("observer hello");
        ws_rpc_timed(
            &mut obs_ws,
            2,
            "events.subscribe",
            json!({
                "workspaceId": workspace_id,
                "eventTypes": ["note:*"],
            }),
            Duration::from_secs(30),
        )
        .await
        .expect("observer subscribe");

        observer_handles.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                match tokio::time::timeout(test_timeout(Duration::from_millis(200)), obs_ws.next())
                    .await
                {
                    Ok(Some(Ok(Message::Text(text)))) => {
                        let now = Instant::now();
                        if let Ok(val) = serde_json::from_str::<Value>(&text) {
                            if val.get("method").and_then(Value::as_str) == Some("events.event") {
                                let ev = &val["params"]["event"];
                                let ev_type = ev.get("type").and_then(Value::as_str);
                                let ev_note = ev["data"].get("noteId").and_then(Value::as_str);
                                let ev_rev = ev["data"]["note"].get("rev").and_then(Value::as_i64);
                                if ev_type == Some("note:updated")
                                    && ev_note == Some(note_id.as_str())
                                {
                                    if let Some(rev) = ev_rev {
                                        tracker
                                            .lock()
                                            .unwrap()
                                            .events
                                            .entry(tenant.clone())
                                            .or_default()
                                            .entry(rev)
                                            .or_insert(now);
                                    }
                                }
                            }
                        }
                    }
                    Ok(Some(Ok(Message::Ping(p)))) => {
                        let _ = obs_ws.send(Message::Pong(p)).await;
                    }
                    Ok(Some(Ok(Message::Close(_)) | Err(_)) | None) => break,
                    Ok(Some(Ok(_))) | Err(_) => {}
                }
            }
        }));
    }

    // -------------------------------------------------------------------------
    // Phase 1: Steady-state load window
    // -------------------------------------------------------------------------
    phase.store(PHASE_STEADY, Ordering::Relaxed);
    let leases_before_steady = live_tenant_leases(&pool).await;
    let tbl_before_steady = snapshot_table_stats(&pool).await;
    let db_before_steady = snapshot_db_stats(&pool).await;
    let steady_start = Instant::now();

    let stop_steady = Arc::new(AtomicBool::new(false));
    let stop_steady_notify = Arc::new(Notify::new());
    let rpc_samples: Arc<Mutex<Vec<RpcSample>>> = Arc::new(Mutex::new(Vec::new()));
    let owner_changes_during_steady = Arc::new(AtomicU64::new(0));

    // Poll lease table every 2s during steady state to catch any transient owner/epoch change.
    let lease_watcher = {
        let pool = monitor_pool.clone();
        let stop = Arc::clone(&stop_steady);
        let notify = Arc::clone(&stop_steady_notify);
        let baseline = leases_before_steady.clone();
        let changes = Arc::clone(&owner_changes_during_steady);
        tokio::spawn(async move {
            let mut prev = baseline;
            while !stop.load(Ordering::Relaxed) {
                tokio::select! {
                    () = notify.notified() => break,
                    // timing-guard: 2s polling interval for steady-state lease stability check
                    () = tokio::time::sleep(Duration::from_secs(2)) => {}
                }
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let cur = live_tenant_leases(&pool).await;
                for (tenant, (h, tok)) in &cur {
                    if let Some((ph, ptok)) = prev.get(tenant) {
                        if ph != h || ptok != tok {
                            changes.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                prev = cur;
            }
        })
    };

    // Spawn steady-state client traffic tasks.
    let mut steady_tasks = tokio::task::JoinSet::new();
    let interval_ms = cfg.req_interval_ms.max(10);
    let total_clients = seeded.len().max(1);
    for (idx, mut client) in seeded.into_iter().enumerate() {
        let stop = Arc::clone(&stop_steady);
        let samples = Arc::clone(&rpc_samples);
        let tracker = Arc::clone(&observer_tracker);
        let stagger_ms = (idx as u64 * interval_ms) / total_clients as u64;
        steady_tasks.spawn(async move {
            if stagger_ms > 0 {
                // timing-guard: deterministic phase stagger so clients do not synchronize
                tokio::time::sleep(Duration::from_millis(stagger_ms)).await;
            }
            let mut op_idx: u64 = 0;
            while !stop.load(Ordering::Relaxed) {
                let id = client.next_id;
                client.next_id += 1;
                let (method, params, is_write) = match op_idx % 10 {
                    0 | 7 => ("workspace.list", json!({}), false),
                    1 | 8 => (
                        "note.list",
                        json!({ "workspaceId": client.workspace_id }),
                        false,
                    ),
                    2 | 5 => (
                        "note.get",
                        json!({ "workspaceId": client.workspace_id, "noteId": client.note_id }),
                        false,
                    ),
                    4 => (
                        "workspace.get",
                        json!({ "workspaceId": client.workspace_id }),
                        false,
                    ),
                    3 | 6 | 9 => (
                        "note.add",
                        json!({
                            "workspaceId": client.workspace_id,
                            "noteId": client.note_id,
                            "content": format!("l1-{op_idx}"),
                        }),
                        true,
                    ),
                    _ => unreachable!(),
                };
                op_idx += 1;

                let sent_at = Instant::now();
                let res =
                    ws_rpc_timed(&mut client.ws, id, method, params, Duration::from_secs(20)).await;
                let replied_at = Instant::now();
                if let Ok((_, dur)) = res {
                    samples.lock().unwrap().push(RpcSample {
                        phase: PHASE_STEADY,
                        method,
                        latency_us: u64::try_from(dur.as_micros()).unwrap_or(u64::MAX),
                        ok: true,
                    });
                    if is_write {
                        client.note_rev += 1;
                        if client.observed {
                            tracker
                                .lock()
                                .unwrap()
                                .writes
                                .entry(client.tenant.clone())
                                .or_default()
                                .insert(
                                    client.note_rev,
                                    WriteStamp {
                                        sent_at,
                                        replied_at,
                                    },
                                );
                        }
                    }
                } else {
                    samples.lock().unwrap().push(RpcSample {
                        phase: PHASE_STEADY,
                        method,
                        latency_us: u64::try_from(sent_at.elapsed().as_micros())
                            .unwrap_or(u64::MAX),
                        ok: false,
                    });
                    client.phase1_failed = true;
                    break;
                }
                // timing-guard: per-client steady-state request pacing interval
                tokio::time::sleep(Duration::from_millis(interval_ms)).await;
            }
            client
        });
    }

    // timing-guard: steady-state benchmark duration window
    tokio::time::sleep(Duration::from_secs(cfg.steady_secs)).await;
    stop_steady.store(true, Ordering::Relaxed);
    stop_steady_notify.notify_waiters();
    let mut returned_clients: Vec<SeededTenant> = Vec::with_capacity(cfg.active_clients);
    while let Some(res) = steady_tasks.join_next().await {
        if let Ok(client) = res {
            returned_clients.push(client);
        }
    }
    let steady_elapsed = steady_start.elapsed();
    phase.store(PHASE_SETTLE, Ordering::Relaxed);
    let _ = lease_watcher.await;
    let leases_after_steady = live_tenant_leases(&pool).await;
    let tbl_after_steady = snapshot_table_stats(&pool).await;
    let db_after_steady = snapshot_db_stats(&pool).await;

    // Give observers a short settle window to finish receiving in-flight events.
    // timing-guard: settle window for final in-flight NATS events before stopping observers
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop_observers.store(true, Ordering::Relaxed);
    for h in observer_handles {
        let _ = h.await;
    }

    // Count exact steady-state owner/epoch diffs too.
    let mut steady_epoch_diffs = 0u64;
    for (tenant, (h1, tok1)) in &leases_before_steady {
        if let Some((h2, tok2)) = leases_after_steady.get(tenant) {
            if h1 != h2 || tok1 != tok2 {
                steady_epoch_diffs += 1;
            }
        } else {
            steady_epoch_diffs += 1;
        }
    }

    // -------------------------------------------------------------------------
    // Phase 2: SIGKILL failover of srv-1
    // -------------------------------------------------------------------------
    let mut failover_results: Vec<FailoverTenantResult> = Vec::new();
    let mut recovery_join_errors: Vec<String> = Vec::new();
    let mut failover_wall_elapsed = Duration::ZERO;
    let mut killed_instance = String::new();
    let mut killed_tenant_count = 0usize;

    if !cfg.skip_failover {
        phase.store(PHASE_FAILOVER, Ordering::Relaxed);
        killed_instance = servers[0].instance.clone();
        let pre_kill_leases = live_tenant_leases(&pool).await;
        let affected_map: BTreeMap<String, i64> = pre_kill_leases
            .iter()
            .filter(|(_, (holder, _))| holder == &killed_instance)
            .map(|(tenant, (_, epoch))| (tenant.clone(), *epoch))
            .collect();
        killed_tenant_count = affected_map.len();

        let (affected_all, unaffected_all): (Vec<SeededTenant>, Vec<SeededTenant>) =
            returned_clients
                .into_iter()
                .partition(|c| affected_map.contains_key(&c.tenant));
        let active_affected_tenants: BTreeSet<String> =
            affected_all.iter().map(|c| c.tenant.clone()).collect();
        let mut failed_affected_tenants: BTreeSet<String> = BTreeSet::new();
        let mut affected_clients: Vec<SeededTenant> = Vec::with_capacity(affected_all.len());
        for c in affected_all {
            if c.phase1_failed {
                failed_affected_tenants.insert(c.tenant);
            } else {
                affected_clients.push(c);
            }
        }
        let unaffected_clients: Vec<SeededTenant> = unaffected_all
            .into_iter()
            .filter(|c| !c.phase1_failed)
            .collect();

        let stop_failover_bg = Arc::new(AtomicBool::new(false));
        let (kill_tx, kill_rx) = tokio::sync::watch::channel::<Option<Instant>>(None);

        // Spawn unaffected clients continuing steady RPCs during failover.
        let mut bg_tasks = tokio::task::JoinSet::new();
        for mut client in unaffected_clients {
            let stop = Arc::clone(&stop_failover_bg);
            let samples = Arc::clone(&rpc_samples);
            bg_tasks.spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    let id = client.next_id;
                    client.next_id += 1;
                    let sent = Instant::now();
                    let ok = ws_rpc_timed(
                        &mut client.ws,
                        id,
                        "workspace.list",
                        json!({}),
                        Duration::from_secs(20),
                    )
                    .await;
                    samples.lock().unwrap().push(RpcSample {
                        phase: PHASE_FAILOVER,
                        method: "workspace.list",
                        latency_us: u64::try_from(sent.elapsed().as_micros()).unwrap_or(u64::MAX),
                        ok: ok.is_ok(),
                    });
                    if ok.is_err() {
                        break;
                    }
                    // timing-guard: background unaffected client request cadence during failover
                    tokio::time::sleep(Duration::from_millis(interval_ms)).await;
                }
            });
        }

        // Spawn lease takeover observer for every affected tenant.
        let lease_claimed_at: LeaseClaimMap = Arc::new(Mutex::new(BTreeMap::new()));
        let lease_takeover_task = {
            let pool = monitor_pool.clone();
            let affected = affected_map.clone();
            let claimed = Arc::clone(&lease_claimed_at);
            let killed = killed_instance.clone();
            let mut kill_rx = kill_rx.clone();
            tokio::spawn(async move {
                let Some(kill_at) = kill_rx
                    .wait_for(Option::is_some)
                    .await
                    .ok()
                    .and_then(|g| *g)
                else {
                    return;
                };
                // uncapped-budget: allow — manual #[ignore] load benchmark scales failover timeout with tenant count
                let _ =
                    tokio::time::timeout(uncapped_test_timeout(Duration::from_secs(180)), async {
                        loop {
                            let cur = live_tenant_leases(&pool).await;
                            let now_ms = kill_at.elapsed().as_secs_f64() * 1000.0;
                            let done = {
                                let mut guard = claimed.lock().unwrap();
                                for (tenant, &old_epoch) in &affected {
                                    if guard.contains_key(tenant) {
                                        continue;
                                    }
                                    if let Some((holder, epoch)) = cur.get(tenant) {
                                        if holder != &killed && *epoch > old_epoch {
                                            guard.insert(
                                                tenant.clone(),
                                                (now_ms, holder.clone(), *epoch),
                                            );
                                        }
                                    }
                                }
                                guard.len() >= affected.len()
                            };
                            if done {
                                return;
                            }
                            // timing-guard: 250ms poll interval measuring lease takeover latency after SIGKILL
                            tokio::time::sleep(Duration::from_millis(250)).await;
                        }
                    })
                    .await;
            })
        };

        // Spawn reconnect + first-RPC recovery tasks for all affected clients.
        let reconnect_sem = Arc::new(Semaphore::new(64));
        let mut recovery_tasks = tokio::task::JoinSet::new();
        for mut client in affected_clients {
            let router_port = router.port;
            let sem = Arc::clone(&reconnect_sem);
            let mut kill_rx = kill_rx.clone();
            recovery_tasks.spawn(async move {
                // 1. Wait for disconnect on old socket.
                let disconnect_at =
                    tokio::time::timeout(test_timeout(Duration::from_secs(30)), async {
                        loop {
                            match client.ws.next().await {
                                Some(Ok(Message::Close(_)) | Err(_)) | None => {
                                    return Instant::now();
                                }
                                Some(Ok(_)) => {}
                            }
                        }
                    })
                    .await
                    .ok();

                // Wait until SIGKILL has fired before measuring elapsed times or reconnecting.
                let Some(kill_at) = kill_rx
                    .wait_for(Option::is_some)
                    .await
                    .ok()
                    .and_then(|g| *g)
                else {
                    return (
                        client.tenant,
                        None,
                        Err("kill signal channel closed before SIGKILL".to_owned()),
                    );
                };
                let disconnect_ms = disconnect_at
                    .map(|t| t.saturating_duration_since(kill_at).as_secs_f64() * 1000.0);

                // 2. Reconnect through router and execute first post-failover RPC.
                let _permit = sem.acquire_owned().await.unwrap();
                // uncapped-budget: allow — manual #[ignore] load benchmark scales failover timeout with tenant count
                let rpc_res: Result<f64, String> =
                    tokio::time::timeout(uncapped_test_timeout(Duration::from_secs(180)), async {
                        loop {
                            if let Ok(mut ws) =
                                connect_cloud_ws(router_port, &client.tenant, &client.token).await
                            {
                                if ws_rpc_timed(
                                    &mut ws,
                                    1,
                                    "client.hello",
                                    json!({ "clientId": format!("l1-reconn-{}", client.tenant) }),
                                    Duration::from_secs(15),
                                )
                                .await
                                .is_ok()
                                    && ws_rpc_timed(
                                        &mut ws,
                                        2,
                                        "workspace.list",
                                        json!({}),
                                        Duration::from_secs(15),
                                    )
                                    .await
                                    .is_ok()
                                {
                                    return kill_at.elapsed().as_secs_f64() * 1000.0;
                                }
                            }
                            // timing-guard: client reconnect backoff during failover recovery
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                    })
                    .await
                    .map_err(|_| "reconnect + workspace.list timed out".to_owned());

                (client.tenant, disconnect_ms, rpc_res)
            });
        }

        // SIGKILL srv-1 now and broadcast the exact kill timestamp once the server and tap are dead.
        let kill_at = Instant::now();
        servers[0].sigkill().await;
        let _ = kill_tx.send(Some(kill_at));

        let mut client_recovery: HashMap<String, (Option<f64>, Result<f64, String>)> =
            HashMap::new();
        while let Some(res) = recovery_tasks.join_next().await {
            match res {
                Ok((tenant, disc, rec)) => {
                    client_recovery.insert(tenant, (disc, rec));
                }
                Err(err) => {
                    recovery_join_errors.push(format!("recovery task join error: {err}"));
                }
            }
        }
        let _ = lease_takeover_task.await;
        failover_wall_elapsed = kill_at.elapsed();

        stop_failover_bg.store(true, Ordering::Relaxed);
        while bg_tasks.join_next().await.is_some() {}

        let claimed_snapshot = lease_claimed_at.lock().unwrap().clone();
        for (tenant, old_epoch) in affected_map {
            let (lease_claimed_ms, new_holder, new_epoch) = claimed_snapshot
                .get(&tenant)
                .cloned()
                .map_or((None, String::new(), 0), |(ms, h, e)| (Some(ms), h, e));
            let had_active_client = active_affected_tenants.contains(&tenant);
            let (disconnect_ms, rpc_recovered_ms, error) = match client_recovery.remove(&tenant) {
                Some((disc, Ok(rec))) => (disc, Some(rec), None),
                Some((disc, Err(err))) => (disc, None, Some(err)),
                None if failed_affected_tenants.contains(&tenant) => (
                    None,
                    None,
                    Some("client failed during Phase-1 steady state before failover".to_owned()),
                ),
                None if had_active_client => (
                    None,
                    None,
                    Some("recovery task exited without reporting a result".to_owned()),
                ),
                None => (None, None, None),
            };
            failover_results.push(FailoverTenantResult {
                tenant,
                old_holder: killed_instance.clone(),
                old_epoch,
                new_holder,
                new_epoch,
                had_active_client,
                disconnect_ms,
                lease_claimed_ms,
                rpc_recovered_ms,
                error,
            });
        }
    }

    // Stop monitor and all remaining processes cleanly.
    stop_monitor.store(true, Ordering::Relaxed);
    let _ = sampler_handle.await;

    // Snapshot server logs BEFORE SIGTERM so we distinguish steady/failover warnings from clean shutdown.
    let pre_shutdown_server_logs: BTreeMap<String, String> = servers
        .iter()
        .map(|s| (s.instance.clone(), s.log_text()))
        .collect();
    let audit = audit_server_logs(&pre_shutdown_server_logs);

    router.sigterm_and_wait().await;
    for srv in &mut servers {
        srv.sigterm_and_wait().await;
    }
    let router_log = router.log_text();
    let router_warns = router_log.lines().filter(|l| l.contains(" WARN ")).count();
    let router_errors = router_log.lines().filter(|l| l.contains(" ERROR ")).count();

    // Correlate each observed write with its originating `note:updated` event
    // by exact `note.rev` so delayed deliveries keep their true tail latency
    // and a dropped event never shifts or steals a later write's notification.
    let mut ev_e2e_ms: Vec<f64> = Vec::new();
    let mut ev_post_reply_ms: Vec<f64> = Vec::new();
    let mut ev_expected = 0usize;
    let mut ev_matched = 0usize;
    {
        let tracker = observer_tracker.lock().unwrap();
        for (tenant, writes) in &tracker.writes {
            ev_expected += writes.len();
            let Some(arrivals) = tracker.events.get(tenant) else {
                continue;
            };
            for (rev, w) in writes {
                if let Some(&arr) = arrivals.get(rev) {
                    ev_matched += 1;
                    let e2e = arr.saturating_duration_since(w.sent_at).as_secs_f64() * 1000.0;
                    let post_reply = arr
                        .checked_duration_since(w.replied_at)
                        .map_or(0.0, |d| d.as_secs_f64() * 1000.0);
                    ev_e2e_ms.push(e2e);
                    ev_post_reply_ms.push(post_reply);
                }
            }
        }
    }

    let pg_samples_vec = pg_samples.lock().unwrap().clone();
    let rpc_samples_vec = rpc_samples.lock().unwrap().clone();

    let md = render_markdown_report(
        &cfg,
        &pg_max_connections,
        ramp_elapsed,
        warmup_elapsed,
        steady_elapsed,
        &initial_dist,
        &pg_samples_vec,
        &tbl_before_steady,
        &tbl_after_steady,
        &db_before_steady,
        &db_after_steady,
        owner_changes_during_steady.load(Ordering::Relaxed),
        steady_epoch_diffs,
        &rpc_samples_vec,
        ev_expected,
        ev_matched,
        &ev_e2e_ms,
        &ev_post_reply_ms,
        &killed_instance,
        killed_tenant_count,
        failover_wall_elapsed,
        &failover_results,
        &audit,
        router_warns,
        router_errors,
    );

    println!("\n{md}");
    if let Some(report_dir) = &cfg.report_dir {
        std::fs::create_dir_all(report_dir).expect("create L1_REPORT_DIR");
        std::fs::write(report_dir.join("report.md"), &md).expect("write report.md");
        write_pg_connections_csv(&report_dir.join("pg_connections.csv"), &pg_samples_vec);
        write_request_latencies_csv(&report_dir.join("request_latencies.csv"), &rpc_samples_vec);
        write_failover_csv(&report_dir.join("failover_tenants.csv"), &failover_results);
        println!("Reports written to: {}", report_dir.display());
    } else {
        println!("Reports not persisted (set L1_REPORT_DIR to write report.md and CSVs).");
    }

    // Drop the isolated Postgres DB cleanly before exit.
    monitor_pool.close().await;
    drop(accounts);
    drop(nats);
    common::drop_isolated_db(&db_url, pool).await;

    // Functional correctness assertions (no wall-clock latency assertions).
    assert!(
        audit.dual_ownership_conflicts.is_empty(),
        "dual-ownership detected: {:?}",
        audit.dual_ownership_conflicts
    );
    if !cfg.skip_failover {
        assert!(
            recovery_join_errors.is_empty(),
            "failover had {} recovery task join errors: {:?}",
            recovery_join_errors.len(),
            &recovery_join_errors[..recovery_join_errors.len().min(5)]
        );
        let unrecovered_leases: Vec<&str> = failover_results
            .iter()
            .filter(|r| r.lease_claimed_ms.is_none())
            .map(|r| r.tenant.as_str())
            .collect();
        assert!(
            unrecovered_leases.is_empty(),
            "failover left {} tenants without a new lease holder: {:?}",
            unrecovered_leases.len(),
            &unrecovered_leases[..unrecovered_leases.len().min(10)]
        );
        let unrecovered_clients: Vec<String> = failover_results
            .iter()
            .filter(|r| r.had_active_client && (r.rpc_recovered_ms.is_none() || r.error.is_some()))
            .map(|r| format!("{}: {:?}", r.tenant, r.error))
            .collect();
        assert!(
            unrecovered_clients.is_empty(),
            "failover left {} active affected clients unrecovered: {:?}",
            unrecovered_clients.len(),
            &unrecovered_clients[..unrecovered_clients.len().min(10)]
        );
    }
}

#[expect(clippy::too_many_arguments)]
fn render_markdown_report(
    cfg: &LoadConfig,
    pg_max_connections: &str,
    ramp_elapsed: Duration,
    warmup_elapsed: Duration,
    steady_elapsed: Duration,
    initial_dist: &BTreeMap<String, usize>,
    pg_samples: &[PgConnSample],
    tbl_before: &BTreeMap<String, TableStats>,
    tbl_after: &BTreeMap<String, TableStats>,
    db_before: &DbStats,
    db_after: &DbStats,
    polled_owner_changes: u64,
    steady_epoch_diffs: u64,
    rpc_samples: &[RpcSample],
    ev_expected: usize,
    ev_matched: usize,
    ev_e2e_ms: &[f64],
    ev_post_reply_ms: &[f64],
    killed_instance: &str,
    killed_tenant_count: usize,
    failover_wall_elapsed: Duration,
    failover_results: &[FailoverTenantResult],
    audit: &LogAudit,
    router_warns: usize,
    router_errors: usize,
) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# L1 Multi-Replica Load Benchmark Report\n");
    let _ = writeln!(out, "## Configuration");
    let _ = writeln!(out, "- **Tenants:** {}", cfg.tenants);
    let _ = writeln!(
        out,
        "- **Server replicas:** {} (`INTENTD_SERVER_MAX_TENANTS={}`)",
        cfg.replicas, cfg.max_tenants_per_server
    );
    let _ = writeln!(
        out,
        "- **Active WSS clients:** {} (observers: {})",
        cfg.active_clients, cfg.observer_clients
    );
    let _ = writeln!(
        out,
        "- **Steady window:** {}s (pacing {} ms/client; actual {:.2}s)",
        cfg.steady_secs,
        cfg.req_interval_ms,
        steady_elapsed.as_secs_f64()
    );
    let _ = writeln!(
        out,
        "- **Postgres `max_connections`:** {pg_max_connections}"
    );
    if !cfg.extra_server_env.is_empty() {
        let _ = writeln!(out, "- **Extra server env:** {:?}", cfg.extra_server_env);
    }
    let _ = writeln!(
        out,
        "- **Ramp-up (placement of {} tenants):** {:.2}s (initial distribution: {:?})",
        cfg.tenants,
        ramp_elapsed.as_secs_f64(),
        initial_dist
    );
    let _ = writeln!(
        out,
        "- **Client warm-up (TLS + hello + workspace/note seed):** {:.2}s\n",
        warmup_elapsed.as_secs_f64()
    );

    // Postgres connections summary per app across phases.
    let _ = writeln!(out, "## 1. Postgres Connections per Process");
    let _ = writeln!(
        out,
        "| Process | Peak Total (all phases) | Steady Mean | Steady p95 | Steady Max | Steady Active p95 | Steady Active Max | Idle-in-Tx Max | Failover Max |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|---:|---:|");

    let mut apps: BTreeSet<String> = BTreeSet::new();
    for s in pg_samples {
        apps.insert(s.app.clone());
    }
    for app in &apps {
        let all_totals: Vec<f64> = pg_samples
            .iter()
            .filter(|s| &s.app == app)
            .map(|s| s.total as f64)
            .collect();
        let steady_totals: Vec<f64> = pg_samples
            .iter()
            .filter(|s| &s.app == app && s.phase == PHASE_STEADY)
            .map(|s| s.total as f64)
            .collect();
        let steady_active: Vec<f64> = pg_samples
            .iter()
            .filter(|s| &s.app == app && s.phase == PHASE_STEADY)
            .map(|s| s.active as f64)
            .collect();
        let idle_tx_max = pg_samples
            .iter()
            .filter(|s| &s.app == app)
            .map(|s| s.idle_in_tx)
            .max()
            .unwrap_or(0);
        let failover_max = pg_samples
            .iter()
            .filter(|s| &s.app == app && s.phase == PHASE_FAILOVER)
            .map(|s| s.total)
            .max()
            .unwrap_or(0);
        let st = summarize(&steady_totals);
        let sa = summarize(&steady_active);
        let peak_all = all_totals.iter().copied().fold(0.0_f64, f64::max);
        let _ = writeln!(
            out,
            "| `{app}` | {peak_all:.0} | {:.1} | {:.0} | {:.0} | {:.0} | {:.0} | {idle_tx_max} | {failover_max} |",
            st.mean, st.p95, st.max, sa.p95, sa.max
        );
    }

    // Cluster total per timestamp (excluding l1-monitor).
    let mut by_ts: BTreeMap<(u64, u8), (i64, i64)> = BTreeMap::new();
    for s in pg_samples {
        if s.app == "l1-monitor" || s.app == "<unnamed>" {
            continue;
        }
        let e = by_ts.entry((s.elapsed_ms, s.phase)).or_default();
        e.0 += s.total;
        e.1 += s.active;
    }
    let cluster_all: Vec<f64> = by_ts.values().map(|(t, _)| *t as f64).collect();
    let cluster_steady: Vec<f64> = by_ts
        .iter()
        .filter(|((_, p), _)| *p == PHASE_STEADY)
        .map(|(_, (t, _))| *t as f64)
        .collect();
    let cluster_steady_active: Vec<f64> = by_ts
        .iter()
        .filter(|((_, p), _)| *p == PHASE_STEADY)
        .map(|(_, (_, a))| *a as f64)
        .collect();
    let cluster_failover_max = by_ts
        .iter()
        .filter(|((_, p), _)| *p == PHASE_FAILOVER)
        .map(|(_, (t, _))| *t)
        .max()
        .unwrap_or(0);
    let cs = summarize(&cluster_steady);
    let csa = summarize(&cluster_steady_active);
    let cluster_peak = cluster_all.iter().copied().fold(0.0_f64, f64::max);
    let _ = writeln!(
        out,
        "| **Cluster (servers + router)** | **{cluster_peak:.0}** | **{:.1}** | **{:.0}** | **{:.0}** | **{:.0}** | **{:.0}** | — | **{cluster_failover_max}** |\n",
        cs.mean, cs.p95, cs.max, csa.p95, csa.max
    );

    // DB & lease renew traffic during steady state.
    let steady_s = steady_elapsed.as_secs_f64().max(0.001);
    let xact_commits = db_after.xact_commit.saturating_sub(db_before.xact_commit);
    let xact_rollbacks = db_after
        .xact_rollback
        .saturating_sub(db_before.xact_rollback);
    let blks_hit = db_after.blks_hit.saturating_sub(db_before.blks_hit);
    let blks_read = db_after.blks_read.saturating_sub(db_before.blks_read);
    let hit_ratio = if blks_hit + blks_read > 0 {
        100.0 * blks_hit as f64 / (blks_hit + blks_read) as f64
    } else {
        100.0
    };

    let _ = writeln!(
        out,
        "## 2. Lease Renew Traffic & Owner Stability (Steady State)"
    );
    let _ = writeln!(
        out,
        "- **Steady-state owner/epoch changes:** polled={polled_owner_changes}, start-vs-end diffs={steady_epoch_diffs}"
    );
    let _ = writeln!(
        out,
        "- **Postgres transactions:** {xact_commits} commits ({:.1}/s), {xact_rollbacks} rollbacks, buffer cache hit ratio {hit_ratio:.2}%",
        xact_commits as f64 / steady_s
    );
    let _ = writeln!(
        out,
        "\n| Table | Inserts | Updates | Updates/s | Seq Scans | Idx Scans | Idx Scans/s |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|");
    let mut table_deltas: Vec<(&String, i64, i64, i64, i64)> = tbl_after
        .iter()
        .map(|(table, after)| {
            let before = tbl_before.get(table).cloned().unwrap_or_default();
            (
                table,
                after.n_tup_ins.saturating_sub(before.n_tup_ins),
                after.n_tup_upd.saturating_sub(before.n_tup_upd),
                after.seq_scan.saturating_sub(before.seq_scan),
                after.idx_scan.saturating_sub(before.idx_scan),
            )
        })
        .filter(|(_, ins, upd, seq, idx)| *ins > 0 || *upd > 0 || *seq > 0 || *idx > 0)
        .collect();
    table_deltas.sort_by_key(|b| std::cmp::Reverse(b.1 + b.2 + b.3 + b.4));
    table_deltas.truncate(15);
    for (table, ins, upd, seq, idx) in table_deltas {
        let _ = writeln!(
            out,
            "| `{table}` | {ins} | {upd} | {:.2} | {seq} | {idx} | {:.2} |",
            upd as f64 / steady_s,
            idx as f64 / steady_s
        );
    }
    let _ = writeln!(out);

    // Request latency.
    let _ = writeln!(out, "## 3. Client RPC Latency (Steady State)");
    let steady_rpcs: Vec<&RpcSample> = rpc_samples
        .iter()
        .filter(|s| s.phase == PHASE_STEADY)
        .collect();
    let ok_all: Vec<f64> = steady_rpcs
        .iter()
        .filter(|s| s.ok)
        .map(|s| s.latency_us as f64 / 1000.0)
        .collect();
    let err_all = steady_rpcs.iter().filter(|s| !s.ok).count();
    let rps = ok_all.len() as f64 / steady_s;
    let _ = writeln!(
        out,
        "- **Throughput:** {:.1} req/s ({} ok, {} errors over {:.2}s)\n",
        rps,
        ok_all.len(),
        err_all,
        steady_s
    );
    let _ = writeln!(
        out,
        "| Method | Count | Errors | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|---:|");
    for method in [
        "workspace.list",
        "workspace.get",
        "note.list",
        "note.get",
        "note.add",
    ] {
        let lats: Vec<f64> = steady_rpcs
            .iter()
            .filter(|s| s.method == method && s.ok)
            .map(|s| s.latency_us as f64 / 1000.0)
            .collect();
        let errs = steady_rpcs
            .iter()
            .filter(|s| s.method == method && !s.ok)
            .count();
        let p = summarize(&lats);
        let _ = writeln!(
            out,
            "| `{method}` | {} | {errs} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} |",
            p.count, p.mean, p.p50, p.p95, p.p99, p.max
        );
    }
    let p_all = summarize(&ok_all);
    let _ = writeln!(
        out,
        "| **All steady RPCs** | **{}** | **{err_all}** | **{:.2}** | **{:.2}** | **{:.2}** | **{:.2}** | **{:.2}** |\n",
        p_all.count, p_all.mean, p_all.p50, p_all.p95, p_all.p99, p_all.max
    );

    // Event delivery lag.
    let _ = writeln!(
        out,
        "## 4. Cross-Connection Event Delivery Lag (`note:updated`)"
    );
    let e2e = summarize(ev_e2e_ms);
    let post = summarize(ev_post_reply_ms);
    let _ = writeln!(
        out,
        "- **Matched events:** {ev_matched} / {ev_expected} across {} observer clients\n",
        cfg.observer_clients
    );
    let _ = writeln!(
        out,
        "| Metric | Count | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|");
    let _ = writeln!(
        out,
        "| End-to-end (`write_sent` -> `observer_event`) | {} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} |",
        e2e.count, e2e.mean, e2e.p50, e2e.p95, e2e.p99, e2e.max
    );
    let _ = writeln!(
        out,
        "| Post-reply lag (`max(0, observer_event - write_reply)`) | {} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} |\n",
        post.count, post.mean, post.p50, post.p95, post.p99, post.max
    );

    // Failover after SIGKILL.
    let _ = writeln!(out, "## 5. Failover After `SIGKILL` of `{killed_instance}`");
    if cfg.skip_failover {
        let _ = writeln!(out, "_Skipped (`L1_SKIP_FAILOVER=1`)._\n");
    } else {
        let disc: Vec<f64> = failover_results
            .iter()
            .filter_map(|r| r.disconnect_ms)
            .collect();
        let claimed: Vec<f64> = failover_results
            .iter()
            .filter_map(|r| r.lease_claimed_ms)
            .collect();
        let rpc_rec: Vec<f64> = failover_results
            .iter()
            .filter_map(|r| r.rpc_recovered_ms)
            .collect();
        let mut new_dist: BTreeMap<String, usize> = BTreeMap::new();
        for r in failover_results {
            if !r.new_holder.is_empty() {
                *new_dist.entry(r.new_holder.clone()).or_default() += 1;
            }
        }
        let bg_rpcs: Vec<&RpcSample> = rpc_samples
            .iter()
            .filter(|s| s.phase == PHASE_FAILOVER)
            .collect();
        let bg_ok: Vec<f64> = bg_rpcs
            .iter()
            .filter(|s| s.ok)
            .map(|s| s.latency_us as f64 / 1000.0)
            .collect();
        let bg_err = bg_rpcs.iter().filter(|s| !s.ok).count();
        let bg_p = summarize(&bg_ok);

        let _ = writeln!(
            out,
            "- **Affected tenants on `{killed_instance}`:** {killed_tenant_count} (wall recovery: {:.2}s, new holders: {:?})",
            failover_wall_elapsed.as_secs_f64(),
            new_dist
        );
        let _ = writeln!(
            out,
            "- **Unaffected tenants during failover:** {} ok, {} errors, p50={:.2}ms, p99={:.2}ms, max={:.2}ms\n",
            bg_p.count, bg_err, bg_p.p50, bg_p.p99, bg_p.max
        );
        let _ = writeln!(
            out,
            "| Stage | Count | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |"
        );
        let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|");
        for (label, vals) in [
            ("Client disconnect detected", &disc),
            ("Lease claimed by surviving server", &claimed),
            ("Client reconnect + first RPC ok", &rpc_rec),
        ] {
            let p = summarize(vals);
            let _ = writeln!(
                out,
                "| {label} | {} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} |",
                p.count, p.mean, p.p50, p.p95, p.p99, p.max
            );
        }
        let _ = writeln!(out);
    }

    // Log audit.
    let _ = writeln!(out, "## 6. Log & Safety Audit");
    let _ = writeln!(
        out,
        "- **Dual-ownership conflicts:** {}",
        audit.dual_ownership_conflicts.len()
    );
    let _ = writeln!(
        out,
        "- **Router logs:** warns={router_warns}, errors={router_errors}"
    );
    let _ = writeln!(
        out,
        "\n| Server | WARNs | ERRORs | Pool Timeouts | Fences/Stops | Rebalance Handoffs | Hint Timeouts |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|");
    for instance in audit.server_warns.keys() {
        let _ = writeln!(
            out,
            "| `{instance}` | {} | {} | {} | {} | {} | {} |",
            audit.server_warns.get(instance).copied().unwrap_or(0),
            audit.server_errors.get(instance).copied().unwrap_or(0),
            audit.pool_timeouts.get(instance).copied().unwrap_or(0),
            audit.fence_events.get(instance).copied().unwrap_or(0),
            audit.rebalance_handoffs.get(instance).copied().unwrap_or(0),
            audit.hint_timeouts.get(instance).copied().unwrap_or(0),
        );
    }
    if !audit.top_server_warns.is_empty() {
        let _ = writeln!(out, "\nTop pre-shutdown server WARN messages:");
        for (count, msg) in &audit.top_server_warns {
            let _ = writeln!(out, "- ({count}x) `{msg}`");
        }
    }
    out
}

fn write_pg_connections_csv(path: &Path, samples: &[PgConnSample]) {
    let mut csv =
        String::from("elapsed_ms,phase,application_name,total,active,idle,idle_in_tx,waiting\n");
    for s in samples {
        let _ = writeln!(
            csv,
            "{},{},{},{},{},{},{},{}",
            s.elapsed_ms,
            phase_name(s.phase),
            s.app,
            s.total,
            s.active,
            s.idle,
            s.idle_in_tx,
            s.waiting
        );
    }
    std::fs::write(path, csv).expect("write pg_connections.csv");
}

fn write_request_latencies_csv(path: &Path, samples: &[RpcSample]) {
    let mut csv = String::from("phase,method,latency_us,ok\n");
    for s in samples {
        let _ = writeln!(
            csv,
            "{},{},{},{}",
            phase_name(s.phase),
            s.method,
            s.latency_us,
            s.ok
        );
    }
    std::fs::write(path, csv).expect("write request_latencies.csv");
}

fn write_failover_csv(path: &Path, rows: &[FailoverTenantResult]) {
    let mut csv = String::from(
        "tenant,old_holder,old_epoch,new_holder,new_epoch,disconnect_ms,lease_claimed_ms,rpc_recovered_ms,error\n",
    );
    for r in rows {
        let fmt_opt = |v: Option<f64>| v.map_or_else(String::new, |x| format!("{x:.2}"));
        let err = r
            .error
            .as_deref()
            .unwrap_or("")
            .replace([',', '\n', '\r'], " ");
        let _ = writeln!(
            csv,
            "{},{},{},{},{},{},{},{},{}",
            r.tenant,
            r.old_holder,
            r.old_epoch,
            r.new_holder,
            r.new_epoch,
            fmt_opt(r.disconnect_ms),
            fmt_opt(r.lease_claimed_ms),
            fmt_opt(r.rpc_recovered_ms),
            err
        );
    }
    std::fs::write(path, csv).expect("write failover_tenants.csv");
}

fn tail_lines(text: &str, count: usize) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let start = lines.len().saturating_sub(count);
    lines[start..].join("\n")
}
