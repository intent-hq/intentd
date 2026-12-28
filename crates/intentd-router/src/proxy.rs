//! Public TLS/WS listener, `/health` & `/ready` endpoints, internal mTLS
//! WebSocket proxy, and 1 s active-tenant holder poller with `1001` close on
//! holder change.

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_core::{Error, Result};
use intent_store::postgres::{ping_pool, PgPool, SecretKeyring, TenantId};
use intent_transport::accept_backoff::{sleep_unless_shutdown, AcceptBackoff, AcceptFailure};
use intent_transport::http_head::{
    parse_upgrade_head, read_request_head, reject, reject_retry_after, reject_with_headers,
    select_public_tenant_with_bare, strip_host_port, ParsedUpgradeHead, HEADER_FORWARDED_FOR,
    HEADER_INTENT_TENANT, HEADER_ROUTER_PROTOCOL,
};
use intent_transport::lifecycle::bind_all;
use intent_transport::{
    build_internal_client_tls_config, MAX_INBOUND_MESSAGE_BYTES, MAX_OUTBOUND_MESSAGE_BYTES,
    ROUTER_PROTOCOL_VERSION,
};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_rustls::{LazyConfigAcceptor, TlsConnector};
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::Message;

use crate::certs::{parse_server_name, tenant_class, TenantCertManager, TenantClass};
use crate::cloud::{
    client_protocol, extract_cloud_credential, CloudAuth, CloudCredential, CloudHost,
    CloudIdentity, CredentialRefusal, TokenRefusal, CERT_RELOAD_INTERVAL,
    CLOSE_REASON_ACCESS_REVOKED, JWKS_REFRESH_INTERVAL, JWKS_RETRY_INTERVAL,
};
use crate::config::{is_loopback_target, InternalHopTls, RouterConfig, RouterMode};
use crate::holder::{check_startup_compatibility, HolderLookup, HolderResolver, HolderTarget};
use crate::spread::{
    least_loaded, random_tie_break, route_key, spread_candidates, spread_drain, NegativeRoutes,
    PendingPick, PendingPicks, ProcessDirectory, RouteKey, SpreadDrain,
};

/// Paths accepted by the public router listener (all others, including
/// `/node/*`, return `404 Not Found`).
const ALLOWED_WS_PATHS: [&str; 3] = ["/ws", "/tunnel", "/invite"];
/// The only upgrade path spread mode spreads. `/invite` (a replica answers
/// it with -32003, owner required) and `/tunnel` always go to the tenant
/// holder, as in holder-sticky mode.
const SPREAD_PATH: &str = "/ws";

/// WebSocket close reason sent with `1001 Going Away` when a tenant's holder
/// changes or disappears.
pub const CLOSE_REASON_HOLDER_CHANGED: &str = "tenant holder changed";

/// WebSocket close reason sent with `1001 Going Away` when the router stops.
pub const CLOSE_REASON_ROUTER_SHUTDOWN: &str = "router shutting down";

/// Spread mode: `1001 Going Away` reason when a non-holder process lost NATS
/// (or the tenant's holder did) for the grace, or cannot forward.
pub const CLOSE_REASON_REPLICA_DEGRADED: &str = "replica degraded";

/// Spread mode: `1001 Going Away` reason when the bound process's
/// `server_process` row is gone, expired, or replaced.
pub const CLOSE_REASON_PROCESS_GONE: &str = "server process gone";

/// Maximum time allowed for client TLS + HTTP upgrade handshake.
const CLIENT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum time allowed to connect and complete the internal mTLS + WS upgrade
/// to an `intentd-server` holder.
const UPSTREAM_DIAL_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum time allowed to flush a WebSocket Close frame to a peer.
const CLOSE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum time allowed to send a single WebSocket message during relay so a
/// stalled peer cannot hang indefinitely.
const RELAY_SEND_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum time `Router::stop()` waits for in-flight connection tasks to send
/// their `1001` shutdown close frames before aborting them.
const STOP_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

/// Reported NATS health state surfaced in `GET /health` (Phase 1: NATS loss
/// never fails `GET /ready`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum NatsHealth {
    NotUsed = 0,
    Connected = 1,
    Disconnected = 2,
}

impl NatsHealth {
    const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Connected,
            2 => Self::Disconnected,
            _ => Self::NotUsed,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::NotUsed => "not_used",
            Self::Connected => "connected",
            Self::Disconnected => "disconnected",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CloseReason {
    HolderChanged,
    RouterShutdown,
    ReplicaDegraded,
    ProcessGone,
    /// A revocation covers the connection's cloud token (`1008`).
    AccessRevoked,
}

impl CloseReason {
    const fn message(self) -> &'static str {
        match self {
            Self::HolderChanged => CLOSE_REASON_HOLDER_CHANGED,
            Self::RouterShutdown => CLOSE_REASON_ROUTER_SHUTDOWN,
            Self::ReplicaDegraded => CLOSE_REASON_REPLICA_DEGRADED,
            Self::ProcessGone => CLOSE_REASON_PROCESS_GONE,
            Self::AccessRevoked => CLOSE_REASON_ACCESS_REVOKED,
        }
    }

    const fn code(self) -> CloseCode {
        match self {
            Self::AccessRevoked => CloseCode::Policy,
            _ => CloseCode::Away,
        }
    }
}

struct ActiveConn {
    id: u64,
    holder_instance_id: String,
    holder_internal_addr: String,
    /// Routed to the tenant holder (every connection in holder-sticky mode;
    /// `/invite` and `/tunnel` in spread mode): closes when the holder
    /// changes.
    holder_bound: bool,
    /// The checked token of a cloud-host connection, for revocation.
    cloud: Option<CloudIdentity>,
    close_tx: Option<oneshot::Sender<CloseReason>>,
}

#[derive(Default)]
struct ActiveRegistry {
    next_id: AtomicU64,
    by_tenant: Mutex<HashMap<String, Vec<ActiveConn>>>,
}

impl ActiveRegistry {
    fn register(
        &self,
        tenant: &str,
        holder_instance_id: String,
        holder_internal_addr: String,
        holder_bound: bool,
        cloud: Option<CloudIdentity>,
    ) -> (u64, oneshot::Receiver<CloseReason>) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let mut map = self
            .by_tenant
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.entry(tenant.to_owned()).or_default().push(ActiveConn {
            id,
            holder_instance_id,
            holder_internal_addr,
            holder_bound,
            cloud,
            close_tx: Some(tx),
        });
        (id, rx)
    }

    /// Closes with `1008` every cloud connection whose token `revoked`
    /// says has ended. Returns how many.
    fn close_revoked(&self, mut revoked: impl FnMut(&CloudIdentity) -> bool) -> usize {
        let mut map = self
            .by_tenant
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut closed = 0usize;
        for conn in map.values_mut().flatten() {
            let Some(identity) = &conn.cloud else {
                continue;
            };
            if !revoked(identity) {
                continue;
            }
            if let Some(tx) = conn.close_tx.take() {
                let _ = tx.send(CloseReason::AccessRevoked);
                closed += 1;
            }
        }
        closed
    }

    fn unregister(&self, tenant: &str, id: u64) {
        let mut map = self
            .by_tenant
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(list) = map.get_mut(tenant) {
            list.retain(|c| c.id != id);
            if list.is_empty() {
                map.remove(tenant);
            }
        }
    }

    fn active_tenants(&self) -> Vec<String> {
        let map = self
            .by_tenant
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.keys().cloned().collect()
    }

    fn counts(&self) -> (usize, usize) {
        let map = self
            .by_tenant
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tenants = map.len();
        let conns: usize = map.values().map(Vec::len).sum();
        (tenants, conns)
    }

    /// Close every active connection for `tenant` whose bound `(instance_id, internal_addr)`
    /// does not match `current_holder` (or all connections for `tenant` when `None`).
    fn close_mismatched(&self, tenant: &str, current_holder: Option<(&str, &str)>) -> usize {
        let mut map = self
            .by_tenant
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(list) = map.get_mut(tenant) else {
            return 0;
        };
        let mut closed = 0usize;
        for conn in list.iter_mut() {
            let matches = current_holder.is_some_and(|(id, addr)| {
                id == conn.holder_instance_id && addr == conn.holder_internal_addr
            });
            if !matches {
                if let Some(tx) = conn.close_tx.take() {
                    let _ = tx.send(CloseReason::HolderChanged);
                    closed += 1;
                }
            }
        }
        closed
    }

    /// Proxied connections per bound `instance_id` (spread mode's
    /// least-connections load).
    fn counts_by_instance(&self) -> HashMap<String, usize> {
        let map = self
            .by_tenant
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out: HashMap<String, usize> = HashMap::new();
        for conn in map.values().flatten() {
            *out.entry(conn.holder_instance_id.clone()).or_default() += 1;
        }
        out
    }

    /// Close every active connection of `tenant` for which `decide` (given
    /// its bound `instance_id`, `internal_addr` and whether it is
    /// holder-bound) returns a reason.
    fn close_where(
        &self,
        tenant: &str,
        mut decide: impl FnMut(&str, &str, bool) -> Option<CloseReason>,
    ) -> usize {
        let mut map = self
            .by_tenant
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(list) = map.get_mut(tenant) else {
            return 0;
        };
        let mut closed = 0usize;
        for conn in list.iter_mut() {
            if conn.close_tx.is_none() {
                continue;
            }
            if let Some(reason) = decide(
                &conn.holder_instance_id,
                &conn.holder_internal_addr,
                conn.holder_bound,
            ) {
                if let Some(tx) = conn.close_tx.take() {
                    let _ = tx.send(reason);
                    closed += 1;
                }
            }
        }
        closed
    }

    fn close_all(&self, reason: CloseReason) {
        let mut map = self
            .by_tenant
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for list in map.values_mut() {
            for conn in list.iter_mut() {
                if let Some(tx) = conn.close_tx.take() {
                    let _ = tx.send(reason);
                }
            }
        }
    }
}

struct ActiveConnGuard {
    registry: Arc<ActiveRegistry>,
    tenant: String,
    id: u64,
}

impl Drop for ActiveConnGuard {
    fn drop(&mut self) {
        self.registry.unregister(&self.tenant, self.id);
    }
}

enum InternalConnector {
    Mtls {
        connector: TlsConnector,
        server_name: Option<String>,
    },
    Insecure,
}

struct RouterState {
    pool: PgPool,
    keyring: Arc<SecretKeyring>,
    config: RouterConfig,
    certs: Arc<TenantCertManager>,
    holders: Arc<HolderResolver>,
    internal: InternalConnector,
    active: Arc<ActiveRegistry>,
    conn_tasks: Arc<Mutex<HashMap<u64, JoinHandle<()>>>>,
    next_conn_task_id: AtomicU64,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    /// Existing tenants and their class (a class never changes).
    known_tenants: RwLock<HashMap<String, TenantClass>>,
    draining: AtomicBool,
    nats_health: AtomicU8,
    /// Spread mode only (`None` in holder-sticky mode, which never reads
    /// `server_process` beyond the holder's row).
    directory: Option<ProcessDirectory>,
    negative_routes: NegativeRoutes,
    pending_picks: Arc<PendingPicks>,
    /// Cloud tenant hosts, when configured.
    cloud: Option<Arc<CloudAuth>>,
}

impl RouterState {
    /// `tenant`'s class, or `None` when it does not exist.
    async fn tenant_class(&self, tenant: &str) -> Result<Option<TenantClass>> {
        let cached = self
            .known_tenants
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(tenant)
            .copied();
        if cached.is_some() {
            return Ok(cached);
        }
        let Ok(tid) = TenantId::new(tenant) else {
            return Ok(None);
        };
        let class = tenant_class(&self.pool, &tid).await?;
        if let Some(class) = class {
            self.known_tenants
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(tenant.to_owned(), class);
        }
        Ok(class)
    }

    fn nats_health(&self) -> NatsHealth {
        NatsHealth::from_u8(self.nats_health.load(Ordering::Relaxed))
    }

    async fn db_healthy(&self) -> bool {
        matches!(
            tokio::time::timeout(self.config.db_probe_timeout, ping_pool(&self.pool)).await,
            Ok(Ok(()))
        )
    }
}

/// Cloneable control handle for observing or adjusting a running [`Router`]
/// (e.g. reporting NATS status or reading active counts).
#[derive(Clone)]
pub struct RouterHandle {
    state: Arc<RouterState>,
}

impl RouterHandle {
    /// Update the NATS health status reported in `GET /health`.
    /// Phase 1: NATS loss never fails `GET /ready`.
    pub fn set_nats_health(&self, health: NatsHealth) {
        self.state
            .nats_health
            .store(health as u8, Ordering::Relaxed);
    }

    /// Number of currently active proxied WebSocket connections.
    #[must_use]
    pub fn active_connections(&self) -> usize {
        self.state.active.counts().1
    }

    /// Proxied connections per bound upstream `instance_id`.
    #[must_use]
    pub fn connections_by_instance(&self) -> HashMap<String, usize> {
        self.state.active.counts_by_instance()
    }

    /// Spread mode: whether the router's last process-directory poll saw
    /// `instance_id` report NATS down (`None` when it was not listed, or in
    /// holder-sticky mode).
    #[must_use]
    pub fn observed_nats_unhealthy(&self, instance_id: &str) -> Option<bool> {
        self.state
            .directory
            .as_ref()?
            .last()
            .get(instance_id)
            .map(|e| !e.nats_healthy)
    }

    /// Access the router's [`TenantCertManager`].
    #[must_use]
    pub fn cert_manager(&self) -> &Arc<TenantCertManager> {
        &self.state.certs
    }

    /// Access the router's [`HolderResolver`].
    #[must_use]
    pub fn holder_resolver(&self) -> &Arc<HolderResolver> {
        &self.state.holders
    }
}

/// Running `intentd-router` instance.
pub struct Router {
    port: u16,
    state: Arc<RouterState>,
    shutdown_txs: Vec<oneshot::Sender<()>>,
    accept_tasks: Vec<JoinHandle<()>>,
    poll_shutdown_tx: Option<oneshot::Sender<()>>,
    poll_task: Option<JoinHandle<()>>,
}

impl Router {
    /// Run the startup compatibility check (`check_schema` +
    /// `router_protocol_version`), bind the public listener(s), and spawn the
    /// accept loops and active-tenant holder poller.
    ///
    /// # Errors
    /// Fails loudly on schema mismatch, incompatible live `server_process`
    /// protocol version, invalid mTLS configuration, or listener bind failure.
    pub async fn start(
        pool: PgPool,
        keyring: Arc<SecretKeyring>,
        config: RouterConfig,
    ) -> Result<Self> {
        Self::start_with_protocol_version(pool, keyring, config, ROUTER_PROTOCOL_VERSION).await
    }

    /// Like [`Self::start`], serving cloud tenant hosts with `cloud` (see
    /// [`crate::cloud`]). The router refreshes its keys and certificate and
    /// closes revoked connections until it stops; the caller feeds it
    /// revocations ([`CloudAuth::notify_revoked`]).
    ///
    /// # Errors
    /// As [`Self::start`].
    pub async fn start_with_cloud(
        pool: PgPool,
        keyring: Arc<SecretKeyring>,
        config: RouterConfig,
        cloud: Option<Arc<CloudAuth>>,
    ) -> Result<Self> {
        Self::start_inner(pool, keyring, config, ROUTER_PROTOCOL_VERSION, cloud).await
    }

    /// Like [`Self::start`], with an explicit expected `router_protocol_version`
    /// (for compatibility-mismatch tests).
    ///
    /// # Errors
    /// As [`Self::start`].
    pub async fn start_with_protocol_version(
        pool: PgPool,
        keyring: Arc<SecretKeyring>,
        config: RouterConfig,
        expected_protocol: u32,
    ) -> Result<Self> {
        Self::start_inner(pool, keyring, config, expected_protocol, None).await
    }

    async fn start_inner(
        pool: PgPool,
        keyring: Arc<SecretKeyring>,
        config: RouterConfig,
        expected_protocol: u32,
        cloud: Option<Arc<CloudAuth>>,
    ) -> Result<Self> {
        config.validate().map_err(Error::InvalidParams)?;
        check_startup_compatibility(&pool, expected_protocol).await?;

        let internal = match &config.internal_tls {
            InternalHopTls::Mtls {
                client_cert_pem,
                client_key_pem,
                server_ca_pem,
                server_name,
            } => {
                let tls_cfg = build_internal_client_tls_config(
                    client_cert_pem,
                    client_key_pem,
                    server_ca_pem,
                )?;
                InternalConnector::Mtls {
                    connector: TlsConnector::from(tls_cfg),
                    server_name: server_name.clone(),
                }
            }
            InternalHopTls::Insecure => InternalConnector::Insecure,
        };

        let certs = Arc::new(TenantCertManager::new(
            pool.clone(),
            keyring.clone(),
            config.public_domain.clone(),
            config.public_hosts.clone(),
            config.default_tenant.clone(),
            config.single_tenant_tls_dir.clone(),
        )?);
        let holders = Arc::new(HolderResolver::with_protocol_version(
            pool.clone(),
            config.route_cache_ttl,
            expected_protocol,
            config.build_commit.clone(),
        ));

        let ((bound_listeners, _skipped), port) = bind_all(&config.bind_addresses, config.port)
            .await
            .map_err(|e| Error::Internal(format!("router bind failed: {e}")))?;

        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let directory = (config.mode == RouterMode::Spread)
            .then(|| ProcessDirectory::new(pool.clone(), expected_protocol));
        tracing::info!(mode = config.mode.as_str(), "router upgrade policy");
        let state = Arc::new(RouterState {
            pool,
            keyring,
            config,
            certs,
            holders,
            internal,
            active: Arc::new(ActiveRegistry::default()),
            conn_tasks: Arc::new(Mutex::new(HashMap::new())),
            next_conn_task_id: AtomicU64::new(1),
            shutdown_tx,
            known_tenants: RwLock::new(HashMap::new()),
            draining: AtomicBool::new(false),
            nats_health: AtomicU8::new(NatsHealth::NotUsed as u8),
            directory,
            negative_routes: NegativeRoutes::default(),
            pending_picks: Arc::new(PendingPicks::default()),
            cloud,
        });

        let mut shutdown_txs = Vec::with_capacity(bound_listeners.len());
        let mut accept_tasks = Vec::with_capacity(bound_listeners.len());
        for listener in bound_listeners {
            let (tx, rx) = oneshot::channel();
            shutdown_txs.push(tx);
            accept_tasks.push(tokio::spawn(accept_loop(listener, state.clone(), rx)));
        }

        let (poll_tx, poll_rx) = oneshot::channel();
        let poll_task = tokio::spawn(holder_poll_loop(state.clone(), poll_rx));
        if let Some(cloud) = &state.cloud {
            // Both end on the router's shutdown signal.
            accept_tasks.push(tokio::spawn(cloud_maintenance_loop(
                Arc::clone(cloud),
                state.shutdown_tx.subscribe(),
            )));
            accept_tasks.push(tokio::spawn(cloud_revocation_loop(
                Arc::clone(cloud),
                state.active.clone(),
                state.shutdown_tx.subscribe(),
            )));
        }

        Ok(Self {
            port,
            state,
            shutdown_txs,
            accept_tasks,
            poll_shutdown_tx: Some(poll_tx),
            poll_task: Some(poll_task),
        })
    }

    /// The bound TCP port of the public listener.
    #[must_use]
    pub const fn port(&self) -> u16 {
        self.port
    }

    /// Return a cloneable [`RouterHandle`] for this running router.
    #[must_use]
    pub fn handle(&self) -> RouterHandle {
        RouterHandle {
            state: self.state.clone(),
        }
    }

    /// Gracefully stop the router: mark `/ready` `503`, stop accepting new
    /// connections, close all active proxied `WebSockets` with `1001 Going Away`,
    /// and wait for in-flight connection tasks to drain within a bounded budget.
    pub async fn stop(mut self) {
        self.state.draining.store(true, Ordering::Relaxed);
        self.state.shutdown_tx.send_replace(true);
        for tx in self.shutdown_txs.drain(..) {
            let _ = tx.send(());
        }
        if let Some(tx) = self.poll_shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.state.active.close_all(CloseReason::RouterShutdown);
        for task in self.accept_tasks.drain(..) {
            let _ = task.await;
        }
        if let Some(task) = self.poll_task.take() {
            let _ = task.await;
        }
        // No accept loop is running anymore, so no new connection tasks can be
        // inserted. Close any connection that raced registration, then join
        // tracked connection tasks with a bounded drain before aborting.
        self.state.active.close_all(CloseReason::RouterShutdown);
        let handles: Vec<JoinHandle<()>> = {
            let mut map = self
                .state
                .conn_tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.drain().map(|(_, h)| h).collect()
        };
        let drain_deadline = tokio::time::Instant::now() + STOP_DRAIN_TIMEOUT;
        for mut handle in handles {
            let remaining = drain_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() || tokio::time::timeout(remaining, &mut handle).await.is_err() {
                handle.abort();
                let _ = handle.await;
            }
        }
    }
}

async fn holder_poll_loop(state: Arc<RouterState>, mut shutdown: oneshot::Receiver<()>) {
    let interval = state.config.holder_poll_interval;
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            _ = tick.tick() => {
                if state.directory.is_some() {
                    if spread_poll_tick(&state, &mut shutdown).await {
                        return;
                    }
                    continue;
                }
                // Poll ONLY tenants that currently have live proxied connections (R0 §9.5).
                let tenants = state.active.active_tenants();
                for tenant in tenants {
                    let lookup = tokio::select! {
                        _ = &mut shutdown => return,
                        res = state.holders.lookup_fresh(&tenant) => res,
                    };
                    match lookup {
                        HolderLookup::Live(target) => {
                            let closed = state.active.close_mismatched(
                                &tenant,
                                Some((&target.instance_id, &target.internal_addr)),
                            );
                            if closed > 0 {
                                tracing::info!(
                                    tenant,
                                    new_holder = %target.instance_id,
                                    new_addr = %target.internal_addr,
                                    closed,
                                    "tenant holder changed; closed proxied connections with 1001"
                                );
                            }
                        }
                        HolderLookup::NoHolder | HolderLookup::IncompatibleProtocol { .. } => {
                            let closed = state.active.close_mismatched(&tenant, None);
                            if closed > 0 {
                                tracing::info!(
                                    tenant,
                                    closed,
                                    "tenant has no compatible live holder; closed proxied connections with 1001"
                                );
                            }
                        }
                        HolderLookup::StoreUnavailable(err) => {
                            // R0 §3: keep existing proxied connections open when Postgres is slow/down.
                            tracing::warn!(
                                tenant,
                                %err,
                                "holder poll failed due to Postgres error; keeping existing connections open"
                            );
                        }
                    }
                }
            }
        }
    }
}

/// One spread-mode poll: refresh the process directory (every tick, so
/// unhealthy runs are timed even with no connections), then close each
/// active tenant's connections that [`spread_drain`] rejects. Returns `true`
/// when shutdown fired.
async fn spread_poll_tick(state: &RouterState, shutdown: &mut oneshot::Receiver<()>) -> bool {
    let Some(directory) = &state.directory else {
        return false;
    };
    let processes = tokio::select! {
        _ = &mut *shutdown => return true,
        res = directory.refresh() => match res {
            Ok(processes) => processes,
            Err(err) => {
                // R0 §3: keep existing proxied connections open when Postgres is slow/down.
                tracing::warn!(%err, "process directory poll failed; keeping existing connections open");
                return false;
            }
        },
    };
    let grace = state.config.nats_unhealthy_grace;
    for tenant in state.active.active_tenants() {
        let lookup = tokio::select! {
            _ = &mut *shutdown => return true,
            res = state.holders.lookup_fresh(&tenant) => res,
        };
        let holder = match lookup {
            HolderLookup::Live(target) => Some(target),
            HolderLookup::NoHolder | HolderLookup::IncompatibleProtocol { .. } => None,
            HolderLookup::StoreUnavailable(err) => {
                tracing::warn!(
                    tenant,
                    %err,
                    "holder poll failed due to Postgres error; keeping existing connections open"
                );
                continue;
            }
        };
        let now = std::time::Instant::now();
        let closed =
            state
                .active
                .close_where(&tenant, |instance_id, internal_addr, holder_bound| {
                    if holder_bound {
                        // `/invite` and `/tunnel`: the holder-sticky rule.
                        let current = holder.as_ref().is_some_and(|h| {
                            h.instance_id == instance_id && h.internal_addr == internal_addr
                        });
                        return (!current).then_some(CloseReason::HolderChanged);
                    }
                    spread_drain(
                        instance_id,
                        internal_addr,
                        holder.as_ref(),
                        &processes,
                        now,
                        grace,
                    )
                    .map(|drain| match drain {
                        SpreadDrain::ProcessGone => CloseReason::ProcessGone,
                        SpreadDrain::ReplicaDegraded => CloseReason::ReplicaDegraded,
                    })
                });
        if closed > 0 {
            tracing::info!(
                tenant,
                holder = holder.as_ref().map(|h| h.instance_id.as_str()),
                closed,
                "spread mode closed proxied connections with 1001"
            );
        }
    }
    false
}

/// Keeps the cloud key set and wildcard certificate current.
async fn cloud_maintenance_loop(
    cloud: Arc<CloudAuth>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut next_keys = tokio::time::Instant::now();
    let mut certs = tokio::time::interval(CERT_RELOAD_INTERVAL);
    certs.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = wait_shutdown(&mut shutdown) => return,
            () = tokio::time::sleep_until(next_keys) => {
                let ok = cloud.refresh_keys().await;
                let wait = if ok || cloud.has_keys() { JWKS_REFRESH_INTERVAL } else { JWKS_RETRY_INTERVAL };
                next_keys = tokio::time::Instant::now() + wait;
            }
            _ = certs.tick() => {
                cloud.cert().reload_if_changed();
            }
        }
    }
}

/// Closes proxied cloud connections that a new revocation covers. When it
/// falls behind the broadcast, it re-checks every connection against the
/// whole set instead.
async fn cloud_revocation_loop(
    cloud: Arc<CloudAuth>,
    active: Arc<ActiveRegistry>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut revoked = cloud.subscribe_revoked();
    loop {
        let closed = tokio::select! {
            () = wait_shutdown(&mut shutdown) => return,
            event = revoked.recv() => match event {
                Ok(event) => {
                    let closed = active.close_revoked(|id| id.revoked_by(&event));
                    if closed > 0 {
                        tracing::info!(
                            revocation = event.id,
                            reason = %event.reason,
                            closed,
                            "revocation closed proxied connections with 1008"
                        );
                    }
                    closed
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    active.close_revoked(|id| cloud.is_revoked(id))
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
            },
        };
        let _ = closed;
    }
}

async fn accept_loop(
    listener: TcpListener,
    state: Arc<RouterState>,
    mut shutdown: oneshot::Receiver<()>,
) {
    let mut backoff = AcceptBackoff::default();
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok((tcp, peer)) => {
                    if let Some(failures) = backoff.on_success() {
                        tracing::info!(failures, "router accept recovered");
                    }
                    let peer_ip = peer.ip();
                    let state_for_task = state.clone();
                    let task_id = state.next_conn_task_id.fetch_add(1, Ordering::Relaxed);
                    let tasks_map = state.conn_tasks.clone();
                    let mut guard_map = tasks_map
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let cleanup_map = tasks_map.clone();
                    let handle = tokio::spawn(async move {
                        struct ConnTaskGuard {
                            map: Arc<Mutex<HashMap<u64, JoinHandle<()>>>>,
                            id: u64,
                        }
                        impl Drop for ConnTaskGuard {
                            fn drop(&mut self) {
                                self.map
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .remove(&self.id);
                            }
                        }
                        let _task_guard = ConnTaskGuard {
                            map: cleanup_map,
                            id: task_id,
                        };
                        let _ = tcp.set_nodelay(true);
                        if let Err(err) = handle_tcp(tcp, peer_ip, state_for_task).await {
                            tracing::debug!(peer_ip = %peer_ip, %err, "router connection ended");
                        }
                    });
                    guard_map.insert(task_id, handle);
                }
                Err(e) => match backoff.on_error(&e) {
                    AcceptFailure::Backoff { delay, streak, warn } => {
                        if warn {
                            tracing::warn!(
                                error = %e,
                                streak,
                                delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                                "router accept failed: out of descriptors, backing off"
                            );
                        }
                        if sleep_unless_shutdown(delay, &mut shutdown).await {
                            break;
                        }
                    }
                    AcceptFailure::Other => {
                        tracing::warn!(error = %e, "router accept failed");
                    }
                },
            }
        }
    }
}

async fn wait_shutdown(rx: &mut tokio::sync::watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    let _ = rx.changed().await;
}

async fn handle_tcp(
    tcp: TcpStream,
    peer_ip: IpAddr,
    state: Arc<RouterState>,
) -> std::io::Result<()> {
    let mut shutdown_rx = state.shutdown_tx.subscribe();
    if state.config.insecure_public {
        return handle_client_stream(tcp, peer_ip, None, state, shutdown_rx).await;
    }

    let start = tokio::select! {
        biased;
        () = wait_shutdown(&mut shutdown_rx) => return Ok(()),
        res = tokio::time::timeout(
            CLIENT_HANDSHAKE_TIMEOUT,
            LazyConfigAcceptor::new(rustls::server::Acceptor::default(), tcp),
        ) => res.map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "TLS ClientHello timed out")
        })??,
    };
    let sni = start.client_hello().server_name().map(str::to_owned);
    let cloud_config = state.cloud.as_ref().and_then(|cloud| {
        sni.as_deref()
            .filter(|name| cloud.is_cloud_name(name))
            .map(|_| cloud.cert().server_config())
    });
    let server_config = if let Some(config) = cloud_config {
        // Cloud names never reach `tenant_tls_cert`.
        config
    } else {
        tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown_rx) => return Ok(()),
            res = tokio::time::timeout(
                CLIENT_HANDSHAKE_TIMEOUT,
                state.certs.resolve_for_sni(sni.as_deref()),
            ) => res
                .map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "SNI cert resolution timed out",
                    )
                })?
                .map_err(|e| std::io::Error::other(format!("SNI cert resolution failed: {e}")))?,
        }
    };
    let tls = tokio::select! {
        biased;
        () = wait_shutdown(&mut shutdown_rx) => return Ok(()),
        res = tokio::time::timeout(CLIENT_HANDSHAKE_TIMEOUT, start.into_stream(server_config)) => {
            res.map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::TimedOut, "TLS handshake timed out")
            })??
        }
    };
    handle_client_stream(tls, peer_ip, sni, state, shutdown_rx).await
}

async fn handle_client_stream<S>(
    mut stream: S,
    peer_ip: IpAddr,
    sni: Option<String>,
    state: Arc<RouterState>,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let raw_head = tokio::select! {
        biased;
        () = wait_shutdown(&mut shutdown_rx) => return Ok(()),
        res = tokio::time::timeout(CLIENT_HANDSHAKE_TIMEOUT, read_request_head(&mut stream)) => {
            res.map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "HTTP head timed out"))??
        }
    };
    let Some(head) = parse_upgrade_head(&raw_head) else {
        return reject(&mut stream, 400, "Bad Request").await;
    };

    if head.method.eq_ignore_ascii_case("GET") && head.path == "/health" {
        return write_health(&mut stream, &state).await;
    }
    if head.method.eq_ignore_ascii_case("GET") && head.path == "/ready" {
        return write_ready(&mut stream, &state).await;
    }

    if head
        .path
        .starts_with(intent_transport::media::MEDIA_PATH_PREFIX)
    {
        return handle_media_http(stream, peer_ip, sni, head, state, shutdown_rx).await;
    }

    if !ALLOWED_WS_PATHS.contains(&head.path.as_str()) {
        return reject(&mut stream, 404, "Not Found").await;
    }

    if state.draining.load(Ordering::Relaxed) {
        return reject_retry_after(&mut stream, 503, "Service Unavailable", 1).await;
    }

    let host_class = state.cloud.as_ref().map_or(CloudHost::NotCloud, |cloud| {
        cloud.classify(
            sni.as_deref(),
            head.host.as_deref(),
            !state.config.insecure_public,
        )
    });
    let mut cloud_upgrade: Option<CloudUpgrade> = None;
    let tenant = match host_class {
        CloudHost::Tenant(tenant) => {
            match check_cloud_upgrade(&state, &tenant, &head, &raw_head).await {
                Ok(upgrade) => cloud_upgrade = Some(upgrade),
                Err(refusal) => return refusal.write(&mut stream).await,
            }
            tenant
        }
        CloudHost::Invalid => return reject(&mut stream, 404, "Not Found").await,
        CloudHost::Misdirected => return reject(&mut stream, 421, "Misdirected Request").await,
        CloudHost::NotCloud => match select_public_tenant_with_bare(
            sni.as_deref(),
            head.host.as_deref(),
            state.config.public_domain.as_deref(),
            &state.config.public_hosts,
            state.config.default_tenant.as_deref(),
        ) {
            Ok(t) => t,
            Err(err) => {
                let (code, reason) = err.http_status();
                return reject(&mut stream, code, reason).await;
            }
        },
    };
    let upstream_auth = cloud_upgrade.as_ref().map(|u| &u.credential);

    // A cloud tenant is reached only through its cloud name (with a
    // bearer), and a self-hosted one never through the cloud domain.
    let want = if cloud_upgrade.is_some() {
        TenantClass::Cloud
    } else {
        TenantClass::SelfHosted
    };
    match state.tenant_class(&tenant).await {
        Ok(Some(class)) if class == want => {}
        Ok(_) => {
            return reject(&mut stream, 404, "Not Found").await;
        }
        Err(err) => {
            tracing::warn!(tenant, %err, "tenant existence check failed");
            return reject_retry_after(&mut stream, 503, "Service Unavailable", 2).await;
        }
    }

    if state.directory.is_some() && head.path == SPREAD_PATH {
        let (upstream_ws, selected_protocol, bound, pick) =
            match spread_dial(&state, &tenant, peer_ip, &head, &raw_head, upstream_auth).await {
                SpreadDial::Upgraded {
                    ws,
                    protocol,
                    target,
                    pick,
                } => (ws, protocol, target, pick),
                SpreadDial::BadRequest => return reject(&mut stream, 400, "Bad Request").await,
                SpreadDial::HttpRejection(resp) => {
                    return forward_http_rejection(&mut stream, *resp).await;
                }
                SpreadDial::Unavailable { retry_after } => {
                    return reject_retry_after(
                        &mut stream,
                        503,
                        "Service Unavailable",
                        retry_after,
                    )
                    .await;
                }
            };
        return proxy_upgraded(
            stream,
            raw_head,
            upstream_ws,
            selected_protocol,
            bound,
            tenant,
            state,
            Some(pick),
            cloud_upgrade,
        )
        .await;
    }

    let target = match state.holders.lookup(&tenant).await {
        HolderLookup::Live(target) => target,
        HolderLookup::NoHolder | HolderLookup::IncompatibleProtocol { .. } => {
            return reject_retry_after(&mut stream, 503, "Service Unavailable", 1).await;
        }
        HolderLookup::StoreUnavailable(err) => {
            tracing::warn!(tenant, %err, "holder lookup failed");
            return reject_retry_after(&mut stream, 503, "Service Unavailable", 2).await;
        }
    };

    // Dial upstream; on 421 Misdirected Request, invalidate cached route and
    // retry once if a different live holder or address exists.
    let (upstream_ws, selected_protocol, bound_holder) = match dial_upstream(
        &state,
        &target,
        &tenant,
        peer_ip,
        &head,
        &raw_head,
        upstream_auth,
    )
    .await
    {
        UpstreamDialResult::Upgraded { ws, protocol } => (ws, protocol, target),
        UpstreamDialResult::BadRequest => {
            return reject(&mut stream, 400, "Bad Request").await;
        }
        UpstreamDialResult::Misdirected => {
            state.holders.invalidate(&tenant);
            match state.holders.lookup_fresh(&tenant).await {
                HolderLookup::Live(new_target)
                    if new_target.instance_id != target.instance_id
                        || new_target.internal_addr != target.internal_addr =>
                {
                    match dial_upstream(
                        &state,
                        &new_target,
                        &tenant,
                        peer_ip,
                        &head,
                        &raw_head,
                        upstream_auth,
                    )
                    .await
                    {
                        UpstreamDialResult::Upgraded { ws, protocol } => (ws, protocol, new_target),
                        UpstreamDialResult::BadRequest => {
                            return reject(&mut stream, 400, "Bad Request").await;
                        }
                        UpstreamDialResult::HttpRejection(resp) => {
                            return forward_http_rejection(&mut stream, *resp).await;
                        }
                        UpstreamDialResult::Misdirected
                        | UpstreamDialResult::IncompatibleProtocol
                        | UpstreamDialResult::ConnectFailed => {
                            state.holders.invalidate(&tenant);
                            return reject_retry_after(&mut stream, 503, "Service Unavailable", 1)
                                .await;
                        }
                    }
                }
                _ => {
                    return reject_retry_after(&mut stream, 503, "Service Unavailable", 1).await;
                }
            }
        }
        UpstreamDialResult::IncompatibleProtocol | UpstreamDialResult::ConnectFailed => {
            state.holders.invalidate(&tenant);
            return reject_retry_after(&mut stream, 503, "Service Unavailable", 1).await;
        }
        UpstreamDialResult::HttpRejection(resp) => {
            return forward_http_rejection(&mut stream, *resp).await;
        }
    };

    proxy_upgraded(
        stream,
        raw_head,
        upstream_ws,
        selected_protocol,
        bound_holder,
        tenant,
        state,
        None,
        cloud_upgrade,
    )
    .await
}

/// A cloud upgrade that passed the token check.
struct CloudUpgrade {
    credential: CloudCredential,
    identity: CloudIdentity,
}

/// Why a cloud upgrade was refused, as an HTTP answer with no detail.
enum CloudRefusal {
    BadRequest,
    Unauthorized,
    /// No keys or no revocation read yet: try again shortly.
    NotReady,
}

impl CloudRefusal {
    async fn write<W: AsyncWrite + Unpin>(self, stream: &mut W) -> std::io::Result<()> {
        match self {
            Self::BadRequest => reject(stream, 400, "Bad Request").await,
            Self::Unauthorized => {
                reject_with_headers(stream, 401, "Unauthorized", "WWW-Authenticate: Bearer\r\n")
                    .await
            }
            Self::NotReady => reject_retry_after(stream, 503, "Service Unavailable", 5).await,
        }
    }
}

/// The cloud checks after the host gave the tenant: the credential, then
/// the token (signature, `kid`, audience, times), then revocation. The
/// tenant's existence is checked after, as for every host, so an
/// unauthenticated client cannot probe which tenants exist.
async fn check_cloud_upgrade(
    state: &RouterState,
    tenant: &str,
    head: &ParsedUpgradeHead,
    raw_head: &[u8],
) -> std::result::Result<CloudUpgrade, CloudRefusal> {
    let Some(cloud) = &state.cloud else {
        return Err(CloudRefusal::Unauthorized);
    };
    let protocols = extract_raw_headers_joined(raw_head, "sec-websocket-protocol", ",");
    let credential = extract_cloud_credential(
        &head.target,
        head.authorization.as_deref(),
        protocols.as_deref(),
    )
    .map_err(|refusal| match refusal {
        CredentialRefusal::BadRequest => CloudRefusal::BadRequest,
        CredentialRefusal::Unauthorized => CloudRefusal::Unauthorized,
    })?;
    match cloud.authenticate(&credential.token, tenant).await {
        Ok(identity) => Ok(CloudUpgrade {
            credential,
            identity,
        }),
        Err(TokenRefusal::NoKeys) => {
            tracing::warn!(tenant, "cloud upgrade refused: no signing keys loaded yet");
            Err(CloudRefusal::NotReady)
        }
        Err(TokenRefusal::NotCaughtUp) => {
            tracing::warn!(tenant, "cloud upgrade refused: revocations not read yet");
            Err(CloudRefusal::NotReady)
        }
        Err(refusal) => {
            tracing::debug!(tenant, ?refusal, "cloud upgrade refused");
            Err(CloudRefusal::Unauthorized)
        }
    }
}

/// Accept the client's WebSocket upgrade once the upstream one succeeded,
/// register the connection, and relay until either side closes or the
/// router closes it.
#[expect(
    clippy::too_many_arguments,
    reason = "the upgrade's parts, moved here from handle_client_stream"
)]
async fn proxy_upgraded<S>(
    stream: S,
    raw_head: Vec<u8>,
    mut upstream_ws: Box<tokio_tungstenite::WebSocketStream<Pin<BoxedStream>>>,
    selected_protocol: Option<String>,
    bound_holder: HolderTarget,
    tenant: String,
    state: Arc<RouterState>,
    pending_pick: Option<PendingPick>,
    cloud_upgrade: Option<CloudUpgrade>,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let ws_config = ws_proxy_config();
    let (selected_protocol, cloud_identity) = match cloud_upgrade {
        Some(upgrade) => (
            client_protocol(
                selected_protocol.as_deref(),
                upgrade.credential.via_subprotocol,
            ),
            Some(upgrade.identity),
        ),
        None => (selected_protocol, None),
    };
    let prepended = PrependStream::new(raw_head, stream);
    let header_cb =
        move |_req: &Request, mut resp: Response| -> std::result::Result<Response, ErrorResponse> {
            if let Some(proto) = &selected_protocol {
                if let Ok(val) = http::HeaderValue::from_str(proto) {
                    resp.headers_mut()
                        .insert(http::header::SEC_WEBSOCKET_PROTOCOL, val);
                }
            }
            Ok(resp)
        };
    let mut client_ws = tokio::time::timeout(
        CLIENT_HANDSHAKE_TIMEOUT,
        tokio_tungstenite::accept_hdr_async_with_config(prepended, header_cb, Some(ws_config)),
    )
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "client WS accept timed out"))?
    .map_err(|e| std::io::Error::other(format!("client WS accept failed: {e}")))?;

    // Only the spread path carries a pick; everything else was routed to
    // the tenant holder.
    let holder_bound = pending_pick.is_none();
    let (conn_id, close_rx) = state.active.register(
        &tenant,
        bound_holder.instance_id.clone(),
        bound_holder.internal_addr.clone(),
        holder_bound,
        cloud_identity.clone(),
    );
    let _guard = ActiveConnGuard {
        registry: state.active.clone(),
        tenant: tenant.clone(),
        id: conn_id,
    };
    // Registered: the connection now counts in the active registry.
    drop(pending_pick);

    // Re-check revocation after registration: an event that arrived
    // between the upgrade check and here found no connection to close.
    if let (Some(cloud), Some(identity)) = (&state.cloud, &cloud_identity) {
        if cloud.is_revoked(identity) {
            close_both_on_signal(client_ws, *upstream_ws, CloseReason::AccessRevoked).await;
            return Ok(());
        }
    }

    // Re-check draining after registration so a connection racing with
    // `Router::stop()` never stays open past shutdown.
    if state.draining.load(Ordering::Relaxed) {
        let frame = CloseFrame {
            code: CloseCode::Away,
            reason: CLOSE_REASON_ROUTER_SHUTDOWN.into(),
        };
        let _ = tokio::time::timeout(CLOSE_FLUSH_TIMEOUT, client_ws.close(Some(frame))).await;
        let _ = tokio::time::timeout(CLOSE_FLUSH_TIMEOUT, (*upstream_ws).close(None)).await;
        return Ok(());
    }

    relay_websockets(client_ws, *upstream_ws, close_rx, &state.holders, &tenant).await;
    Ok(())
}

/// Outcome of a spread-mode upgrade's selection and dial.
enum SpreadDial {
    Upgraded {
        ws: Box<tokio_tungstenite::WebSocketStream<Pin<BoxedStream>>>,
        protocol: Option<String>,
        target: HolderTarget,
        pick: PendingPick,
    },
    BadRequest,
    HttpRejection(Box<http::Response<Option<Vec<u8>>>>),
    Unavailable {
        retry_after: u64,
    },
}

/// Spread mode: pick the least-loaded candidate ([`spread_candidates`]) and
/// dial it. A `421`, an incompatible protocol, or a failed dial puts
/// `(tenant, instance_id)` in the negative cache and retries the next
/// candidate once.
async fn spread_dial(
    state: &RouterState,
    tenant: &str,
    peer_ip: IpAddr,
    head: &ParsedUpgradeHead,
    raw_head: &[u8],
    upstream_auth: Option<&CloudCredential>,
) -> SpreadDial {
    let mut holder = match spread_holder(state.holders.lookup(tenant).await, tenant) {
        Ok(holder) => holder,
        Err(retry_after) => return SpreadDial::Unavailable { retry_after },
    };
    let Some(directory) = &state.directory else {
        return SpreadDial::Unavailable { retry_after: 1 };
    };
    let processes = directory.snapshot(state.config.route_cache_ttl).await;
    let mut tried: HashSet<RouteKey> = HashSet::new();
    for _attempt in 0..2 {
        let negative = state.negative_routes.excluded(tenant);
        let candidates = spread_candidates(&holder, &processes, &negative, &tried);
        let mut load = state.active.counts_by_instance();
        for (id, n) in state.pending_picks.snapshot() {
            *load.entry(id).or_default() += n;
        }
        let Some(target) = least_loaded(&candidates, &load, random_tie_break()) else {
            break;
        };
        let pick = state.pending_picks.reserve(&target.instance_id);
        match dial_upstream(
            state,
            &target,
            tenant,
            peer_ip,
            head,
            raw_head,
            upstream_auth,
        )
        .await
        {
            UpstreamDialResult::Upgraded { ws, protocol } => {
                return SpreadDial::Upgraded {
                    ws,
                    protocol,
                    target,
                    pick,
                };
            }
            UpstreamDialResult::BadRequest => return SpreadDial::BadRequest,
            UpstreamDialResult::HttpRejection(resp) => return SpreadDial::HttpRejection(resp),
            UpstreamDialResult::Misdirected
            | UpstreamDialResult::IncompatibleProtocol
            | UpstreamDialResult::ConnectFailed => {
                tracing::info!(
                    tenant,
                    instance = %target.instance_id,
                    "spread candidate refused the upgrade; trying the next one"
                );
                tried.insert(route_key(&target));
                let was_holder = target.instance_id == holder.instance_id
                    && target.internal_addr == holder.internal_addr;
                if !was_holder {
                    state
                        .negative_routes
                        .insert(tenant, &target, state.config.negative_route_ttl);
                    continue;
                }
                // The holder refused (a hand-off, or a stale route): look it
                // up again, as holder-sticky does, and retry around the new
                // holder. The holder is never negative-cached; the lookup is
                // its source of truth.
                state.holders.invalidate(tenant);
                holder = match spread_holder(state.holders.lookup_fresh(tenant).await, tenant) {
                    Ok(holder) => holder,
                    Err(retry_after) => return SpreadDial::Unavailable { retry_after },
                };
            }
        }
    }
    SpreadDial::Unavailable { retry_after: 1 }
}

/// The tenant holder for a spread upgrade, or the `Retry-After` seconds of
/// the `503` holder-sticky mode answers when there is none.
fn spread_holder(lookup: HolderLookup, tenant: &str) -> std::result::Result<HolderTarget, u64> {
    match lookup {
        HolderLookup::Live(target) => Ok(target),
        HolderLookup::NoHolder | HolderLookup::IncompatibleProtocol { .. } => Err(1),
        HolderLookup::StoreUnavailable(err) => {
            tracing::warn!(tenant, %err, "holder lookup failed");
            Err(2)
        }
    }
}

type BoxedStream = Box<dyn AsyncReadWrite>;
trait AsyncReadWrite: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncReadWrite for T {}

enum UpstreamDialResult {
    Upgraded {
        ws: Box<tokio_tungstenite::WebSocketStream<Pin<BoxedStream>>>,
        protocol: Option<String>,
    },
    BadRequest,
    Misdirected,
    IncompatibleProtocol,
    HttpRejection(Box<http::Response<Option<Vec<u8>>>>),
    ConnectFailed,
}

async fn dial_upstream(
    state: &RouterState,
    target: &HolderTarget,
    tenant: &str,
    peer_ip: IpAddr,
    head: &ParsedUpgradeHead,
    raw_head: &[u8],
    upstream_auth: Option<&CloudCredential>,
) -> UpstreamDialResult {
    let Ok(request) = build_upstream_request(
        target,
        tenant,
        peer_ip,
        head,
        raw_head,
        state.holders.expected_protocol(),
        upstream_auth,
    ) else {
        return UpstreamDialResult::BadRequest;
    };

    let dial_fut = async {
        if matches!(state.internal, InternalConnector::Insecure)
            && !is_loopback_target(&target.internal_addr)
        {
            tracing::error!(
                tenant,
                instance = %target.instance_id,
                addr = %target.internal_addr,
                "refusing to dial non-loopback internal_addr in --insecure-internal mode"
            );
            return UpstreamDialResult::ConnectFailed;
        }
        let Ok(tcp) = TcpStream::connect(&target.internal_addr).await else {
            tracing::warn!(
                tenant,
                instance = %target.instance_id,
                addr = %target.internal_addr,
                "failed to connect to holder internal_addr"
            );
            return UpstreamDialResult::ConnectFailed;
        };
        let _ = tcp.set_nodelay(true);

        let stream: Pin<BoxedStream> = match &state.internal {
            InternalConnector::Mtls {
                connector,
                server_name,
            } => {
                let host = server_name
                    .as_deref()
                    .unwrap_or_else(|| strip_host_port(&target.internal_addr));
                let Ok(sni) = parse_server_name(host) else {
                    tracing::error!(host, "invalid internal TLS server name");
                    return UpstreamDialResult::ConnectFailed;
                };
                match connector.connect(sni, tcp).await {
                    Ok(tls) => Pin::new(Box::new(tls)),
                    Err(err) => {
                        tracing::warn!(
                            tenant,
                            instance = %target.instance_id,
                            addr = %target.internal_addr,
                            %err,
                            "mTLS handshake with holder failed"
                        );
                        return UpstreamDialResult::ConnectFailed;
                    }
                }
            }
            InternalConnector::Insecure => Pin::new(Box::new(tcp)),
        };

        match tokio_tungstenite::client_async_with_config(request, stream, Some(ws_proxy_config()))
            .await
        {
            Ok((ws, response)) => {
                let protocol = response
                    .headers()
                    .get(http::header::SEC_WEBSOCKET_PROTOCOL)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                UpstreamDialResult::Upgraded {
                    ws: Box::new(ws),
                    protocol,
                }
            }
            Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                match resp.status().as_u16() {
                    421 => UpstreamDialResult::Misdirected,
                    426 => {
                        tracing::error!(
                            tenant,
                            instance = %target.instance_id,
                            "holder rejected X-Intent-Router-Protocol with 426 Upgrade Required"
                        );
                        UpstreamDialResult::IncompatibleProtocol
                    }
                    _ => UpstreamDialResult::HttpRejection(resp),
                }
            }
            Err(err) => {
                tracing::warn!(
                    tenant,
                    instance = %target.instance_id,
                    %err,
                    "upstream WebSocket upgrade failed"
                );
                UpstreamDialResult::ConnectFailed
            }
        }
    };

    tokio::time::timeout(UPSTREAM_DIAL_TIMEOUT, dial_fut)
        .await
        .unwrap_or_else(|_| {
            tracing::warn!(
                tenant,
                instance = %target.instance_id,
                addr = %target.internal_addr,
                "upstream dial timed out"
            );
            UpstreamDialResult::ConnectFailed
        })
}

fn build_upstream_request(
    target: &HolderTarget,
    tenant: &str,
    peer_ip: IpAddr,
    head: &ParsedUpgradeHead,
    raw_head: &[u8],
    router_protocol_version: u32,
    cloud: Option<&CloudCredential>,
) -> std::result::Result<http::Request<()>, http::Error> {
    let uri = format!("ws://{}{}", target.internal_addr, head.target);
    let mut builder = http::Request::builder()
        .method("GET")
        .uri(&uri)
        .header(
            http::header::HOST,
            head.host
                .as_deref()
                .unwrap_or(target.internal_addr.as_str()),
        )
        .header(http::header::CONNECTION, "Upgrade")
        .header(http::header::UPGRADE, "websocket")
        .header(http::header::SEC_WEBSOCKET_VERSION, "13")
        .header(
            http::header::SEC_WEBSOCKET_KEY,
            tokio_tungstenite::tungstenite::handshake::client::generate_key(),
        );

    if let Some(origin) = &head.origin {
        builder = builder.header(http::header::ORIGIN, origin.as_str());
    }
    if let Some(cloud) = cloud {
        // Cloud host: the token goes upstream only as `Authorization`, the
        // bearer subprotocol is dropped, and no client `x-intent-*` header
        // passes (the server trusts none of them).
        builder = builder.header(
            http::header::AUTHORIZATION,
            format!("Bearer {}", cloud.token),
        );
        if let Some(proto) = &cloud.upstream_protocols {
            builder = builder.header(http::header::SEC_WEBSOCKET_PROTOCOL, proto.as_str());
        }
    } else {
        if let Some(auth) = &head.authorization {
            builder = builder.header(http::header::AUTHORIZATION, auth.as_str());
        }
        for (name, value) in &head.binding_headers {
            if name.eq_ignore_ascii_case(HEADER_INTENT_TENANT)
                || name.eq_ignore_ascii_case(HEADER_ROUTER_PROTOCOL)
            {
                continue;
            }
            builder = builder.header(name.as_str(), value.as_str());
        }
        // Forward all Sec-WebSocket-Protocol headers if present in the client head.
        if let Some(proto) = extract_raw_headers_joined(raw_head, "sec-websocket-protocol", ", ") {
            builder = builder.header(http::header::SEC_WEBSOCKET_PROTOCOL, proto);
        }
    }
    // A cloud server authenticates by the bearer alone; client cookies
    // for the shared cloud domain are no business of the tenant server.
    if cloud.is_none() {
        if let Some(cookie) = extract_raw_headers_joined(raw_head, "cookie", "; ") {
            builder = builder.header(http::header::COOKIE, cookie);
        }
    }

    // Authoritative router headers (never taken from client input).
    builder = builder
        .header(HEADER_INTENT_TENANT, tenant)
        .header(HEADER_FORWARDED_FOR, peer_ip.to_string())
        .header(HEADER_ROUTER_PROTOCOL, router_protocol_version.to_string());

    builder.body(())
}

fn extract_raw_headers_joined(raw_head: &[u8], target_name: &str, sep: &str) -> Option<String> {
    let text = std::str::from_utf8(raw_head).ok()?;
    let values: Vec<&str> = text
        .lines()
        .skip(1)
        .filter_map(|line| {
            let (name, val) = line.split_once(':')?;
            if name.trim().eq_ignore_ascii_case(target_name) {
                let trimmed = val.trim();
                (!trimmed.is_empty()).then_some(trimmed)
            } else {
                None
            }
        })
        .collect();
    if values.is_empty() {
        None
    } else {
        Some(values.join(sep))
    }
}

async fn forward_http_rejection<W: AsyncWrite + Unpin>(
    stream: &mut W,
    resp: http::Response<Option<Vec<u8>>>,
) -> std::io::Result<()> {
    let status = resp.status();
    let reason = status.canonical_reason().unwrap_or("Error");
    let body = resp.body().as_deref().unwrap_or(&[]);
    let mut extra = String::new();
    for (name, value) in resp.headers() {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "connection" | "transfer-encoding" | "content-length" | "upgrade"
        ) {
            continue;
        }
        if let Ok(v) = value.to_str() {
            extra.push_str(name.as_str());
            extra.push_str(": ");
            extra.push_str(v);
            extra.push_str("\r\n");
        }
    }
    let header = format!(
        "HTTP/1.1 {} {reason}\r\nConnection: close\r\nContent-Length: {}\r\n{extra}\r\n",
        status.as_u16(),
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    if !body.is_empty() {
        stream.write_all(body).await?;
    }
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

async fn close_both_on_signal<C, U>(
    mut client_ws: tokio_tungstenite::WebSocketStream<C>,
    mut upstream_ws: tokio_tungstenite::WebSocketStream<U>,
    reason: CloseReason,
) where
    C: AsyncRead + AsyncWrite + Unpin,
    U: AsyncRead + AsyncWrite + Unpin,
{
    let frame = CloseFrame {
        code: reason.code(),
        reason: reason.message().into(),
    };
    let _ = tokio::time::timeout(CLOSE_FLUSH_TIMEOUT, client_ws.close(Some(frame.clone()))).await;
    let _ = tokio::time::timeout(CLOSE_FLUSH_TIMEOUT, upstream_ws.close(Some(frame))).await;
}

async fn relay_websockets<C, U>(
    mut client_ws: tokio_tungstenite::WebSocketStream<C>,
    mut upstream_ws: tokio_tungstenite::WebSocketStream<U>,
    mut close_rx: oneshot::Receiver<CloseReason>,
    holders: &HolderResolver,
    tenant: &str,
) where
    C: AsyncRead + AsyncWrite + Unpin,
    U: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        tokio::select! {
            biased;
            reason = &mut close_rx => {
                close_both_on_signal(
                    client_ws,
                    upstream_ws,
                    reason.unwrap_or(CloseReason::HolderChanged),
                )
                .await;
                break;
            }
            msg = client_ws.next() => {
                match msg {
                    Some(Ok(Message::Close(frame))) => {
                        let _ = tokio::time::timeout(CLOSE_FLUSH_TIMEOUT, upstream_ws.close(frame)).await;
                        break;
                    }
                    Some(Ok(m)) => {
                        // Keep holder-change / shutdown cancellation effective even while
                        // forwarding a write to a stalled upstream holder.
                        let send_res = tokio::select! {
                            biased;
                            reason = &mut close_rx => {
                                close_both_on_signal(
                                    client_ws,
                                    upstream_ws,
                                    reason.unwrap_or(CloseReason::HolderChanged),
                                )
                                .await;
                                return;
                            }
                            res = tokio::time::timeout(RELAY_SEND_TIMEOUT, upstream_ws.send(m)) => res,
                        };
                        if !matches!(send_res, Ok(Ok(()))) {
                            holders.invalidate(tenant);
                            let _ = tokio::time::timeout(
                                CLOSE_FLUSH_TIMEOUT,
                                client_ws.close(Some(CloseFrame {
                                    code: CloseCode::Away,
                                    reason: CLOSE_REASON_HOLDER_CHANGED.into(),
                                })),
                            )
                            .await;
                            break;
                        }
                    }
                    Some(Err(_)) | None => {
                        let _ = tokio::time::timeout(CLOSE_FLUSH_TIMEOUT, upstream_ws.close(None)).await;
                        break;
                    }
                }
            }
            msg = upstream_ws.next() => {
                match msg {
                    Some(Ok(Message::Close(frame))) => {
                        let close_frame = match frame {
                            Some(f) if f.code == CloseCode::Away => Some(CloseFrame {
                                code: CloseCode::Away,
                                reason: CLOSE_REASON_HOLDER_CHANGED.into(),
                            }),
                            other => other,
                        };
                        holders.invalidate(tenant);
                        let _ = tokio::time::timeout(CLOSE_FLUSH_TIMEOUT, client_ws.close(close_frame)).await;
                        break;
                    }
                    Some(Ok(m)) => {
                        // Keep holder-change / shutdown cancellation effective even while
                        // forwarding a write to a stalled client.
                        let send_res = tokio::select! {
                            biased;
                            reason = &mut close_rx => {
                                close_both_on_signal(
                                    client_ws,
                                    upstream_ws,
                                    reason.unwrap_or(CloseReason::HolderChanged),
                                )
                                .await;
                                return;
                            }
                            res = tokio::time::timeout(RELAY_SEND_TIMEOUT, client_ws.send(m)) => res,
                        };
                        if !matches!(send_res, Ok(Ok(()))) {
                            let _ = tokio::time::timeout(CLOSE_FLUSH_TIMEOUT, upstream_ws.close(None)).await;
                            break;
                        }
                    }
                    Some(Err(_)) | None => {
                        // Upstream crashed or dropped TCP: invalidate cached
                        // route and close client with 1001 Going Away.
                        holders.invalidate(tenant);
                        let _ = tokio::time::timeout(
                            CLOSE_FLUSH_TIMEOUT,
                            client_ws.close(Some(CloseFrame {
                                code: CloseCode::Away,
                                reason: CLOSE_REASON_HOLDER_CHANGED.into(),
                            })),
                        )
                        .await;
                        break;
                    }
                }
            }
        }
    }
}

fn ws_proxy_config() -> WebSocketConfig {
    let max_bytes = MAX_INBOUND_MESSAGE_BYTES.max(MAX_OUTBOUND_MESSAGE_BYTES);
    WebSocketConfig::default()
        .max_message_size(Some(max_bytes))
        .max_frame_size(Some(max_bytes))
}

const MAX_UPSTREAM_RESPONSE_HEAD_BYTES: usize = 16 * 1024;
const MEDIA_PROXY_CHUNK_BYTES: usize = 64 * 1024;

enum UpstreamMediaDial {
    Connected {
        stream: Pin<BoxedStream>,
        head_bytes: Vec<u8>,
        body_prefix: Vec<u8>,
    },
    Misdirected,
    IncompatibleProtocol,
    ConnectFailed,
}

async fn handle_media_http<S>(
    mut stream: S,
    peer_ip: IpAddr,
    sni: Option<String>,
    head: ParsedUpgradeHead,
    state: Arc<RouterState>,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let is_get = head.method.eq_ignore_ascii_case("GET");
    let is_head = head.method.eq_ignore_ascii_case("HEAD");
    if !is_get && !is_head {
        return reject_with_headers(
            &mut stream,
            405,
            "Method Not Allowed",
            "Allow: GET, HEAD\r\n",
        )
        .await;
    }

    if state.draining.load(Ordering::Relaxed) {
        return reject_retry_after(&mut stream, 503, "Service Unavailable", 1).await;
    }

    let host_class = state.cloud.as_ref().map_or(CloudHost::NotCloud, |cloud| {
        cloud.classify(
            sni.as_deref(),
            head.host.as_deref(),
            !state.config.insecure_public,
        )
    });
    let mut cloud_identity: Option<CloudIdentity> = None;
    let tenant = match host_class {
        CloudHost::Tenant(tenant) => {
            let Some(cloud) = &state.cloud else {
                return reject(&mut stream, 401, "Unauthorized").await;
            };
            if !cloud.revocations().is_caught_up() {
                return reject_retry_after(&mut stream, 503, "Service Unavailable", 5).await;
            }
            let Some(raw_ticket) = intent_transport::media::extract_media_ticket(&head.path) else {
                return reject(&mut stream, 401, "Unauthorized").await;
            };
            let now = intent_transport::media::now_unix_secs();
            let Ok(payload) = intent_transport::media::verify_media_ticket(
                raw_ticket,
                now,
                Some(&tenant),
                |tid, kid| {
                    state.keyring.derive_hmac_key_for(
                        kid,
                        intent_core::media::MEDIA_TICKET_KEY_DOMAIN,
                        tid,
                    )
                },
            ) else {
                return reject(&mut stream, 401, "Unauthorized").await;
            };
            let intent_transport::media::MediaTicketCred::Cloud { session } = payload.cred else {
                return reject(&mut stream, 401, "Unauthorized").await;
            };
            let identity = CloudIdentity {
                sub: session.user,
                tid: session.tenant,
                sid: session.sid,
                iat: session.iat,
                jti: payload.jti,
            };
            if cloud.is_revoked(&identity) {
                return reject(&mut stream, 401, "Unauthorized").await;
            }
            cloud_identity = Some(identity);
            tenant
        }
        CloudHost::Invalid => return reject(&mut stream, 404, "Not Found").await,
        CloudHost::Misdirected => return reject(&mut stream, 421, "Misdirected Request").await,
        CloudHost::NotCloud => match select_public_tenant_with_bare(
            sni.as_deref(),
            head.host.as_deref(),
            state.config.public_domain.as_deref(),
            &state.config.public_hosts,
            state.config.default_tenant.as_deref(),
        ) {
            Ok(t) => t,
            Err(err) => {
                let (code, reason) = err.http_status();
                return reject(&mut stream, code, reason).await;
            }
        },
    };

    let want = if cloud_identity.is_some() {
        TenantClass::Cloud
    } else {
        TenantClass::SelfHosted
    };
    match state.tenant_class(&tenant).await {
        Ok(Some(class)) if class == want => {}
        Ok(_) => return reject(&mut stream, 404, "Not Found").await,
        Err(err) => {
            tracing::warn!(tenant, %err, "tenant existence check failed for media request");
            return reject_retry_after(&mut stream, 503, "Service Unavailable", 2).await;
        }
    }

    let target = match state.holders.lookup(&tenant).await {
        HolderLookup::Live(target) => target,
        HolderLookup::NoHolder | HolderLookup::IncompatibleProtocol { .. } => {
            return reject_retry_after(&mut stream, 503, "Service Unavailable", 1).await;
        }
        HolderLookup::StoreUnavailable(err) => {
            tracing::warn!(tenant, %err, "holder lookup failed for media request");
            return reject_retry_after(&mut stream, 503, "Service Unavailable", 2).await;
        }
    };

    let (mut upstream, head_bytes, body_prefix, bound_holder) =
        match dial_upstream_media(&state, &target, &tenant, peer_ip, &head, is_head).await {
            UpstreamMediaDial::Connected {
                stream,
                head_bytes,
                body_prefix,
            } => (stream, head_bytes, body_prefix, target),
            UpstreamMediaDial::Misdirected => {
                state.holders.invalidate(&tenant);
                match state.holders.lookup_fresh(&tenant).await {
                    HolderLookup::Live(new_target)
                        if new_target.instance_id != target.instance_id
                            || new_target.internal_addr != target.internal_addr =>
                    {
                        match dial_upstream_media(
                            &state,
                            &new_target,
                            &tenant,
                            peer_ip,
                            &head,
                            is_head,
                        )
                        .await
                        {
                            UpstreamMediaDial::Connected {
                                stream,
                                head_bytes,
                                body_prefix,
                            } => (stream, head_bytes, body_prefix, new_target),
                            UpstreamMediaDial::Misdirected
                            | UpstreamMediaDial::IncompatibleProtocol
                            | UpstreamMediaDial::ConnectFailed => {
                                state.holders.invalidate(&tenant);
                                return reject_retry_after(
                                    &mut stream,
                                    503,
                                    "Service Unavailable",
                                    1,
                                )
                                .await;
                            }
                        }
                    }
                    _ => {
                        return reject_retry_after(&mut stream, 503, "Service Unavailable", 1)
                            .await;
                    }
                }
            }
            UpstreamMediaDial::IncompatibleProtocol | UpstreamMediaDial::ConnectFailed => {
                state.holders.invalidate(&tenant);
                return reject_retry_after(&mut stream, 503, "Service Unavailable", 1).await;
            }
        };

    let (conn_id, mut close_rx) = state.active.register(
        &tenant,
        bound_holder.instance_id.clone(),
        bound_holder.internal_addr.clone(),
        true,
        cloud_identity.clone(),
    );
    let _guard = ActiveConnGuard {
        registry: state.active.clone(),
        tenant: tenant.clone(),
        id: conn_id,
    };

    if let (Some(cloud), Some(identity)) = (&state.cloud, &cloud_identity) {
        if cloud.is_revoked(identity) {
            return reject(&mut stream, 401, "Unauthorized").await;
        }
    }
    if state.draining.load(Ordering::Relaxed) {
        return reject_retry_after(&mut stream, 503, "Service Unavailable", 1).await;
    }

    let rewritten_head = rewrite_response_connection_close(&head_bytes);
    stream.write_all(&rewritten_head).await?;
    if !is_head && !body_prefix.is_empty() {
        stream.write_all(&body_prefix).await?;
    }
    stream.flush().await?;
    if is_head {
        let _ = stream.shutdown().await;
        return Ok(());
    }

    let mut buf = vec![0u8; MEDIA_PROXY_CHUNK_BYTES];
    loop {
        let read_res = tokio::select! {
            biased;
            _ = &mut close_rx => {
                let _ = stream.shutdown().await;
                return Ok(());
            }
            () = wait_shutdown(&mut shutdown_rx) => {
                let _ = stream.shutdown().await;
                return Ok(());
            }
            res = upstream.read(&mut buf) => res,
        };
        match read_res {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let write_res = tokio::select! {
                    biased;
                    _ = &mut close_rx => {
                        let _ = stream.shutdown().await;
                        return Ok(());
                    }
                    () = wait_shutdown(&mut shutdown_rx) => {
                        let _ = stream.shutdown().await;
                        return Ok(());
                    }
                    res = stream.write_all(&buf[..n]) => res,
                };
                if write_res.is_err() {
                    break;
                }
            }
        }
    }
    let _ = stream.flush().await;
    let _ = stream.shutdown().await;
    Ok(())
}

async fn dial_upstream_media(
    state: &RouterState,
    target: &HolderTarget,
    tenant: &str,
    peer_ip: IpAddr,
    head: &ParsedUpgradeHead,
    is_head: bool,
) -> UpstreamMediaDial {
    let dial_fut = async {
        if matches!(state.internal, InternalConnector::Insecure)
            && !is_loopback_target(&target.internal_addr)
        {
            return UpstreamMediaDial::ConnectFailed;
        }
        let Ok(tcp) = TcpStream::connect(&target.internal_addr).await else {
            return UpstreamMediaDial::ConnectFailed;
        };
        let _ = tcp.set_nodelay(true);
        let mut upstream: Pin<BoxedStream> = match &state.internal {
            InternalConnector::Mtls {
                connector,
                server_name,
            } => {
                let host = server_name
                    .as_deref()
                    .unwrap_or_else(|| strip_host_port(&target.internal_addr));
                let Ok(sni) = parse_server_name(host) else {
                    return UpstreamMediaDial::ConnectFailed;
                };
                match connector.connect(sni, tcp).await {
                    Ok(tls) => Pin::new(Box::new(tls)),
                    Err(_) => return UpstreamMediaDial::ConnectFailed,
                }
            }
            InternalConnector::Insecure => Pin::new(Box::new(tcp)),
        };

        let method = if is_head { "HEAD" } else { "GET" };
        let host = head
            .host
            .as_deref()
            .unwrap_or(target.internal_addr.as_str());
        let mut req = format!(
            "{method} {} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n{HEADER_INTENT_TENANT}: {tenant}\r\n{HEADER_FORWARDED_FOR}: {peer_ip}\r\n{HEADER_ROUTER_PROTOCOL}: {}\r\n",
            head.path,
            state.holders.expected_protocol(),
        );
        if let Some(range) = &head.range {
            req.push_str("Range: ");
            req.push_str(range);
            req.push_str("\r\n");
        }
        if let Some(if_range) = &head.if_range {
            req.push_str("If-Range: ");
            req.push_str(if_range);
            req.push_str("\r\n");
        }
        if let Some(if_none_match) = &head.if_none_match {
            req.push_str("If-None-Match: ");
            req.push_str(if_none_match);
            req.push_str("\r\n");
        }
        if let Some(origin) = &head.origin {
            req.push_str("Origin: ");
            req.push_str(origin);
            req.push_str("\r\n");
        }
        req.push_str("\r\n");

        if upstream.write_all(req.as_bytes()).await.is_err() || upstream.flush().await.is_err() {
            return UpstreamMediaDial::ConnectFailed;
        }

        let mut buf = Vec::with_capacity(4096);
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            match upstream.read(&mut tmp).await {
                Ok(0) | Err(_) => return UpstreamMediaDial::ConnectFailed,
                Ok(n) => {
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                    if buf.len() > MAX_UPSTREAM_RESPONSE_HEAD_BYTES {
                        return UpstreamMediaDial::ConnectFailed;
                    }
                }
            }
        };
        let body_prefix = buf.split_off(header_end);
        let head_bytes = buf;
        let status = parse_http_status_code(&head_bytes);
        match status {
            Some(421) => UpstreamMediaDial::Misdirected,
            Some(426) => UpstreamMediaDial::IncompatibleProtocol,
            Some(_) => UpstreamMediaDial::Connected {
                stream: upstream,
                head_bytes,
                body_prefix,
            },
            None => UpstreamMediaDial::ConnectFailed,
        }
    };

    tokio::time::timeout(UPSTREAM_DIAL_TIMEOUT, dial_fut)
        .await
        .unwrap_or(UpstreamMediaDial::ConnectFailed)
}

fn parse_http_status_code(head: &[u8]) -> Option<u16> {
    let first_line_end = head.windows(2).position(|w| w == b"\r\n")?;
    let line = std::str::from_utf8(&head[..first_line_end]).ok()?;
    let mut parts = line.split_whitespace();
    let version = parts.next()?;
    if !version.starts_with("HTTP/1.") {
        return None;
    }
    parts.next()?.parse::<u16>().ok()
}

fn rewrite_response_connection_close(head: &[u8]) -> Vec<u8> {
    let Ok(text) = std::str::from_utf8(head) else {
        return head.to_vec();
    };
    let mut lines = text.split("\r\n");
    let Some(status_line) = lines.next() else {
        return head.to_vec();
    };
    let mut out = String::with_capacity(head.len() + 24);
    out.push_str(status_line);
    out.push_str("\r\n");
    for line in lines {
        if line.is_empty() {
            break;
        }
        if line
            .split_once(':')
            .is_some_and(|(name, _)| name.trim().eq_ignore_ascii_case("connection"))
        {
            continue;
        }
        out.push_str(line);
        out.push_str("\r\n");
    }
    out.push_str("Connection: close\r\n\r\n");
    out.into_bytes()
}

async fn write_health<W: AsyncWrite + Unpin>(
    stream: &mut W,
    state: &RouterState,
) -> std::io::Result<()> {
    let db_ok = state.db_healthy().await;
    let (active_tenants, active_connections) = state.active.counts();
    let body = serde_json::json!({
        "status": "ok",
        "db": if db_ok { "ok" } else { "degraded" },
        "nats": state.nats_health().as_str(),
        "activeTenants": active_tenants,
        "activeConnections": active_connections,
    })
    .to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

async fn write_ready<W: AsyncWrite + Unpin>(
    stream: &mut W,
    state: &RouterState,
) -> std::io::Result<()> {
    // Phase 1 (R0 Q4): NATS loss NEVER fails /ready. Router shutdown,
    // Postgres unavailability, and (with cloud hosts) a start that has not
    // yet loaded the account API's keys and read its revocations (A0 §11,
    // router restart) return 503. After the first good read the router
    // fails open on the account API (A0 §13 Q9) and stays ready.
    let cloud_pending = state.cloud.as_ref().and_then(|cloud| {
        if !cloud.has_keys() {
            Some("{\"status\":\"degraded\",\"cloud\":\"keys\"}")
        } else if !cloud.revocations().is_caught_up() {
            Some("{\"status\":\"degraded\",\"cloud\":\"revocations\"}")
        } else {
            None
        }
    });
    let (status, body) = if state.draining.load(Ordering::Relaxed) {
        ("503 Service Unavailable", "{\"status\":\"draining\"}")
    } else if let Some(body) = cloud_pending {
        ("503 Service Unavailable", body)
    } else if state.db_healthy().await {
        ("200 OK", "{\"status\":\"ready\"}")
    } else {
        (
            "503 Service Unavailable",
            "{\"status\":\"degraded\",\"db\":\"unavailable\"}",
        )
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

/// Replays already-read HTTP upgrade head bytes before delegating reads/writes
/// to the underlying stream so `tokio-tungstenite` can complete the server
/// WebSocket handshake cleanly.
struct PrependStream<S> {
    prefix: Vec<u8>,
    pos: usize,
    inner: S,
}

impl<S> PrependStream<S> {
    const fn new(prefix: Vec<u8>, inner: S) -> Self {
        Self {
            prefix,
            pos: 0,
            inner,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for PrependStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.pos < self.prefix.len() {
            let remaining = &self.prefix[self.pos..];
            let n = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..n]);
            self.pos += n;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for PrependStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
