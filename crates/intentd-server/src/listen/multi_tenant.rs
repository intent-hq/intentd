//! Shared multi-tenant client listener for `intentd-server` (R2).
//!
//! One public listener (WSS or `--insecure` plain WS) and one optional internal
//! router-to-server mTLS listener serve every tenant mounted in this process:
//!
//! - **Public listener (`HopKind::Public`):** selects the tenant from TLS SNI
//!   and HTTP `Host` (`<tenant>.<domain>`, mismatch → `421 Misdirected Request`,
//!   invalid/unknown → `404 Not Found`, bare IP / `localhost` / bare domain →
//!   `default_tenant` when configured). **Never** trusts `X-Intent-Tenant`,
//!   `X-Forwarded-For`, or `X-Intent-Router-Protocol`: any public connection
//!   carrying those headers has them ignored.
//! - **Internal router mTLS listener (`HopKind::RouterMtls`):** requires a
//!   valid client certificate signed by the configured cluster CA, requires
//!   `X-Intent-Router-Protocol: 1` (mismatch/missing → `426 Upgrade Required`),
//!   selects the tenant from `X-Intent-Tenant`, and adopts `X-Forwarded-For`
//!   as the effective client IP.
//! - **Not-served refusal:** any valid tenant name not currently mounted in
//!   this process receives `421 Misdirected Request`, which `intentd-router`
//!   acts on by invalidating its cached route and re-looking up the holder.
//! - **Per-tenant isolation:** each mounted tenant owns its own headless
//!   [`WsApiServer`] (its own `AsyncTokenStore`, `Services`, `EventBus`,
//!   `GuestRegistry` + `StoreGuestSeats`, `/invite` `RedeemThrottle` and
//!   permits, `RpcLimiter`, `ConnectionHook`, and `ServerPairingInfo`).
//! - **Local UDS socket:** when [`crate::DEFAULT_TENANT`] is mounted, the
//!   configured local Unix domain socket serves it identically to the
//!   single-tenant setup.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use crate::forward::{
    forwarding_from_env, handle_internal_forward_ws, tunnel::handle_internal_tunnel_ws,
    ForwardTargetLookup, MountedForwardTarget, PeerLinkDrain, FORWARDING_ENV,
    INTERNAL_FORWARD_PATH, INTERNAL_TUNNEL_PATH,
};
use intent_app::tenant::ClientConnections;
use intent_core::tenant_fence::TenantFence;
use intent_core::{BoxFuture, WorkspaceApi};
use intent_services::{EventBus, Services};
use intent_transport::accept_backoff::{sleep_unless_shutdown, AcceptBackoff, AcceptFailure};
use intent_transport::http_head::{
    effective_client_ip, parse_upgrade_head, read_request_head, reject,
    select_public_tenant_with_bare, ParsedUpgradeHead,
};
use intent_transport::lifecycle::{bind_all, bind_listener, SKIPPED_ADDRESS_RETRY};
use intent_transport::{
    build_mtls_server_tls_config_with_peer_ca, build_server_tls_config,
    classify_internal_peer_cert, load_or_generate_cert, parse_bind, AsyncTokenStore,
    ConnectionHook, HostEnvironment, InternalPeerRole, OriginPolicy, PairingSnapshot,
    PrimaryReverseRegistry, ReplicaForwarder, RpcLimiter, SecretTokenStore, ServerPairingInfo,
    SystemControl, TlsCertificate, WsApiServer, WsOptions, PEER_PROTOCOL_VERSION,
    ROUTER_PROTOCOL_VERSION,
};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;

use super::health::{self, ProbeResponse, ServerProbeSource, HEALTH_LISTEN_ENV};
use super::{
    attach_tenant_surfaces, parse_public_hosts, sample_usage, tenant_guest_limits, AbortOnDrop,
    ListenConfig, StatusControl, StoreGuestSeats, TenantConnections, UsageSample, GUEST_SEAT_TTL,
    INSECURE_ENV, PUBLIC_HOSTS_ENV,
};
use crate::metrics::{ServerMetrics, ServerMetricsSnapshot};
use crate::DEFAULT_TENANT;

/// Public router domain (`<tenant>.<domain>`); unset in standalone/dev mode.
pub const PUBLIC_DOMAIN_ENV: &str = "INTENTD_SERVER_PUBLIC_DOMAIN";

/// Public router port advertised in pairing info and invite links; defaults to
/// the listener's bound WSS port when unset.
pub const PUBLIC_PORT_ENV: &str = "INTENTD_SERVER_PUBLIC_PORT";

/// Default tenant selected on bare IP / `localhost` / bare domain requests to
/// the public listener. Defaults to [`DEFAULT_TENANT`] when `INTENTD_SERVER_TENANTS`
/// is unset.
pub const DEFAULT_TENANT_ENV: &str = "INTENTD_SERVER_DEFAULT_TENANT";

/// Comma-separated bind addresses for the internal router-to-server mTLS
/// listener; `127.0.0.1` when unset (if internal mTLS is enabled).
pub const INTERNAL_BIND_ENV: &str = "INTENTD_SERVER_INTERNAL_BIND";

/// Port for the internal router-to-server mTLS listener (`0` for any free port).
pub const INTERNAL_PORT_ENV: &str = "INTENTD_SERVER_INTERNAL_PORT";

/// Path to the PEM server certificate for the internal mTLS listener.
pub const INTERNAL_CERT_ENV: &str = "INTENTD_SERVER_INTERNAL_CERT";

/// Path to the PEM server private key for the internal mTLS listener.
pub const INTERNAL_KEY_ENV: &str = "INTENTD_SERVER_INTERNAL_KEY";

/// Path to the PEM cluster CA certificate used to verify `intentd-router`
/// client certificates (and `intentd-server` peer certificates when
/// [`INTERNAL_PEER_CA_ENV`] is unset) on the internal mTLS listener.
pub const INTERNAL_CA_ENV: &str = "INTENTD_SERVER_INTERNAL_CA";

/// Optional path to a dedicated PEM CA certificate used to verify
/// `intentd-server` peer certificates (`urn:intent:peer:server`) on the
/// internal mTLS listener, cryptographically separating them from routers.
pub const INTERNAL_PEER_CA_ENV: &str = "INTENTD_SERVER_PEER_CA";

/// Configuration for the internal router-to-server and peer-to-peer mTLS listener.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalMtlsConfig {
    pub bind_addresses: Vec<IpAddr>,
    pub port: u16,
    pub server_cert_pem: String,
    pub server_key_pem: String,
    pub client_ca_pem: String,
    /// Optional dedicated CA for `urn:intent:peer:server` peers (`INTENTD_SERVER_PEER_CA`).
    pub peer_ca_pem: Option<String>,
}

/// Public router addressing and tenant-selection configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PublicRouterConfig {
    /// Public router domain (e.g. `"intent.example.com"`): tenant hostnames
    /// are `<tenant>.<domain>`, and `<domain>` / `*.<domain>` are added to
    /// [`OriginPolicy`].
    pub domain: Option<String>,
    /// Public router port advertised in pairing info and invite links; falls
    /// back to the listener's bound WSS port when `None`.
    pub port: Option<u16>,
    /// Extra public host names (from [`PUBLIC_HOSTS_ENV`]).
    pub public_hosts: Vec<String>,
    /// Optional default tenant selected on bare IP / `localhost` / bare
    /// configured domain requests on the public listener.
    pub default_tenant: Option<String>,
}

impl PublicRouterConfig {
    /// Build an [`OriginPolicy`] scoped to `tenant`: permits `<tenant>.<domain>`
    /// (and the bare `<domain>` apex, plus any explicit `public_hosts`), never
    /// another tenant's subdomain.
    #[must_use]
    pub fn origin_policy_for_tenant(&self, tenant: &str) -> OriginPolicy {
        let mut allowed_hosts = self.public_hosts.clone();
        if let Some(domain) = &self.domain {
            allowed_hosts.push(format!("{tenant}.{domain}"));
            allowed_hosts.push(domain.clone());
        }
        OriginPolicy {
            allowed_domains: Vec::new(),
            allowed_hosts,
        }
    }

    /// Pairing and invite hosts for `tenant`: `<tenant>.<domain>` when a
    /// public router domain is configured, otherwise `public_hosts`.
    #[must_use]
    pub fn hosts_for_tenant(&self, tenant: &str) -> Vec<String> {
        if let Some(domain) = &self.domain {
            vec![format!("{tenant}.{domain}")]
        } else {
            self.public_hosts.clone()
        }
    }
}

/// Full configuration for [`MultiTenantListener`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiTenantListenConfig {
    pub listen: ListenConfig,
    pub router: PublicRouterConfig,
    pub internal: Option<InternalMtlsConfig>,
    /// Whether `/internal/forward` is mounted (`INTENTD_SERVER_FORWARDING=1`).
    /// Off by default (`false`): when off, every hop kind gets `404` on `/internal/*`.
    pub forwarding_enabled: bool,
    /// Optional pod-local plain-HTTP probe & Prometheus metrics listener
    /// (`INTENTD_SERVER_HEALTH_LISTEN=<ip:port>`). When set, serves `/health`,
    /// `/healthz`, `/ready`, `/readyz`, and `/metrics` on this dedicated port
    /// and disables probe paths on the WSS port.
    pub health_listen: Option<SocketAddr>,
}

impl MultiTenantListenConfig {
    /// Parse the multi-tenant listener configuration from the environment.
    ///
    /// `default_tenant_if_unset` supplies the fallback default tenant when
    /// [`DEFAULT_TENANT_ENV`] is unset (the binary passes `Some("default")`
    /// when `INTENTD_SERVER_TENANTS` is unset, and `None` otherwise).
    ///
    /// # Errors
    /// When any environment variable is invalid or internal mTLS config is
    /// incomplete.
    pub fn from_env(
        var: impl Fn(&str) -> Option<String>,
        data_dir: &Path,
        default_tenant_if_unset: Option<String>,
    ) -> Result<Self, String> {
        let set = |name: &str| var(name).filter(|v| !v.trim().is_empty());
        let listen = ListenConfig::from_env(&var, data_dir)?;
        let domain = match set(PUBLIC_DOMAIN_ENV) {
            Some(raw) => {
                let cleaned = raw.trim().trim_matches('.').to_ascii_lowercase();
                let valid = !cleaned.is_empty()
                    && cleaned
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.'));
                if !valid {
                    return Err(format!("{PUBLIC_DOMAIN_ENV}: {raw:?} is not a domain name"));
                }
                Some(cleaned)
            }
            None => None,
        };
        let port = match set(PUBLIC_PORT_ENV) {
            Some(raw) => Some(
                raw.trim()
                    .parse()
                    .map_err(|_| format!("{PUBLIC_PORT_ENV}: {raw:?} is not a port"))?,
            ),
            None => None,
        };
        let public_hosts = match set(PUBLIC_HOSTS_ENV) {
            Some(raw) => parse_public_hosts(&raw)?,
            None => Vec::new(),
        };
        let default_tenant = match set(DEFAULT_TENANT_ENV) {
            Some(raw) => Some(raw.trim().to_owned()),
            None => default_tenant_if_unset,
        };

        let internal_vars = [
            set(INTERNAL_PORT_ENV),
            set(INTERNAL_CERT_ENV),
            set(INTERNAL_KEY_ENV),
            set(INTERNAL_CA_ENV),
            set(INTERNAL_PEER_CA_ENV),
        ];
        let internal = if internal_vars.iter().any(Option::is_some) {
            let port_raw = internal_vars[0].as_deref().ok_or_else(|| {
                format!("{INTERNAL_PORT_ENV} is required when internal mTLS is configured")
            })?;
            let internal_port: u16 = port_raw
                .trim()
                .parse()
                .map_err(|_| format!("{INTERNAL_PORT_ENV}: {port_raw:?} is not a port"))?;
            let cert_path = internal_vars[1].as_deref().ok_or_else(|| {
                format!("{INTERNAL_CERT_ENV} is required when internal mTLS is configured")
            })?;
            let key_path = internal_vars[2].as_deref().ok_or_else(|| {
                format!("{INTERNAL_KEY_ENV} is required when internal mTLS is configured")
            })?;
            let ca_path = internal_vars[3].as_deref().ok_or_else(|| {
                format!("{INTERNAL_CA_ENV} is required when internal mTLS is configured")
            })?;
            let bind_addresses = match set(INTERNAL_BIND_ENV) {
                Some(raw) => parse_bind(&raw, INTERNAL_BIND_ENV)?,
                None => vec![IpAddr::from([127, 0, 0, 1])],
            };
            let server_cert_pem = std::fs::read_to_string(cert_path.trim())
                .map_err(|e| format!("{INTERNAL_CERT_ENV} ({cert_path}): {e}"))?;
            let server_key_pem = std::fs::read_to_string(key_path.trim())
                .map_err(|e| format!("{INTERNAL_KEY_ENV} ({key_path}): {e}"))?;
            let client_ca_pem = std::fs::read_to_string(ca_path.trim())
                .map_err(|e| format!("{INTERNAL_CA_ENV} ({ca_path}): {e}"))?;
            let peer_ca_pem = match set(INTERNAL_PEER_CA_ENV) {
                Some(path) => Some(
                    std::fs::read_to_string(path.trim())
                        .map_err(|e| format!("{INTERNAL_PEER_CA_ENV} ({path}): {e}"))?,
                ),
                None => None,
            };
            Some(InternalMtlsConfig {
                bind_addresses,
                port: internal_port,
                server_cert_pem,
                server_key_pem,
                client_ca_pem,
                peer_ca_pem,
            })
        } else {
            None
        };
        let forwarding_enabled = forwarding_from_env(var(FORWARDING_ENV).as_deref())?;
        let health_listen = health::parse_health_listen(var(HEALTH_LISTEN_ENV).as_deref())?;

        Ok(Self {
            listen,
            router: PublicRouterConfig {
                domain,
                port,
                public_hosts,
                default_tenant,
            },
            internal,
            forwarding_enabled,
            health_listen,
        })
    }
}

/// Parameters for mounting one tenant onto a [`MultiTenantListener`].
pub struct TenantMount<'a> {
    pub tenant: &'a str,
    pub services: &'a Services,
    pub bus: &'a EventBus,
    pub reverse: Arc<PrimaryReverseRegistry>,
    pub connections: &'a ClientConnections,
    /// Optional per-tenant router certificate fingerprint advertised in pairing
    /// info and invite links. Falls back to this listener's certificate
    /// fingerprint when `None`.
    pub router_fingerprint: Option<String>,
}

/// Which listener / peer class accepted a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HopKind {
    /// Direct public client connection: never trusts forwarded headers;
    /// refuses `/internal/*` with `404 Not Found`.
    Public,
    /// Authenticated router-to-server mTLS hop (`urn:intent:peer:router`):
    /// trusts `X-Intent-Tenant`, `X-Forwarded-For`, checks
    /// `X-Intent-Router-Protocol`, and refuses `/internal/*` (`404` when
    /// forwarding is off, `403` when on).
    RouterMtls,
    /// Authenticated server-to-server mTLS hop (`urn:intent:peer:server`):
    /// serves `/internal/forward` when `INTENTD_SERVER_FORWARDING=1` (checks
    /// `X-Intent-Peer-Protocol` and `X-Intent-Peer-Instance`); returns `404`
    /// on `/internal/*` when off, and `403` on non-`/internal/*` paths.
    ServerPeerMtls,
}

impl HopKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::RouterMtls => "router-mtls",
            Self::ServerPeerMtls => "server-peer-mtls",
        }
    }
}

/// Async predicate validating that `X-Intent-Peer-Instance` names a live
/// `server_process` row (injected by `intentd-server` when Postgres is active).
pub type PeerInstanceValidator = Arc<dyn Fn(String) -> BoxFuture<'static, bool> + Send + Sync>;

/// Per-tenant pairing provider wired to public router addressing.
struct TenantPairing {
    tls_dir: PathBuf,
    tokens: AsyncTokenStore,
    host: HostEnvironment,
    ws: Arc<OnceLock<std::sync::Weak<WsApiServer>>>,
    public_port: Option<u16>,
    public_hosts: Vec<String>,
    fingerprint_override: Option<String>,
}

impl ServerPairingInfo for TenantPairing {
    fn pairing_snapshot(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = PairingSnapshot> + Send + '_>> {
        Box::pin(async move {
            let (bound_port, bind_addresses) =
                match self.ws.get().and_then(std::sync::Weak::upgrade) {
                    Some(ws) => (ws.bound_port().await, Some(ws.bound_addresses())),
                    None => (None, None),
                };
            PairingSnapshot {
                port: self.public_port.or(bound_port),
                bind_addresses,
                tc_address: None,
            }
        })
    }

    fn host_environment(&self) -> HostEnvironment {
        self.host.clone()
    }

    fn data_dir(&self) -> &Path {
        &self.tls_dir
    }

    fn token_store(&self) -> &AsyncTokenStore {
        &self.tokens
    }

    fn invite_hosts(&self) -> Vec<String> {
        self.public_hosts.clone()
    }

    fn pairing_hosts_override(&self) -> Option<Vec<String>> {
        (!self.public_hosts.is_empty()).then(|| self.public_hosts.clone())
    }

    fn cert_fingerprint_override(&self) -> Option<String> {
        self.fingerprint_override.clone()
    }

    fn daemon_mode(&self) -> intent_core::settings_file::DaemonMode {
        intent_core::settings_file::DaemonMode::Orchestrator
    }
}

/// State held for one mounted tenant inside [`MultiTenantListener`].
struct MountedTenant {
    ws: Arc<WsApiServer>,
    fence: Option<TenantFence>,
    is_replica: bool,
    connections: ClientConnections,
    reverse: Arc<PrimaryReverseRegistry>,
    guest_seats: Option<Arc<StoreGuestSeats>>,
    _guest_limits_follower: Option<AbortOnDrop>,
    stopped: Arc<tokio::sync::watch::Sender<bool>>,
}

impl MountedTenant {
    async fn stop(self) {
        self.stopped.send_replace(true);
        self.ws.stop().await;
        drop(self.ws);
        if let Some(seats) = self.guest_seats {
            seats.stop().await;
        }
        if let Err(error) = self.reverse.shutdown_publisher().await {
            tracing::warn!(%error, "the tenant's client-event publisher did not stop cleanly");
        }
    }
}

/// Local UDS socket running for [`DEFAULT_TENANT`] while mounted.
struct LocalSocket {
    stop_tx: oneshot::Sender<()>,
    task: JoinHandle<std::io::Result<()>>,
}

impl LocalSocket {
    async fn stop(self) {
        let _ = self.stop_tx.send(());
        let _ = self.task.await;
    }
}

/// Shared state read by accept loops on every inbound connection.
struct SharedRouterState {
    router: PublicRouterConfig,
    forwarding_enabled: bool,
    /// When `true`, probes and `/metrics` are served exclusively on the
    /// dedicated plain-HTTP health listener (`INTENTD_SERVER_HEALTH_LISTEN`)
    /// and never on the public WSS port.
    dedicated_health_listener: bool,
    /// Currently bound public listener addresses (never includes internal mTLS
    /// addresses); updated when a skipped public address recovers.
    public_bound_addresses: Mutex<Vec<IpAddr>>,
    tenants: RwLock<HashMap<String, MountedTenant>>,
    last_client_ip: Mutex<Option<IpAddr>>,
    peer_instance_validator: RwLock<Option<PeerInstanceValidator>>,
    /// NATS-aware readiness (`None` when the process runs without NATS).
    nats_readiness: RwLock<Option<crate::nats_ready::NatsReadiness>>,
    /// Drains the `/internal/forward` links this process serves before it
    /// exits ([`crate::forward::drain`]).
    peer_drain: PeerLinkDrain,
    /// `GET /ready` succeeds with no tenant mounted (a dynamic server, which
    /// takes clients for whatever it claims next).
    ready_without_tenants: std::sync::atomic::AtomicBool,
    /// Set on graceful shutdown (SIGTERM/SIGINT) so `/ready` and `/readyz`
    /// immediately return `503 {"status":"draining"}` while `/health` and
    /// `/healthz` stay `200` until the process exits.
    draining: std::sync::atomic::AtomicBool,
    /// Lock-free Prometheus counters served on `GET /metrics`.
    metrics: ServerMetrics,
}

impl ForwardTargetLookup for SharedRouterState {
    fn lookup_forward_target(&self, tenant_id: &str) -> Option<MountedForwardTarget> {
        let map = self
            .tenants
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.get(tenant_id).map(|slot| MountedForwardTarget {
            ws: slot.ws.clone(),
            fence: slot.fence.clone(),
            connections: Some(slot.connections.clone()),
        })
    }

    fn peer_link_drain(&self) -> Option<PeerLinkDrain> {
        Some(self.peer_drain.clone())
    }
}

impl SharedRouterState {
    fn public_bound_addresses(&self) -> Vec<IpAddr> {
        self.public_bound_addresses
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn record_recovered_public_address(&self, addr: IpAddr) {
        // Publish to `public_bound_addresses` before acquiring `tenants.read()`,
        // and `register_tenant` reconciles `public_bound_addresses` while
        // holding `tenants.write()`. Every concurrent mount either sees `addr`
        // during registration or is visited here after its write lock drops.
        {
            let mut bound = self
                .public_bound_addresses
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !bound.contains(&addr) {
                bound.push(addr);
            }
        }
        let map = self
            .tenants
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for slot in map.values() {
            slot.ws.add_bound_address(addr);
        }
    }

    fn register_tenant(&self, tenant: String, slot: MountedTenant) -> Option<MountedTenant> {
        let mut map = self
            .tenants
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for addr in self.public_bound_addresses() {
            slot.ws.add_bound_address(addr);
        }
        let prev = map.insert(tenant, slot);
        self.metrics.record_tenant_mount();
        if prev.is_some() {
            self.metrics.record_tenant_unmount();
        }
        prev
    }

    fn tenant_role_counts(&self) -> (usize, usize, usize, usize) {
        let map = self
            .tenants
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut owners = 0;
        let mut replicas = 0;
        let mut clients = 0;
        let mut guests = 0;
        for slot in map.values() {
            if slot.is_replica {
                replicas += 1;
            } else {
                owners += 1;
            }
            clients += slot.ws.client_count();
            guests += slot.ws.guest_connections();
        }
        (owners, replicas, clients, guests)
    }

    fn health_counts(&self) -> (usize, usize, usize) {
        let (owners, replicas, clients, guests) = self.tenant_role_counts();
        (owners + replicas, clients, guests)
    }

    fn evaluate_health(&self) -> ProbeResponse {
        let (_, clients, guests) = self.health_counts();
        let nats = self
            .nats_readiness()
            .map_or("not_used", |r| r.state().as_str());
        let body = format!(
            "{{\"status\":\"ok\",\"clients\":{clients},\"guestConnections\":{guests},\"nats\":\"{nats}\"}}"
        );
        ProbeResponse {
            status: hyper::StatusCode::OK,
            body,
        }
    }

    async fn evaluate_ready_parts(
        &self,
    ) -> (bool, &'static str, String, usize, Option<&'static str>) {
        let draining = self.draining.load(std::sync::atomic::Ordering::Acquire);
        let (tenants, _, _) = self.health_counts();
        let tenants = if self
            .ready_without_tenants
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            tenants.max(1)
        } else {
            tenants
        };
        // A process holding a tenant lease is never made unready for NATS: it
        // serves its own tenants' events without NATS, and taking the holder out
        // of rotation would blackhole them (today's holder-sticky routing sends
        // every client there). Skip the async NATS probe when already draining.
        let nats_unready = if draining || self.holds_tenant_lease() {
            false
        } else {
            match self.nats_readiness() {
                Some(readiness) => readiness.unready().await,
                None => false,
            }
        };
        let obj_health = crate::object_storage::ready_object_storage_health();
        #[cfg(feature = "postgres")]
        let migrating = crate::startup_migration::migrating_tenants_count();
        #[cfg(not(feature = "postgres"))]
        let migrating = 0;
        let (status, body) = ready_response(draining, tenants, migrating, nats_unready, obj_health);
        let is_ready = status == "200 OK";
        (is_ready, status, body, migrating, obj_health)
    }

    async fn evaluate_ready(&self) -> ProbeResponse {
        let (is_ready, _, body, _, _) = self.evaluate_ready_parts().await;
        ProbeResponse {
            status: if is_ready {
                hyper::StatusCode::OK
            } else {
                hyper::StatusCode::SERVICE_UNAVAILABLE
            },
            body,
        }
    }

    async fn build_metrics_snapshot(&self) -> ServerMetricsSnapshot {
        let (tenants_owner, tenants_replica, clients_connected, guest_connections) =
            self.tenant_role_counts();
        let (ready, _, _, tenants_migrating, object_storage_health) =
            self.evaluate_ready_parts().await;
        let nats_state = self
            .nats_readiness()
            .map_or("not_used", |r| r.state().as_str());
        let tokio_alive_tasks = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        ServerMetricsSnapshot {
            tenants_owner,
            tenants_replica,
            clients_connected,
            guest_connections,
            tenants_migrating,
            ready,
            nats_state,
            object_storage_health,
            tokio_alive_tasks,
        }
    }

    /// Whether a mounted tenant is owned by this process (mounted with its
    /// lease's fence) and its fence has not fired: this process holds that
    /// tenant's lease.
    fn holds_tenant_lease(&self) -> bool {
        self.tenants
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .any(|t| t.fence.as_ref().is_some_and(|f| !f.is_fenced()))
    }

    fn nats_readiness(&self) -> Option<crate::nats_ready::NatsReadiness> {
        self.nats_readiness
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn lookup_ws(&self, tenant: &str) -> Option<Arc<WsApiServer>> {
        let map = self
            .tenants
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.get(tenant).map(|slot| slot.ws.clone())
    }
}

impl ServerProbeSource for SharedRouterState {
    fn health_probe(&self) -> ProbeResponse {
        self.evaluate_health()
    }

    fn ready_probe(&self) -> BoxFuture<'_, ProbeResponse> {
        Box::pin(self.evaluate_ready())
    }

    fn metrics_snapshot(&self) -> BoxFuture<'_, ServerMetricsSnapshot> {
        Box::pin(self.build_metrics_snapshot())
    }

    fn metrics(&self) -> &ServerMetrics {
        &self.metrics
    }
}

/// Dynamic listener handles shared with skipped-address retry tasks.
#[derive(Default)]
struct ListenerHandles {
    stopping: bool,
    shutdown_txs: Vec<oneshot::Sender<()>>,
    accept_tasks: Vec<JoinHandle<()>>,
    retry_tasks: Vec<JoinHandle<()>>,
}

/// One shared listener serving every tenant of this `intentd-server` process.
pub struct MultiTenantListener {
    config: MultiTenantListenConfig,
    host: HostEnvironment,
    tls: Option<TlsCertificate>,
    ws_port: u16,
    internal_port: Option<u16>,
    health_addr: Option<SocketAddr>,
    shared: Arc<SharedRouterState>,
    handles: Arc<tokio::sync::Mutex<ListenerHandles>>,
    local_socket: tokio::sync::Mutex<Option<LocalSocket>>,
}

impl MultiTenantListener {
    /// Bind the public listener (and optional internal mTLS listener) and start
    /// accepting connections. Mount tenants with [`Self::mount_tenant`].
    ///
    /// # Errors
    /// When TLS setup or socket binding fails.
    pub async fn start(config: MultiTenantListenConfig) -> Result<Self, String> {
        let host = tokio::task::spawn_blocking(intent_transport::detect_host_environment)
            .await
            .map_err(|e| format!("host environment: {e}"))?;

        let (tls, public_acceptor) = if config.listen.insecure {
            tracing::warn!(
                bind = ?config.listen.bind_addresses,
                port = config.listen.ws_port,
                "{INSECURE_ENV}: TLS and bearer-token auth are off, plain ws:// — local development only"
            );
            (None, None)
        } else {
            let cert = load_or_generate_cert(&config.listen.tls_dir).map_err(|e| {
                format!(
                    "TLS certificate in {}: {e}",
                    config.listen.tls_dir.display()
                )
            })?;
            let tls_cfg =
                build_server_tls_config(&cert).map_err(|e| format!("WSS TLS config: {e}"))?;
            (Some(cert), Some(TlsAcceptor::from(tls_cfg)))
        };

        let ((public_listeners, public_skipped), ws_port) =
            bind_all(&config.listen.bind_addresses, config.listen.ws_port)
                .await
                .map_err(|e| format!("WSS listener on port {}: {e}", config.listen.ws_port))?;
        let bound_addresses: Vec<IpAddr> = config
            .listen
            .bind_addresses
            .iter()
            .copied()
            .filter(|addr| !public_skipped.contains(addr))
            .collect();

        let internal_bound = match &config.internal {
            Some(mtls) => {
                let mtls_cfg = build_mtls_server_tls_config_with_peer_ca(
                    &mtls.server_cert_pem,
                    &mtls.server_key_pem,
                    &mtls.client_ca_pem,
                    mtls.peer_ca_pem.as_deref(),
                )
                .map_err(|e| format!("internal mTLS config: {e}"))?;
                let ((listeners, skipped), port) = bind_all(&mtls.bind_addresses, mtls.port)
                    .await
                    .map_err(|e| format!("internal mTLS listener on port {}: {e}", mtls.port))?;
                Some((listeners, skipped, port, TlsAcceptor::from(mtls_cfg)))
            }
            None => None,
        };

        let health_bound = match config.health_listen {
            Some(addr) => {
                let listener = TcpListener::bind(addr)
                    .await
                    .map_err(|e| format!("health listener on {addr}: {e}"))?;
                let bound = listener
                    .local_addr()
                    .map_err(|e| format!("health listener local_addr on {addr}: {e}"))?;
                Some((listener, bound))
            }
            None => None,
        };

        let shared = Arc::new(SharedRouterState {
            router: config.router.clone(),
            forwarding_enabled: config.forwarding_enabled,
            dedicated_health_listener: health_bound.is_some(),
            public_bound_addresses: Mutex::new(bound_addresses),
            tenants: RwLock::new(HashMap::new()),
            last_client_ip: Mutex::new(None),
            peer_instance_validator: RwLock::new(None),
            nats_readiness: RwLock::new(None),
            peer_drain: PeerLinkDrain::default(),
            ready_without_tenants: std::sync::atomic::AtomicBool::new(false),
            draining: std::sync::atomic::AtomicBool::new(false),
            metrics: ServerMetrics::new(),
        });

        let handles = Arc::new(tokio::sync::Mutex::new(ListenerHandles::default()));
        {
            let mut h = handles.lock().await;
            for listener in public_listeners {
                let (tx, rx) = oneshot::channel();
                h.shutdown_txs.push(tx);
                h.accept_tasks.push(tokio::spawn(accept_loop(
                    listener,
                    public_acceptor.clone(),
                    HopKind::Public,
                    shared.clone(),
                    rx,
                )));
            }
            for addr in public_skipped {
                h.retry_tasks.push(tokio::spawn(retry_skipped_bind(
                    addr,
                    ws_port,
                    public_acceptor.clone(),
                    HopKind::Public,
                    shared.clone(),
                    handles.clone(),
                )));
            }
        }

        let internal_port = if let Some((listeners, skipped, port, acceptor)) = internal_bound {
            let mut h = handles.lock().await;
            for listener in listeners {
                let (tx, rx) = oneshot::channel();
                h.shutdown_txs.push(tx);
                h.accept_tasks.push(tokio::spawn(accept_loop(
                    listener,
                    Some(acceptor.clone()),
                    HopKind::RouterMtls,
                    shared.clone(),
                    rx,
                )));
            }
            for addr in skipped {
                h.retry_tasks.push(tokio::spawn(retry_skipped_bind(
                    addr,
                    port,
                    Some(acceptor.clone()),
                    HopKind::RouterMtls,
                    shared.clone(),
                    handles.clone(),
                )));
            }
            Some(port)
        } else {
            None
        };

        let health_addr = if let Some((listener, bound)) = health_bound {
            let mut h = handles.lock().await;
            let (tx, rx) = oneshot::channel();
            let source: Arc<dyn ServerProbeSource> = shared.clone();
            h.shutdown_txs.push(tx);
            h.accept_tasks.push(tokio::spawn(async move {
                health::serve_health(listener, source, async move {
                    let _ = rx.await;
                })
                .await;
            }));
            Some(bound)
        } else {
            None
        };

        tracing::info!(
            ws_port,
            internal_port = ?internal_port,
            health_addr = ?health_addr,
            secure = !config.listen.insecure,
            domain = ?config.router.domain,
            "multi-tenant client listener started"
        );

        Ok(Self {
            config,
            host,
            tls,
            ws_port,
            internal_port,
            health_addr,
            shared,
            handles,
            local_socket: tokio::sync::Mutex::new(None),
        })
    }

    /// Install a validator for `X-Intent-Peer-Instance` headers on
    /// `HopKind::ServerPeerMtls` connections (verifying the peer against live
    /// `server_process` rows in Postgres).
    pub fn set_peer_instance_validator(&self, validator: PeerInstanceValidator) {
        *self
            .shared
            .peer_instance_validator
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(validator);
    }

    /// Report the NATS link in `GET /health` and fail `GET /ready` while it
    /// has been down for the grace and another process reports NATS healthy
    /// ([`crate::nats_ready::NatsReadiness`]).
    pub fn set_nats_readiness(&self, readiness: crate::nats_ready::NatsReadiness) {
        *self
            .shared
            .nats_readiness
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(readiness);
    }

    /// Report ready (`GET /ready`) with no tenant mounted: a dynamic server
    /// (`INTENTD_SERVER_PLACEMENT=dynamic`) is ready once it listens.
    pub fn set_ready_without_tenants(&self) {
        self.shared
            .ready_without_tenants
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Mark this server as draining for graceful shutdown so `/ready` and
    /// `/readyz` immediately report `503 {"status":"draining"}` (and
    /// `intentd_server_ready 0`) while `/health` and `/healthz` remain `200`.
    pub fn mark_draining(&self) {
        self.shared
            .draining
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Mount (or replace) `mount.tenant` on this listener.
    ///
    /// # Errors
    /// When the tenant's owner token, headless WS server, or local socket
    /// cannot be initialized.
    pub async fn mount_tenant(&self, mount: TenantMount<'_>) -> Result<(), String> {
        self.mount_tenant_with_fence(mount, None).await
    }

    /// Mount (or replace) `mount.tenant` with an optional owned [`TenantFence`]
    /// (for pre-dispatch `NotHolder` fencing on `/internal/forward`).
    ///
    /// # Errors
    /// When the tenant's owner token, headless WS server, or local socket
    /// cannot be initialized.
    pub async fn mount_tenant_with_fence(
        &self,
        mount: TenantMount<'_>,
        fence: Option<TenantFence>,
    ) -> Result<(), String> {
        self.mount_tenant_with(mount, fence, None).await
    }

    /// Mount (or replace) `mount.tenant` with an optional owned [`TenantFence`]
    /// and an optional [`ReplicaForwarder`] (for forwarding refused unary RPCs
    /// when `INTENTD_SERVER_FORWARDING=1`).
    ///
    /// # Errors
    /// When the tenant's owner token, headless WS server, or local socket
    /// cannot be initialized.
    pub async fn mount_tenant_with(
        &self,
        mount: TenantMount<'_>,
        fence: Option<TenantFence>,
        forwarder: Option<Arc<dyn ReplicaForwarder>>,
    ) -> Result<(), String> {
        let tenant = mount.tenant.to_owned();
        let cloud = mount.services.tenant_kind().is_cloud();
        // The default tenant is also served on the local socket, which admits
        // without a credential: a cloud tenant is never the default tenant.
        if cloud && tenant == DEFAULT_TENANT {
            return Err(format!(
                "tenant {tenant}: a cloud tenant cannot be the default tenant"
            ));
        }
        let hook = ConnectionHook::new(Arc::new(TenantConnections(mount.connections.clone())));
        let limiter = RpcLimiter::new(mount.services.settings_registry().map_or(
            intent_core::config::DEFAULT_SERVER_MAX_OUTSTANDING_RPCS,
            |registry| registry.snapshot().effective.server.max_outstanding_rpcs,
        ))
        .with_host_exec(mount.services.host_exec_runtime());

        let api_services = Arc::new(mount.services.clone());
        if let Err(error) = api_services.initialize_repository_wire().await {
            tracing::debug!(%error, tenant, "native repository context remains unavailable");
        }
        let weak_services = Arc::downgrade(&api_services);
        let api: Arc<dyn WorkspaceApi> = api_services;

        let current_bound = self.shared.public_bound_addresses();
        let (guest_limits, guest_limits_follower) = tenant_guest_limits(mount.services);
        let options = WsOptions {
            bind_addresses: current_bound.clone(),
            base_port: self.ws_port,
            rpc_limiter: limiter.clone(),
            guest_limits,
            origin_policy: self.config.router.origin_policy_for_tenant(&tenant),
            tenant_kind: mount.services.tenant_kind(),
            head_execution: intent_core::HeadExecutionPolicy::from_allowed(
                mount.services.host_isolation_policy().allow_head_execution,
            ),
            ..WsOptions::default()
        };

        let port_slot = Arc::new(OnceLock::new());
        let ws_slot = Arc::new(OnceLock::new());
        let sample = Arc::new(Mutex::new(UsageSample::default()));
        let control: Arc<dyn SystemControl> = Arc::new(StatusControl {
            services: weak_services,
            host: self.host.clone(),
            ws: ws_slot.clone(),
            port: port_slot.clone(),
            started: std::time::Instant::now(),
            sample: sample.clone(),
        });

        let (mut ws, pairing) = if let Some(tls) = &self.tls {
            let token_source = Arc::new(SecretTokenStore::new(mount.services.secret_source()));
            let tokens = Arc::new(if mount.services.is_replica() {
                AsyncTokenStore::new_for_replica(token_source)
            } else {
                AsyncTokenStore::new(token_source)
            });
            // A cloud tenant has no owner token: it is never created, and the
            // listener never admits one (monorepo cloud accounts design §6.8).
            if !mount.services.is_replica() && !cloud {
                intent_transport::get_or_create_token(&tokens)
                    .await
                    .map_err(|e| format!("tenant {tenant}: owner token: {e}"))?;
            }
            let pairing: Arc<dyn ServerPairingInfo> = Arc::new(TenantPairing {
                tls_dir: self.config.listen.tls_dir.clone(),
                tokens: (*tokens).clone(),
                host: self.host.clone(),
                ws: ws_slot.clone(),
                public_port: self.config.router.port,
                public_hosts: self.config.router.hosts_for_tenant(&tenant),
                fingerprint_override: mount
                    .router_fingerprint
                    .or_else(|| Some(tls.fingerprint256.clone())),
            });
            let mut ws = WsApiServer::new_with_reverse(
                api.clone(),
                mount.bus.clone(),
                tls,
                &tokens,
                options,
                mount.reverse.clone(),
                Some(control.clone()),
            )
            .map_err(|e| format!("tenant {tenant}: WSS server: {e}"))?;
            ws.install_pairing_info(pairing.clone());
            (ws, Some(pairing))
        } else {
            let ws = WsApiServer::new_insecure_with_reverse(
                api.clone(),
                mount.bus.clone(),
                options,
                mount.reverse.clone(),
                Some(control.clone()),
            );
            (ws, None)
        };

        ws.install_connection_set(hook.clone());
        if let Some(forwarder) = forwarder {
            ws.install_forwarder(forwarder);
        }
        let guest_seats = mount
            .services
            .store()
            .shares_guest_seats()
            .then(|| StoreGuestSeats::start(mount.services.store().clone(), GUEST_SEAT_TTL));
        if let Some(seats) = &guest_seats {
            ws.install_guest_seats(seats.clone());
        }
        attach_tenant_surfaces(
            mount.services,
            &api,
            mount.bus,
            &control,
            pairing.as_ref(),
            &limiter,
            &mount.reverse,
        );
        ws.start_headless(self.ws_port, current_bound).await;
        let ws = Arc::new(ws);
        let _ = ws_slot.set(Arc::downgrade(&ws));
        let _ = port_slot.set(self.ws_port);

        let (stopped_tx, stopped_rx) = tokio::sync::watch::channel(false);
        let stopped = Arc::new(stopped_tx);
        tokio::spawn(sample_usage(
            sample,
            mount
                .services
                .configured_workspaces_root()
                .map(Path::to_path_buf),
            mount
                .services
                .is_replica()
                .then(|| mount.services.store().clone()),
            stopped_rx,
        ));

        let slot = MountedTenant {
            ws,
            fence,
            is_replica: mount.services.is_replica(),
            connections: mount.connections.clone(),
            reverse: mount.reverse.clone(),
            guest_seats,
            _guest_limits_follower: guest_limits_follower,
            stopped,
        };

        let previous = self.shared.register_tenant(tenant.clone(), slot);
        if let Some(old) = previous {
            old.stop().await;
        }

        if tenant == DEFAULT_TENANT {
            let mut sock_guard = self.local_socket.lock().await;
            if let Some(old) = sock_guard.take() {
                old.stop().await;
            }
            let socket_path = self.config.listen.socket_path.clone();
            let listener = intent_transport::bind_uds(&socket_path)
                .map_err(|e| format!("local socket {}: {e}", socket_path.display()))?;
            let (stop_tx, stop_rx) = oneshot::channel();
            let bus = mount.bus.clone();
            let reverse = mount.reverse.clone();
            let task = tokio::spawn(async move {
                intent_transport::serve_bound_uds_with_connections(
                    listener,
                    api,
                    bus,
                    &socket_path,
                    Some(control),
                    pairing,
                    reverse,
                    limiter,
                    Some(hook),
                    async {
                        let _ = stop_rx.await;
                    },
                )
                .await
            });
            *sock_guard = Some(LocalSocket { stop_tx, task });
            tracing::info!(
                ws_port = self.ws_port,
                socket = %self.config.listen.socket_path.display(),
                secure = !self.config.listen.insecure,
                "serving the default tenant's clients"
            );
        }

        Ok(())
    }

    /// Unmount `tenant`, stopping its headless server and closing its live
    /// connections. Subsequent upgrades for `tenant` receive `421`.
    pub async fn unmount_tenant(&self, tenant: &str) {
        if tenant == DEFAULT_TENANT {
            let mut sock_guard = self.local_socket.lock().await;
            if let Some(old) = sock_guard.take() {
                old.stop().await;
            }
        }
        let removed = {
            let mut map = self
                .shared
                .tenants
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.remove(tenant)
        };
        if let Some(slot) = removed {
            self.shared.metrics.record_tenant_unmount();
            slot.stop().await;
        }
    }

    /// The currently bound public listener addresses (updated when a skipped
    /// public interface recovers; never includes internal mTLS addresses).
    #[must_use]
    pub fn bound_addresses(&self) -> Vec<IpAddr> {
        self.shared.public_bound_addresses()
    }

    /// Record a recovered public bind address (called by skipped-address retry
    /// and exposed for deterministic recovery tests).
    pub fn record_recovered_public_address(&self, addr: IpAddr) {
        self.shared.record_recovered_public_address(addr);
    }

    /// The bound public WSS/WS port.
    #[must_use]
    pub fn ws_port(&self) -> u16 {
        self.ws_port
    }

    /// The drain of the `/internal/forward` links this listener serves. It
    /// outlives [`Self::stop`], which leaves the links open: a stopping
    /// process drains them last, once its tenants stopped, so every call still
    /// arriving gets `NotHolder` and the replica learns which ones never ran.
    #[must_use]
    pub fn peer_link_drain(&self) -> PeerLinkDrain {
        self.shared.peer_drain.clone()
    }

    /// The bound internal mTLS port, when internal mTLS is configured.
    #[must_use]
    pub fn internal_port(&self) -> Option<u16> {
        self.internal_port
    }

    /// The bound dedicated plain-HTTP probe and metrics address, when
    /// [`HEALTH_LISTEN_ENV`] is configured.
    #[must_use]
    pub fn health_addr(&self) -> Option<SocketAddr> {
        self.health_addr
    }

    /// The bound dedicated plain-HTTP probe and metrics port, when
    /// [`HEALTH_LISTEN_ENV`] is configured.
    #[must_use]
    pub fn health_port(&self) -> Option<u16> {
        self.health_addr.map(|addr| addr.port())
    }

    /// Process-wide Prometheus metrics tracked by this listener.
    #[must_use]
    pub fn metrics(&self) -> &ServerMetrics {
        &self.shared.metrics
    }

    /// The pinned SHA-256 certificate fingerprint of the public listener;
    /// `None` when insecure.
    #[must_use]
    pub fn fingerprint(&self) -> Option<&str> {
        self.tls.as_ref().map(|t| t.fingerprint256.as_str())
    }

    /// Configured public router domain (`<tenant>.<domain>`), if any.
    #[must_use]
    pub fn public_domain(&self) -> Option<&str> {
        self.config.router.domain.as_deref()
    }

    /// The configured local UDS socket path (served when [`DEFAULT_TENANT`] is mounted).
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.config.listen.socket_path
    }

    /// The most recently observed effective client IP (after applying the
    /// public vs router-mTLS trust rule).
    #[must_use]
    pub fn last_client_ip(&self) -> Option<IpAddr> {
        *self
            .shared
            .last_client_ip
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Stop all accept loops, skipped-address retries, the local socket, and
    /// every mounted tenant.
    pub async fn stop(self) {
        let (retry_tasks, shutdown_txs, accept_tasks) = {
            let mut h = self.handles.lock().await;
            h.stopping = true;
            (
                std::mem::take(&mut h.retry_tasks),
                std::mem::take(&mut h.shutdown_txs),
                std::mem::take(&mut h.accept_tasks),
            )
        };
        for task in retry_tasks {
            task.abort();
            let _ = task.await;
        }
        for tx in shutdown_txs {
            let _ = tx.send(());
        }
        for task in accept_tasks {
            let _ = task.await;
        }
        let sock = self.local_socket.lock().await.take();
        if let Some(sock) = sock {
            sock.stop().await;
        }
        let drained: Vec<MountedTenant> = {
            let mut map = self
                .shared
                .tenants
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.drain().map(|(_, slot)| slot).collect()
        };
        for slot in drained {
            slot.stop().await;
        }
    }
}

/// Keep retrying a specific non-loopback address that returned
/// `AddrNotAvailable` at startup (e.g. a VPN interface that is not up yet),
/// matching `WsApiServer`'s partial-bind recovery semantics.
async fn retry_skipped_bind(
    addr: IpAddr,
    port: u16,
    acceptor: Option<TlsAcceptor>,
    hop: HopKind,
    shared: Arc<SharedRouterState>,
    handles: Arc<tokio::sync::Mutex<ListenerHandles>>,
) {
    loop {
        tokio::time::sleep(SKIPPED_ADDRESS_RETRY).await;
        let Ok(listener) = bind_listener(addr, port).await else {
            continue;
        };
        let mut h = handles.lock().await;
        if h.stopping {
            return;
        }
        tracing::info!(address = %addr, port, hop = hop.as_str(), "multi-tenant listener bound recovered address");
        if hop == HopKind::Public {
            shared.record_recovered_public_address(addr);
        }
        let (tx, rx) = oneshot::channel();
        h.shutdown_txs.push(tx);
        h.accept_tasks.push(tokio::spawn(accept_loop(
            listener, acceptor, hop, shared, rx,
        )));
        return;
    }
}

async fn accept_loop(
    listener: TcpListener,
    acceptor: Option<TlsAcceptor>,
    hop: HopKind,
    shared: Arc<SharedRouterState>,
    mut shutdown: oneshot::Receiver<()>,
) {
    let mut backoff = AcceptBackoff::default();
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok((tcp, peer)) => {
                    if let Some(failures) = backoff.on_success() {
                        tracing::info!(failures, hop = hop.as_str(), "accept recovered");
                    }
                    let peer_ip = peer.ip();
                    let shared = shared.clone();
                    let acceptor = acceptor.clone();
                    tokio::spawn(async move {
                        let _ = tcp.set_nodelay(true);
                        let res = match acceptor {
                            Some(acceptor) => match acceptor.accept(tcp).await {
                                Ok(tls) => {
                                    let effective_hop = if hop == HopKind::Public {
                                        HopKind::Public
                                    } else {
                                        let peer_role = tls
                                            .get_ref()
                                            .1
                                            .peer_certificates()
                                            .and_then(|certs| certs.first())
                                            .and_then(|leaf| {
                                                classify_internal_peer_cert(leaf.as_ref())
                                            });
                                        match peer_role {
                                            Some(InternalPeerRole::Router) => HopKind::RouterMtls,
                                            Some(InternalPeerRole::Server) => {
                                                HopKind::ServerPeerMtls
                                            }
                                            None => {
                                                shared.metrics.record_tls_rejected();
                                                return;
                                            }
                                        }
                                    };
                                    let sni = tls
                                        .get_ref()
                                        .1
                                        .server_name()
                                        .map(str::to_owned);
                                    handle_connection(tls, peer_ip, sni, effective_hop, shared)
                                        .await
                                }
                                Err(e) => {
                                    shared.metrics.record_tls_rejected();
                                    Err(e)
                                }
                            },
                            None => handle_connection(tcp, peer_ip, None, hop, shared).await,
                        };
                        if let Err(e) = res {
                            tracing::debug!(
                                peer_ip = %peer_ip,
                                hop = hop.as_str(),
                                error = %e,
                                "connection setup failed"
                            );
                        }
                    });
                }
                Err(e) => match backoff.on_error(&e) {
                    AcceptFailure::Backoff { delay, streak, warn } => {
                        if warn {
                            tracing::warn!(
                                error = %e,
                                streak,
                                hop = hop.as_str(),
                                delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                                "accept failed: out of descriptors, backing off"
                            );
                        }
                        if sleep_unless_shutdown(delay, &mut shutdown).await {
                            break;
                        }
                    }
                    AcceptFailure::Other => {
                        tracing::warn!(error = %e, hop = hop.as_str(), "accept failed");
                    }
                },
            }
        }
    }
}

async fn reject_counted<W: AsyncWrite + Unpin>(
    stream: &mut W,
    code: u16,
    reason: &str,
    shared: &SharedRouterState,
) -> std::io::Result<()> {
    shared.metrics.record_rejection(code);
    reject(stream, code, reason).await
}

async fn handle_connection<S>(
    mut stream: S,
    peer_ip: IpAddr,
    sni: Option<String>,
    hop: HopKind,
    shared: Arc<SharedRouterState>,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    match hop {
        HopKind::Public => shared.metrics.record_public_connection(),
        HopKind::RouterMtls => shared.metrics.record_router_mtls_connection(),
        HopKind::ServerPeerMtls => shared.metrics.record_server_peer_mtls_connection(),
    }

    let raw = read_request_head(&mut stream).await?;
    let Some(head) = parse_upgrade_head(&raw) else {
        return reject_counted(&mut stream, 400, "Bad Request", &shared).await;
    };

    // Strip any query string before checking probe/metrics paths so variants
    // like `/health?probe=1` cannot bypass the port restriction and fall
    // through into `WsApiServer`.
    let path_only = head.path.split('?').next().unwrap_or(&head.path);
    if matches!(
        path_only,
        "/health" | "/healthz" | "/ready" | "/readyz" | "/metrics"
    ) {
        // Dedicated probe/metrics traffic belongs on `INTENTD_SERVER_HEALTH_LISTEN`.
        // Internal mTLS never serves probes. Legacy WSS `GET /health` and
        // `GET /ready` remain available only while `INTENTD_SERVER_HEALTH_LISTEN`
        // is unset so existing Helm deployments upgrade without downtime.
        if hop == HopKind::Public
            && !shared.dedicated_health_listener
            && head.method.eq_ignore_ascii_case("GET")
        {
            if path_only == "/health" {
                return write_health(&mut stream, &shared).await;
            }
            if path_only == "/ready" {
                return write_ready(&mut stream, &shared).await;
            }
        }
        return match hop {
            HopKind::ServerPeerMtls => reject_counted(&mut stream, 403, "Forbidden", &shared).await,
            HopKind::Public | HopKind::RouterMtls => {
                reject_counted(&mut stream, 404, "Not Found", &shared).await
            }
        };
    }

    // When `INTENTD_SERVER_FORWARDING` is off (the default), `/internal/*` is
    // not mounted: every hop kind gets `404 Not Found` so no new surface opens.
    if !shared.forwarding_enabled && head.path.starts_with("/internal/") {
        return reject_counted(&mut stream, 404, "Not Found", &shared).await;
    }

    // Peer-class access matrix (P0 §2.1, §13.1):
    // - Public: refuses `/internal/*` with `404 Not Found`.
    // - RouterMtls: refuses `/internal/*` with `403 Forbidden`.
    // - ServerPeerMtls: serves `/internal/forward` only; refuses everything else with `403`.
    match hop {
        HopKind::Public if head.path.starts_with("/internal/") => {
            return reject_counted(&mut stream, 404, "Not Found", &shared).await;
        }
        HopKind::RouterMtls if head.path.starts_with("/internal/") => {
            return reject_counted(&mut stream, 403, "Forbidden", &shared).await;
        }
        HopKind::ServerPeerMtls => {
            if head.path != INTERNAL_FORWARD_PATH && head.path != INTERNAL_TUNNEL_PATH {
                return reject_counted(&mut stream, 403, "Forbidden", &shared).await;
            }
            let proto_ok = head
                .peer_protocol
                .as_deref()
                .and_then(|v| v.parse::<u32>().ok())
                == Some(PEER_PROTOCOL_VERSION);
            if !proto_ok {
                return reject_counted(&mut stream, 426, "Upgrade Required", &shared).await;
            }
            let Some(peer_instance) = head.peer_instance.clone().filter(|s| !s.is_empty()) else {
                return reject_counted(&mut stream, 400, "Bad Request", &shared).await;
            };
            let validator = shared
                .peer_instance_validator
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if let Some(validate) = validator {
                if !validate(peer_instance.clone()).await {
                    tracing::warn!(
                        peer_instance = %peer_instance,
                        path = %head.path,
                        "rejecting internal peer upgrade from unknown or expired server_process"
                    );
                    return reject_counted(&mut stream, 403, "Forbidden", &shared).await;
                }
            }
            if head.path == INTERNAL_TUNNEL_PATH {
                shared.metrics.record_internal_forward_tunnel();
                return handle_internal_tunnel_ws(stream, head, peer_instance, shared).await;
            }
            shared.metrics.record_internal_forward_rpc();
            return handle_internal_forward_ws(stream, head, peer_instance, shared).await;
        }
        HopKind::Public | HopKind::RouterMtls => {}
    }

    let (tenant, client_ip) =
        match resolve_tenant_and_client_ip(&head, peer_ip, sni.as_deref(), hop, &shared.router) {
            Ok(resolved) => resolved,
            Err((code, reason)) => {
                tracing::debug!(
                    peer_ip = %peer_ip,
                    hop = hop.as_str(),
                    code,
                    reason,
                    path = %head.path,
                    "rejecting upgrade during tenant selection"
                );
                return reject_counted(&mut stream, code, reason, &shared).await;
            }
        };

    let Some(ws) = shared.lookup_ws(&tenant) else {
        tracing::debug!(
            tenant,
            client_ip = %client_ip,
            hop = hop.as_str(),
            "tenant is not served by this process"
        );
        return reject_counted(&mut stream, 421, "Misdirected Request", &shared).await;
    };

    *shared
        .last_client_ip
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(client_ip);

    tracing::info!(
        tenant,
        client_ip = %client_ip,
        hop = hop.as_str(),
        path = %head.path,
        "dispatching tenant upgrade"
    );

    match hop {
        HopKind::Public => shared.metrics.record_public_upgrade_dispatched(),
        HopKind::RouterMtls => shared.metrics.record_router_mtls_upgrade_dispatched(),
        HopKind::ServerPeerMtls => {}
    }

    let hop = intent_transport::AcceptedHop {
        tenant,
        router_mtls: hop == HopKind::RouterMtls,
    };
    ws.handle_accepted_stream_via(stream, head, client_ip, hop)
        .await
}

fn resolve_tenant_and_client_ip(
    head: &ParsedUpgradeHead,
    peer_ip: IpAddr,
    sni: Option<&str>,
    hop: HopKind,
    router: &PublicRouterConfig,
) -> Result<(String, IpAddr), (u16, &'static str)> {
    match hop {
        HopKind::RouterMtls => {
            let proto_ok = head
                .router_protocol
                .as_deref()
                .and_then(|v| v.parse::<u32>().ok())
                == Some(ROUTER_PROTOCOL_VERSION);
            if !proto_ok {
                return Err((426, "Upgrade Required"));
            }
            let Some(tenant) = head.intent_tenant.as_deref() else {
                return Err((400, "Bad Request"));
            };
            let valid = (1..=128).contains(&tenant.len())
                && tenant
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'));
            if !valid {
                return Err((404, "Not Found"));
            }
            let client_ip = effective_client_ip(peer_ip, head.forwarded_for.as_deref(), true);
            Ok((tenant.to_owned(), client_ip))
        }
        HopKind::Public => {
            // Public connections NEVER trust X-Intent-Tenant, X-Forwarded-For,
            // or X-Intent-Router-Protocol.
            let client_ip = effective_client_ip(peer_ip, head.forwarded_for.as_deref(), false);
            let tenant = select_public_tenant_with_bare(
                sni,
                head.host.as_deref(),
                router.domain.as_deref(),
                &router.public_hosts,
                router.default_tenant.as_deref(),
            )
            .map_err(intent_transport::http_head::TenantSelectionError::http_status)?;
            Ok((tenant, client_ip))
        }
        HopKind::ServerPeerMtls => Err((403, "Forbidden")),
    }
}

async fn write_health<W: AsyncWrite + Unpin>(
    stream: &mut W,
    shared: &SharedRouterState,
) -> std::io::Result<()> {
    let probe = shared.evaluate_health();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nCache-Control: no-store\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        probe.body.len(),
        probe.body
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

/// Build the `GET /ready` HTTP status line and JSON body.
///
/// Note: in dynamic placement mode the HTTP listener binds before tenants are
/// claimed, so `/ready` serves `503 {"status":"migrating","tenants":0,"migratingTenants":N}`
/// during initial start-up migrations and `200 {"status":"ready","migratingTenants":N}`
/// once at least one tenant is mounted. In static mode the listener starts
/// after all configured tenants finish opening/migrating.
fn ready_response(
    draining: bool,
    tenants: usize,
    migrating: usize,
    nats_unready: bool,
    obj_health: Option<&'static str>,
) -> (&'static str, String) {
    let mut fields = Vec::with_capacity(4);
    let status = if draining {
        fields.push("\"status\":\"draining\"".to_owned());
        "503 Service Unavailable"
    } else if tenants > 0 && nats_unready {
        fields.push("\"status\":\"degraded\"".to_owned());
        fields.push("\"nats\":\"disconnected\"".to_owned());
        if migrating > 0 {
            fields.push(format!("\"migratingTenants\":{migrating}"));
        }
        "503 Service Unavailable"
    } else if tenants > 0 {
        fields.push("\"status\":\"ready\"".to_owned());
        if migrating > 0 {
            fields.push(format!("\"migratingTenants\":{migrating}"));
        }
        "200 OK"
    } else if migrating > 0 {
        fields.push("\"status\":\"migrating\"".to_owned());
        fields.push("\"tenants\":0".to_owned());
        fields.push(format!("\"migratingTenants\":{migrating}"));
        "503 Service Unavailable"
    } else {
        fields.push("\"status\":\"starting\"".to_owned());
        "503 Service Unavailable"
    };
    if let Some(h) = obj_health {
        fields.push(format!("\"objectStorage\":\"{h}\""));
    }
    (status, format!("{{{}}}", fields.join(",")))
}

async fn write_ready<W: AsyncWrite + Unpin>(
    stream: &mut W,
    shared: &SharedRouterState,
) -> std::io::Result<()> {
    let (_, status, body, _, _) = shared.evaluate_ready_parts().await;
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nCache-Control: no-store\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Recovery occurring after a mount snapshots `public_bound_addresses` but
    /// before `register_tenant` inserts the slot must still be reflected on the
    /// registered tenant's `WsApiServer`.
    #[tokio::test]
    async fn register_tenant_reconciles_address_recovered_after_initial_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("db.sqlite"))
            .await
            .unwrap();
        let bus = EventBus::new(store.clone());
        let reverse = Arc::new(PrimaryReverseRegistry::new());
        let services = Services::new_isolated(store).with_event_bus(bus.clone());
        let api: Arc<dyn WorkspaceApi> = Arc::new(services);

        let initial = vec![IpAddr::from([127, 0, 0, 1])];
        let shared = SharedRouterState {
            router: PublicRouterConfig::default(),
            forwarding_enabled: false,
            dedicated_health_listener: false,
            public_bound_addresses: Mutex::new(initial.clone()),
            tenants: RwLock::new(HashMap::new()),
            last_client_ip: Mutex::new(None),
            peer_instance_validator: RwLock::new(None),
            nats_readiness: RwLock::new(None),
            peer_drain: PeerLinkDrain::default(),
            ready_without_tenants: std::sync::atomic::AtomicBool::new(false),
            draining: std::sync::atomic::AtomicBool::new(false),
            metrics: ServerMetrics::new(),
        };

        // Mount snapshots `initial` (loopback only) and builds its headless server.
        let ws = WsApiServer::new_insecure_with_reverse(
            api,
            bus,
            WsOptions {
                bind_addresses: initial.clone(),
                base_port: 0,
                ..WsOptions::default()
            },
            reverse.clone(),
            None,
        );
        ws.start_headless(5191, initial).await;
        let ws = Arc::new(ws);

        // Interface recovers while this mount is still in flight (not yet in `tenants`).
        let recovered: IpAddr = "203.0.113.254".parse().unwrap();
        shared.record_recovered_public_address(recovered);

        // Registration reconciles under `tenants.write()`.
        let (stopped_tx, _rx) = tokio::sync::watch::channel(false);
        shared.register_tenant(
            "mid-race".to_owned(),
            MountedTenant {
                ws: ws.clone(),
                fence: None,
                is_replica: false,
                connections: ClientConnections::default(),
                reverse,
                guest_seats: None,
                _guest_limits_follower: None,
                stopped: Arc::new(stopped_tx),
            },
        );

        assert_eq!(
            ws.bound_addresses(),
            vec![IpAddr::from([127, 0, 0, 1]), recovered]
        );
        ws.stop().await;
    }

    async fn ready_status(shared: &SharedRouterState) -> String {
        let mut out: Vec<u8> = Vec::new();
        write_ready(&mut out, shared).await.unwrap();
        String::from_utf8(out)
            .unwrap()
            .lines()
            .next()
            .unwrap()
            .to_owned()
    }

    #[tokio::test]
    async fn a_dynamic_server_is_ready_before_it_serves_any_tenant() {
        let shared = SharedRouterState {
            router: PublicRouterConfig::default(),
            forwarding_enabled: false,
            dedicated_health_listener: false,
            public_bound_addresses: Mutex::new(Vec::new()),
            tenants: RwLock::new(HashMap::new()),
            last_client_ip: Mutex::new(None),
            peer_instance_validator: RwLock::new(None),
            nats_readiness: RwLock::new(None),
            peer_drain: PeerLinkDrain::default(),
            ready_without_tenants: std::sync::atomic::AtomicBool::new(false),
            draining: std::sync::atomic::AtomicBool::new(false),
            metrics: ServerMetrics::new(),
        };
        assert_eq!(
            ready_status(&shared).await,
            "HTTP/1.1 503 Service Unavailable",
            "a static server with no tenant is still starting"
        );
        shared
            .ready_without_tenants
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(ready_status(&shared).await, "HTTP/1.1 200 OK");
    }

    #[test]
    fn ready_response_reports_migrating_only_as_503_when_no_tenants_mounted() {
        assert_eq!(
            ready_response(true, 2, 0, false, Some("ok")),
            (
                "503 Service Unavailable",
                "{\"status\":\"draining\",\"objectStorage\":\"ok\"}".to_owned()
            )
        );
        assert_eq!(
            ready_response(true, 2, 0, false, None),
            (
                "503 Service Unavailable",
                "{\"status\":\"draining\"}".to_owned()
            )
        );
        assert_eq!(
            ready_response(false, 0, 1, false, Some("ok")),
            (
                "503 Service Unavailable",
                "{\"status\":\"migrating\",\"tenants\":0,\"migratingTenants\":1,\"objectStorage\":\"ok\"}".to_owned()
            )
        );
        assert_eq!(
            ready_response(false, 2, 1, false, Some("ok")),
            (
                "200 OK",
                "{\"status\":\"ready\",\"migratingTenants\":1,\"objectStorage\":\"ok\"}".to_owned()
            )
        );
        assert_eq!(
            ready_response(false, 2, 0, false, Some("ok")),
            (
                "200 OK",
                "{\"status\":\"ready\",\"objectStorage\":\"ok\"}".to_owned()
            )
        );
        assert_eq!(
            ready_response(false, 0, 0, false, None),
            (
                "503 Service Unavailable",
                "{\"status\":\"starting\"}".to_owned()
            )
        );
    }
}
