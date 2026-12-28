//! HTTPS + WebSocket listener (§5.2).
//!
//! Ports `src/main/websocket-api-server.ts`: a TLS listener on
//! `<bindAddress>:<port>` (default `127.0.0.1:5181`) serving a WebSocket endpoint
//! at `/ws` and a plain `GET /health` → `{ "status":"ok", "clients":<n>,
//! "guestConnections":<n> }`. Bearer auth + the origin allow-list are
//! enforced during the HTTP upgrade (401 bad token / 403 disabled or bad
//! origin / 503 guest caps spent, socket destroyed). The accepted
//! WebSocket reuses the SAME JSON-RPC router + event bus as the UDS listener
//! (via [`crate::conn`]), so the wire result is transport-identical. Lifecycle
//! hardening (single-flight start/stop, fail-fast bind, graceful shutdown)
//! lives in [`crate::lifecycle`].
//!
//! An **insecure dev mode** (constructed via [`WsApiServer::new_insecure`])
//! serves plain `ws://` with no TLS acceptor and no bearer-token enforcement;
//! it is the only path in this module that ever bypasses those checks.

mod claim;
mod executor;
mod startup;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::net::IpAddr;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use intent_core::{Result, WorkspaceApi};
use intent_services::EventBus;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::{AbortHandle, JoinSet};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::extensions::compression::deflate::DeflateConfig;
use tokio_tungstenite::tungstenite::extensions::{Extensions, ExtensionsConfig};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message, Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::Bytes;
use tokio_tungstenite::WebSocketStream;

use crate::accept_backoff::{sleep_unless_shutdown, AcceptBackoff, AcceptFailure};
use crate::auth::{
    extract_token, validate_token, AsyncTokenStore, OriginPolicy, ResolvedCredential,
};
use crate::conn::{self, ConnSubs};
use crate::connection_set::ConnectionHook;
use crate::context::Caller;
use crate::http_head::{
    parse_upgrade_head, read_request_head, reject, reject_retry_after, reject_with_body,
    ParsedUpgradeHead,
};
use crate::lifecycle::{StartState, DEFAULT_PORT, HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT};
use crate::reverse::{PrimaryReverseRegistry, ReverseChannel, ReverseTransport};
use crate::rpc_limit::RpcLimiter;
use crate::tls::{build_server_tls_config, TlsCertificate};

/// The unauthenticated invite-redemption endpoint (multiplayer w4).
pub(crate) const INVITE_PATH: &str = "/invite";

/// Concurrent `/invite` connections the listener admits; the endpoint is
/// reachable without a credential, so it must not be able to exhaust the
/// connection registry. Excess upgrades are refused with `503`. Each
/// admitted connection holds one semaphore permit for exactly as long as
/// its task lives (returned on any exit, including a heartbeat abort).
pub(crate) const MAX_INVITE_CONNECTIONS: usize = 32;

/// Concurrent invite requests one `/invite` connection may have in flight
/// (a well-behaved client needs two: a start and its wait). Excess
/// requests are refused with `flow-busy` immediately instead of spawning
/// work; the response queue is sized so every admitted request always has a
/// slot to answer into, so no task ever blocks on a full queue.
pub(crate) const MAX_INFLIGHT_INVITE_REQUESTS: usize = 4;

/// Inbound message cap on `/invite`: an `invite.prove` envelope is a few
/// hundred bytes; anything larger is an anonymous peer wasting memory.
pub(crate) const MAX_INVITE_MESSAGE_BYTES: usize = 16 * 1024;

/// Upper bound on how long a revoked connection keeps draining in-flight RPC
/// responses (its own `principal.revokeSelf` result) before the policy close.
const REVOKE_FLUSH_GRACE: Duration = Duration::from_secs(5);

/// `Retry-After` delta-seconds on the `503` that refuses a guest upgrade
/// over a spent guest connection cap. A seat frees on a disconnect or a
/// raised cap — neither predictable — so a fixed hint keeps refused guests
/// from hammering the listener. Only the guest-cap refusal carries it.
pub const GUEST_CAP_RETRY_AFTER_SECS: u64 = 30;

/// Caps on WSS connections held by guests — connections admitted on a
/// per-principal credential (`sharing.maxGuestConnections` /
/// `sharing.maxConnectionsPerGuest`; `0` = unlimited). The primary
/// credential (the legacy bearer token) is never counted. Read live through
/// [`SharedGuestLimits`] on every admission, so a settings change applies to
/// the next upgrade without a listener restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GuestConnectionLimits {
    /// Listener-wide cap on concurrent guest connections.
    pub max_guest_connections: u32,
    /// Cap on concurrent connections one guest principal may hold.
    pub max_connections_per_guest: u32,
}

impl Default for GuestConnectionLimits {
    fn default() -> Self {
        Self {
            max_guest_connections: intent_core::config::DEFAULT_SHARING_MAX_GUEST_CONNECTIONS,
            max_connections_per_guest:
                intent_core::config::DEFAULT_SHARING_MAX_CONNECTIONS_PER_GUEST,
        }
    }
}

/// The live [`GuestConnectionLimits`] cell shared by every listener of one
/// daemon. The composition root builds it ONCE (like [`RpcLimiter`]) and
/// hands the same handle to each listener the runtime toggle builds, so a
/// toggle never resurrects boot-time values. [`GuestRegistry::admit`] reads
/// it on every call; [`set`](Self::set) applies to new admissions only —
/// seats already held are never revoked, so lowering a cap below the current
/// count refuses the next upgrade until connections drain below it.
#[derive(Debug, Clone)]
pub struct SharedGuestLimits(Arc<RwLock<GuestConnectionLimits>>);

impl SharedGuestLimits {
    /// A live cell starting at `limits`.
    #[must_use]
    pub fn new(limits: GuestConnectionLimits) -> Self {
        Self(Arc::new(RwLock::new(limits)))
    }

    /// The limits in effect for the next admission.
    ///
    /// # Panics
    ///
    /// Panics if the cell's lock is poisoned (a prior panic while holding it).
    #[must_use]
    pub fn get(&self) -> GuestConnectionLimits {
        *self.0.read().expect("guest limits poisoned")
    }

    /// Replace the live limits for every listener sharing this cell.
    /// Affects new admissions only.
    ///
    /// # Panics
    ///
    /// Panics if the cell's lock is poisoned (a prior panic while holding it).
    pub fn set(&self, limits: GuestConnectionLimits) {
        *self.0.write().expect("guest limits poisoned") = limits;
    }

    /// Follow `sharing.maxGuestConnections` / `sharing.maxConnectionsPerGuest`
    /// in `registry` for as long as the returned task runs: every registry
    /// change notification (`settings.update` and config.toml live-reload
    /// alike) re-reads the effective values and stores them when they differ,
    /// so a coalesced notification burst can never skip a change. The task
    /// ends when it is aborted (it holds `registry`, so the registry's
    /// notifications never end on their own).
    pub fn follow(
        &self,
        registry: Arc<intent_services::SettingsRegistry>,
    ) -> tokio::task::JoinHandle<()> {
        self.spawn_follower(registry, false)
    }

    /// [`Self::follow`], storing the registry's current values first from
    /// the follower task itself. A caller that seeded this cell from an
    /// earlier snapshot cannot then overwrite a newer value: the follower
    /// is the only writer from here on, and it subscribes before it reads,
    /// so a change made at any point is applied.
    pub fn follow_current(
        &self,
        registry: Arc<intent_services::SettingsRegistry>,
    ) -> tokio::task::JoinHandle<()> {
        self.spawn_follower(registry, true)
    }

    fn spawn_follower(
        &self,
        registry: Arc<intent_services::SettingsRegistry>,
        current_first: bool,
    ) -> tokio::task::JoinHandle<()> {
        let limits = self.clone();
        let mut rx = registry.subscribe();
        intent_core::spawn_daemon(async move {
            if current_first {
                limits.adopt(&registry);
            }
            while rx.changed().await.is_ok() {
                limits.adopt(&registry);
            }
        })
    }

    /// Store `registry`'s effective caps when they differ from the cell's.
    fn adopt(&self, registry: &intent_services::SettingsRegistry) {
        let next = {
            let sharing = &registry.snapshot().effective.sharing;
            GuestConnectionLimits {
                max_guest_connections: sharing.max_guest_connections,
                max_connections_per_guest: sharing.max_connections_per_guest,
            }
        };
        let previous = self.get();
        if previous == next {
            return;
        }
        self.set(next);
        tracing::info!(
            max_guest_connections = next.max_guest_connections,
            max_connections_per_guest = next.max_connections_per_guest,
            previous_max_guest_connections = previous.max_guest_connections,
            previous_max_connections_per_guest = previous.max_connections_per_guest,
            "guest connection caps updated; applies to new admissions only \
             (0 = unlimited)"
        );
    }
}

impl Default for SharedGuestLimits {
    fn default() -> Self {
        Self::new(GuestConnectionLimits::default())
    }
}

impl From<GuestConnectionLimits> for SharedGuestLimits {
    fn from(limits: GuestConnectionLimits) -> Self {
        Self::new(limits)
    }
}

/// Live guest-connection bookkeeping behind [`GuestConnectionLimits`]: the
/// listener-wide total and the per-principal counts, checked and bumped
/// under ONE lock so two racing upgrades cannot both take the last seat.
#[derive(Debug, Default)]
struct GuestCounts {
    total: usize,
    per_principal: HashMap<intent_core::PrincipalId, usize>,
}

/// Guest seats shared by every process serving one tenant (an
/// orchestrator's owner and replicas): installed with
/// [`WsApiServer::install_guest_seats`], it decides each guest admission in
/// place of this listener's in-memory count, so the caps hold across
/// processes. `intentd` (one process) installs none.
pub trait SharedGuestSeats: Send + Sync + 'static {
    /// Take a seat for `principal` under `limits`: the seat, `None` when a
    /// cap is spent, or an error (the upgrade is refused as over the cap).
    fn admit<'a>(
        &'a self,
        principal: &'a intent_core::PrincipalId,
        limits: GuestConnectionLimits,
    ) -> futures::future::BoxFuture<'a, std::result::Result<Option<SharedSeat>, String>>;

    /// Give a seat back. Called from a drop, so it must not block: an
    /// implementation finishes it in the background (a seat it fails to
    /// give back stops counting once it expires).
    fn release(&self, seat: String);
}

/// One seat taken from [`SharedGuestSeats`].
#[derive(Debug)]
pub struct SharedSeat {
    /// The seat's id, handed back to [`SharedGuestSeats::release`].
    pub id: String,
    /// Becomes `true` (or its sender drops) once the seat can no longer be
    /// kept, before another process may take it: the connection holding it
    /// is closed then, so the cap still holds.
    pub lost: tokio::sync::watch::Receiver<bool>,
}

/// Admission control for guest connections (see [`GuestConnectionLimits`]).
/// [`admit`](Self::admit) is called at the upgrade gate before the `101`;
/// the returned [`GuestAdmission`] rides with the connection task and gives
/// both seats back on drop — on a clean exit, a remote close, a panic
/// unwind, and when the heartbeat reaper aborts the task.
#[derive(Debug)]
pub(crate) struct GuestRegistry {
    limits: SharedGuestLimits,
    counts: Mutex<GuestCounts>,
    /// The tenant-wide seats ([`SharedGuestSeats`]); unset in `intentd`.
    shared: OnceLock<Arc<dyn SharedGuestSeats>>,
}

impl std::fmt::Debug for dyn SharedGuestSeats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SharedGuestSeats")
    }
}

impl GuestRegistry {
    pub(crate) fn new(limits: SharedGuestLimits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            counts: Mutex::new(GuestCounts::default()),
            shared: OnceLock::new(),
        })
    }

    /// Admit a guest connection at the upgrade gate: through the shared
    /// seats when installed (the store counts every process's
    /// connections; an error refuses), else [`Self::admit`]. The local
    /// count still tracks this listener's guests for `/health`.
    pub(crate) async fn admit_connection(
        self: &Arc<Self>,
        principal: &intent_core::PrincipalId,
    ) -> Option<GuestAdmission> {
        let Some(shared) = self.shared.get().cloned() else {
            return self.admit(principal);
        };
        let SharedSeat { id: seat, lost } = match shared.admit(principal, self.limits.get()).await {
            Ok(Some(seat)) => seat,
            Ok(None) => return None,
            Err(error) => {
                tracing::warn!(%error, "guest seat admission failed; refusing the connection");
                return None;
            }
        };
        let mut counts = self.counts.lock().expect("guest counts poisoned");
        counts.total += 1;
        *counts.per_principal.entry(principal.clone()).or_insert(0) += 1;
        Some(GuestAdmission {
            registry: self.clone(),
            principal: principal.clone(),
            seat: Some((shared, seat)),
            lost: Some(lost),
        })
    }

    /// Take a listener-wide seat and a per-principal seat for `principal`,
    /// or `None` when either cap is spent (`0` = unlimited for that cap).
    /// The caps are read live from the shared cell under the counts lock,
    /// so a change applies to the very next call.
    pub(crate) fn admit(
        self: &Arc<Self>,
        principal: &intent_core::PrincipalId,
    ) -> Option<GuestAdmission> {
        let mut counts = self.counts.lock().expect("guest counts poisoned");
        let limits = self.limits.get();
        let listener_cap = usize::try_from(limits.max_guest_connections).unwrap_or(usize::MAX);
        let per_guest_cap = usize::try_from(limits.max_connections_per_guest).unwrap_or(usize::MAX);
        if listener_cap != 0 && counts.total >= listener_cap {
            return None;
        }
        let held = counts.per_principal.get(principal).copied().unwrap_or(0);
        if per_guest_cap != 0 && held >= per_guest_cap {
            return None;
        }
        counts.total += 1;
        counts.per_principal.insert(principal.clone(), held + 1);
        Some(GuestAdmission {
            registry: self.clone(),
            principal: principal.clone(),
            seat: None,
            lost: None,
        })
    }

    /// Guest connections currently admitted (the `/health` count).
    pub(crate) fn connections(&self) -> usize {
        self.counts.lock().expect("guest counts poisoned").total
    }

    fn release(&self, principal: &intent_core::PrincipalId) {
        let mut counts = self.counts.lock().expect("guest counts poisoned");
        counts.total = counts.total.saturating_sub(1);
        if let Some(held) = counts.per_principal.get_mut(principal) {
            *held = held.saturating_sub(1);
            if *held == 0 {
                counts.per_principal.remove(principal);
            }
        }
    }
}

/// One admitted guest connection's seats; returned to the
/// [`GuestRegistry`] on drop.
#[derive(Debug)]
pub(crate) struct GuestAdmission {
    registry: Arc<GuestRegistry>,
    principal: intent_core::PrincipalId,
    /// The shared seat this connection holds, if the seats are shared.
    seat: Option<(Arc<dyn SharedGuestSeats>, String)>,
    /// The shared seat's loss signal ([`SharedSeat::lost`]).
    lost: Option<tokio::sync::watch::Receiver<bool>>,
}

impl GuestAdmission {
    /// Resolves once the shared seat is lost (or its signal is gone: fail
    /// closed); never for an in-memory seat.
    pub(crate) async fn lost(&mut self) {
        match self.lost.as_mut() {
            Some(lost) => {
                let _ = lost.wait_for(|lost| *lost).await;
            }
            None => std::future::pending().await,
        }
    }
}

/// Run a guest connection's task until it ends or its shared seat is lost
/// ([`GuestAdmission::lost`]); a lost seat drops the connection (as the
/// heartbeat reaper's abort does) so no process serves it past its seat.
async fn until_seat_lost(
    guest: &mut Option<GuestAdmission>,
    connection: impl std::future::Future<Output = ()>,
) -> bool {
    let lost = async {
        match guest.as_mut() {
            Some(guest) => guest.lost().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        () = connection => false,
        () = lost => {
            tracing::warn!("closing a guest connection: its shared seat could not be kept");
            true
        }
    }
}

impl Drop for GuestAdmission {
    fn drop(&mut self) {
        self.registry.release(&self.principal);
        if let Some((shared, seat)) = self.seat.take() {
            shared.release(seat);
        }
    }
}

/// Tuning for a [`WsApiServer`]. [`Default`] mirrors the production posture:
/// bind `127.0.0.1:5181` (loopback; `server.bindAddress` widens it
/// deliberately), WS API enabled, bearer auth on (TCP), 30s/60s heartbeat.
///
/// The TLS + auth posture is picked by the constructor: [`WsApiServer::new`]
/// uses TLS + bearer auth; [`WsApiServer::new_insecure`] disables both.
#[derive(Debug, Clone)]
pub struct WsOptions {
    /// The bind set (`server.bindAddress`): one TCP listener per address, all
    /// on `base_port`. Binding is all-or-nothing — any failed address fails
    /// `start()`. Must be non-empty and semantically valid (no duplicates,
    /// unspecified only alone); [`intent_core::settings_file::BindAddress::resolve`]
    /// produces exactly that shape.
    pub bind_addresses: Vec<IpAddr>,
    pub base_port: u16,
    pub enabled: bool,
    pub auth_enabled: bool,
    /// Force the connection locality (§5.14) regardless of transport:
    /// `Some(true)` = local (`--mode local`/`server.locality=local`),
    /// `Some(false)` = remote, `None` = infer from transport (TCP/WSS ⇒ remote).
    pub locality_override: Option<bool>,
    pub heartbeat_interval: Duration,
    pub heartbeat_timeout: Duration,
    /// Daemon-wide cap on outstanding slow-path RPCs
    /// (`server.maxOutstandingRpcs`). The composition root builds ONE limiter
    /// and hands the same clone to every listener, so the cap spans UDS + WSS;
    /// the default is unlimited for standalone / test wiring.
    pub rpc_limiter: RpcLimiter,
    /// `/tunnel` caps and timeouts; defaults are production values, tests
    /// shrink them to exercise idle/connect/forward timeout behavior.
    pub tunnel_limits: crate::tunnel::TunnelLimits,
    /// Guest (per-principal credential) connection caps
    /// (`sharing.maxGuestConnections` / `sharing.maxConnectionsPerGuest`).
    /// The composition root builds ONE live cell and hands the same handle
    /// to every listener, so a settings change reaches them all at once and
    /// a runtime listener toggle keeps the current values.
    pub guest_limits: SharedGuestLimits,
    /// Origin allow-list for WebSocket upgrades; default matches desktop
    /// `intentd` (absent/empty, `file://`, loopback, local hostname).
    pub origin_policy: OriginPolicy,
    /// The kind of tenant served. A cloud tenant
    /// (`intent_core::TenantKind::Cloud`; monorepo cloud accounts design
    /// §6.8) admits no legacy owner token, per-principal
    /// bearer credential or `?token=`, answers `/invite` with `404` and
    /// `/tunnel` with `403`, from the first upgrade on (the bootstrap seat
    /// included). The ready services' `WorkspaceApi::tenant_kind` turns the
    /// same gates on. `SelfHosted` by default.
    pub tenant_kind: intent_core::TenantKind,
    /// Whether this listener allows `/tunnel` to pod loopback on the host.
    /// Defaults to [`intent_core::HeadExecutionPolicy::Allowed`] for desktop
    /// `intentd`; orchestrators (`intentd-server` and `intentd serve --orchestrator`)
    /// set this from [`intent_core::HostIsolationPolicy::allow_head_execution`]
    /// (`Refused` by default unless `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1`;
    /// always `Refused` for `TenantKind::Cloud`).
    pub head_execution: intent_core::HeadExecutionPolicy,
    /// Test-only seam: when set, a closing connection's loop parks after it
    /// has left the reverse registry and before the rest of its cleanup runs,
    /// until the watched value becomes `true`. Lets a test hold that window
    /// open deterministically (e.g. to register a same-client reconnect inside
    /// it) instead of racing it. `None` (production) parks nowhere.
    pub cleanup_gate: Option<watch::Receiver<bool>>,
    /// Test-only seam: when set, the heartbeat reaper keeps pinging but does
    /// not abort a connection whose pong deadline has elapsed until the
    /// watched value becomes `true`. Lets a test observe a connection's
    /// pre-abort state deterministically instead of racing the deadline.
    /// `None` (production) reaps on the deadline.
    pub heartbeat_gate: Option<watch::Receiver<bool>>,
    /// Test seam for recovery: one bulk slot, with bulk writes held until true.
    /// Priority responses and inbound requests keep progressing. None preserves
    /// production capacity and scheduling.
    pub recovery_bulk_gate: Option<watch::Receiver<bool>>,
}

impl Default for WsOptions {
    fn default() -> Self {
        Self {
            bind_addresses: vec![IpAddr::from([127, 0, 0, 1])],
            base_port: DEFAULT_PORT,
            enabled: true,
            auth_enabled: true,
            locality_override: None,
            heartbeat_interval: HEARTBEAT_INTERVAL,
            heartbeat_timeout: HEARTBEAT_TIMEOUT,
            rpc_limiter: RpcLimiter::unlimited(),
            tunnel_limits: crate::tunnel::TunnelLimits::default(),
            guest_limits: SharedGuestLimits::default(),
            origin_policy: OriginPolicy::default(),
            tenant_kind: intent_core::TenantKind::SelfHosted,
            head_execution: intent_core::HeadExecutionPolicy::Allowed,
            cleanup_gate: None,
            heartbeat_gate: None,
            recovery_bulk_gate: None,
        }
    }
}

/// A control command pushed to a connection's loop by the heartbeat / shutdown.
pub(crate) enum ConnCmd {
    /// Send a WebSocket ping frame (heartbeat).
    Ping,
    /// Send a `1001 Server shutting down` close and end the connection.
    Close,
}

/// Registry record for one live WebSocket client.
pub(crate) struct ClientHandle {
    pub cmd_tx: mpsc::Sender<ConnCmd>,
    /// Last pong receipt on the monotonic clock ([`mono_ms`]), NOT wall time.
    pub last_pong: Arc<AtomicI64>,
    pub abort: AbortHandle,
    /// Membership in the installed [`crate::connection_set::ConnectionSet`]:
    /// dropped with the handle, when the connection leaves the registry.
    pub _connection: Option<crate::connection_set::ConnectionGuard>,
}

/// How long a connection closed through its
/// [`crate::connection_set::ConnectionSet`] gets to send its `1001` close
/// before its task is aborted.
const SET_CLOSE_GRACE: Duration = Duration::from_secs(1);

/// Tears down per-connection replica-to-holder forwarding tasks on WS exit:
/// aborts and awaits every spawned forwarding task to completion *before*
/// notifying the peer pool (`notify_conn_dropped`), so no task running on
/// another worker can insert into `PeerLink.pending` or enqueue a `Unary`
/// envelope after the disconnect sweep finishes.
struct ForwardConnDropGuard {
    forwarder: Option<Arc<dyn crate::forward::ReplicaForwarder>>,
    conn_id: u64,
    tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

impl ForwardConnDropGuard {
    /// Transfer the abort-join-notify sequence into an independently owned task
    /// so listener-shutdown cancellation of `finish()` can never drop cleanup
    /// before `notify_conn_dropped` runs.
    fn spawn_cleanup(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        let forwarder = self.forwarder.take()?;
        let conn_id = self.conn_id;
        let tasks = std::mem::take(
            &mut *self
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for handle in &tasks {
            handle.abort();
        }
        Some(tokio::spawn(async move {
            for handle in tasks {
                let _ = handle.await;
            }
            forwarder.notify_conn_dropped(conn_id).await;
        }))
    }

    async fn finish(&mut self) {
        if let Some(cleanup) = self.spawn_cleanup() {
            let _ = cleanup.await;
        }
    }
}

impl Drop for ForwardConnDropGuard {
    fn drop(&mut self) {
        let _ = self.spawn_cleanup();
    }
}

/// Process-wide monotonically increasing WebSocket connection identifier so
/// `parent_conn_id` never collides across tenants sharing a `PeerLinkPool`.
pub(crate) static GLOBAL_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

/// Shared listener state (the TS server instance). Lifecycle methods are in
/// [`crate::lifecycle`]; transport mechanics are below.
pub(crate) struct WsInner {
    pub dispatch: crate::startup::StartupDispatch,
    /// TLS acceptor for secure listeners; `None` puts the listener in the
    /// insecure dev-mode plain-`ws://` accept path.
    pub acceptor: Option<TlsAcceptor>,
    /// Bearer-token store consulted only when `auth_enabled` is set; `None` in
    /// insecure mode where auth is unconditionally off. Wrapped in
    /// [`AsyncTokenStore`] so keychain reads run on the blocking pool with a
    /// bounded per-call timeout + single-flight cache.
    pub token_store: Option<AsyncTokenStore>,
    pub enabled: bool,
    pub auth_enabled: bool,
    pub origin_policy: OriginPolicy,
    /// [`WsOptions::tenant_kind`].
    pub tenant_kind: intent_core::TenantKind,
    /// [`WsOptions::head_execution`].
    pub head_execution: intent_core::HeadExecutionPolicy,
    /// Resolved connection locality for this listener (§5.14): `true` = local,
    /// `false` = remote. TCP/WSS defaults to remote unless forced via
    /// `WsOptions::locality_override`.
    pub locality_is_local: bool,
    pub bind_addresses: Vec<IpAddr>,
    /// The addresses the running listener actually serves: `bind_addresses`
    /// minus any not available yet (see `lifecycle::bind_all`), which join
    /// once a retry binds them. Empty while stopped.
    pub bound: Mutex<Vec<IpAddr>>,
    pub base_port: u16,
    /// Pinned SHA-256 cert fingerprint; `None` in insecure mode (no TLS cert).
    pub fingerprint: Option<String>,
    pub heartbeat_interval: Duration,
    pub heartbeat_timeout: Duration,
    pub clients: Mutex<HashMap<u64, ClientHandle>>,
    pub external_stop_generation: AtomicU64,
    pub state: tokio::sync::Mutex<StartState>,
    pub stop_gate: tokio::sync::Mutex<()>,
    /// `/tunnel` caps and timeouts (from [`WsOptions::tunnel_limits`]).
    pub tunnel_limits: crate::tunnel::TunnelLimits,
    /// Test-only post-deregistration gate (from [`WsOptions::cleanup_gate`]).
    pub cleanup_gate: Option<watch::Receiver<bool>>,
    /// Test-only reaper gate (from [`WsOptions::heartbeat_gate`]).
    pub heartbeat_gate: Option<watch::Receiver<bool>>,
    /// Test seam for recovery: one bulk slot, with bulk writes held until true.
    /// Priority responses and inbound requests keep progressing. None preserves
    /// production capacity and scheduling.
    pub recovery_bulk_gate: Option<watch::Receiver<bool>>,
    /// Admission permits for `/invite` connections
    /// ([`MAX_INVITE_CONNECTIONS`]); a permit is acquired before the `101`
    /// and travels with the connection task.
    pub invite_permits: Arc<Semaphore>,
    /// Bounded concurrency limiter for binary HTTP `/media/<ticket>` streams.
    pub media_limiter: crate::media::MediaStreamLimiter,
    /// Admission permits for `/node/claim` connections
    /// ([`MAX_INVITE_CONNECTIONS`]), held from before the `101` to the close.
    pub claim_permits: Arc<Semaphore>,
    /// Listener-wide rate limit over the `/invite` requests that hash a
    /// secret ([`crate::invite::RedeemThrottle`]); shared by every `/invite`
    /// connection so a reconnect never resets it.
    pub redeem_throttle: crate::invite::SharedRedeemThrottle,
    /// Guest connection admission ([`GuestConnectionLimits`]): seats are
    /// taken before the `101` and travel with the connection task.
    pub guests: Arc<GuestRegistry>,
    /// The executor link served on `/node/link` and `/node/git`; `None`
    /// answers those paths with `404`.
    pub executor_links: Option<Arc<crate::node_link::ExecutorLinks>>,
    /// The set every accepted connection joins
    /// ([`WsApiServer::install_connection_set`]); `None` in `intentd`.
    pub connections: Option<crate::connection_set::ConnectionHook>,
    /// Optional server-side unary RPC forwarder installed by `intentd-server`
    /// when `INTENTD_SERVER_FORWARDING=1`; always `None` in desktop `intentd`.
    pub forwarder: Option<Arc<dyn crate::forward::ReplicaForwarder>>,
}

/// Outcome of opening a forwarded subscription channel on a holder [`WsApiServer`].
pub enum ForwardedChannelStart {
    /// Channel opened and its subscription forwarder is running.
    Opened(Box<OpenedForwardedChannel>),
    /// Channel did not open (validation/auth/not-found error); carries the
    /// JSON-RPC response frame if one was produced.
    NotOpened(Option<String>),
}

/// Live holder-side handle for one forwarded subscription channel.
/// Dropping this handle drops its `ConnSubs` and aborts the subscription forwarder.
pub struct OpenedForwardedChannel {
    pub ack: String,
    pub subscription_id: String,
    out_rx: conn::OutboundReceiver,
    _subs: ConnSubs,
}

impl OpenedForwardedChannel {
    /// Receive the next serialized JSON-RPC notification frame from the channel,
    /// or `None` once the channel's forwarder exits.
    pub async fn next_frame(&mut self) -> Option<String> {
        self.out_rx.recv().await.map(|f| (*f).to_owned())
    }
}

/// Outcome of opening a forwarded `app.session.attach` session on a holder [`WsApiServer`].
pub enum ForwardedAppStart {
    /// Attach succeeded and the app session is bound.
    Attached(Box<OpenedForwardedAppSession>),
    /// Attach failed; carries the JSON-RPC error frame if one was produced.
    Rejected(Option<String>),
}

/// Dedicated outbound frame receiver split from [`OpenedForwardedAppSession`]
/// so the holder can drain app responses concurrently with inbound dispatch.
pub struct ForwardedAppOutbound {
    out_rx: conn::OutboundReceiver,
}

impl ForwardedAppOutbound {
    /// Receive the next outbound JSON-RPC response/notification frame.
    pub async fn next_frame(&mut self) -> Option<String> {
        self.out_rx.recv().await.map(|f| (*f).to_owned())
    }
}

/// Live holder-side handle for one forwarded `app.session.attach` connection.
pub struct OpenedForwardedAppSession {
    pub ack: String,
    api: Arc<dyn WorkspaceApi>,
    bus: EventBus,
    limiter: RpcLimiter,
    out_tx: conn::OutboundSender,
    out_rx: Option<conn::OutboundReceiver>,
    subs: ConnSubs,
    reverse: ReverseChannel,
    reverse_guard: crate::PrimaryReverseGuard,
    client_id: Option<intent_core::ClientId>,
    end_rx: Option<watch::Receiver<bool>>,
}

impl OpenedForwardedAppSession {
    /// Split out the outbound receiver so responses can be drained concurrently
    /// with [`Self::dispatch_frame`] without self-deadlocking on a full priority lane.
    pub fn take_outbound(&mut self) -> Option<ForwardedAppOutbound> {
        self.out_rx
            .take()
            .map(|out_rx| ForwardedAppOutbound { out_rx })
    }

    /// Dispatch one raw JSON-RPC frame from the attached app client through the
    /// bound `AppConn` allowlist (`Caller::App`, no wire credential).
    pub async fn dispatch_frame(&mut self, raw: &str) -> bool {
        let mut client_id = self.client_id.clone();
        let ok = crate::context::with_request_context(true, None, async {
            crate::context::with_repository_frame(raw, || {
                conn::process_frame(
                    raw,
                    &self.api,
                    &self.bus,
                    &self.out_tx,
                    &mut self.subs,
                    &self.reverse,
                    &self.reverse_guard,
                    None,
                    None,
                    &mut client_id,
                    false,
                    &self.limiter,
                )
            })
            .await
        })
        .await;
        self.client_id = client_id;
        ok
    }

    /// Receive the next outbound JSON-RPC response/notification frame.
    pub async fn next_frame(&mut self) -> Option<String> {
        self.out_rx.as_mut()?.recv().await.map(|f| (*f).to_owned())
    }

    /// Clone the watch receiver that resolves when the bound app session ends on
    /// the holder, so callers can select on it alongside `&mut self` methods.
    #[must_use]
    pub fn end_signal(&self) -> Option<watch::Receiver<bool>> {
        self.end_rx.clone()
    }

    /// Wait until the bound app session ends on the holder.
    pub async fn wait_ended(&self) {
        crate::app_conn::wait_end(self.end_rx.clone()).await;
    }
}

/// The HTTPS+WSS listener. Cheap to clone (`Arc` inside); `start()`/`stop()` are
/// single-flight and idempotent.
/// How a multi-tenant listener reached a tenant
/// ([`WsApiServer::handle_accepted_stream_via`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedHop {
    /// The tenant the listener selected.
    pub tenant: String,
    /// The upgrade came over the internal router mTLS hop, from a peer
    /// presenting a router certificate.
    pub router_mtls: bool,
}

/// The `Sec-WebSocket-Protocol` entry prefix that carries a bearer token
/// (`intent.bearer.<jwt>`). The router moves it into `Authorization`; one
/// that still reaches the server is refused.
pub const BEARER_SUBPROTOCOL_PREFIX: &str = "intent.bearer.";

#[derive(Clone)]
pub struct WsApiServer {
    inner: Arc<WsInner>,
}

/// Outcome of opening a forwarded stream (`host.execStream`, `terminal.create`,
/// `remoteLinkTraffic.start`) on the holder server (P3b).
pub enum ForwardedStreamStart {
    /// Stream opened on the holder; `subscription` was created BEFORE dispatch
    /// so no initial output chunks can be missed.
    Opened(OpenedForwardedStream),
    /// Stream did not open (validation error, permission error, etc.).
    Response(Option<String>),
}

/// Active holder-side forwarded stream (P3b).
pub struct OpenedForwardedStream {
    /// JSON-RPC open acknowledgement frame (`{ requestId }`, `{ terminalId }`,
    /// or `{ capture }`).
    pub ack: String,
    /// Stream family (`HostExecStream`, `Terminal`, `RemoteLinkTraffic`).
    pub kind: crate::forward::ForwardStreamKind,
    /// Holder-assigned resource ID (`requestId` or `terminalId`, empty for
    /// `remoteLinkTraffic.start`).
    pub resource_id: String,
    /// Pre-subscribed `EventBus` subscription for this stream's event types.
    pub subscription: intent_services::Subscription,
}

impl WsApiServer {
    /// Build a listener from the shared API + event bus, the M5.1 self-signed
    /// certificate, and the M5.2 token store. Fails only if the cert/key PEM
    /// cannot be parsed into a rustls server config.
    ///
    /// # Errors
    ///
    /// Returns an error if the cert/key PEM cannot be parsed into a rustls server config.
    pub fn new(
        api: Arc<dyn WorkspaceApi>,
        bus: EventBus,
        tls: &TlsCertificate,
        token_store: &Arc<AsyncTokenStore>,
        options: WsOptions,
        control: Option<Arc<dyn crate::control::SystemControl>>,
    ) -> Result<Self> {
        let acceptor = build_acceptor(tls)?;
        let inner = WsInner {
            dispatch: crate::startup::StartupDispatch::normal(crate::startup::ReadyServices {
                api,
                bus,
                rpc_limiter: options.rpc_limiter.clone(),
                reverse_registry: Arc::new(PrimaryReverseRegistry::new()),
                server_pairing_info: None,
                control,
            }),
            acceptor: Some(acceptor),
            token_store: Some((**token_store).clone()),
            enabled: options.enabled,
            auth_enabled: options.auth_enabled,
            origin_policy: options.origin_policy,
            tenant_kind: options.tenant_kind,
            head_execution: options.head_execution,
            // The WSS transport is remote by default; an override forces it
            // local/remote (§5.14).
            locality_is_local: crate::host::resolve_is_local(false, options.locality_override),
            bind_addresses: options.bind_addresses.clone(),
            bound: Mutex::new(Vec::new()),
            base_port: options.base_port,
            fingerprint: Some(tls.fingerprint256.clone()),
            heartbeat_interval: options.heartbeat_interval,
            heartbeat_timeout: options.heartbeat_timeout,
            clients: Mutex::new(HashMap::new()),
            external_stop_generation: AtomicU64::new(0),
            state: tokio::sync::Mutex::new(StartState::default()),
            stop_gate: tokio::sync::Mutex::new(()),
            tunnel_limits: options.tunnel_limits,
            cleanup_gate: options.cleanup_gate,
            heartbeat_gate: options.heartbeat_gate,
            recovery_bulk_gate: options.recovery_bulk_gate,
            invite_permits: Arc::new(Semaphore::new(MAX_INVITE_CONNECTIONS)),
            media_limiter: crate::media::MediaStreamLimiter::default(),
            claim_permits: Arc::new(Semaphore::new(MAX_INVITE_CONNECTIONS)),
            redeem_throttle: crate::invite::new_redeem_throttle(),
            guests: GuestRegistry::new(options.guest_limits),
            executor_links: None,
            connections: None,
            forwarder: None,
        };
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Build an **insecure** listener that serves plain `ws://` with no TLS and
    /// no bearer-token enforcement. Intended for the local dev seat (`make
    /// run-intentd` / `intentd serve --insecure`), never for production.
    /// `WsOptions::auth_enabled` is ignored.
    pub fn new_insecure(
        api: Arc<dyn WorkspaceApi>,
        bus: EventBus,
        options: WsOptions,
        control: Option<Arc<dyn crate::control::SystemControl>>,
    ) -> Self {
        let inner = WsInner {
            dispatch: crate::startup::StartupDispatch::normal(crate::startup::ReadyServices {
                api,
                bus,
                rpc_limiter: options.rpc_limiter.clone(),
                reverse_registry: Arc::new(PrimaryReverseRegistry::new()),
                server_pairing_info: None,
                control,
            }),
            acceptor: None,
            token_store: None,
            enabled: options.enabled,
            auth_enabled: false,
            origin_policy: options.origin_policy,
            tenant_kind: options.tenant_kind,
            head_execution: options.head_execution,
            locality_is_local: crate::host::resolve_is_local(false, options.locality_override),
            bind_addresses: options.bind_addresses.clone(),
            bound: Mutex::new(Vec::new()),
            base_port: options.base_port,
            fingerprint: None,
            heartbeat_interval: options.heartbeat_interval,
            heartbeat_timeout: options.heartbeat_timeout,
            clients: Mutex::new(HashMap::new()),
            external_stop_generation: AtomicU64::new(0),
            state: tokio::sync::Mutex::new(StartState::default()),
            stop_gate: tokio::sync::Mutex::new(()),
            tunnel_limits: options.tunnel_limits,
            cleanup_gate: options.cleanup_gate,
            heartbeat_gate: options.heartbeat_gate,
            recovery_bulk_gate: options.recovery_bulk_gate,
            invite_permits: Arc::new(Semaphore::new(MAX_INVITE_CONNECTIONS)),
            media_limiter: crate::media::MediaStreamLimiter::default(),
            claim_permits: Arc::new(Semaphore::new(MAX_INVITE_CONNECTIONS)),
            redeem_throttle: crate::invite::new_redeem_throttle(),
            guests: GuestRegistry::new(options.guest_limits),
            executor_links: None,
            connections: None,
            forwarder: None,
        };
        Self {
            inner: Arc::new(inner),
        }
    }

    /// Build the same listener with restricted startup dispatch and no Store.
    ///
    /// # Errors
    /// Returns TLS configuration errors without exposing a listener.
    pub fn new_startup(
        dispatch: crate::startup::StartupDispatch,
        tls: Option<&TlsCertificate>,
        token_store: Option<&Arc<AsyncTokenStore>>,
        options: WsOptions,
    ) -> Result<Self> {
        let acceptor = tls.map(build_acceptor).transpose()?;
        let inner = WsInner {
            dispatch,
            acceptor,
            token_store: token_store.map(|s| (**s).clone()),
            enabled: options.enabled,
            auth_enabled: tls.is_some() && options.auth_enabled,
            origin_policy: options.origin_policy,
            tenant_kind: options.tenant_kind,
            head_execution: options.head_execution,
            locality_is_local: crate::host::resolve_is_local(false, options.locality_override),
            bind_addresses: options.bind_addresses.clone(),
            bound: Mutex::new(Vec::new()),
            base_port: options.base_port,
            fingerprint: tls.map(|t| t.fingerprint256.clone()),
            heartbeat_interval: options.heartbeat_interval,
            heartbeat_timeout: options.heartbeat_timeout,
            clients: Mutex::new(HashMap::new()),
            external_stop_generation: AtomicU64::new(0),
            state: tokio::sync::Mutex::new(StartState::default()),
            stop_gate: tokio::sync::Mutex::new(()),
            tunnel_limits: options.tunnel_limits,
            cleanup_gate: options.cleanup_gate,
            heartbeat_gate: options.heartbeat_gate,
            recovery_bulk_gate: options.recovery_bulk_gate,
            invite_permits: Arc::new(Semaphore::new(MAX_INVITE_CONNECTIONS)),
            media_limiter: crate::media::MediaStreamLimiter::default(),
            claim_permits: Arc::new(Semaphore::new(MAX_INVITE_CONNECTIONS)),
            redeem_throttle: crate::invite::new_redeem_throttle(),
            guests: GuestRegistry::new(options.guest_limits),
            executor_links: None,
            connections: None,
            forwarder: None,
        };
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// [`new`](Self::new) variant that shares an existing REV-1 primary
    /// reverse-dispatch registry across the UDS and WSS listeners of the same
    /// daemon. Every accepted connection registers with `reverse_registry` so
    /// agent-initiated reverse RPCs (`browser.exec`, PROTOCOL §5.14/§12.4)
    /// see the union of both listeners' clients.
    ///
    /// # Errors
    ///
    /// Returns an error if the cert/key PEM cannot be parsed into a rustls server config.
    pub fn new_with_reverse(
        api: Arc<dyn WorkspaceApi>,
        bus: EventBus,
        tls: &TlsCertificate,
        token_store: &Arc<AsyncTokenStore>,
        options: WsOptions,
        reverse_registry: Arc<PrimaryReverseRegistry>,
        control: Option<Arc<dyn crate::control::SystemControl>>,
    ) -> Result<Self> {
        let mut server = Self::new(api, bus, tls, token_store, options, control)?;
        Self::install_registry(&mut server, reverse_registry);
        Ok(server)
    }

    /// [`new_insecure`](Self::new_insecure) variant sharing the REV-1
    /// primary reverse-dispatch registry (see [`new_with_reverse`](Self::new_with_reverse)).
    pub fn new_insecure_with_reverse(
        api: Arc<dyn WorkspaceApi>,
        bus: EventBus,
        options: WsOptions,
        reverse_registry: Arc<PrimaryReverseRegistry>,
        control: Option<Arc<dyn crate::control::SystemControl>>,
    ) -> Self {
        let mut server = Self::new_insecure(api, bus, options, control);
        Self::install_registry(&mut server, reverse_registry);
        server
    }

    /// Swap the reverse-dispatch registry on the inner state. The `WsInner`
    /// carries interior-mutable state (mutexes, atomics), so it cannot be
    /// cloned via `Arc::make_mut`; instead we borrow it exclusively with
    /// `Arc::get_mut` — safe because the builder chain owns the sole strong
    /// reference before [`start`](Self::start) publishes clones. Called only
    /// from the two `*_with_reverse` constructors.
    fn install_registry(server: &mut Self, reverse_registry: Arc<PrimaryReverseRegistry>) {
        let inner = Arc::get_mut(&mut server.inner)
            .expect("WsApiServer inner not yet shared before install_registry");
        inner.dispatch.services_mut().reverse_registry = reverse_registry;
    }

    /// Install server pairing info provider on the inner state. Uses the same
    /// `Arc::get_mut` pattern as `install_registry`. Called from composition root.
    ///
    /// # Panics
    ///
    /// Panics if the inner state is already shared (called after `start` published clones).
    pub fn install_pairing_info(
        &mut self,
        server_pairing_info: Arc<dyn crate::server::ServerPairingInfo>,
    ) {
        let inner = Arc::get_mut(&mut self.inner)
            .expect("WsApiServer inner not yet shared before install_pairing_info");
        inner.dispatch.services_mut().server_pairing_info = Some(server_pairing_info);
    }

    /// Serve the daemon-to-daemon executor link on `/node/link` and
    /// `/node/git`. Uses the same `Arc::get_mut` pattern as
    /// `install_registry`.
    ///
    /// # Panics
    ///
    /// Panics if the inner state is already shared (called after `start`
    /// published clones).
    pub fn install_executor_links(&mut self, links: Arc<crate::node_link::ExecutorLinks>) {
        let inner = Arc::get_mut(&mut self.inner)
            .expect("WsApiServer inner not yet shared before install_executor_links");
        inner.executor_links = Some(links);
    }

    /// Join every connection this listener accepts to `set` (the
    /// orchestrator's tenant connections), so closing the set closes them.
    ///
    /// # Panics
    ///
    /// Panics if the inner state is already shared (called after `start`).
    pub fn install_connection_set(&mut self, set: crate::connection_set::ConnectionHook) {
        let inner = Arc::get_mut(&mut self.inner)
            .expect("WsApiServer inner not yet shared before install_connection_set");
        inner.connections = Some(set);
    }

    /// Install the seats every process of the tenant shares
    /// ([`SharedGuestSeats`]): guest admissions are decided there from now
    /// on. Call once, before [`Self::start`].
    ///
    /// # Panics
    ///
    /// Panics if seats were already installed.
    pub fn install_guest_seats(&self, seats: Arc<dyn SharedGuestSeats>) {
        assert!(
            self.inner.guests.shared.set(seats).is_ok(),
            "guest seats are installed once"
        );
    }

    /// Install a server-side unary RPC forwarder for replica mode (P1b).
    /// Call once before [`Self::start`] / [`Self::start_headless`].
    ///
    /// # Panics
    ///
    /// Panics if the inner state is already shared (called after `start`).
    pub fn install_forwarder(&mut self, forwarder: Arc<dyn crate::forward::ReplicaForwarder>) {
        let inner = Arc::get_mut(&mut self.inner)
            .expect("WsApiServer inner not yet shared before install_forwarder");
        inner.forwarder = Some(forwarder);
    }

    /// The bearer-token store configured on this listener, if any.
    #[must_use]
    pub fn token_store(&self) -> Option<&AsyncTokenStore> {
        self.inner.token_store.as_ref()
    }

    /// The mounted tenant's [`WorkspaceApi`], once startup is ready.
    #[must_use]
    pub fn api(&self) -> Option<&Arc<dyn WorkspaceApi>> {
        self.inner.dispatch.ready().map(|ready| &ready.api)
    }

    /// The mounted tenant's [`PrimaryReverseRegistry`], once startup is ready.
    #[must_use]
    pub fn reverse_registry(&self) -> Option<Arc<PrimaryReverseRegistry>> {
        self.inner
            .dispatch
            .ready()
            .map(|ready| ready.reverse_registry.clone())
    }

    /// The mounted tenant's [`EventBus`], once startup is ready.
    #[must_use]
    pub fn bus(&self) -> Option<&EventBus> {
        self.inner.dispatch.ready().map(|ready| &ready.bus)
    }

    /// Execute one forwarded unary JSON-RPC request frame on this (holder)
    /// server under the re-verified caller and credential context.
    ///
    /// Always runs with `is_tcp` as provided by the caller (which the
    /// `/internal/forward` handler clamps to `true`) and `is_local = false`.
    pub async fn dispatch_forwarded_unary(
        &self,
        raw_request: &str,
        caller: Caller,
        credential: Option<intent_core::caller::WireCredential>,
        desktop: Option<intent_core::desktop::DesktopConnection>,
        client_id: Option<intent_core::ClientId>,
        is_tcp: bool,
    ) -> Option<String> {
        self.dispatch_forwarded_unary_with_sessions(
            raw_request,
            caller,
            credential,
            desktop,
            client_id,
            None,
            is_tcp,
        )
        .await
        .0
    }

    /// Same as [`Self::dispatch_forwarded_unary`], also returning any
    /// `app.session.open` session IDs created by this call so the caller
    /// (holder `/internal/forward` peer link) can own their lifetime until
    /// `ParentConnDropped` instead of ending them immediately on return.
    #[expect(clippy::too_many_arguments)]
    pub async fn dispatch_forwarded_unary_with_sessions(
        &self,
        raw_request: &str,
        caller: Caller,
        credential: Option<intent_core::caller::WireCredential>,
        desktop: Option<intent_core::desktop::DesktopConnection>,
        mut client_id: Option<intent_core::ClientId>,
        hello: Option<crate::reverse::ReverseClientIdentity>,
        is_tcp: bool,
    ) -> (Option<String>, Vec<String>) {
        let Some(ready) = self.inner.dispatch.ready() else {
            return (None, Vec::new());
        };
        let (out_tx, mut out_rx) = conn::outbound_channel();
        let mut subs = ConnSubs::with_owned_rpc_tasks();
        subs.presence_registry = Some(ready.reverse_registry.as_ref().clone());
        // Use a closed dummy sender for ReverseChannel so daemon->client reverse
        // RPCs fail fast instead of writing reverse request frames into `out_tx`
        // and corrupting the unary reply (reverse forwarding is P4).
        let (rev_tx, rev_rx) = mpsc::channel(1);
        drop(rev_rx);
        let reverse = ReverseChannel::new(rev_tx)
            .with_administrator(caller.is_administrator())
            .with_member_authority(ready.api.clone(), Some(&caller));
        let reverse_guard =
            PrimaryReverseRegistry::new().register(reverse.clone(), ReverseTransport::Wss);
        let control = ready.control.clone();
        let pairing = ready.server_pairing_info.clone();
        let limiter = ready.rpc_limiter.clone();
        let api = ready.api.clone();
        let bus = ready.bus.clone();
        let origin = crate::context::RpcOrigin {
            transport: crate::context::RpcTransport::Forwarded,
            conn_id: None,
            client_id: client_id.clone(),
        };
        let _ = crate::context::with_rpc_origin(
            Some(origin),
            intent_core::desktop::with_connection(
                desktop,
                intent_core::caller::with_wire_credential(
                    credential,
                    crate::context::with_request_context(is_tcp, Some(caller), async {
                        if let Some(identity) = hello {
                            conn::bind_forwarded_hello(
                                identity,
                                client_id.as_ref(),
                                api.as_ref(),
                                &reverse,
                                &reverse_guard,
                                &mut subs,
                            )
                            .await;
                        }
                        crate::context::with_repository_frame(raw_request, || {
                            conn::process_frame(
                                raw_request,
                                &api,
                                &bus,
                                &out_tx,
                                &mut subs,
                                &reverse,
                                &reverse_guard,
                                control.as_ref(),
                                pairing.as_ref(),
                                &mut client_id,
                                false,
                                &limiter,
                            )
                        })
                        .await
                    }),
                ),
            ),
        )
        .await;
        let opened_sessions = subs.app.take_opened_session_ids();
        // Drop local senders so `recv_priority` completes as soon as any
        // detached slow-path RPC finishes (or immediately if answered inline
        // or dropped as a notification).
        drop(reverse_guard);
        drop(reverse);
        drop(out_tx);
        let Some(frame) = out_rx.recv_priority().await else {
            return (None, opened_sessions);
        };
        let text = (*frame).to_owned();
        if text.len() > crate::MAX_OUTBOUND_MESSAGE_BYTES {
            let rpc_id = serde_json::from_str::<serde_json::Value>(raw_request)
                .ok()
                .and_then(|v| v.get("id").cloned());
            if let Some(id) = rpc_id {
                return (
                    Some(crate::events::error_frame(
                        &id,
                        -32010,
                        "Oversized response",
                    )),
                    opened_sessions,
                );
            }
            return (None, opened_sessions);
        }
        (Some(text), opened_sessions)
    }

    /// Open a forwarded subscription channel (`agent.subscribe`,
    /// `agent.workers.subscribe`, `chat.subscribe`, `workspace.subscribe`) on
    /// this (holder) server.
    pub async fn open_forwarded_channel(
        &self,
        raw_request: &str,
        caller: Caller,
        credential: Option<intent_core::caller::WireCredential>,
        desktop: Option<intent_core::desktop::DesktopConnection>,
        mut client_id: Option<intent_core::ClientId>,
        is_tcp: bool,
    ) -> ForwardedChannelStart {
        let Some(ready) = self.inner.dispatch.ready() else {
            return ForwardedChannelStart::NotOpened(None);
        };
        let (out_tx, mut out_rx) = conn::outbound_channel();
        let mut subs = ConnSubs::default();
        let (rev_tx, rev_rx) = mpsc::channel(1);
        drop(rev_rx);
        let reverse = ReverseChannel::new(rev_tx)
            .with_administrator(caller.is_administrator())
            .with_member_authority(ready.api.clone(), Some(&caller));
        let reverse_guard =
            PrimaryReverseRegistry::new().register(reverse.clone(), ReverseTransport::Wss);
        let control = ready.control.clone();
        let pairing = ready.server_pairing_info.clone();
        let limiter = ready.rpc_limiter.clone();
        let api = ready.api.clone();
        let bus = ready.bus.clone();
        let origin = crate::context::RpcOrigin {
            transport: crate::context::RpcTransport::Forwarded,
            conn_id: None,
            client_id: client_id.clone(),
        };
        let _ = crate::context::with_rpc_origin(
            Some(origin),
            intent_core::desktop::with_connection(
                desktop,
                intent_core::caller::with_wire_credential(
                    credential,
                    crate::context::with_request_context(is_tcp, Some(caller), async {
                        crate::context::with_repository_frame(raw_request, || {
                            conn::process_frame(
                                raw_request,
                                &api,
                                &bus,
                                &out_tx,
                                &mut subs,
                                &reverse,
                                &reverse_guard,
                                control.as_ref(),
                                pairing.as_ref(),
                                &mut client_id,
                                false,
                                &limiter,
                            )
                        })
                        .await
                    }),
                ),
            ),
        )
        .await;
        drop(reverse_guard);
        drop(reverse);
        // Drop our local `out_tx`: only the spawned subscription forwarder task
        // inside `subs` still holds a clone, so `out_rx.recv()` returns `None`
        // the moment that forwarder task exits. Use non-blocking `try_recv_priority`
        // because channel fast-paths enqueue their ack inline and notifications
        // (`rpc_id == None`) enqueue no priority frame at all.
        drop(out_tx);
        let ack_frame = out_rx.try_recv_priority().map(|f| (*f).to_owned());
        if !subs.has_active_subs() {
            return ForwardedChannelStart::NotOpened(ack_frame);
        }
        let Some(ack) = ack_frame else {
            return ForwardedChannelStart::NotOpened(None);
        };
        let subscription_id = serde_json::from_str::<serde_json::Value>(&ack)
            .ok()
            .and_then(|v| v["result"]["subscriptionId"].as_str().map(str::to_owned))
            .unwrap_or_default();
        if subscription_id.is_empty() {
            return ForwardedChannelStart::NotOpened(Some(ack));
        }
        ForwardedChannelStart::Opened(Box::new(OpenedForwardedChannel {
            ack,
            subscription_id,
            out_rx,
            _subs: subs,
        }))
    }

    /// Open a forwarded `app.session.attach` session on this (holder) server.
    pub async fn open_forwarded_app_session(
        &self,
        raw_request: &str,
        caller: Caller,
        credential: Option<intent_core::caller::WireCredential>,
        desktop: Option<intent_core::desktop::DesktopConnection>,
        mut client_id: Option<intent_core::ClientId>,
        is_tcp: bool,
    ) -> ForwardedAppStart {
        let Some(ready) = self.inner.dispatch.ready() else {
            return ForwardedAppStart::Rejected(None);
        };
        let (out_tx, mut out_rx) = conn::outbound_channel();
        let mut subs = ConnSubs::default();
        let (rev_tx, rev_rx) = mpsc::channel(1);
        drop(rev_rx);
        let reverse = ReverseChannel::new(rev_tx)
            .with_administrator(caller.is_administrator())
            .with_member_authority(ready.api.clone(), Some(&caller));
        let reverse_guard =
            PrimaryReverseRegistry::new().register(reverse.clone(), ReverseTransport::Wss);
        let control = ready.control.clone();
        let pairing = ready.server_pairing_info.clone();
        let limiter = ready.rpc_limiter.clone();
        let api = ready.api.clone();
        let bus = ready.bus.clone();
        let origin = crate::context::RpcOrigin {
            transport: crate::context::RpcTransport::Forwarded,
            conn_id: None,
            client_id: client_id.clone(),
        };
        let _ = crate::context::with_rpc_origin(
            Some(origin),
            intent_core::desktop::with_connection(
                desktop,
                intent_core::caller::with_wire_credential(
                    credential,
                    crate::context::with_request_context(is_tcp, Some(caller), async {
                        crate::context::with_repository_frame(raw_request, || {
                            conn::process_frame(
                                raw_request,
                                &api,
                                &bus,
                                &out_tx,
                                &mut subs,
                                &reverse,
                                &reverse_guard,
                                control.as_ref(),
                                pairing.as_ref(),
                                &mut client_id,
                                false,
                                &limiter,
                            )
                        })
                        .await
                    }),
                ),
            ),
        )
        .await;
        // Non-blocking priority drain: `app_conn::handle_attach` answers inline
        // and emits no frame for a notification (`rpc_id == None`).
        let ack_frame = out_rx.try_recv_priority().map(|f| (*f).to_owned());
        if subs.app.bound().is_none() {
            return ForwardedAppStart::Rejected(ack_frame);
        }
        let ack = ack_frame.unwrap_or_default();
        let end_rx = subs.app.end_signal();
        ForwardedAppStart::Attached(Box::new(OpenedForwardedAppSession {
            ack,
            api,
            bus,
            limiter,
            out_tx,
            out_rx: Some(out_rx),
            subs,
            reverse,
            reverse_guard,
            client_id,
            end_rx,
        }))
    }

    /// Open a forwarded stream (`host.execStream`, `terminal.create`,
    /// `remoteLinkTraffic.start`) on this (holder) server (P3b).
    ///
    /// Subscribes to the holder's [`EventBus`] BEFORE executing the RPC so
    /// fast initial output chunks are never missed.
    #[expect(clippy::too_many_arguments)]
    pub async fn open_forwarded_stream(
        &self,
        method: &str,
        raw_request: &str,
        caller: Caller,
        credential: Option<intent_core::caller::WireCredential>,
        desktop: Option<intent_core::desktop::DesktopConnection>,
        client_id: Option<intent_core::ClientId>,
        is_tcp: bool,
    ) -> ForwardedStreamStart {
        let Some(kind) = crate::forward::ForwardStreamKind::from_open_method(method) else {
            return ForwardedStreamStart::Response(None);
        };
        let Some(ready) = self.inner.dispatch.ready() else {
            return ForwardedStreamStart::Response(None);
        };
        let event_types = match kind {
            crate::forward::ForwardStreamKind::HostExecStream => {
                vec!["host:exec:*".to_owned()]
            }
            crate::forward::ForwardStreamKind::Terminal => {
                vec!["terminal:*".to_owned()]
            }
            crate::forward::ForwardStreamKind::RemoteLinkTraffic => {
                vec![intent_core::events::REMOTE_LINK_TRAFFIC_RECORDS.to_owned()]
            }
        };
        let subscription = ready.bus.subscribe(intent_services::SubscriptionFilter {
            event_types,
            workspace_id: None,
            batch_window: None,
            member_execution_events: true,
            ..Default::default()
        });

        let reply = self
            .dispatch_forwarded_unary(raw_request, caller, credential, desktop, client_id, is_tcp)
            .await;
        let Some(ack) = reply else {
            return ForwardedStreamStart::Response(None);
        };
        let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&ack) else {
            return ForwardedStreamStart::Response(Some(ack));
        };
        let Some(result) = parsed.get("result") else {
            return ForwardedStreamStart::Response(Some(ack));
        };
        let resource_id = match kind {
            crate::forward::ForwardStreamKind::HostExecStream => {
                let Some(id) = result.get("requestId").and_then(serde_json::Value::as_str) else {
                    return ForwardedStreamStart::Response(Some(ack));
                };
                id.to_owned()
            }
            crate::forward::ForwardStreamKind::Terminal => {
                let Some(id) = result.get("terminalId").and_then(serde_json::Value::as_str) else {
                    return ForwardedStreamStart::Response(Some(ack));
                };
                id.to_owned()
            }
            crate::forward::ForwardStreamKind::RemoteLinkTraffic => String::new(),
        };

        ForwardedStreamStart::Opened(OpenedForwardedStream {
            ack,
            kind,
            resource_id,
            subscription,
        })
    }

    /// Drive one forwarded `/internal/tunnel` WebSocket on this (holder) server
    /// using the exact same TCP loopback mux and authority checks as direct `/tunnel`.
    /// Sending a reason on `policy_close` flushes a `1008 Policy Violation` close
    /// frame before tearing down the socket.
    pub async fn run_forwarded_tunnel<S>(
        &self,
        ws: WebSocketStream<S>,
        caller: Caller,
        guest_workspace: Option<intent_core::WorkspaceId>,
        policy_close: tokio::sync::oneshot::Receiver<&'static str>,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let Some(ready) = self.inner.dispatch.ready() else {
            return;
        };
        let (_cmd_tx, cmd_rx) = mpsc::channel::<ConnCmd>(8);
        let last_pong = Arc::new(AtomicI64::new(mono_ms()));
        let binding = guest_workspace.map(|workspace_id| crate::tunnel::GuestBinding {
            changes: Some(ready.bus.subscribe(intent_services::SubscriptionFilter {
                event_types: vec![
                    intent_core::events::SCRIPT_STATE.to_string(),
                    intent_core::events::SCRIPT_CHANGED.to_string(),
                    intent_core::events::WORKSPACE_UPDATED.to_string(),
                    intent_core::events::WORKSPACE_DELETED.to_string(),
                ],
                workspace_id: Some(workspace_id.to_string()),
                batch_window: None,
                ..Default::default()
            })),
            workspace_id,
        });
        let authority = if caller.is_administrator() {
            None
        } else {
            caller
                .principal_id()
                .cloned()
                .map(|principal_id| crate::tunnel::MemberAuthority {
                    api: ready.api.clone(),
                    principal_id,
                    revocations: ready.api.subscribe_principal_revocations(),
                    guest: binding,
                })
        };
        crate::tunnel::run_tunnel_connection_with_policy_close(
            ws,
            cmd_rx,
            last_pong,
            self.inner.tunnel_limits,
            authority,
            None,
            Some(policy_close),
        )
        .await;
    }

    /// Start the listener, returning the bound port (single-flight).
    ///
    /// # Errors
    ///
    /// Returns the underlying I/O error if binding the listener fails.
    pub async fn start(&self) -> std::io::Result<u16> {
        self.inner.start(None).await
    }

    /// Select consecutively from `base_port` through 65535, retaining every
    /// socket while `persist` commits the assignment before serving. A successful
    /// assignment is reused on subsequent starts of this server.
    ///
    /// # Errors
    /// Returns bind, cancellation, or persistence errors without serving.
    pub async fn start_with_port_assignment(
        &self,
        persist: impl Fn(u16) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> std::io::Result<u16> {
        self.start_with_cancellable_port_assignment(persist, || false)
            .await
    }

    /// Like `start_with_port_assignment`, with caller cancellation checked before
    /// every bind attempt and before persistence/readiness. The predicate must
    /// retain the caller's original cancellation state even if transport stop
    /// completes before this start future is first polled.
    ///
    /// # Errors
    /// Returns bind, cancellation, or persistence errors without serving.
    pub async fn start_with_cancellable_port_assignment(
        &self,
        persist: impl Fn(u16) -> std::io::Result<()> + Send + Sync + 'static,
        cancelled: impl Fn() -> bool + Send + Sync + 'static,
    ) -> std::io::Result<u16> {
        self.inner
            .start(Some(crate::lifecycle::PortAssignment {
                persist: Arc::new(persist),
                cancelled: Arc::new(cancelled),
            }))
            .await
    }

    /// Start heartbeat and record `port` / `bound_addresses` without binding
    /// a TCP socket of its own (for a shared multi-tenant listener).
    pub async fn start_headless(&self, port: u16, bound_addresses: Vec<IpAddr>) {
        self.inner.start_headless(port, bound_addresses).await;
    }

    /// Handle an already-accepted stream whose HTTP upgrade head has been
    /// parsed by a front-end multi-tenant listener. `client_ip` is the
    /// effective client IP (the TCP peer on public connections, or the trusted
    /// forwarded IP on the router mTLS hop).
    ///
    /// # Errors
    ///
    /// Propagates underlying I/O errors during the HTTP/WebSocket handshake.
    pub async fn handle_accepted_stream<S>(
        &self,
        stream: S,
        head: ParsedUpgradeHead,
        client_ip: IpAddr,
    ) -> std::io::Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let epoch = self.inner.executor_links.as_ref().map_or(0, |l| l.epoch());
        self.inner
            .clone()
            .handle_parsed_head(stream, head, epoch, Some(client_ip), None)
            .await
    }

    /// [`Self::handle_accepted_stream`] for a multi-tenant listener that
    /// says which tenant it selected and over which hop. A cloud tenant
    /// admits Intent cloud sign-ins only with a [`AcceptedHop`] naming the
    /// router mTLS hop.
    ///
    /// # Errors
    ///
    /// Propagates underlying I/O errors during the HTTP/WebSocket handshake.
    pub async fn handle_accepted_stream_via<S>(
        &self,
        stream: S,
        head: ParsedUpgradeHead,
        client_ip: IpAddr,
        hop: AcceptedHop,
    ) -> std::io::Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let epoch = self.inner.executor_links.as_ref().map_or(0, |l| l.epoch());
        self.inner
            .clone()
            .handle_parsed_head(stream, head, epoch, Some(client_ip), Some(hop))
            .await
    }

    /// Gracefully stop the listener (idempotent).
    pub async fn stop(&self) {
        self.inner.stop().await;
    }

    /// The bound port, or `None` when not currently running.
    pub async fn bound_port(&self) -> Option<u16> {
        self.inner.state.lock().await.port
    }

    /// The addresses the running listener serves right now — the configured
    /// set minus any not yet available on this machine (a Tailscale address
    /// before Tailscale is up). Empty while stopped.
    ///
    /// # Panics
    ///
    /// Panics if the bound-set mutex is poisoned.
    #[must_use]
    pub fn bound_addresses(&self) -> Vec<IpAddr> {
        self.inner
            .bound
            .lock()
            .expect("ws bound set poisoned")
            .clone()
    }

    /// Record a newly bound address after partial-bind recovery (used by a
    /// shared multi-tenant listener when a skipped public interface comes up).
    ///
    /// # Panics
    ///
    /// Panics if the bound-set mutex is poisoned.
    pub fn add_bound_address(&self, addr: IpAddr) {
        let mut bound = self.inner.bound.lock().expect("ws bound set poisoned");
        if !bound.contains(&addr) {
            bound.push(addr);
        }
    }

    /// The number of currently-connected WebSocket clients (the `/health` count).
    ///
    /// # Panics
    ///
    /// Panics if the client-set mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn client_count(&self) -> usize {
        self.inner
            .clients
            .lock()
            .expect("ws clients poisoned")
            .len()
    }

    /// The number of currently-connected guest WebSocket clients (the `/health` count).
    #[must_use]
    pub fn guest_connections(&self) -> usize {
        self.inner.guests.connections()
    }

    /// The pinned SHA-256 certificate fingerprint (colon-separated hex), or
    /// `None` when running in insecure dev mode without a TLS certificate.
    #[must_use]
    pub fn fingerprint(&self) -> Option<&str> {
        self.inner.fingerprint.as_deref()
    }

    /// Whether the listener is running in insecure (plain-`ws://`, no bearer
    /// auth) dev mode. Used by `system.status` so remote clients see the
    /// real TLS posture rather than a phantom fingerprint.
    #[must_use]
    pub fn is_insecure(&self) -> bool {
        self.inner.acceptor.is_none()
    }
}

impl std::ops::Deref for WsInner {
    type Target = crate::startup::ReadyServices;
    fn deref(&self) -> &Self::Target {
        self.dispatch
            .ready()
            .expect("ordinary dispatch requires readiness")
    }
}

impl WsInner {
    /// Admit an Intent cloud sign-in on a cloud tenant, or say how to
    /// refuse it: only over the router mTLS hop (`403` otherwise), only
    /// once the tenant is ready (`503`), only with `Authorization: Bearer`
    /// (a `?token=` query or a bearer subprotocol is `401`), then
    /// [`WorkspaceApi::cloud_admit`].
    async fn admit_cloud(
        &self,
        hop: Option<&AcceptedHop>,
        ready: bool,
        authorization: Option<&str>,
        target: &str,
        ws_protocols: &[String],
    ) -> std::result::Result<intent_core::cloud_session::CloudAdmission, (u16, &'static str)> {
        let Some(hop) = hop.filter(|hop| hop.router_mtls) else {
            return Err((403, "Forbidden"));
        };
        if !ready {
            return Err((503, "Service Unavailable"));
        }
        let smuggled = crate::auth::query_param(target, "token").is_some()
            || ws_protocols.iter().any(|p| {
                p.get(..BEARER_SUBPROTOCOL_PREFIX.len())
                    .is_some_and(|head| head.eq_ignore_ascii_case(BEARER_SUBPROTOCOL_PREFIX))
            });
        let token = crate::auth::extract_bearer_token(authorization);
        let (Some(token), false) = (token, smuggled) else {
            return Err((401, "Unauthorized"));
        };
        self.api
            .cloud_admit(token, hop.tenant.clone())
            .await
            .map_err(intent_core::cloud_session::CloudRefusal::http_status)
    }

    /// Accept TCP connections until `shutdown` fires. When a TLS acceptor is
    /// configured the raw TCP stream is first wrapped in TLS (production posture,
    /// `wss://`); in insecure dev mode the plain TCP stream drives the HTTP
    /// upgrade directly (`ws://`). A failed accept is logged, never fatal
    /// (post-bind durable error handler); descriptor exhaustion backs off with
    /// jitter instead of spinning (intent-hq/intent#4390). Dropping the
    /// listener on exit frees the port before `stop()` returns.
    pub(crate) async fn accept_loop(
        self: Arc<Self>,
        listener: TcpListener,
        mut shutdown: oneshot::Receiver<()>,
    ) {
        let mut backoff = AcceptBackoff::default();
        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                accepted = listener.accept() => match accepted {
                    Ok((tcp, peer)) => {
                        if let Some(failures) = backoff.on_success() {
                            tracing::info!(failures, "ws accept recovered");
                        }
                        let me = self.clone();
                        // Taken at accept, before `stop()` can advance it, so
                        // an executor connection accepted before a stop can
                        // never bind after it.
                        let epoch = me.executor_links.as_ref().map_or(0, |l| l.epoch());
                        let peer_ip = peer.ip();
                        tokio::spawn(async move {
                            let _ = tcp.set_nodelay(true);
                            let result = match me.acceptor.clone() {
                                Some(acceptor) => match acceptor.accept(tcp).await {
                                    Ok(tls) => me.handle_conn(tls, epoch, Some(peer_ip)).await,
                                    Err(e) => Err(e),
                                },
                                None => me.handle_conn(tcp, epoch, Some(peer_ip)).await,
                            };
                            if let Err(e) = result {
                                tracing::debug!(client_ip = %peer_ip, error = %e, "ws connection setup failed");
                            }
                        });
                    }
                    Err(e) => match backoff.on_error(&e) {
                        AcceptFailure::Backoff { delay, streak, warn } => {
                            if warn {
                                tracing::warn!(
                                    error = %e,
                                    streak,
                                    delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                                    "ws accept failed: out of descriptors, backing off"
                                );
                            }
                            if sleep_unless_shutdown(delay, &mut shutdown).await {
                                break;
                            }
                        }
                        AcceptFailure::Other => tracing::warn!(error = %e, "ws accept failed"),
                    },
                }
            }
        }
        tracing::info!("intentd WSS listener stopped");
    }

    /// Ping every client each interval; terminate any that has not ponged within
    /// the timeout, cleaning up its subscriptions (port of `startHeartbeat`).
    ///
    /// Staleness is measured on the monotonic clock ([`mono_ms`]), so time the
    /// host spends suspended (or wall-clock skew) never counts against a
    /// client's pong deadline (intent-hq/intent#3712).
    pub(crate) async fn heartbeat_loop(self: Arc<Self>) {
        let mut tick = tokio::time::interval(self.heartbeat_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let timeout_ms = i64::try_from(self.heartbeat_timeout.as_millis()).unwrap_or(i64::MAX);
        loop {
            tick.tick().await;
            let now = mono_ms();
            let reap = self.heartbeat_gate.as_ref().is_none_or(|g| *g.borrow());
            let snapshot: Vec<(u64, i64, mpsc::Sender<ConnCmd>, AbortHandle)> = {
                let map = self.clients.lock().expect("ws clients poisoned");
                map.iter()
                    .map(|(id, h)| {
                        (
                            *id,
                            h.last_pong.load(Ordering::Relaxed),
                            h.cmd_tx.clone(),
                            h.abort.clone(),
                        )
                    })
                    .collect()
            };
            for (id, last_pong, cmd_tx, abort) in snapshot {
                if reap && now - last_pong > timeout_ms {
                    abort.abort();
                    self.deregister(id);
                    tracing::debug!(client = id, "ws client heartbeat timeout; terminated");
                } else {
                    let _ = cmd_tx.try_send(ConnCmd::Ping);
                }
            }
        }
    }

    /// Parse the HTTP head from an established stream (TLS or plain TCP), and
    /// either answer `/health`, reject a bad `/ws` upgrade (401/403/404), or
    /// perform the WebSocket handshake and start the connection loop.
    async fn handle_conn<S>(
        self: Arc<Self>,
        mut stream: S,
        epoch: u64,
        client_ip: Option<IpAddr>,
    ) -> std::io::Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let raw = read_request_head(&mut stream).await?;
        let Some(head) = parse_upgrade_head(&raw) else {
            return reject(&mut stream, 400, "Bad Request").await;
        };
        self.handle_parsed_head(stream, head, epoch, client_ip, None)
            .await
    }

    async fn handle_parsed_head<S>(
        self: Arc<Self>,
        mut stream: S,
        head: ParsedUpgradeHead,
        epoch: u64,
        client_ip: Option<IpAddr>,
        hop: Option<AcceptedHop>,
    ) -> std::io::Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        if head.method.eq_ignore_ascii_case("GET") && head.path == "/health" {
            return self.write_health(&mut stream).await;
        }
        // Readiness is read once per upgrade: the node-mode decision and the
        // bootstrap/ordinary split below must see the same dispatch, or
        // startup finishing between two reads would let a refused path take
        // an ordinary connection.
        let (ready, node_mode, cloud_api, api_allow_head_execution) = match self.dispatch.ready() {
            Some(ready) => (
                true,
                ready.api.node_mode(),
                ready.api.tenant_kind().is_cloud(),
                ready.api.host_isolation_policy().allow_head_execution,
            ),
            None => (false, false, false, true),
        };
        // A cloud tenant (monorepo cloud accounts design §6.8) is known from
        // the listener's options before startup finishes, and from the ready
        // services after.
        let cloud = self.tenant_kind.is_cloud() || cloud_api;
        let allow_head_execution =
            !cloud && self.head_execution.is_allowed() && api_allow_head_execution;
        // Node mode serves only `NODE_MODE_HTTP_PATHS` (health, the JSON-RPC
        // socket and the executor link); the guest invite endpoint and the
        // preview tunnel belong to the orchestration node mode turns off. One
        // gate ahead of every route. A not-yet-ready upgrade goes to the
        // bootstrap seat, which serves only `/ws` with the startup status.
        if node_mode && !crate::catalog::node_mode_serves_path(head.path.as_str()) {
            return reject(&mut stream, 403, "Forbidden").await;
        }
        if head.path == intent_core::node_invite::CLAIM_PATH {
            return self
                .claim_upgrade(stream, head.has_origin, head.ws_key)
                .await;
        }
        if head.path == crate::node_link::MEDIA_PATH {
            return self.executor_media(stream, head, epoch).await;
        }
        if head.path == crate::node_link::LINK_PATH || head.path == crate::node_link::GIT_PATH {
            return self
                .executor_upgrade(
                    stream,
                    executor::ExecutorRequest {
                        path: head.path.as_str(),
                        authorization: head.authorization.as_deref(),
                        has_origin: head.has_origin,
                        key: head.ws_key,
                        headers: &head.binding_headers,
                        epoch,
                    },
                )
                .await;
        }
        if head.path.starts_with(crate::media::MEDIA_PATH_PREFIX) {
            if !self.enabled {
                return reject(&mut stream, 403, "Forbidden").await;
            }
            if !ready {
                return startup::unavailable(&mut stream).await;
            }
            if self
                .connections
                .as_ref()
                .is_some_and(ConnectionHook::is_closed)
            {
                return reject(&mut stream, 503, "Service Unavailable").await;
            }
            let expected_tenant = hop
                .as_ref()
                .map(|h| h.tenant.clone())
                .or_else(|| Some(self.api.media_tenant_id()));
            let ctx = crate::media::MediaServeContext {
                api: self.api.clone(),
                limiter: self.media_limiter.clone(),
                origin_policy: self.origin_policy.clone(),
                token_store: self.token_store.clone(),
                auth_enabled: self.auth_enabled,
                is_uds: false,
                is_cloud: cloud,
                router_mtls: hop.as_ref().is_some_and(|h| h.router_mtls),
                expected_tenant,
                connections: self.connections.clone(),
            };
            return crate::media::serve_media_http(stream, head, ctx).await;
        }
        let target = head.target.as_str();
        let path = head.path.as_str();
        let origin = head.origin;
        let authorization = head.authorization;
        let ws_key = head.ws_key;
        let ws_extensions = head.ws_extensions;
        if path != "/ws" && path != "/tunnel" && path != INVITE_PATH {
            return reject(&mut stream, 404, "Not Found").await;
        }
        // A cloud tenant serves no guest invite endpoint (`404`: invites
        // live in the account API) and no preview tunnel (`403`: it reaches
        // the shared server's loopback), whatever credential is offered.
        if cloud {
            match crate::catalog::cloud_tenant_refused_path(path) {
                Some(404) => return reject(&mut stream, 404, "Not Found").await,
                Some(_) => return reject(&mut stream, 403, "Forbidden").await,
                None => {}
            }
        }
        // Self-hosted orchestrators refuse `/tunnel` to pod loopback by default
        // unless `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1` is explicitly
        // enabled for single-host deployments.
        if path == "/tunnel" && !allow_head_execution {
            return reject_with_body(
                &mut stream,
                403,
                "Forbidden",
                intent_core::TUNNEL_ORCHESTRATOR_REFUSAL_BODY,
            )
            .await;
        }
        // §5.3 upgrade gate (shared by `/ws`, `/tunnel` and `/invite`):
        // enable flag, origin allow-list, then bearer token.
        if !self.enabled {
            return reject(&mut stream, 403, "Forbidden").await;
        }
        if !self.origin_policy.is_allowed(origin.as_deref()) {
            tracing::debug!(
                client_ip = ?client_ip,
                origin = ?origin,
                path,
                "ws upgrade rejected: disallowed origin"
            );
            return reject(&mut stream, 403, "Forbidden").await;
        }
        // A cloud tenant admits only Intent cloud sign-ins (monorepo cloud
        // accounts design §6.2, §6.8), and only over the router mTLS hop:
        // the legacy owner token, per-principal bearer credentials,
        // `?token=`, a bearer subprotocol and the credential-less dev seat
        // never admit a client, before startup finishes or after.
        let cloud_admission = if cloud {
            match self
                .admit_cloud(
                    hop.as_ref(),
                    ready,
                    authorization.as_deref(),
                    target,
                    &head.ws_protocols,
                )
                .await
            {
                Ok(admission) => Some(admission),
                Err((status, reason)) => {
                    tracing::debug!(client_ip = ?client_ip, path, status, "ws upgrade refused: cloud tenant");
                    return reject(&mut stream, status, reason).await;
                }
            }
        } else {
            None
        };
        if !ready {
            return self
                .bootstrap_upgrade(stream, path, target, authorization.as_deref(), ws_key)
                .await;
        }
        // A closed connection set (the orchestrator tenant's, after its
        // fence) admits nothing: refused before the `101`, so no frame of a
        // late connection reaches the router.
        if self
            .connections
            .as_ref()
            .is_some_and(ConnectionHook::is_closed)
        {
            return reject(&mut stream, 503, "Service Unavailable").await;
        }
        // `/invite` (multiplayer w4): the ONE unauthenticated endpoint. It
        // has no bearer token by construction — the invitee holds only the
        // link — so it skips credential resolution and gets a dedicated loop
        // that serves `invite.inspect` / `invite.accept` / `invite.challenge`
        // / `invite.prove` and nothing else. Bounded: the accept
        // is refused with 503 once `MAX_INVITE_CONNECTIONS` permits are held;
        // the permit is taken atomically here, before the `101`, and rides
        // with the connection task so an aborted (heartbeat-reaped) task
        // returns it like a clean exit does.
        if path == INVITE_PATH {
            let Some(key) = ws_key else {
                return reject(&mut stream, 400, "Bad Request").await;
            };
            let Ok(permit) = self.invite_permits.clone().try_acquire_owned() else {
                return reject(&mut stream, 503, "Service Unavailable").await;
            };
            let accept = derive_accept_key(key.as_bytes());
            let response = format!(
                "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
            );
            stream.write_all(response.as_bytes()).await?;
            stream.flush().await?;
            let config = WebSocketConfig::default()
                .max_message_size(Some(MAX_INVITE_MESSAGE_BYTES))
                .max_frame_size(Some(MAX_INVITE_MESSAGE_BYTES));
            let ws = WebSocketStream::from_raw_socket(stream, Role::Server, Some(config)).await;
            self.spawn_invite_connection(ws, permit);
            return Ok(());
        }
        // The credential resolved at the gate binds the connection's caller
        // for its whole lifetime (multiplayer w1): the legacy file token is
        // the primary user, a hashed per-principal credential its principal.
        // Identity is never taken from `client.hello`. The insecure dev seat
        // (auth off) is the local user, exactly like UDS.
        // Subscribe before admission so an upgrade racing revocation cannot
        // miss it. A cloud sign-in was admitted earlier, before this
        // subscription: its session and role re-check, every 2 s, covers
        // that gap.
        let revocations = self.api.subscribe_principal_revocations();
        let admitted = if let Some(admission) = cloud_admission {
            Some(crate::auth::AdmittedCredential::cloud(admission))
        } else if self.auth_enabled {
            // Keychain-backed token reads can stall on a locked/prompting OS
            // keychain; [`AsyncTokenStore`] offloads to the blocking pool with
            // a bounded per-call timeout + single-flight cache so a hung
            // upgrade never wedges the accept loop or delays other connections.
            let resolved = match (
                self.token_store.as_ref(),
                extract_token(authorization.as_deref(), target),
            ) {
                (Some(store), Some(t)) => {
                    let rotation = crate::auth::LegacyRotation::new(store, &t);
                    validate_token(store, self.api.as_ref(), &t)
                        .await
                        .map(|resolved| crate::auth::AdmittedCredential::new(resolved, t, rotation))
                }
                _ => None,
            };
            let Some(resolved) = resolved else {
                return reject(&mut stream, 401, "Unauthorized").await;
            };
            Some(resolved)
        } else {
            None
        };
        let credential = admitted
            .as_ref()
            .map_or(ResolvedCredential::Legacy, |c| c.resolved.clone());
        let principal_credential = matches!(
            credential,
            ResolvedCredential::Principal(_) | ResolvedCredential::Cloud(_)
        );
        let cloud_credential = matches!(credential, ResolvedCredential::Cloud(_));
        let caller = credential.into_caller(self.api.as_ref()).await;
        if principal_credential && caller.is_none() {
            return reject(&mut stream, 401, "Unauthorized").await;
        }
        // A replica without forwarding opens no tunnel: it reaches loopback ports
        // of the lease holder's host. When `INTENTD_SERVER_FORWARDING=1`, the
        // replica authenticates here and dials `/internal/tunnel` on the holder.
        if path == "/tunnel" && self.api.is_replica() && self.forwarder.is_none() {
            return reject(&mut stream, 403, "Forbidden").await;
        }
        // Members have the owner's loopback preview reach and ignore
        // `workspaceId`. A workspace guest is admitted only with
        // `workspaceId` naming a workspace it is a current member of
        // (`guestServicePreview: 1`); the connection stays bound to that
        // workspace, and each `OPEN` is checked fresh. Hello fields cannot
        // alter credential-derived authority.
        let mut guest_workspace = None;
        if let Some(ip) = client_ip {
            tracing::debug!(client_ip = %ip, path, "ws upgrade admitted");
        }
        if path == "/tunnel" {
            if let Some(Caller::Wire {
                principal_id,
                host_role: intent_core::HostRole::Guest,
            }) = caller.as_ref()
            {
                let Some(workspace_id) = crate::auth::query_param(target, "workspaceId")
                    .map(intent_core::WorkspaceId::from)
                else {
                    return reject(&mut stream, 403, "Forbidden").await;
                };
                if self
                    .api
                    .guest_preview_admit(principal_id.clone(), workspace_id.clone())
                    .await
                    .is_err()
                {
                    return reject(&mut stream, 403, "Forbidden").await;
                }
                guest_workspace = Some(workspace_id);
            }
        }
        // Guest connection caps: a per-principal credential takes a
        // listener-wide seat (`sharing.maxGuestConnections`) and one of its
        // own (`sharing.maxConnectionsPerGuest`) here, before the `101`;
        // both are refused with 503. The seats ride with the connection task
        // so an aborted (heartbeat-reaped) task returns them like a clean
        // exit does. The legacy token — the primary — is never counted.
        // A cloud tenant's members are the org's people, not guests: the
        // guest caps do not count them.
        let guest = match &caller {
            Some(Caller::Wire {
                principal_id,
                host_role: intent_core::HostRole::Member | intent_core::HostRole::Guest,
            }) if !cloud_credential => {
                let Some(admission) = self.guests.admit_connection(principal_id).await else {
                    return reject_guest_cap_spent(&mut stream).await;
                };
                Some(admission)
            }
            _ => None,
        };
        let Some(key) = ws_key else {
            return reject(&mut stream, 400, "Bad Request").await;
        };
        // On a replica with forwarding enabled, dial `/internal/tunnel` on the
        // holder BEFORE sending `101 Switching Protocols` so pre-upgrade auth
        // rejections or holder unavailability surface as clean HTTP errors.
        let forwarded_tunnel = if path == "/tunnel" && self.api.is_replica() {
            let Some(forwarder) = self.forwarder.as_ref() else {
                return reject(&mut stream, 403, "Forbidden").await;
            };
            let credential_binding = admitted
                .as_ref()
                .and_then(|a| a.binding(self.token_store.as_ref(), caller.as_ref()?));
            let req = crate::forward::ForwardTunnelRequest {
                caller: caller.clone(),
                credential: credential_binding,
                guest_workspace: guest_workspace.clone(),
                client_ip,
            };
            match forwarder.open_tunnel(req).await {
                crate::forward::ForwardTunnelOutcome::Opened(handle) => Some(handle),
                crate::forward::ForwardTunnelOutcome::Rejected { status, reason } => {
                    return reject(&mut stream, status, reason).await;
                }
            }
        } else {
            None
        };
        let accept = derive_accept_key(key.as_bytes());
        // RFC 7692 permessage-deflate: negotiate the client's
        // `Sec-WebSocket-Extensions` offer(s). When an offer is accepted the
        // agreed parameters are echoed in the 101 response and the socket is
        // built with the negotiated compression context; when the client
        // offers nothing (or nothing acceptable) no header is emitted and the
        // connection is a plain uncompressed WebSocket, exactly as before.
        let (extensions, extensions_header) = negotiate_extensions(&ws_extensions);
        let mut response = format!(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n"
        );
        if let Some(value) = &extensions_header {
            let _ = write!(response, "Sec-WebSocket-Extensions: {value}\r\n");
        }
        response.push_str("\r\n");
        stream.write_all(response.as_bytes()).await?;
        stream.flush().await?;
        // Explicit inbound size limits (monorepo#472): cap a whole message at
        // the shared transport limit, and raise `max_frame_size` (tungstenite
        // default 16 MiB) to the same value so a legitimate large payload sent
        // as a single unfragmented frame is still accepted. Over-limit frames
        // fail fast on the frame header, without buffering the payload.
        // `/tunnel` gets a much smaller cap: the 40 MiB limit is sized for
        // JSON-RPC envelopes, while tunnel frames are bounded per-`DATA` so
        // the frame-count relay queues cannot buffer GiBs of payload.
        let max_message = if path == "/tunnel" {
            crate::tunnel::MAX_TUNNEL_MESSAGE_BYTES
        } else {
            crate::MAX_INBOUND_MESSAGE_BYTES
        };
        let config = WebSocketConfig::default()
            .max_message_size(Some(max_message))
            .max_frame_size(Some(max_message));
        let ws = if extensions_header.is_some() {
            WebSocketStream::from_raw_socket_with_extensions(
                stream,
                Role::Server,
                Some(config),
                extensions,
            )
            .await
        } else {
            WebSocketStream::from_raw_socket(stream, Role::Server, Some(config)).await
        };
        if let Some(ip) = client_ip {
            tracing::debug!(client_ip = %ip, path, "ws upgrade admitted");
        }
        if path == "/tunnel" {
            if let Some(tunnel_handle) = forwarded_tunnel {
                let principal_id = caller
                    .as_ref()
                    .filter(|c| !c.is_administrator())
                    .and_then(|c| c.principal_id().cloned());
                self.spawn_forwarded_tunnel_connection(
                    ws,
                    tunnel_handle,
                    guest,
                    principal_id,
                    revocations,
                    admitted.and_then(|c| c.rotation),
                );
            } else {
                self.spawn_tunnel_connection(
                    ws,
                    caller,
                    guest,
                    revocations,
                    admitted.and_then(|c| c.rotation),
                    guest_workspace,
                );
            }
        } else {
            let effective_ip = client_ip.unwrap_or(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
            self.spawn_connection(ws, caller, guest, revocations, admitted, effective_ip);
        }
        Ok(())
    }

    /// Write the plain `GET /health` response and close.
    async fn write_health<W>(&self, stream: &mut W) -> std::io::Result<()>
    where
        W: AsyncWrite + Unpin,
    {
        if self.dispatch.ready().is_none() {
            let phase = self.dispatch.status().snapshot().phase;
            let body = if phase == intent_core::startup::StartupPhase::Failed {
                "{\"status\":\"failed\"}"
            } else {
                "{\"status\":\"starting\"}"
            };
            let response = format!("HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            stream.write_all(response.as_bytes()).await?;
            return stream.shutdown().await;
        }
        let count = self.clients.lock().expect("ws clients poisoned").len();
        let guests = self.guests.connections();
        let body =
            format!("{{\"status\":\"ok\",\"clients\":{count},\"guestConnections\":{guests}}}");
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await?;
        stream.flush().await?;
        let _ = stream.shutdown().await;
        Ok(())
    }

    /// Register a new client and spawn its connection loop. `caller` is the
    /// principal binding resolved at the upgrade gate, fixed for the life of
    /// the connection; `guest` is the guest-cap admission a per-principal
    /// credential took there, owned by the task's future so it is released
    /// when the loop returns *and* when the reaper aborts the task.
    fn spawn_connection<S>(
        self: &Arc<Self>,
        ws: WebSocketStream<S>,
        caller: Option<Caller>,
        guest: Option<GuestAdmission>,
        revocations: Option<tokio::sync::broadcast::Receiver<intent_core::PrincipalRevocation>>,
        admitted: Option<crate::auth::AdmittedCredential>,
        client_ip: IpAddr,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        // Checked again here: the set may have closed during the upgrade.
        if self.set_closed() {
            return;
        }
        let id = GLOBAL_CLIENT_ID.fetch_add(1, Ordering::Relaxed);
        let (cmd_tx, cmd_rx) = mpsc::channel::<ConnCmd>(8);
        let last_pong = Arc::new(AtomicI64::new(mono_ms()));
        let handle = tokio::spawn({
            let this = self.clone();
            let last_pong = last_pong.clone();
            async move {
                let mut guest = guest;
                let connection = this.clone().connection_loop(
                    id,
                    ws,
                    cmd_rx,
                    last_pong,
                    caller,
                    revocations,
                    admitted,
                    client_ip,
                );
                if until_seat_lost(&mut guest, connection).await {
                    this.deregister(id);
                }
            }
        });
        self.insert_client(id, cmd_tx, last_pong, handle.abort_handle());
    }

    /// Register a new `/tunnel` client and spawn its mux loop. Tunnel
    /// connections live in the same registry as `/ws` clients, so the
    /// heartbeat reaper, `stop()` shutdown close, and the `/health` count all
    /// cover them identically.
    fn spawn_tunnel_connection<S>(
        self: &Arc<Self>,
        ws: WebSocketStream<S>,
        caller: Option<Caller>,
        guest: Option<GuestAdmission>,
        revocations: Option<tokio::sync::broadcast::Receiver<intent_core::PrincipalRevocation>>,
        rotation: Option<crate::auth::LegacyRotation>,
        guest_workspace: Option<intent_core::WorkspaceId>,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        // Checked again here: the set may have closed during the upgrade.
        if self.set_closed() {
            return;
        }
        let id = GLOBAL_CLIENT_ID.fetch_add(1, Ordering::Relaxed);
        let (cmd_tx, cmd_rx) = mpsc::channel::<ConnCmd>(8);
        let last_pong = Arc::new(AtomicI64::new(mono_ms()));
        let this = self.clone();
        let limits = self.tunnel_limits;
        let handle = tokio::spawn({
            let last_pong = last_pong.clone();
            async move {
                let mut guest = guest;
                // A guest connection watches its workspace's script and
                // membership changes, so it can re-check streams it holds.
                let binding = guest_workspace.map(|workspace_id| crate::tunnel::GuestBinding {
                    changes: Some(this.bus.subscribe(intent_services::SubscriptionFilter {
                        event_types: vec![
                            intent_core::events::SCRIPT_STATE.to_string(),
                            intent_core::events::SCRIPT_CHANGED.to_string(),
                            intent_core::events::WORKSPACE_UPDATED.to_string(),
                            intent_core::events::WORKSPACE_DELETED.to_string(),
                        ],
                        workspace_id: Some(workspace_id.to_string()),
                        batch_window: None,
                        ..Default::default()
                    })),
                    workspace_id,
                });
                let authority = caller
                    .filter(|c| !c.is_administrator())
                    .and_then(|c| c.principal_id().cloned())
                    .map(|principal_id| crate::tunnel::MemberAuthority {
                        api: this.api.clone(),
                        principal_id,
                        revocations,
                        guest: binding,
                    });
                let tunnel = crate::tunnel::run_tunnel_connection(
                    ws, cmd_rx, last_pong, limits, authority, rotation,
                );
                until_seat_lost(&mut guest, tunnel).await;
                this.deregister(id);
            }
        });
        self.insert_client(id, cmd_tx, last_pong, handle.abort_handle());
    }

    /// Register a forwarded `/tunnel` client on a replica (P3b) and proxy
    /// binary mux frames verbatim to/from the holder's `/internal/tunnel`.
    /// Holder loss closes the client WebSocket with `1001 Going Away`; auth
    /// revocation or legacy token rotation closes it with `1008 Policy Violation`.
    fn spawn_forwarded_tunnel_connection<S>(
        self: &Arc<Self>,
        ws: WebSocketStream<S>,
        handle: crate::forward::ForwardTunnelHandle,
        guest: Option<GuestAdmission>,
        principal_id: Option<intent_core::PrincipalId>,
        revocations: Option<tokio::sync::broadcast::Receiver<intent_core::PrincipalRevocation>>,
        rotation: Option<crate::auth::LegacyRotation>,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        if self.set_closed() {
            return;
        }
        let id = GLOBAL_CLIENT_ID.fetch_add(1, Ordering::Relaxed);
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<ConnCmd>(8);
        let last_pong = Arc::new(AtomicI64::new(mono_ms()));
        let this = self.clone();
        let task = tokio::spawn({
            let last_pong = last_pong.clone();
            async move {
                let mut guest = guest;
                let mut revocations = revocations;
                let mut rotation = rotation;
                let crate::forward::ForwardTunnelHandle {
                    to_holder,
                    mut from_holder,
                    mut closed,
                    drop_guard,
                } = handle;
                let _guard = drop_guard;
                let (mut sink, mut stream) = ws.split();

                let proxy = async {
                    let close_frame: Option<CloseFrame> = loop {
                        let already_closed = *closed.borrow();
                        if let Some(reason) = already_closed {
                            break Some(match reason {
                                crate::forward::ForwardChannelClose::AuthRevoked => CloseFrame {
                                    code: CloseCode::Policy,
                                    reason: "credential revoked".into(),
                                },
                                _ => CloseFrame {
                                    code: CloseCode::Away,
                                    reason: "holder changed".into(),
                                },
                            });
                        }
                        tokio::select! {
                            biased;
                            changed = closed.changed() => {
                                let reason = if changed.is_ok() {
                                    *closed.borrow_and_update()
                                } else {
                                    *closed.borrow()
                                };
                                break Some(match reason {
                                    Some(crate::forward::ForwardChannelClose::AuthRevoked) => CloseFrame {
                                        code: CloseCode::Policy,
                                        reason: "credential revoked".into(),
                                    },
                                    _ => CloseFrame {
                                        code: CloseCode::Away,
                                        reason: "holder changed".into(),
                                    },
                                });
                            }
                            cmd = cmd_rx.recv() => match cmd {
                                Some(ConnCmd::Ping) => {
                                    if sink.send(Message::Ping(Vec::new().into())).await.is_err() {
                                        break None;
                                    }
                                }
                                Some(ConnCmd::Close) | None => {
                                    break Some(CloseFrame {
                                        code: CloseCode::Away,
                                        reason: "server shutting down".into(),
                                    });
                                }
                            },
                            rev = async {
                                match (&principal_id, revocations.as_mut()) {
                                    (Some(_), Some(rx)) => Some(rx.recv().await),
                                    _ => std::future::pending().await,
                                }
                            } => {
                                let matches_self = match (&principal_id, rev) {
                                    (Some(pid), Some(Ok(r))) => r.principal_id == *pid,
                                    // Lagged or closed feed: fail closed.
                                    (Some(_), Some(Err(_))) => true,
                                    _ => false,
                                };
                                if matches_self {
                                    break Some(CloseFrame {
                                        code: CloseCode::Policy,
                                        reason: "credential revoked".into(),
                                    });
                                }
                            }
                            () = async {
                                match rotation.as_mut() {
                                    Some(rot) => rot.revoked().await,
                                    None => std::future::pending::<()>().await,
                                }
                            } => {
                                break Some(CloseFrame {
                                    code: CloseCode::Policy,
                                    reason: "token rotated".into(),
                                });
                            }
                            from_h = from_holder.recv() => if let Some(bytes) = from_h {
                                if sink.send(Message::Binary(bytes.into())).await.is_err() {
                                    break None;
                                }
                            } else {
                                let reason = *closed.borrow();
                                break Some(match reason {
                                    Some(crate::forward::ForwardChannelClose::AuthRevoked) => CloseFrame {
                                        code: CloseCode::Policy,
                                        reason: "credential revoked".into(),
                                    },
                                    _ => CloseFrame {
                                        code: CloseCode::Away,
                                        reason: "holder changed".into(),
                                    },
                                });
                            },
                            from_c = stream.next() => match from_c {
                                Some(Ok(Message::Binary(bytes))) => {
                                    if to_holder.send(bytes.to_vec()).await.is_err() {
                                        let reason = *closed.borrow();
                                        break Some(match reason {
                                            Some(
                                                crate::forward::ForwardChannelClose::AuthRevoked,
                                            ) => CloseFrame {
                                                code: CloseCode::Policy,
                                                reason: "credential revoked".into(),
                                            },
                                            _ => CloseFrame {
                                                code: CloseCode::Away,
                                                reason: "holder changed".into(),
                                            },
                                        });
                                    }
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    if sink.send(Message::Pong(p)).await.is_err() {
                                        break None;
                                    }
                                }
                                Some(Ok(Message::Pong(_))) => {
                                    last_pong.store(mono_ms(), Ordering::Relaxed);
                                }
                                Some(Ok(Message::Close(_)) | Err(_)) | None => break None,
                                Some(Ok(Message::Text(_) | Message::Frame(_))) => {}
                            }
                        }
                    };
                    if let Some(cf) = close_frame {
                        let _ = sink.send(Message::Close(Some(cf))).await;
                    }
                    let _ = sink.close().await;
                };

                until_seat_lost(&mut guest, proxy).await;
                this.deregister(id);
            }
        });
        self.insert_client(id, cmd_tx, last_pong, task.abort_handle());
    }

    /// Register a new `/invite` client and spawn its redemption loop. Invite
    /// connections share the registry with `/ws` clients (heartbeat reaper,
    /// `stop()` close, `/health` count) and additionally hold one
    /// [`MAX_INVITE_CONNECTIONS`] permit for their lifetime: it is owned by
    /// the task's future, so it is released when the loop returns *and* when
    /// the reaper aborts the task.
    fn spawn_invite_connection<S>(
        self: &Arc<Self>,
        ws: WebSocketStream<S>,
        permit: OwnedSemaphorePermit,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        // Checked again here: the set may have closed during the upgrade.
        if self.set_closed() {
            return;
        }
        let id = GLOBAL_CLIENT_ID.fetch_add(1, Ordering::Relaxed);
        let (cmd_tx, cmd_rx) = mpsc::channel::<ConnCmd>(8);
        let last_pong = Arc::new(AtomicI64::new(mono_ms()));
        let this = self.clone();
        let handle = tokio::spawn({
            let last_pong = last_pong.clone();
            async move {
                let _permit = permit;
                this.clone()
                    .invite_connection_loop(ws, cmd_rx, last_pong)
                    .await;
                this.deregister(id);
            }
        });
        self.insert_client(id, cmd_tx, last_pong, handle.abort_handle());
    }

    /// Drive one `/invite` connection (multiplayer w4). No caller is bound
    /// and nothing but `invite.inspect` / `invite.accept` /
    /// `invite.challenge` / `invite.prove`
    /// is served: every other frame that carries an id is answered
    /// `-32001`, and the `events.`/subscription fast paths, the router and
    /// the reverse channel are never reached. Each request runs on its own
    /// task (an `invite.prove` blocks on GitHub reads) so pings keep flowing
    /// and the reaper never
    /// mistakes a waiting invitee for a dead peer — but that work is bounded
    /// per connection: at most [`MAX_INFLIGHT_INVITE_REQUESTS`] tasks, each
    /// holding a pre-reserved response slot (so none ever waits to send), all
    /// owned by a [`JoinSet`] that aborts them when the connection ends.
    /// Every request that hashes a secret (an inspect, an accept, a
    /// challenge, a prove) additionally passes the listener-wide
    /// [`crate::invite::RedeemThrottle`] before any store or upstream work.
    /// Frames the loop answers itself (parse errors, throttle and non-invite
    /// refusals) go straight to the sink and never contend for those slots.
    async fn invite_connection_loop<S>(
        self: Arc<Self>,
        ws: WebSocketStream<S>,
        mut cmd_rx: mpsc::Receiver<ConnCmd>,
        last_pong: Arc<AtomicI64>,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (mut sink, mut stream) = ws.split();
        let (out_tx, mut out_rx) = mpsc::channel::<String>(MAX_INFLIGHT_INVITE_REQUESTS);
        let admission = Arc::new(Semaphore::new(MAX_INFLIGHT_INVITE_REQUESTS));
        let mut tasks: JoinSet<()> = JoinSet::new();
        loop {
            tokio::select! {
                incoming = stream.next() => match incoming {
                    Some(Ok(Message::Text(text))) => {
                        let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) else {
                            let frame = crate::events::error_frame(
                                &serde_json::Value::Null, -32700, "Parse error");
                            if sink.send(Message::Text(frame.into())).await.is_err() { break; }
                            continue;
                        };
                        match crate::invite::classify(&value) {
                            Some(req) if req.method.on_invite_endpoint() => {
                                // A replica refuses the invite flow before
                                // any throttle or store work (`replica_gate`):
                                // its nonce and flow caps live in one process.
                                if self.api.is_replica() {
                                    if req.id_present {
                                        let method = value
                                            .get("method")
                                            .and_then(serde_json::Value::as_str)
                                            .unwrap_or_default();
                                        let (code, message, data) = crate::replica_gate::refusal(
                                            method,
                                            self.api.replica_lease_holder().as_deref(),
                                        );
                                        let frame = crate::events::error_frame_with_data(
                                            &req.id_echo, code, &message, &data);
                                        if sink.send(Message::Text(frame.into())).await.is_err() { break; }
                                    }
                                    continue;
                                }
                                if let Err(refusal) = crate::invite::admit_redeem(
                                    &req, &self.redeem_throttle, Instant::now())
                                {
                                    if let Some(frame) = refusal {
                                        if sink.send(Message::Text(frame.into())).await.is_err() { break; }
                                    }
                                    continue;
                                }
                                let admitted = match admission.clone().try_acquire_owned() {
                                    Ok(permit) => out_tx
                                        .clone()
                                        .try_reserve_owned()
                                        .ok()
                                        .map(|slot| (permit, slot)),
                                    Err(_) => None,
                                };
                                let Some((permit, slot)) = admitted else {
                                    if let Some(frame) = crate::invite::refuse_busy(&req) {
                                        if sink.send(Message::Text(frame.into())).await.is_err() { break; }
                                    }
                                    continue;
                                };
                                let api = self.api.clone();
                                let host = crate::invite::host_identity(
                                    self.control.as_ref(), self.server_pairing_info.as_ref());
                                tasks.spawn(async move {
                                    let _permit = permit;
                                    if let Some(frame) =
                                        crate::invite::handle_invite_endpoint(req, &api, host).await
                                    {
                                        slot.send(frame);
                                    }
                                });
                            }
                            _ => {
                                if let Some(frame) = crate::invite::refuse_non_invite(&value) {
                                    if sink.send(Message::Text(frame.into())).await.is_err() { break; }
                                }
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if sink.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) => last_pong.store(mono_ms(), Ordering::Relaxed),
                    None | Some(Err(_) | Ok(Message::Close(_))) => break,
                    Some(Ok(Message::Binary(_) | Message::Frame(_))) => {}
                },
                Some(frame) = out_rx.recv() => {
                    if sink.send(Message::Text(frame.into())).await.is_err() {
                        break;
                    }
                }
                // Reap finished request tasks so the set never accumulates
                // results across a long-lived connection.
                Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
                cmd = cmd_rx.recv() => match cmd {
                    None => break,
                    Some(ConnCmd::Ping) => {
                        if sink.send(Message::Ping(Bytes::new())).await.is_err() {
                            break;
                        }
                    }
                    Some(ConnCmd::Close) => {
                        let _ = sink
                            .send(Message::Close(Some(CloseFrame {
                                code: CloseCode::Away,
                                reason: "Server shutting down".into(),
                            })))
                            .await;
                        break;
                    }
                }
            }
        }
        // Dropping the set aborts every request still in flight for this
        // peer (the reaper's task abort drops it too).
        tasks.abort_all();
        let _ = sink.close().await;
    }

    /// Add a spawned connection to the registry, after joining it to the
    /// installed connection set. Closing the set sends the connection its
    /// `1001` close and aborts its task after [`SET_CLOSE_GRACE`]; a set that
    /// is already closed closes the connection at once and it is not added.
    fn insert_client(
        self: &Arc<Self>,
        id: u64,
        cmd_tx: mpsc::Sender<ConnCmd>,
        last_pong: Arc<AtomicI64>,
        abort: AbortHandle,
    ) {
        let connection = self.connections.as_ref().map(|set| {
            let close_tx = cmd_tx.clone();
            let close_abort = abort.clone();
            let listener = Arc::downgrade(self);
            // An aborted task never deregisters itself: drop its entry here
            // so it does not wait for the heartbeat reaper.
            let abort_and_forget = move || {
                close_abort.abort();
                if let Some(listener) = listener.upgrade() {
                    listener.deregister(id);
                }
            };
            set.register(move || {
                let _ = close_tx.try_send(ConnCmd::Close);
                match tokio::runtime::Handle::try_current() {
                    Ok(runtime) => {
                        runtime.spawn(async move {
                            tokio::time::sleep(SET_CLOSE_GRACE).await;
                            abort_and_forget();
                        });
                    }
                    Err(_) => abort_and_forget(),
                }
            })
        });
        let connection = match connection {
            // The set is closed: the close already ran. Never registered, so
            // a loop that ends before this insert cannot leave a stale entry.
            Some(None) => return,
            Some(Some(guard)) => Some(guard),
            None => None,
        };
        self.clients.lock().expect("ws clients poisoned").insert(
            id,
            ClientHandle {
                cmd_tx,
                last_pong,
                abort,
                _connection: connection,
            },
        );
    }

    /// Whether the installed connection set is closed; `false` without one.
    fn set_closed(&self) -> bool {
        self.connections
            .as_ref()
            .is_some_and(ConnectionHook::is_closed)
    }

    /// Remove a client from the registry (idempotent).
    fn deregister(&self, id: u64) {
        self.clients
            .lock()
            .expect("ws clients poisoned")
            .remove(&id);
    }

    /// Drive one WebSocket connection: dispatch incoming text via the shared
    /// router, push outbound frames, answer pings, and honour control commands.
    /// On exit, subscriptions are dropped and the socket is closed.
    #[expect(
        clippy::too_many_arguments,
        reason = "keep the private admitted credential scoped to this connection"
    )]
    async fn connection_loop<S>(
        self: Arc<Self>,
        id: u64,
        ws: WebSocketStream<S>,
        mut cmd_rx: mpsc::Receiver<ConnCmd>,
        last_pong: Arc<AtomicI64>,
        caller: Option<Caller>,
        mut revocations: Option<tokio::sync::broadcast::Receiver<intent_core::PrincipalRevocation>>,
        mut admitted: Option<crate::auth::AdmittedCredential>,
        peer_ip: IpAddr,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        enum Input {
            Revoked(std::result::Result<intent_core::PrincipalRevocation, ()>),
            HolderLost(&'static str),
            AppEnded,
            RoleChanged(bool),
            Incoming(Option<std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>),
            Outbound(crate::OutboundFrame),
            Command(Option<ConnCmd>),
        }

        let (mut sink, mut stream) = ws.split();
        // Two-lane outbound queue: RPC responses on the priority lane, event/
        // subscription pushes on the bulk lane; `recv()` drains priority first
        // so responses overtake queued bulk traffic on a saturated link.
        let mut bulk_gate = self.recovery_bulk_gate.clone();
        let (app_tx, mut app_rx) = if bulk_gate.is_some() {
            conn::outbound_channel_with_capacity(1)
        } else {
            conn::outbound_channel()
        };
        let forward_tasks = Arc::new(Mutex::new(Vec::new()));
        let mut forward_drop = ForwardConnDropGuard {
            forwarder: self.forwarder.clone(),
            conn_id: id,
            tasks: forward_tasks.clone(),
        };
        let mut subs = ConnSubs::default();
        let (forward_revoke_tx, mut forward_revoke_rx) = watch::channel(false);
        let (forward_holder_lost_tx, mut forward_holder_lost_rx) =
            watch::channel::<Option<&'static str>>(None);
        if let Some(forwarder) = self.forwarder.clone() {
            subs.forward = Some(conn::ConnForwarder {
                forwarder,
                conn_id: id,
                client_ip: peer_ip,
                revoke_tx: Arc::new(forward_revoke_tx),
                holder_lost_tx: Arc::new(forward_holder_lost_tx),
                tasks: forward_tasks,
            });
        }
        let credential_binding = admitted
            .as_ref()
            .and_then(|admitted| admitted.binding(self.token_store.as_ref(), caller.as_ref()?));
        let read_connection = crate::context::with_credential_context(
            true,
            caller.clone(),
            credential_binding.clone(),
            None,
            async {
                if credential_binding.is_some() {
                    crate::context::ReadConnectionGuard::bind(
                        self.api.as_ref(),
                        intent_core::repository_request::RepositoryWireEntry::Bearer,
                    )
                } else {
                    crate::context::ReadConnectionGuard::absent()
                }
            },
        )
        .await;
        let mut discard_private_output = false;
        let mut rotation = admitted.as_mut().and_then(|c| c.rotation.take());
        subs.pairing.admitted = admitted;
        // Bind reverse authority independently of hello metadata. Members may
        // serve ordinary workspace browsers, while guests remain ineligible.
        let _retirements = read_connection.forward_retirements(app_tx.priority_sender());
        let reverse = ReverseChannel::new(app_tx.priority_sender())
            .with_administrator(caller.as_ref().is_none_or(Caller::is_administrator))
            .with_member_authority(self.api.clone(), caller.as_ref());
        // REV-2: register this connection's reverse channel with the shared
        // target registry; it becomes an eligible `browser.exec` target once
        // `client.hello` binds an identity advertising `browserExec`. The
        // guard drops when this loop exits (normal exit, remote close,
        // shutdown), on panic-unwind, AND when the heartbeat reaper aborts
        // this task — the registry announces `client:disconnected` for a
        // departed logical client on every one of those paths.
        let reverse_guard = self
            .reverse_registry
            .register(reverse.clone(), ReverseTransport::Wss);
        let mut role_changes = caller.as_ref().filter(|c| !c.is_administrator()).map(|_| {
            self.bus.subscribe(intent_services::SubscriptionFilter {
                event_types: vec![intent_core::events::HOST_MEMBERS_CHANGED.to_string()],
                batch_window: None,
                ..Default::default()
            })
        });
        // Per-connection logical-client binding (§16): `None` until `client.hello`.
        let mut client_id: Option<intent_core::ClientId> = None;
        // Credential revocation (multiplayer w4): a connection bound to a
        // non-administrator principal closes the moment that principal's
        // credentials are revoked (`principal.revokeSelf`), instead of
        // lingering until its next RPC fails. Administrator and unbound
        // connections never subscribe.
        let revoked_principal = match &caller {
            Some(Caller::Wire {
                principal_id,
                host_role: intent_core::HostRole::Member | intent_core::HostRole::Guest,
            }) => Some(principal_id.clone()),
            _ => None,
        };
        if revoked_principal.is_none() {
            revocations = None;
        }
        // Replica mode (stage D): the owner's revocation feed and rotation
        // watch are process-local, so a replica re-checks this connection's
        // credential on a timer too, closing a connection that only listens
        // (`replica_gate::credential_valid`). The check runs in its own task,
        // so this loop's traffic never cancels it half-way; dropping the
        // guard ends it with the connection.
        // A cloud sign-in is re-checked the same way on every process (the
        // holder too): revocations arrive per process from the account API,
        // and a sign-out ends only its own session's connections.
        let cloud_session = matches!(
            credential_binding,
            Some(intent_core::caller::WireCredential::Cloud { .. })
        );
        let (mut replica_lost, _replica_watch) =
            if (self.api.is_replica() || cloud_session) && credential_binding.is_some() {
                let (lost, guard) = crate::replica_gate::watch_credential(
                    self.api.clone(),
                    credential_binding.clone(),
                    caller.clone(),
                );
                (Some(lost), Some(guard))
            } else {
                (None, None)
            };
        let connection = async {
            loop {
                // Only revocation has priority; keep ordinary traffic fair so
                // a queued request burst cannot starve replies or heartbeats.
                let app_end = subs.app.end_signal();
                let input = if subs.pairing.revoked {
                    Input::Revoked(Err(()))
                } else {
                    tokio::select! {
                        biased;
                        () = crate::auth::await_rotation(&mut rotation) => Input::Revoked(Err(())),
                        revoked = recv_revocation(&mut revocations) => Input::Revoked(revoked),
                        () = async {
                            match replica_lost.as_mut() {
                                // The watcher ended (lost or gone): fail closed.
                                Some(lost) => { let _ = lost.await; }
                                None => std::future::pending().await,
                            }
                        } => Input::Revoked(Err(())),
                        () = async {
                            if *forward_revoke_rx.borrow() {
                                return;
                            }
                            if forward_revoke_rx.wait_for(|revoked| *revoked).await.is_err() {
                                std::future::pending::<()>().await;
                            }
                        } => Input::Revoked(Err(())),
                        reason = async {
                            let current = *forward_holder_lost_rx.borrow();
                            if let Some(reason) = current {
                                return reason;
                            }
                            let got = forward_holder_lost_rx
                                .wait_for(Option::is_some)
                                .await
                                .ok()
                                .map(|guard| guard.unwrap_or("holder changed"));
                            match got {
                                Some(reason) => reason,
                                None => std::future::pending().await,
                            }
                        } => Input::HolderLost(reason),
                        () = crate::app_conn::wait_end(app_end) => Input::AppEnded,
                        input = async {
                            tokio::select! {
                                change = async { role_changes.as_mut().expect("guarded").recv().await }, if role_changes.is_some() => Input::RoleChanged(change.is_some()),
                                incoming = stream.next() => Input::Incoming(incoming),
                                Some(frame) = app_rx.recv_with_bulk_gate(&mut bulk_gate) => Input::Outbound(frame),
                                cmd = cmd_rx.recv() => Input::Command(cmd),
                            }
                        } => input,
                    }
                };
                match input {
                    Input::HolderLost(reason) => {
                        read_connection.retire();
                        subs = ConnSubs::default();
                        reverse.close();
                        let _ = sink
                            .send(Message::Close(Some(CloseFrame {
                                code: CloseCode::Away,
                                reason: reason.into(),
                            })))
                            .await;
                        break;
                    }
                    Input::AppEnded => {
                        // Intent apps (§5.60): the app session ended or an
                        // attach failed. Flush the replies already answered,
                        // then close with 1008.
                        read_connection.retire();
                        subs = ConnSubs::default();
                        reverse.close();
                        let deadline = tokio::time::Instant::now() + REVOKE_FLUSH_GRACE;
                        while !app_tx.priority_idle() {
                            let next =
                                tokio::time::timeout_at(deadline, app_rx.recv_priority()).await;
                            let Ok(Some(frame)) = next else { break };
                            if frame.is_private() || frame.len() > crate::MAX_OUTBOUND_MESSAGE_BYTES
                            {
                                continue;
                            }
                            if !matches!(
                                tokio::time::timeout_at(deadline, frame.write_wss(&mut sink)).await,
                                Ok(Ok(()))
                            ) {
                                break;
                            }
                        }
                        let _ = sink
                            .send(Message::Close(Some(CloseFrame {
                                code: CloseCode::Policy,
                                reason: "app session ended".into(),
                            })))
                            .await;
                        break;
                    }
                    Input::Revoked(revoked) => {
                        match revoked {
                            Ok(ref revocation)
                                if Some(&revocation.principal_id) != revoked_principal.as_ref() => {
                            }
                            _ => {
                                read_connection.retire();
                                // Stop streams and event producers before the bounded
                                // response drain; only already-admitted replies may leave.
                                let control = revoked
                                    .ok()
                                    .and_then(|r| r.final_event)
                                    .map(|event| subs.removal_control(&event))
                                    .unwrap_or_default();
                                subs = ConnSubs::default();
                                reverse.close();
                                // Deliver in-flight RPC responses before the
                                // close: when the revocation is the caller's own
                                // `principal.revokeSelf`, the broadcast fires
                                // inside the handler, so its response may not be
                                // queued yet — it holds a reserved priority slot
                                // until it is. Drain until the lane is idle,
                                // bounded so a stuck handler cannot keep a revoked
                                // connection open.
                                let deadline = tokio::time::Instant::now() + REVOKE_FLUSH_GRACE;
                                for frame in control {
                                    if !matches!(
                                        tokio::time::timeout_at(
                                            deadline,
                                            sink.send(Message::Text(frame.into()))
                                        )
                                        .await,
                                        Ok(Ok(()))
                                    ) {
                                        break;
                                    }
                                }
                                while !app_tx.priority_idle() {
                                    let next =
                                        tokio::time::timeout_at(deadline, app_rx.recv_priority())
                                            .await;
                                    let Ok(Some(frame)) = next else { break };
                                    if frame.is_private()
                                        || frame.len() > crate::MAX_OUTBOUND_MESSAGE_BYTES
                                    {
                                        continue;
                                    }
                                    if serde_json::from_str::<serde_json::Value>(&frame)
                                        .is_ok_and(|value| value.get("method").is_some())
                                    {
                                        continue;
                                    }
                                    if !matches!(
                                        tokio::time::timeout_at(
                                            deadline,
                                            frame.write_wss(&mut sink)
                                        )
                                        .await,
                                        Ok(Ok(()))
                                    ) {
                                        break;
                                    }
                                }
                                let _ = sink
                                    .send(Message::Close(Some(CloseFrame {
                                        code: CloseCode::Policy,
                                        reason: "credential revoked".into(),
                                    })))
                                    .await;
                                break;
                            }
                        }
                    }
                    Input::RoleChanged(change) => {
                        if !change {
                            role_changes = None;
                            continue;
                        }
                        // Notifications run outside the incoming-frame caller scope.
                        // Reuse this connection's authenticated caller for the role check.
                        let allowed = crate::context::with_request_context(
                            true,
                            caller.clone(),
                            crate::context::may_manage_workspaces(self.api.as_ref()),
                        )
                        .await;
                        subs.apply_browser_authority(&reverse, &reverse_guard, allowed);
                    }
                    Input::Incoming(incoming) => match incoming {
                        Some(Err(e)) => {
                            // Over-limit inbound message or frame (monorepo#495):
                            // tell the client why with a 1009 (Message Too Big)
                            // close frame before terminating; other read errors
                            // keep the bare drop.
                            if matches!(e, tokio_tungstenite::tungstenite::Error::Capacity(_)) {
                                let _ = sink
                                    .send(Message::Close(Some(CloseFrame {
                                        code: CloseCode::Size,
                                        reason: "message exceeds inbound size limit".into(),
                                    })))
                                    .await;
                            }
                            break;
                        }
                        Some(Ok(Message::Text(text))) => {
                            // The `system.*` control surface IS wired here (the
                            // composition root shares `Some(control)` with the UDS
                            // listener); UDS-only methods (`system.shutdown`,
                            // `system.gitCredential`) reject remote callers with -32001.
                            // `host.status` IS answered here, with the resolved WSS
                            // locality (remote unless overridden, §5.14).
                            // Wrap in connection context (is_tcp=true for WSS) so server.*
                            // RPCs gate on real origin, not the locality flag (§5.2), and
                            // bind the caller resolved at upgrade (multiplayer w1).
                            let origin = crate::context::RpcOrigin {
                                transport: crate::context::RpcTransport::Wss,
                                conn_id: Some(id),
                                client_id: client_id.clone(),
                            };
                            let frame_ok = crate::context::with_rpc_origin(
                                Some(origin),
                                intent_core::desktop::with_connection(
                                    reverse_guard.desktop_connection(),
                                    intent_core::caller::with_wire_credential(
                                        credential_binding.clone(),
                                        crate::context::with_request_context(
                                            true,
                                            caller.clone(),
                                            read_connection.run(async {
                                                crate::context::with_repository_frame(&text, || {
                                                    conn::process_frame(
                                                        &text,
                                                        &self.api,
                                                        &self.bus,
                                                        &app_tx,
                                                        &mut subs,
                                                        &reverse,
                                                        &reverse_guard,
                                                        self.control.as_ref(),
                                                        self.server_pairing_info.as_ref(),
                                                        &mut client_id,
                                                        self.locality_is_local,
                                                        &self.rpc_limiter,
                                                    )
                                                })
                                                .await
                                            }),
                                        ),
                                    ),
                                ),
                            )
                            .await;
                            if !frame_ok {
                                break;
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            if sink.send(Message::Pong(payload)).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(Message::Pong(_))) => last_pong.store(mono_ms(), Ordering::Relaxed),
                        None | Some(Ok(Message::Close(_))) => break,
                        Some(Ok(Message::Binary(_) | Message::Frame(_))) => {}
                    },
                    Input::Outbound(frame) => {
                        // Last-resort backstop for non-response frames
                        // (subscription pushes/events): oversized router
                        // responses are already replaced with a `-32010` error
                        // at serialization, where the request id is known.
                        if frame.len() > crate::MAX_OUTBOUND_MESSAGE_BYTES {
                            tracing::error!(
                                frame_bytes = frame.len(),
                                limit = crate::MAX_OUTBOUND_MESSAGE_BYTES,
                                "dropping oversized outbound WSS frame"
                            );
                            continue;
                        }
                        let is_private = frame.is_private();
                        let prepared = app_tx.recovery.prepare_frame(&frame);
                        if !prepared
                            .finish(async { frame.write_wss(&mut sink).await.is_ok() })
                            .await
                        {
                            discard_private_output = is_private;
                            #[cfg(feature = "repository-test-fixtures")]
                            crate::private_output::fixture_discarded_queue(&mut app_rx);
                            break;
                        }
                    }
                    Input::Command(cmd) => match cmd {
                        None => break,
                        Some(ConnCmd::Ping) => {
                            if sink.send(Message::Ping(Bytes::new())).await.is_err() {
                                break;
                            }
                        }
                        Some(ConnCmd::Close) => {
                            read_connection.retire();
                            let _ = sink
                                .send(Message::Close(Some(CloseFrame {
                                    code: CloseCode::Away,
                                    reason: "Server shutting down".into(),
                                })))
                                .await;
                            break;
                        }
                    },
                }
            }
        };
        tokio::select! {
            biased;
            () = app_tx.recovery.cancelled() => {},
            () = connection => {},
        }
        read_connection.retire();
        drop(subs);
        forward_drop.finish().await;
        reverse.close();
        drop(reverse_guard);
        drop(app_rx);
        if app_tx.recovery.is_closed() {
            drop(sink);
            drop(stream);
            self.deregister(id);
            return;
        }
        if let Some(mut gate) = self.cleanup_gate.clone() {
            let _ = gate.wait_for(|open| *open).await;
        }
        // Closing flushes buffered data; cancellation or denied private output
        // must instead discard the sink and its queued bytes.
        if !app_tx.recovery.is_closed() && !discard_private_output {
            let _ = sink.close().await;
        }
        self.deregister(id);
    }
}

/// Await a revocation; lag or feed closure fails closed because an affected
/// principal may have been missed. Without a feed this remains pending, so
/// administrator/unbound connections never enter the revocation branch.
pub(crate) async fn recv_revocation(
    rx: &mut Option<tokio::sync::broadcast::Receiver<intent_core::PrincipalRevocation>>,
) -> std::result::Result<intent_core::PrincipalRevocation, ()> {
    let Some(rx) = rx.as_mut() else {
        return std::future::pending().await;
    };
    rx.recv().await.map_err(|_| ())
}

/// Build a rustls `TlsAcceptor` from the self-signed cert/key, pinning the ring
/// crypto provider so the process never relies on an ambiguous default.
fn build_acceptor(tls: &TlsCertificate) -> Result<TlsAcceptor> {
    Ok(TlsAcceptor::from(build_server_tls_config(tls)?))
}

/// The guest-cap refusal: `503` plus `Retry-After` (see
/// [`GUEST_CAP_RETRY_AFTER_SECS`]). No other refusal carries the header.
async fn reject_guest_cap_spent<W>(stream: &mut W) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    reject_retry_after(
        stream,
        503,
        "Service Unavailable",
        GUEST_CAP_RETRY_AFTER_SECS,
    )
    .await
}

/// The server's extension posture for the WSS listener: accept RFC 7692
/// permessage-deflate offers with the default parameter set (deflate level
/// per the flate2 default, 15-bit windows, context takeover allowed —
/// per-parameter negotiation narrows these to what the client asked for).
fn server_extensions_config() -> ExtensionsConfig {
    let mut config = ExtensionsConfig::default();
    config.permessage_deflate = Some(DeflateConfig::default());
    config
}

/// Negotiate the client's `Sec-WebSocket-Extensions` offer(s) against the
/// server posture. Returns the negotiated [`Extensions`] for the connection
/// plus the exact header value to echo in the `101` response when an offer
/// was accepted. No offers, unacceptable offers, and malformed offers all
/// decline to a clean uncompressed connection (RFC 7692 §7 requires declining
/// rather than failing the upgrade), leaving the wire behavior identical to a
/// client that never offered compression.
fn negotiate_extensions(offers: &[String]) -> (Extensions, Option<String>) {
    if offers.is_empty() {
        return (Extensions::default(), None);
    }
    match server_extensions_config().negotiate_offers(offers) {
        Ok((extensions, header)) => (extensions, header),
        Err(e) => {
            tracing::debug!(error = %e, "declining Sec-WebSocket-Extensions offer");
            (Extensions::default(), None)
        }
    }
}

/// Milliseconds elapsed on the **monotonic** clock since this process first
/// called it. Used for heartbeat pong bookkeeping instead of wall-clock time:
/// `Instant` never jumps on wall-clock skew and (on the platforms we ship —
/// `CLOCK_MONOTONIC` on Linux, `CLOCK_UPTIME_RAW` / `mach_absolute_time` on
/// Darwin) does not advance while the host is suspended, so a sleep/resume
/// cannot make every client look 60s+ stale and get reaped on the first
/// post-resume tick (intent-hq/intent#3712).
pub(crate) fn mono_ms() -> i64 {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    let epoch = *EPOCH.get_or_init(Instant::now);
    i64::try_from(epoch.elapsed().as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::{
        mono_ms, negotiate_extensions, GuestConnectionLimits, GuestRegistry, SharedGuestLimits,
    };
    use intent_core::PrincipalId;

    #[tokio::test]
    async fn member_transport_revocation_feed_fails_closed_on_lag_or_close() {
        use futures_util::FutureExt as _;
        let (tx, rx) = tokio::sync::broadcast::channel(1);
        let mut rx = Some(rx);
        let first = intent_core::PrincipalRevocation::from(PrincipalId::new());
        tx.send(first.clone()).unwrap();
        assert_eq!(super::recv_revocation(&mut rx).await, Ok(first));
        tx.send(PrincipalId::new().into()).unwrap();
        tx.send(PrincipalId::new().into()).unwrap();
        assert_eq!(super::recv_revocation(&mut rx).await, Err(()));
        let mut closed = Some(tx.subscribe());
        drop(tx);
        assert_eq!(super::recv_revocation(&mut closed).await, Err(()));
        assert!(super::recv_revocation(&mut None).now_or_never().is_none());
    }

    fn caps(listener: u32, per_guest: u32) -> GuestConnectionLimits {
        GuestConnectionLimits {
            max_guest_connections: listener,
            max_connections_per_guest: per_guest,
        }
    }

    fn limits(listener: u32, per_guest: u32) -> SharedGuestLimits {
        SharedGuestLimits::new(caps(listener, per_guest))
    }

    /// A registry whose config.toml sets `sharing.maxConnectionsPerGuest`.
    fn registry_with_per_guest(
        dir: &std::path::Path,
        per_guest: u32,
    ) -> std::sync::Arc<intent_services::SettingsRegistry> {
        let path = dir.join("config.toml");
        std::fs::write(
            &path,
            format!("[sharing]\nmaxConnectionsPerGuest = {per_guest}\n"),
        )
        .unwrap();
        std::sync::Arc::new(intent_services::SettingsRegistry::load(path).unwrap())
    }

    /// The seed race `follow_current` closes: a cell seeded from an older
    /// snapshot after the registry already moved on (its notification
    /// consumed, none to come) still reaches the registry's current caps.
    /// `follow` waits for the next change, so it keeps the stale seed.
    #[tokio::test]
    async fn follow_current_replaces_a_seed_older_than_the_registry() {
        let dir = tempfile::tempdir().unwrap();
        let registry = registry_with_per_guest(dir.path(), 2);

        let stale = limits(40, 4);
        let follower = stale.follow_current(registry.clone());
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
            async {
                while stale.get().max_connections_per_guest != 2 {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .expect("follow_current stores the registry's current caps");
        follower.abort();

        let waiting = limits(40, 4);
        let follower = waiting.follow(registry);
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            waiting.get().max_connections_per_guest,
            4,
            "follow applies changes only, as intentd's boot seed expects"
        );
        follower.abort();
    }

    /// A live limits change applies to the next `admit` without touching
    /// held seats: lowering the listener-wide cap below the current count
    /// refuses the next guest (and releases nothing); raising it admits
    /// again. Held per-principal counts are compared against the NEW
    /// per-guest cap on the next admit.
    #[test]
    fn guest_registry_reads_live_limits_on_every_admit() {
        let live = limits(3, 0);
        let registry = GuestRegistry::new(live.clone());
        let (a, b) = (PrincipalId::new(), PrincipalId::new());
        let a1 = registry.admit(&a).expect("a's first seat");
        let a2 = registry.admit(&a).expect("a's second seat");
        assert_eq!(registry.connections(), 2);

        // Lower the listener-wide cap below the held count: nothing is
        // evicted, the next admission is refused.
        live.set(caps(1, 0));
        assert_eq!(live.get(), caps(1, 0));
        assert_eq!(registry.connections(), 2, "no eviction on lowering");
        assert!(registry.admit(&b).is_none(), "listener over its new cap");
        assert!(registry.admit(&a).is_none());

        // Raise it again: the next admission succeeds.
        live.set(caps(3, 0));
        let b1 = registry.admit(&b).expect("raised cap admits again");
        assert_eq!(registry.connections(), 3);

        // A per-guest cap set below what `a` already holds refuses `a` only;
        // `b` (under the new cap) is still admitted once the listener has room.
        drop(b1);
        live.set(caps(0, 1));
        assert!(
            registry.admit(&a).is_none(),
            "a holds more than the new cap"
        );
        let _b2 = registry
            .admit(&b)
            .expect("b is under the new per-guest cap");
        drop(a1);
        assert!(registry.admit(&a).is_none(), "a still at the new cap");
        drop(a2);
        let _a3 = registry.admit(&a).expect("a drained below the new cap");
    }

    /// Every listener handed the same cell sees one change.
    #[test]
    fn shared_guest_limits_are_shared_across_registries() {
        let live = limits(1, 0);
        let first = GuestRegistry::new(live.clone());
        let second = GuestRegistry::new(live.clone());
        let a = PrincipalId::new();
        let _first_seat = first.admit(&a).expect("first listener's seat");
        let _second_seat = second.admit(&a).expect("counts are per listener");
        assert!(first.admit(&a).is_none());
        live.set(caps(2, 0));
        assert!(first.admit(&a).is_some());
        assert!(second.admit(&a).is_some());
        assert_eq!(live.get(), caps(2, 0));
    }

    use super::{until_seat_lost, SharedGuestSeats, SharedSeat};
    use std::sync::{Arc, Mutex};

    /// A fake [`SharedGuestSeats`]: a seat count across "processes" with one
    /// per-guest cap, or a failing store.
    #[derive(Default)]
    struct FakeSeats {
        held: Mutex<Vec<String>>,
        released: Mutex<Vec<String>>,
        losers: Mutex<Vec<tokio::sync::watch::Sender<bool>>>,
        fail: bool,
    }

    impl SharedGuestSeats for FakeSeats {
        fn admit<'a>(
            &'a self,
            _principal: &'a PrincipalId,
            limits: GuestConnectionLimits,
        ) -> futures::future::BoxFuture<'a, std::result::Result<Option<SharedSeat>, String>>
        {
            Box::pin(async move {
                if self.fail {
                    return Err("the store is down".into());
                }
                let mut held = self.held.lock().unwrap();
                if held.len() >= limits.max_connections_per_guest as usize {
                    return Ok(None);
                }
                let seat = format!("seat-{}", held.len());
                held.push(seat.clone());
                let (signal, lost) = tokio::sync::watch::channel(false);
                self.losers.lock().unwrap().push(signal);
                Ok(Some(SharedSeat { id: seat, lost }))
            })
        }

        fn release(&self, seat: String) {
            self.held.lock().unwrap().retain(|s| *s != seat);
            self.released.lock().unwrap().push(seat);
        }
    }

    /// Without shared seats (`intentd`), the upgrade gate admits through
    /// the in-memory count exactly as `admit` does.
    #[tokio::test]
    async fn admit_connection_without_shared_seats_counts_in_memory() {
        let registry = GuestRegistry::new(limits(0, 1));
        let a = PrincipalId::new();
        let first = registry.admit_connection(&a).await.expect("a's seat");
        assert!(first.seat.is_none(), "no shared seat in intentd");
        assert!(registry.admit_connection(&a).await.is_none());
        assert!(registry.admit(&a).is_none(), "the same count");
        drop(first);
        assert!(registry.admit_connection(&a).await.is_some());
    }

    /// Two listeners (two processes) sharing seats: the shared count
    /// decides, so a guest at its cap on one listener is refused on the
    /// other though that listener's own count is zero; a dropped
    /// connection gives its shared seat back and the local `/health` count
    /// follows.
    #[tokio::test]
    async fn shared_seats_decide_across_listeners() {
        let live = limits(0, 2);
        let seats = Arc::new(FakeSeats::default());
        let (one, two) = (GuestRegistry::new(live.clone()), GuestRegistry::new(live));
        for registry in [&one, &two] {
            registry.shared.set(seats.clone()).ok().unwrap();
        }
        let a = PrincipalId::new();
        let s1 = one.admit_connection(&a).await.expect("first seat");
        let _s2 = one.admit_connection(&a).await.expect("second seat");
        assert!(
            two.admit_connection(&a).await.is_none(),
            "the guest holds its cap on the other listener"
        );
        assert_eq!((one.connections(), two.connections()), (2, 0));
        drop(s1);
        assert_eq!(*seats.released.lock().unwrap(), vec!["seat-0".to_owned()]);
        let _s3 = two.admit_connection(&a).await.expect("a seat came free");
        assert_eq!((one.connections(), two.connections()), (1, 1));
    }

    /// A lost shared seat ends the connection's task: `until_seat_lost`
    /// drops the running connection once the seat's signal fires (or its
    /// sender is gone), and an in-memory seat never does.
    #[tokio::test]
    async fn a_lost_shared_seat_ends_the_connection() {
        let registry = GuestRegistry::new(limits(0, 4));
        let seats = Arc::new(FakeSeats::default());
        registry.shared.set(seats.clone()).ok().unwrap();
        let a = PrincipalId::new();
        let mut guest = Some(registry.admit_connection(&a).await.unwrap());
        let signal = seats.losers.lock().unwrap().remove(0);
        let ended = tokio::spawn(async move {
            let ended_by_loss = until_seat_lost(&mut guest, std::future::pending()).await;
            (ended_by_loss, guest)
        });
        tokio::task::yield_now().await;
        assert!(!ended.is_finished());
        signal.send_replace(true);
        let (ended_by_loss, guest) = ended.await.unwrap();
        assert!(
            ended_by_loss,
            "the connection ended because its seat was lost"
        );
        drop(guest);
        assert_eq!(*seats.released.lock().unwrap(), vec!["seat-0".to_owned()]);

        // A dropped signal fails closed too.
        let mut guest = Some(registry.admit_connection(&a).await.unwrap());
        seats.losers.lock().unwrap().clear();
        assert!(until_seat_lost(&mut guest, std::future::pending()).await);

        // An in-memory seat (intentd) never ends the connection.
        let local = GuestRegistry::new(limits(0, 0));
        let mut guest = Some(local.admit_connection(&a).await.unwrap());
        assert!(!until_seat_lost(&mut guest, async {}).await);
    }

    /// A shared-seat failure refuses the guest (fails closed) and leaves the
    /// local count alone.
    #[tokio::test]
    async fn a_shared_seat_failure_refuses_the_guest() {
        let registry = GuestRegistry::new(limits(0, 0));
        registry
            .shared
            .set(Arc::new(FakeSeats {
                fail: true,
                ..FakeSeats::default()
            }))
            .ok()
            .unwrap();
        assert!(registry
            .admit_connection(&PrincipalId::new())
            .await
            .is_none());
        assert_eq!(registry.connections(), 0);
    }

    /// The listener-wide cap refuses any guest once spent, whoever holds the
    /// seats, and a dropped admission gives its seat back.
    #[test]
    fn guest_registry_enforces_the_listener_wide_cap_and_releases_on_drop() {
        let registry = GuestRegistry::new(limits(2, 0));
        let (a, b) = (PrincipalId::new(), PrincipalId::new());
        let first = registry.admit(&a).expect("first seat");
        let second = registry.admit(&a).expect("second seat");
        assert_eq!(registry.connections(), 2);
        assert!(
            registry.admit(&b).is_none(),
            "listener full for a new guest"
        );
        drop(first);
        assert_eq!(registry.connections(), 1);
        let third = registry.admit(&b).expect("released seat admits again");
        assert!(registry.admit(&a).is_none());
        drop((second, third));
        assert_eq!(registry.connections(), 0);
    }

    /// The per-guest cap is independent of the listener-wide one: one guest
    /// at its own cap is refused while another guest is still admitted.
    #[test]
    fn guest_registry_enforces_the_per_guest_cap_independently() {
        let registry = GuestRegistry::new(limits(0, 1));
        let (a, b) = (PrincipalId::new(), PrincipalId::new());
        let a1 = registry.admit(&a).expect("a's seat");
        assert!(registry.admit(&a).is_none(), "a is at its cap");
        let _b1 = registry.admit(&b).expect("b is unaffected");
        drop(a1);
        let _a2 = registry.admit(&a).expect("a's released seat admits again");
        assert_eq!(registry.connections(), 2);
    }

    /// `0` means unlimited for either cap.
    #[test]
    fn guest_registry_zero_is_unlimited() {
        let registry = GuestRegistry::new(limits(0, 0));
        let a = PrincipalId::new();
        let seats: Vec<_> = (0..100)
            .map(|_| registry.admit(&a).expect("seat"))
            .collect();
        assert_eq!(registry.connections(), 100);
        drop(seats);
        assert_eq!(registry.connections(), 0);
    }

    /// Tripwire for intent-hq/intent#3712: heartbeat bookkeeping must stay on
    /// the monotonic clock. A wall-clock regression would make `mono_ms()`
    /// return epoch-scale values (~1.7e12 ms and rising); the monotonic
    /// process-relative clock stays far below that for any realistic daemon
    /// uptime (the bound below is ~31 years).
    #[test]
    fn mono_ms_is_process_relative_not_wall_clock() {
        let ms = mono_ms();
        assert!(ms >= 0, "monotonic ms must be non-negative: {ms}");
        assert!(
            ms < 1_000_000_000_000,
            "mono_ms() looks like a wall-clock epoch timestamp: {ms}"
        );
    }

    /// `mono_ms()` never goes backwards across successive calls.
    #[test]
    fn mono_ms_is_non_decreasing() {
        let a = mono_ms();
        let b = mono_ms();
        assert!(b >= a, "monotonic clock went backwards: {a} -> {b}");
    }

    /// No `Sec-WebSocket-Extensions` header ⇒ no response header, plain
    /// uncompressed connection (the pre-deflate behavior).
    #[test]
    fn negotiate_declines_when_client_offers_nothing() {
        let (_extensions, header) = negotiate_extensions(&[]);
        assert_eq!(header, None);
    }

    /// A standard browser offer is accepted and the response header names the
    /// agreed extension.
    #[test]
    fn negotiate_accepts_browser_deflate_offer() {
        let offers = vec!["permessage-deflate; client_max_window_bits".to_string()];
        let (_extensions, header) = negotiate_extensions(&offers);
        let header = header.expect("deflate offer accepted");
        assert!(
            header.starts_with("permessage-deflate"),
            "response names the agreed extension: {header}"
        );
    }

    /// An unknown extension is ignored: no response header, clean connection.
    #[test]
    fn negotiate_declines_unknown_extension() {
        let offers = vec!["x-unknown-extension".to_string()];
        let (_extensions, header) = negotiate_extensions(&offers);
        assert_eq!(header, None);
    }

    /// RFC 7692 §7 offers a server MUST decline (unknown parameter, invalid
    /// value, duplicate parameter) fall back to an uncompressed connection
    /// instead of failing the upgrade.
    #[test]
    fn negotiate_declines_unacceptable_deflate_offers() {
        for offer in [
            "permessage-deflate; parameter-from-the-future=3",
            "permessage-deflate; client_max_window_bits=99",
            "permessage-deflate; client_no_context_takeover; client_no_context_takeover",
        ] {
            let (_extensions, header) = negotiate_extensions(&[offer.to_string()]);
            assert_eq!(header, None, "offer must be declined: {offer}");
        }
    }

    /// Multiple header lines are negotiated in order: a declined first offer
    /// falls back to an acceptable second one.
    #[test]
    fn negotiate_accepts_fallback_offer_across_header_lines() {
        let offers = vec![
            "permessage-deflate; parameter-from-the-future=3".to_string(),
            "permessage-deflate".to_string(),
        ];
        let (_extensions, header) = negotiate_extensions(&offers);
        assert_eq!(header.as_deref(), Some("permessage-deflate"));
    }

    /// A syntactically malformed header declines cleanly rather than erroring
    /// the upgrade.
    #[test]
    fn negotiate_declines_malformed_header() {
        let offers = vec!["permessage-deflate; =".to_string()];
        let (_extensions, header) = negotiate_extensions(&offers);
        assert_eq!(header, None);
    }

    /// Aborting `dispatch_forwarded_unary` while a slow-path RPC handler is
    /// in-flight must abort the spawned handler task and release its
    /// `RpcLimiter` permit promptly.
    #[tokio::test]
    async fn dispatch_forwarded_unary_abort_cancels_in_flight_rpc_and_releases_permit() {
        use super::{Caller, EventBus, WorkspaceApi, WsApiServer, WsOptions};
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;
        use tokio::sync::{oneshot, Mutex as AsyncMutex};

        struct DropSignal(Option<oneshot::Sender<()>>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        struct BlockingApi {
            block: AtomicBool,
            entered: AsyncMutex<Option<oneshot::Sender<()>>>,
            dropped: AsyncMutex<Option<oneshot::Sender<()>>>,
        }
        impl WorkspaceApi for BlockingApi {
            fn list_workspaces(
                &self,
                _: intent_core::WorkspaceListFilter,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<Vec<intent_core::Workspace>>>
            {
                Box::pin(async move {
                    if !self.block.load(Ordering::SeqCst) {
                        return Ok(Vec::new());
                    }
                    let dropped_tx = self.dropped.lock().await.take();
                    let _guard = DropSignal(dropped_tx);
                    let entered = self.entered.lock().await.take();
                    if let Some(tx) = entered {
                        let _ = tx.send(());
                    }
                    std::future::pending::<()>().await;
                    Ok(Vec::new())
                })
            }
        }

        let (entered_tx, entered_rx) = oneshot::channel();
        let (dropped_tx, dropped_rx) = oneshot::channel();
        let blocking = Arc::new(BlockingApi {
            block: AtomicBool::new(true),
            entered: AsyncMutex::new(Some(entered_tx)),
            dropped: AsyncMutex::new(Some(dropped_tx)),
        });

        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("store.db"))
            .await
            .unwrap();
        let bus = EventBus::new(store);
        let options = WsOptions {
            rpc_limiter: crate::rpc_limit::RpcLimiter::new(1),
            ..WsOptions::default()
        };
        let server = WsApiServer::new_insecure(blocking.clone(), bus, options, None);
        let raw = r#"{"jsonrpc":"2.0","id":1,"method":"workspace.list","params":{}}"#;

        let caller = || Caller::Wire {
            principal_id: intent_core::PrincipalId::from("p-test"),
            host_role: intent_core::HostRole::Owner,
        };

        let handle = tokio::spawn({
            let server = server.clone();
            let c = caller();
            async move {
                server
                    .dispatch_forwarded_unary(raw, c, None, None, None, true)
                    .await
            }
        });

        // Wait until the spawned slow-path handler is actively executing.
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            entered_rx,
        )
        .await
        .expect("handler should enter")
        .expect("entered channel open");

        // Abort the forwarding dispatch task -> must abort the inner RPC task.
        handle.abort();
        let _ = handle.await;

        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            dropped_rx,
        )
        .await
        .expect("aborted forwarded RPC handler must drop promptly")
        .expect("drop signal sent");

        // The single RpcLimiter permit must now be free: a follow-up call
        // succeeds instead of returning -32011 Server overloaded.
        blocking.block.store(false, Ordering::SeqCst);
        let reply = server
            .dispatch_forwarded_unary(raw, caller(), None, None, None, true)
            .await
            .expect("follow-up RPC should produce a response");
        let parsed: serde_json::Value = serde_json::from_str(&reply).unwrap();
        assert!(
            parsed.get("result").is_some(),
            "permit must be released after abort (expected result, got {parsed})"
        );
    }
}
