//! Capability-gated, identity-aware reverse-dispatch registry (REV-2).
//!
//! Target selection for agent-initiated reverse RPCs (currently `browser.exec`
//! called via the MCP `ws.browser.exec` binding, PROTOCOL §5.14/§12.4). When
//! the caller has no ambient client connection to reverse-dispatch on, the
//! daemon resolves a [`ReverseTarget`] against the live connections:
//!
//! - A connection is **eligible** only once its `client.hello` (§5.17)
//!   advertised `capabilities.browserExec === true` for automation. Native
//!   navigation batches also accept `browserNavigation === true`, preferring
//!   automation-capable clients for default routing. Un-hello'd sockets (
//!   CLIs, dev tooling) and connections without the capability (FE auxiliary
//!   `JsonRpcClient`s) are never candidates — this is what fixes the REV-1
//!   misrouting where the first arrival won regardless of what it could do.
//!   Guest hellos enter only the device roster. Current members can host
//!   ordinary workspace browsers; each dispatch rechecks their authority.
//!   Chief and host reverse requests select only administrator connections.
//! - [`ReverseTarget::Default`] → the client of the **oldest live** eligible
//!   registration, via its **newest** eligible connection (a stale older
//!   socket of that client is skipped). Re-evaluated per request: when that
//!   registration drops, the next-oldest registration's client wins even if
//!   the first client still has a newer connection. None → `NoClient`.
//! - [`ReverseTarget::Preferred`] → the first listed client with an eligible
//!   connection (its newest), else exactly as `Default`.
//! - [`ReverseTarget::Client`] / [`ReverseTarget::Pinned`] → the **newest**
//!   eligible connection of that logical `clientId`; none →
//!   `ClientOffline { client_id, name, pinned }`.
//!
//! The shared REV-2 cases in `tests/fixtures/browser-routing.json` (a copy
//! of the monorepo's `docs/protocol/fixtures/browser-routing/routing.json`)
//! run against this registry in `primary/tests.rs`.
//!
//! Every accepted UDS or WSS connection registers its per-connection
//! [`ReverseChannel`] with the shared [`PrimaryReverseRegistry`] and holds the
//! returned [`PrimaryReverseGuard`] for the life of the connection. A
//! successful `client.hello` binds the connection's logical identity onto the
//! entry ([`PrimaryReverseGuard::bind`], which takes the hello's
//! [`HelloBinding`] so every bind holds a [`BindingReservation`]; a re-hello
//! updates it). Dropping the
//! guard removes the entry — on normal exit, panic-unwind, and task abort
//! (the WSS heartbeat reaper) alike.
//!
//! Logical-client transitions (`client:connected` when a `clientId` gains its
//! first live connection, `client:disconnected` when it loses its last) are
//! recorded as [`ClientTransition`]s **under the registry lock, in mutation
//! order**, and published by one task
//! ([`PrimaryReverseRegistry::spawn_client_event_publisher`]) that drains the
//! queue sequentially. So a stale `client:disconnected` can never overtake
//! the `client:connected` of a same-client reconnect, and an aborted
//! connection's departure is announced exactly like an explicit close.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub use intent_core::ResolvedClient;
use intent_core::{
    now_iso, AgentReverseDispatch, BoxFuture, ClientHostInfo, ClientId, ReverseClientConnections,
    ReverseConnectionInfo, ReverseConnectionSnapshot, ReverseDispatchError, ReverseLiveClient,
    ReverseRoute, ReverseTarget, WorkspaceApi, WorkspaceId,
};
use serde_json::Value;
use tokio::sync::mpsc;

use super::cluster::{
    remote_offline_error, select_remote_candidates, select_remote_navigation_candidates,
    ClusterReverseBridge, LocalDesktopEntry, RemoteReverseError,
};
use super::{request_timeout, ReverseChannel, ReverseError};

/// Global events (empty `workspaceId`, like `settings:changed`) published
/// when a logical client gains its first / loses its last live hello'd
/// connection (REV-2, §6). Defined in the canonical taxonomy so the
/// collaborator allowlist golden classifies them (guests receive only their own).
pub use intent_core::events::{CLIENT_CONNECTED, CLIENT_DISCONNECTED};

/// Which listener accepted a registered connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReverseTransport {
    Uds,
    Wss,
}

impl ReverseTransport {
    /// Wire spelling (`"uds"` / `"wss"`) for `client.list`-style payloads.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            ReverseTransport::Uds => "uds",
            ReverseTransport::Wss => "wss",
        }
    }
}

/// The logical-client identity a connection established via `client.hello`
/// (§5.17). `capabilities` is the hello's `capabilities` object verbatim
/// (`{}` when omitted); `host` is the hello's device identification
/// (`hostname` / `prettyHostname` / `deviceKind`, each optional).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReverseClientIdentity {
    pub client_id: ClientId,
    pub name: Option<String>,
    pub capabilities: Value,
    pub host: ClientHostInfo,
}

impl ReverseClientIdentity {
    /// Whether this identity advertised `capabilities.browserExec === true`.
    #[must_use]
    pub fn browser_exec(&self) -> bool {
        self.capabilities
            .get("browserExec")
            .and_then(Value::as_bool)
            == Some(true)
    }

    /// Whether this identity advertised `capabilities.backendRelay` (`1` or
    /// `true`): it sends `backends.report` and serves `backends.relayCall`.
    #[must_use]
    pub fn backend_relay(&self) -> bool {
        match self.capabilities.get("backendRelay") {
            Some(Value::Bool(b)) => *b,
            Some(Value::Number(n)) => n.as_u64().is_some_and(|v| v >= 1),
            _ => false,
        }
    }

    /// The machine name shown for this client: pretty hostname, hostname,
    /// then the hello `name`, then the client id.
    #[must_use]
    pub fn device_name(&self) -> String {
        self.host
            .pretty_hostname
            .clone()
            .or_else(|| self.host.hostname.clone())
            .or_else(|| self.name.clone())
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| self.client_id.as_str().to_string())
    }

    /// Whether this identity explicitly supports native tab navigation.
    #[must_use]
    pub fn browser_navigation(&self) -> bool {
        self.capabilities["browserNavigation"] == true
    }

    /// `{ clientId, name?, capabilities }` — the `client:connected` /
    /// `client:disconnected` event payload.
    #[must_use]
    pub fn event_data(&self) -> Value {
        let mut data = serde_json::Map::new();
        data.insert("clientId".into(), self.client_id.as_str().into());
        if let Some(name) = &self.name {
            data.insert("name".into(), name.clone().into());
        }
        data.insert("capabilities".into(), self.capabilities.clone());
        Value::Object(data)
    }
}

/// One logical-client transition, recorded under the registry lock in
/// mutation order (see the module docs) and published as a `client:*` event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientTransition {
    /// The `clientId` gained its first live hello'd connection
    /// (⇒ `client:connected`).
    Connected(ReverseClientIdentity),
    /// The `clientId` lost its last live hello'd connection — explicit close,
    /// re-hello under another `clientId`, panic, or task abort
    /// (⇒ `client:disconnected`).
    Disconnected(ReverseClientIdentity),
    /// Authenticated roster transition; independent of browser eligibility.
    Device {
        event_type: &'static str,
        data: Value,
    },
}

impl ClientTransition {
    /// The event type this transition publishes as.
    #[must_use]
    pub fn event_type(&self) -> &'static str {
        match self {
            ClientTransition::Connected(_) => CLIENT_CONNECTED,
            ClientTransition::Disconnected(_) => CLIENT_DISCONNECTED,
            ClientTransition::Device { event_type, .. } => event_type,
        }
    }

    /// The identity carried by the transition.
    #[must_use]
    pub fn identity(&self) -> Option<&ReverseClientIdentity> {
        match self {
            ClientTransition::Connected(identity) | ClientTransition::Disconnected(identity) => {
                Some(identity)
            }
            ClientTransition::Device { .. } => None,
        }
    }

    fn data(&self) -> Value {
        match self {
            Self::Device { data, .. } => data.clone(),
            Self::Connected(identity) | Self::Disconnected(identity) => identity.event_data(),
        }
    }
}

/// One logical client as seen by [`PrimaryReverseRegistry::live_clients`]:
/// every hello'd connection sharing a `clientId`, grouped. `name` and `host`
/// come from the newest connection's hello; `capabilities` is the newest
/// hello's bag with `browserExec` replaced by the per-client aggregate
/// `browser_exec` (true when ANY live connection advertises it — see the
/// module docs); `connected_at` is the ISO-8601 registration time of the
/// oldest live connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveClient {
    pub client_id: ClientId,
    pub name: Option<String>,
    pub capabilities: Value,
    pub host: ClientHostInfo,
    /// Whether any live connection of this client is `browserExec`-eligible
    /// — the same predicate `resolve` / `dispatch` route on.
    pub browser_exec: bool,
    pub connections: usize,
    /// One entry per live connection, oldest first.
    pub transports: Vec<ReverseTransport>,
    pub connected_at: String,
}

impl LiveClient {
    /// The `client.list` wire projection.
    #[must_use]
    pub fn to_wire(&self) -> ReverseLiveClient {
        ReverseLiveClient {
            principal_id: None,
            host_role: None,
            login: None,
            display_name: None,
            avatar_url: None,
            identity: None,
            client_id: self.client_id.clone(),
            name: self.name.clone(),
            capabilities: self.capabilities.clone(),
            host: self.host.clone(),
            connections: self.connections,
            transports: self
                .transports
                .iter()
                .map(|t| t.as_str().to_string())
                .collect(),
            connected_at: self.connected_at.clone(),
        }
    }
}

/// Registry of live reverse channels ordered by arrival. Cheap to clone
/// (`Arc` inside).
#[derive(Clone, Default)]
pub struct PrimaryReverseRegistry {
    inner: Arc<Inner>,
}

/// Presence of one logical client with at least one live hello'd
/// connection — the indexed projection behind
/// [`PrimaryReverseRegistry::host_presence`]. Maintained under the registry
/// lock by every mutation (`bind` / removal), never rebuilt on read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientPresence {
    /// The hello `name` of the client's most recent hello (newest wins, as
    /// for [`LiveClient`]).
    pub name: Option<String>,
    /// Live hello'd connections sharing the `clientId`.
    pub connections: usize,
}

/// Everything guarded by the registry lock: the arrival-ordered connection
/// entries plus the two indexes derived from them.
#[derive(Default)]
struct State {
    closed: bool,
    entries: VecDeque<Entry>,
    presence: HashMap<ClientId, ClientPresence>,
    /// Entry id → the `clientId` its hello bound, for hello'd connections
    /// only. Backs [`PrimaryReverseGuard::bound_client_id`] (the per-report
    /// host-identity lookup on the `browser.*` write path) so it never walks
    /// `entries`. Maintained by `bind` / removal alongside `presence`.
    bound: HashMap<u64, ClientId>,
    /// Maintained on mutation, so roster reads clone only the returned rows.
    devices: Vec<ReverseLiveClient>,
    /// `clientId`s with a `client.hello` in flight (reserved before the hello
    /// persists its client row, released after the bind), counted per id.
    /// Read by [`PrimaryReverseRegistry::client_active`] so the superseded-id
    /// tab rehome (intent-hq/intent#8045) never moves a host that is about to
    /// bind.
    binding: HashMap<ClientId, usize>,
}

impl State {
    /// Account a hello'd connection of `identity` in the presence index.
    /// Call after the connection's entry carries `identity`.
    fn presence_add(&mut self, identity: &ReverseClientIdentity) {
        self.presence
            .entry(identity.client_id.clone())
            .or_insert_with(|| ClientPresence {
                name: None,
                connections: 0,
            })
            .connections += 1;
        self.presence_refresh_name(&identity.client_id);
    }

    /// Drop one hello'd connection of `client_id` from the presence index;
    /// the client disappears with its last connection, otherwise its name
    /// falls back to the newest remaining hello. Call after the connection's
    /// entry no longer carries `client_id`.
    fn presence_remove(&mut self, client_id: &ClientId) {
        if let Some(entry) = self.presence.get_mut(client_id) {
            entry.connections = entry.connections.saturating_sub(1);
            if entry.connections == 0 {
                self.presence.remove(client_id);
                return;
            }
        }
        self.presence_refresh_name(client_id);
    }

    /// Re-derive `client_id`'s presence name from its live entries with the
    /// same rule as [`PrimaryReverseRegistry::live_clients`] (the highest
    /// live [`Entry::hello_seq`] wins — hello order, not registration
    /// order), so the index never keeps the name of a connection that
    /// dropped or re-hello'd under another id. Mutation path only; reads
    /// stay O(1).
    fn presence_refresh_name(&mut self, client_id: &ClientId) {
        let Some(presence) = self.presence.get_mut(client_id) else {
            return;
        };
        presence.name = self
            .entries
            .iter()
            .filter(|e| e.has_client(client_id))
            .max_by_key(|e| e.hello_seq)
            .and_then(|e| e.identity.as_ref().and_then(|i| i.name.clone()));
    }
}

struct Inner {
    state: Mutex<State>,
    next_id: AtomicU64,
    desktop_changes: Arc<tokio::sync::Notify>,
    /// Source of [`Entry::hello_seq`]; bumped under the `entries` lock.
    next_hello_seq: AtomicU64,
    /// Ordered transition queue. Every `send` happens while `entries` is
    /// locked, so queue order is exactly registry-mutation order; the sender
    /// never blocks, so it is safe from `Drop` (abort / unwind paths).
    transitions: mpsc::UnboundedSender<ClientTransition>,
    /// The queue's consumer end, parked until a publisher claims it via
    /// [`PrimaryReverseRegistry::take_transitions`].
    transition_rx: Mutex<Option<mpsc::UnboundedReceiver<ClientTransition>>>,
    publisher_stop: tokio::sync::watch::Sender<bool>,
    publisher: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Optional server-only cluster bridge (`INTENTD_SERVER_FORWARDING=1`).
    /// Always `None` on desktop `intentd` and when forwarding is off.
    cluster_bridge: Mutex<Option<Arc<dyn ClusterReverseBridge>>>,
}

impl Default for Inner {
    fn default() -> Self {
        let (transitions, transition_rx) = mpsc::unbounded_channel();
        Self {
            state: Mutex::new(State::default()),
            next_id: AtomicU64::new(0),
            desktop_changes: Arc::new(tokio::sync::Notify::new()),
            next_hello_seq: AtomicU64::new(0),
            transitions,
            transition_rx: Mutex::new(Some(transition_rx)),
            publisher_stop: tokio::sync::watch::channel(false).0,
            publisher: Mutex::new(None),
            cluster_bridge: Mutex::new(None),
        }
    }
}

struct Entry {
    monitor_hello: monitor::ConnectionHello,
    /// Monotonic registration sequence — the arrival order.
    id: u64,
    channel: ReverseChannel,
    transport: ReverseTransport,
    connected_at: String,
    /// `None` until the connection's first successful `client.hello`.
    identity: Option<ReverseClientIdentity>,
    /// Registry-wide monotonic sequence of the hello that set `identity`
    /// (`0` before the first hello). Orders hellos across connections so
    /// "newest hello wins" keys on hello order, not registration order.
    hello_seq: u64,
    device: Option<devices::DeviceBinding>,
    device_managed: bool,
    desktop_epoch: String,
}

impl Entry {
    /// Browser targets need both the advertised capability and independently
    /// authenticated owner/member authority. Request dispatch rechecks members.
    fn is_eligible(&self) -> bool {
        self.channel.may_host_browser()
            && self
                .identity
                .as_ref()
                .is_some_and(ReverseClientIdentity::browser_exec)
    }

    fn navigation_eligible(&self) -> bool {
        self.channel.may_host_browser()
            && self
                .identity
                .as_ref()
                .is_some_and(|i| i.browser_exec() || i.browser_navigation())
    }

    fn has_client(&self, client_id: &ClientId) -> bool {
        self.identity
            .as_ref()
            .is_some_and(|i| &i.client_id == client_id)
    }

    pub(super) fn to_local_desktop_entry(&self) -> Option<LocalDesktopEntry> {
        // Guests never host browser/reverse work, so never publish them to
        // `desktop_connection`.
        if !self.channel.may_host_browser() {
            return None;
        }
        let (identity, principal_id, hello_seq) = match (&self.device, &self.identity) {
            (Some(device), Some(identity)) => (
                identity,
                device.principal_id.clone(),
                self.hello_seq.max(device.hello_seq),
            ),
            (Some(device), None) => (
                &device.identity,
                device.principal_id.clone(),
                device.hello_seq,
            ),
            (None, Some(identity)) => (
                identity,
                intent_core::PrincipalId::from("owner"),
                self.hello_seq,
            ),
            (None, None) => return None,
        };
        let host_role = if self.channel.is_administrator() {
            intent_core::HostRole::Owner
        } else if self.channel.may_host_browser() {
            intent_core::HostRole::Member
        } else {
            intent_core::HostRole::Guest
        };
        Some(LocalDesktopEntry {
            connection_epoch: self.desktop_epoch.clone(),
            client_id: identity.client_id.clone(),
            principal_id,
            host_role,
            device_name: identity.name.clone(),
            capabilities: identity.capabilities.clone(),
            hello_seq,
            connected_at: self.connected_at.clone(),
        })
    }
}

impl Inner {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("primary reverse entries poisoned")
    }

    pub(super) fn cluster_bridge(&self) -> Option<Arc<dyn ClusterReverseBridge>> {
        self.cluster_bridge
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Remove entry `id` and return its channel. When the entry was the last
    /// live connection of its logical client, a `Disconnected` transition is
    /// queued before the lock is released.
    fn remove(&self, id: u64) -> Option<ReverseChannel> {
        let mut state = self.lock();
        let pos = state.entries.iter().position(|e| e.id == id)?;
        let entry = state.entries.remove(pos)?;
        let removed_epoch = entry.desktop_epoch.clone();
        let had_identity = entry.identity.is_some() || entry.device.is_some();
        self.desktop_changes.notify_waiters();
        if entry.device_managed {
            state.refresh_devices(&self.transitions);
        }
        state.bound.remove(&id);
        if let Some(identity) = entry.identity {
            state.presence_remove(&identity.client_id);
            if !entry.device_managed && !state.presence.contains_key(&identity.client_id) {
                let _ = self
                    .transitions
                    .send(ClientTransition::Disconnected(identity));
            }
        }
        drop(state);
        if had_identity {
            if let Some(bridge) = self.cluster_bridge() {
                bridge.on_local_removed(removed_epoch);
            }
        }
        entry.monitor_hello.retire();
        Some(entry.channel)
    }
}

/// Resolve `target` against `entries` (arrival order) to the channel that
/// should receive the request.
fn resolve_entry<'a>(
    entries: &'a VecDeque<Entry>,
    target: &ReverseTarget,
) -> Result<&'a Entry, ReverseDispatchError> {
    resolve_entry_matching(entries, target, |_| true)
}

fn resolve_entry_matching<'a>(
    entries: &'a VecDeque<Entry>,
    target: &ReverseTarget,
    allowed: impl Fn(&Entry) -> bool,
) -> Result<&'a Entry, ReverseDispatchError> {
    resolve_entry_capability(entries, target, |e| e.is_eligible() && allowed(e))
}

fn resolve_entry_capability<'a>(
    entries: &'a VecDeque<Entry>,
    target: &ReverseTarget,
    allowed: impl Fn(&Entry) -> bool,
) -> Result<&'a Entry, ReverseDispatchError> {
    match target {
        // REV-2 rule 5 focus preference (intent-hq/intent#7855): the first
        // listed client that still has an eligible connection, resolved
        // under the same lock as the fallback so a drop in between cannot
        // turn the preference into an offline error.
        ReverseTarget::Preferred(clients) => clients
            .iter()
            .find_map(|client_id| {
                entries
                    .iter()
                    .rev()
                    .find(|e| e.has_client(client_id) && allowed(e))
            })
            .map_or_else(
                || resolve_entry_capability(entries, &ReverseTarget::Default, allowed),
                Ok,
            ),
        // The client of the oldest live eligible registration is the
        // primary (re-evaluated per request, so it changes when that
        // registration drops even if the client has a newer connection),
        // and the request goes to that client's newest eligible connection,
        // the same rule as `Client` / `Pinned`: an older socket of the same
        // app that stopped answering must not take every unpinned dispatch
        // (intent-hq/intent#7902).
        ReverseTarget::Default => {
            let first = entries
                .iter()
                .find(|e| allowed(e))
                .ok_or(ReverseDispatchError::NoClient)?;
            let client_id = &first
                .identity
                .as_ref()
                .expect("an eligible entry always carries an identity")
                .client_id;
            // `first` itself matches, so the newest match always exists.
            Ok(entries
                .iter()
                .rev()
                .find(|e| e.has_client(client_id) && allowed(e))
                .unwrap_or(first))
        }
        ReverseTarget::Client(client_id) | ReverseTarget::Pinned(client_id) => entries
            .iter()
            .rev()
            .find(|e| e.has_client(client_id) && allowed(e))
            .ok_or_else(|| ReverseDispatchError::ClientOffline {
                client_id: client_id.clone(),
                name: entries
                    .iter()
                    .rev()
                    .filter(|e| e.has_client(client_id))
                    .find_map(|e| e.identity.as_ref().and_then(|i| i.name.clone())),
                pinned: matches!(target, ReverseTarget::Pinned(_)),
            }),
    }
}

/// One logical client's live hello'd connections, oldest first, and the
/// identity of its newest hello (by hello sequence, not registration
/// order), which supplies the display fields.
struct ClientGroup<'a> {
    newest: &'a ReverseClientIdentity,
    newest_hello: u64,
    entries: Vec<&'a Entry>,
}

/// Hello'd `entries` grouped by `clientId`, in first-connection order;
/// un-hello'd connections are omitted. Shared by `client.list`
/// ([`PrimaryReverseRegistry::live_clients`]) and `ws.browser.clients()`
/// ([`PrimaryReverseRegistry::connection_snapshot`]) so both name a client
/// the same way.
fn group_by_client(entries: &VecDeque<Entry>) -> Vec<ClientGroup<'_>> {
    let mut groups: Vec<ClientGroup<'_>> = Vec::new();
    for entry in entries {
        let Some(identity) = &entry.identity else {
            continue;
        };
        match groups
            .iter_mut()
            .find(|g| g.newest.client_id == identity.client_id)
        {
            Some(group) => {
                group.entries.push(entry);
                if entry.hello_seq > group.newest_hello {
                    group.newest_hello = entry.hello_seq;
                    group.newest = identity;
                }
            }
            None => groups.push(ClientGroup {
                newest: identity,
                newest_hello: entry.hello_seq,
                entries: vec![entry],
            }),
        }
    }
    groups
}

/// Desktop preference applies only to default selection, never to a pin.
fn resolve_navigation_entry<'a>(
    entries: &'a VecDeque<Entry>,
    target: &ReverseTarget,
    workspace_id: &WorkspaceId,
) -> Result<&'a Entry, ReverseDispatchError> {
    let in_scope = |e: &Entry| member_scoped(workspace_id.as_str()) || e.channel.is_administrator();
    // Focus is a preference among clients capable of this action. If none
    // remains eligible, use the same desktop-first default as an unfocused open.
    if let ReverseTarget::Preferred(clients) = target {
        if let Some(entry) = clients.iter().find_map(|client| {
            entries
                .iter()
                .rev()
                .find(|e| e.has_client(client) && e.navigation_eligible() && in_scope(e))
        }) {
            return Ok(entry);
        }
        return resolve_navigation_entry(entries, &ReverseTarget::Default, workspace_id);
    }
    if matches!(target, ReverseTarget::Default) {
        if let Ok(desktop) = resolve_entry_matching(entries, target, in_scope) {
            return Ok(desktop);
        }
    }
    resolve_entry_capability(entries, target, |e| e.navigation_eligible() && in_scope(e))
}

/// Whether a `browser.exec` scoped to `workspace_id` may go to member
/// connections; Chief (and an unscoped request) selects administrator
/// connections only.
fn member_scoped(workspace_id: &str) -> bool {
    !workspace_id.is_empty() && !WorkspaceId::from(workspace_id).is_chief()
}

/// The connection a reverse request went to, captured cheaply under the
/// registry lock and formatted only if the request times out.
struct ConnectionLabel {
    id: u64,
    transport: ReverseTransport,
    connected_at: String,
    client: Option<(ClientId, Option<String>)>,
}

impl ConnectionLabel {
    fn of(entry: &Entry) -> Self {
        Self {
            id: entry.id,
            transport: entry.transport,
            connected_at: entry.connected_at.clone(),
            client: entry
                .identity
                .as_ref()
                .map(|i| (i.client_id.clone(), i.name.clone())),
        }
    }
}

/// `browser client "<name>" (<clientId>) on connection <n> over <transport>,
/// connected <ts>`, so a report of a silent client says which one it was.
/// The hello-supplied name is Debug-escaped.
impl std::fmt::Display for ConnectionLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.client {
            Some((id, Some(name))) => write!(f, "browser client {name:?} ({})", id.as_str())?,
            Some((id, None)) => write!(f, "browser client {}", id.as_str())?,
            None => f.write_str("browser client")?,
        }
        write!(
            f,
            " on connection {} over {}, connected {}",
            self.id,
            self.transport.as_str(),
            self.connected_at
        )
    }
}

impl PrimaryReverseRegistry {
    /// Build an empty registry (no clients connected).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Install (or clear) the server-only cluster reverse bridge
    /// (`INTENTD_SERVER_FORWARDING=1`). When installed, already-bound local
    /// connections are immediately reported to the bridge.
    pub fn set_cluster_bridge(&self, bridge: Option<Arc<dyn ClusterReverseBridge>>) {
        let existing: Vec<LocalDesktopEntry> = if bridge.is_some() {
            let state = self.inner.lock();
            state
                .entries
                .iter()
                .filter_map(Entry::to_local_desktop_entry)
                .collect()
        } else {
            Vec::new()
        };
        self.inner
            .cluster_bridge
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone_from(&bridge);
        if let Some(bridge) = bridge {
            for entry in existing {
                bridge.on_local_bound(entry);
            }
        }
    }

    /// Dispatch a forwarded reverse call directly to a specific local
    /// `(connection_epoch, client_id)` on the receiving process (P4).
    ///
    /// Re-checks connection liveness, `connection_epoch`, and reverse-call
    /// authority BEFORE sending anything to the desktop's WebSocket:
    /// - Stale/missing `(connection_epoch, client_id)` returns
    ///   [`RemoteReverseError::TargetGone`].
    /// - Non-admin members may receive ONLY workspace-scoped `browser.exec`
    ///   (never `desktop.control`, `host.openExternal`, `backends.relayCall`,
    ///   or unscoped/Chief calls), and [`ReverseChannel::request`] additionally
    ///   re-verifies current durable membership and workspace access in the
    ///   store before emitting `rev-<n>`.
    ///
    /// # Errors
    /// Returns [`RemoteReverseError::TargetGone`] when the target connection
    /// is gone, or [`RemoteReverseError::Reverse`] on authorization rejection,
    /// timeout, or client error.
    pub async fn dispatch_local_to_epoch(
        &self,
        connection_epoch: &str,
        client_id: &ClientId,
        target_principal_id: &intent_core::PrincipalId,
        method: &str,
        params: Value,
        timeout: std::time::Duration,
    ) -> Result<Value, RemoteReverseError> {
        let navigation = method == "browser.exec"
            && params["actions"]
                .as_array()
                .is_some_and(|a| intent_core::browser_navigation_actions(a));

        let target_info = {
            let state = self.inner.lock();
            state
                .entries
                .iter()
                .find(|entry| {
                    entry.desktop_epoch == connection_epoch
                        && (entry.has_client(client_id)
                            || entry
                                .device
                                .as_ref()
                                .is_some_and(|d| &d.identity.client_id == client_id))
                })
                .map(|entry| {
                    let desktop_cap = entry
                        .identity
                        .as_ref()
                        .or_else(|| entry.device.as_ref().map(|d| &d.identity))
                        .is_some_and(|id| id.capabilities["desktopControl"].as_u64() == Some(1));
                    let relay_cap = entry
                        .identity
                        .as_ref()
                        .is_some_and(ReverseClientIdentity::backend_relay);
                    let entry_principal = entry.device.as_ref().map(|d| d.principal_id.clone());
                    (
                        entry.channel.clone(),
                        entry.channel.is_administrator(),
                        entry.is_eligible(),
                        entry.navigation_eligible(),
                        desktop_cap,
                        relay_cap,
                        entry_principal,
                    )
                })
        };

        let Some((
            channel,
            is_admin,
            is_eligible,
            nav_eligible,
            desktop_cap,
            relay_cap,
            entry_principal,
        )) = target_info
        else {
            return Err(RemoteReverseError::TargetGone);
        };

        let forbidden = |detail: &str| {
            RemoteReverseError::Reverse(ReverseError {
                code: i64::from(crate::catalog::FORBIDDEN_ERROR_CODE),
                message: format!("{}: {detail}", crate::catalog::FORBIDDEN_ERROR_MESSAGE),
                data: None,
                timed_out: false,
            })
        };

        if let Some(ref entry_principal) = entry_principal {
            if entry_principal != target_principal_id {
                return Err(forbidden("reverse RPC principal mismatch"));
            }
        }

        if is_admin {
            match method {
                "browser.exec" => {
                    let cap_ok = if navigation {
                        nav_eligible
                    } else {
                        is_eligible
                    };
                    if !cap_ok {
                        return Err(forbidden("connection is not eligible for browser.exec"));
                    }
                }
                "desktop.control" => {
                    if !is_eligible || !desktop_cap {
                        return Err(RemoteReverseError::TargetGone);
                    }
                    if entry_principal.is_none()
                        || params["connectionEpoch"].as_str() != Some(connection_epoch)
                        || params["principalId"].as_str() != Some(target_principal_id.as_str())
                    {
                        return Err(forbidden("desktop.control binding mismatch"));
                    }
                }
                "backends.relayCall" => {
                    if !relay_cap {
                        return Err(RemoteReverseError::TargetGone);
                    }
                }
                "host.openExternal" | "assistant.relay" => {
                    if !is_eligible {
                        return Err(forbidden(&format!(
                            "connection is not eligible for {method}"
                        )));
                    }
                }
                other => {
                    return Err(forbidden(&format!("unsupported reverse RPC {other}")));
                }
            }
        } else {
            // Non-admin members must NEVER receive desktop.control,
            // host.openExternal, backends.relayCall, or an unscoped/Chief
            // reverse call (P0 §6, P4 coordinator condition).
            if method != "browser.exec" {
                return Err(forbidden(&format!(
                    "reverse RPC {method} requires an administrator connection"
                )));
            }
            if !params["workspaceId"].as_str().is_some_and(member_scoped) {
                return Err(forbidden(
                    "non-admin reverse RPC browser.exec requires a non-Chief workspaceId",
                ));
            }
            let cap_ok = if navigation {
                nav_eligible
            } else {
                is_eligible
            };
            if !cap_ok {
                return Err(forbidden(
                    "connection is not eligible for workspace-scoped browser.exec",
                ));
            }
        }

        // Once `channel.request` is invoked, the frame may already have been
        // written to the desktop WebSocket. Any error from `channel.request`
        // (including a mid-flight connection close) is an unknown outcome and
        // MUST NEVER map to `TargetGone` (which would cause the holder to
        // fall back and re-execute on another desktop).
        channel
            .request(method, params, timeout)
            .await
            .map_err(RemoteReverseError::Reverse)
    }

    /// Register `channel` (accepted by `transport`) as a live connection and
    /// return a guard whose drop removes the entry (RAII: the caller holds it
    /// for the connection's lifetime). The connection is not an eligible
    /// reverse target until [`PrimaryReverseGuard::bind`] attaches a
    /// `client.hello` identity (a [`HelloBinding`]) advertising `browserExec`.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn register(
        &self,
        channel: ReverseChannel,
        transport: ReverseTransport,
    ) -> PrimaryReverseGuard {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let mut state = self.inner.lock();
        if state.closed {
            channel.close();
            return PrimaryReverseGuard { registry: None, id };
        }
        state.entries.push_back(Entry {
            monitor_hello: monitor::ConnectionHello::default(),
            id,
            channel,
            transport,
            connected_at: now_iso(),
            identity: None,
            hello_seq: 0,
            device: None,
            device_managed: false,
            desktop_epoch: intent_core::desktop::new_connection_epoch(),
        });
        PrimaryReverseGuard {
            registry: Some(self.inner.clone()),
            id,
        }
    }

    /// The channel a [`ReverseTarget::Default`] dispatch would use right now
    /// (the first-connected eligible client's newest eligible connection),
    /// or `None` when no eligible
    /// client is connected. A cheap clone of the entry's channel; the entry
    /// stays registered.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn primary(&self) -> Option<ReverseChannel> {
        resolve_entry(&self.inner.lock().entries, &ReverseTarget::Default)
            .ok()
            .map(|e| e.channel.clone())
    }

    /// Resolve `target` without dispatching — the probe behind
    /// `workspace.getBrowserClient`. Same rules and errors as `dispatch`.
    ///
    /// # Errors
    ///
    /// `NoClient` when `Default` finds no eligible connection; `ClientOffline`
    /// when the named client has no live eligible connection.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub fn resolve(&self, target: &ReverseTarget) -> Result<ResolvedClient, ReverseDispatchError> {
        if let ReverseTarget::Preferred(clients) = target {
            if let Some(bridge) = self.inner.cluster_bridge() {
                let remote = bridge.cached_remote_entries();
                let state = self.inner.lock();
                for client_id in clients {
                    if let Some(entry) = state
                        .entries
                        .iter()
                        .rev()
                        .find(|e| e.has_client(client_id) && e.is_eligible())
                    {
                        let identity = entry
                            .identity
                            .as_ref()
                            .expect("an eligible entry always carries an identity");
                        return Ok(ResolvedClient {
                            client_id: identity.client_id.clone(),
                            name: identity.name.clone(),
                            host: identity.host.clone(),
                        });
                    }
                    if let Some(entry) = select_remote_candidates(
                        &remote,
                        &ReverseTarget::Client(client_id.clone()),
                        super::cluster::RemoteDesktopEntry::is_eligible,
                    )
                    .into_iter()
                    .next()
                    {
                        return Ok(ResolvedClient {
                            client_id: entry.client_id,
                            name: entry.device_name,
                            host: ClientHostInfo::default(),
                        });
                    }
                }
                drop(state);
                return self.resolve(&ReverseTarget::Default);
            }
        }
        let local = {
            let state = self.inner.lock();
            resolve_entry(&state.entries, target).map(|entry| {
                let identity = entry
                    .identity
                    .as_ref()
                    .expect("an eligible entry always carries an identity");
                ResolvedClient {
                    client_id: identity.client_id.clone(),
                    name: identity.name.clone(),
                    host: identity.host.clone(),
                }
            })
        };
        if local.is_ok() {
            return local;
        }
        if let Some(bridge) = self.inner.cluster_bridge() {
            let remote = bridge.cached_remote_entries();
            if let Some(entry) = select_remote_candidates(
                &remote,
                target,
                super::cluster::RemoteDesktopEntry::is_eligible,
            )
            .into_iter()
            .next()
            {
                return Ok(ResolvedClient {
                    client_id: entry.client_id,
                    name: entry.device_name,
                    host: ClientHostInfo::default(),
                });
            }
        }
        local
    }

    /// The newest live connection of `client_id` that may relay the
    /// Assistant's calls: bound to the host owner (administrator) and
    /// advertising `capabilities.backendRelay`. `None` when the client has
    /// no such connection right now.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn relay_channel(&self, client_id: &ClientId) -> Option<ReverseChannel> {
        let state = self.inner.lock();
        state
            .entries
            .iter()
            .filter(|e| e.has_client(client_id) && e.channel.is_administrator())
            .filter(|e| {
                e.identity
                    .as_ref()
                    .is_some_and(ReverseClientIdentity::backend_relay)
            })
            .max_by_key(|e| e.hello_seq)
            .map(|e| e.channel.clone())
    }

    /// The identity of `client_id`'s newest hello'd live connection.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn client_identity(&self, client_id: &ClientId) -> Option<ReverseClientIdentity> {
        let state = self.inner.lock();
        state
            .entries
            .iter()
            .filter(|e| e.has_client(client_id))
            .max_by_key(|e| e.hello_seq)
            .and_then(|e| e.identity.clone())
    }

    /// Live hello'd connections grouped by `clientId`, ordered by each
    /// client's first connection. Un-hello'd connections are omitted;
    /// ineligible (no `browserExec`) clients are included — this is the
    /// `client.list` projection, not the eligibility set. Per client,
    /// `browser_exec` (and the projected `capabilities.browserExec`) is the
    /// OR over its live connections, so it agrees with what `resolve` routes
    /// to regardless of hello order.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn live_clients(&self) -> Vec<LiveClient> {
        let state = self.inner.lock();
        group_by_client(&state.entries)
            .into_iter()
            .map(|group| {
                let browser_exec = group.entries.iter().any(|e| {
                    e.identity
                        .as_ref()
                        .is_some_and(ReverseClientIdentity::browser_exec)
                });
                let mut capabilities = match &group.newest.capabilities {
                    Value::Object(map) => map.clone(),
                    _ => serde_json::Map::new(),
                };
                capabilities.insert("browserExec".into(), Value::Bool(browser_exec));
                if group.entries.iter().any(|e| {
                    e.identity
                        .as_ref()
                        .is_some_and(ReverseClientIdentity::browser_navigation)
                }) {
                    capabilities.insert("browserNavigation".into(), Value::Bool(true));
                }
                LiveClient {
                    client_id: group.newest.client_id.clone(),
                    name: group.newest.name.clone(),
                    capabilities: Value::Object(capabilities),
                    host: group.newest.host.clone(),
                    browser_exec,
                    connections: group.entries.len(),
                    transports: group.entries.iter().map(|e| e.transport).collect(),
                    connected_at: group.entries[0].connected_at.clone(),
                }
            })
            .collect()
    }

    /// Every live hello'd connection grouped by `clientId` (the grouping and
    /// newest-hello `name` of [`Self::live_clients`]) plus where each of
    /// `targets` would be delivered for a `browser.exec` scoped to
    /// `workspace_id` — the same eligibility, scope and newest-connection
    /// rules as `dispatch`. A connection's `can_host_browser` applies that
    /// same scope (Chief: administrator connections only). One lock
    /// acquisition, so the routes always name a listed connection, under
    /// the listed client name. Read-only: nothing is sent to any client.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn connection_snapshot(
        &self,
        workspace_id: &WorkspaceId,
        targets: &[ReverseTarget],
    ) -> ReverseConnectionSnapshot {
        let member_scope = member_scoped(workspace_id.as_str());
        let in_scope = |entry: &Entry| member_scope || entry.channel.is_administrator();
        let state = self.inner.lock();
        let clients: Vec<ReverseClientConnections> = group_by_client(&state.entries)
            .into_iter()
            .map(|group| {
                let connections: Vec<ReverseConnectionInfo> = group
                    .entries
                    .iter()
                    .map(|entry| {
                        let can_host_browser = entry.is_eligible() && in_scope(entry);
                        let can_host_desktop = can_host_browser
                            && entry.identity.as_ref().is_some_and(|i| {
                                i.capabilities["desktopControl"].as_u64() == Some(1)
                            });
                        ReverseConnectionInfo {
                            connection_id: entry.id,
                            transport: entry.transport.as_str().to_string(),
                            connected_at: entry.connected_at.clone(),
                            can_host_browser,
                            can_host_desktop,
                        }
                    })
                    .collect();
                ReverseClientConnections {
                    client_id: group.newest.client_id.clone(),
                    name: group.newest.name.clone(),
                    host: group.newest.host.clone(),
                    can_host_browser: connections.iter().any(|c| c.can_host_browser),
                    can_host_desktop: connections.iter().any(|c| c.can_host_desktop),
                    connections,
                }
            })
            .collect();
        let routes = targets
            .iter()
            .map(
                |target| match resolve_entry_matching(&state.entries, target, in_scope) {
                    Ok(entry) => {
                        let client_id = &entry
                            .identity
                            .as_ref()
                            .expect("an eligible entry always carries an identity")
                            .client_id;
                        ReverseRoute {
                            client_id: Some(client_id.clone()),
                            name: clients
                                .iter()
                                .find(|c| &c.client_id == client_id)
                                .and_then(|c| c.name.clone()),
                            connection_id: Some(entry.id),
                            error: None,
                        }
                    }
                    Err(error) => ReverseRoute::failed(&error),
                },
            )
            .collect();
        ReverseConnectionSnapshot { clients, routes }
    }

    /// Whether `client_id` has a live hello'd connection or a `client.hello`
    /// in flight ([`PrimaryReverseGuard::claim_hello`]). A hello reserves
    /// its id before it persists the client row, and the store serializes that
    /// write with the rehome's transaction, so a host this reports inactive
    /// inside the rehome's write transaction can only bind after the commit.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn client_active(&self, client_id: &ClientId) -> bool {
        let local_active = {
            let state = self.inner.lock();
            state.presence.contains_key(client_id) || state.binding.contains_key(client_id)
        };
        if local_active {
            return true;
        }
        self.inner.cluster_bridge().is_some_and(|bridge| {
            bridge
                .cached_remote_entries()
                .iter()
                .any(|e| &e.client_id == client_id && e.may_host_browser())
        })
    }

    /// Presence of the given logical clients: one O(1) index lookup per
    /// distinct id under a single lock acquisition, independent of how many
    /// connections the daemon holds. Absent keys are offline. This is the
    /// `browser.listTabs` `hostName` / `hostConnected` decoration source —
    /// the index is maintained by registry mutations (rung 1 of the derived
    /// field ladder), so a list of N tabs costs O(N) regardless of client
    /// count.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn host_presence(&self, hosts: &HashSet<&ClientId>) -> HashMap<ClientId, ClientPresence> {
        let mut out: HashMap<ClientId, ClientPresence> = {
            let state = self.inner.lock();
            hosts
                .iter()
                .filter_map(|id| {
                    state
                        .presence
                        .get(*id)
                        .map(|presence| ((*id).clone(), presence.clone()))
                })
                .collect()
        };
        if let Some(bridge) = self.inner.cluster_bridge() {
            let remote = bridge.cached_remote_entries();
            let mut best_seq: HashMap<ClientId, u64> = HashMap::new();
            for entry in remote {
                if !entry.may_host_browser() || !hosts.contains(&entry.client_id) {
                    continue;
                }
                let presence =
                    out.entry(entry.client_id.clone())
                        .or_insert_with(|| ClientPresence {
                            name: None,
                            connections: 0,
                        });
                presence.connections += 1;
                let seq = best_seq.entry(entry.client_id.clone()).or_insert(0);
                if entry.hello_seq >= *seq
                    && (presence.name.is_none() || entry.device_name.is_some())
                {
                    *seq = entry.hello_seq;
                    if entry.device_name.is_some() {
                        presence.name = entry.device_name;
                    }
                }
            }
        }
        out
    }

    /// Number of live registrations, hello'd or not (test / diagnostic aid
    /// only).
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.lock().entries.len()
    }

    /// Claim the consumer end of the transition queue. Only the first call
    /// gets it (`None` afterwards): the queue has exactly one consumer so the
    /// publish order stays the mutation order. Transitions recorded before
    /// the claim are retained, not dropped.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn take_transitions(&self) -> Option<mpsc::UnboundedReceiver<ClientTransition>> {
        self.inner
            .transition_rx
            .lock()
            .expect("primary reverse transition receiver poisoned")
            .take()
    }

    /// Spawn the single task that publishes queued transitions as
    /// `client:connected` / `client:disconnected` events (global, `data:
    /// { clientId, name?, capabilities }`) on `api`, one at a time in
    /// registry-mutation order. Every listener sharing the registry calls this
    /// on start; the first call spawns the publisher and later calls are
    /// no-ops. Must be called from within a tokio runtime.
    ///
    /// # Panics
    /// Panics if the publisher mutex is poisoned or no Tokio runtime is active.
    pub fn spawn_client_event_publisher(&self, api: Arc<dyn WorkspaceApi>) {
        let Some(mut rx) = self.take_transitions() else {
            return;
        };
        let mut stop = self.inner.publisher_stop.subscribe();
        let publisher = tokio::spawn(async move {
            loop {
                if *stop.borrow() {
                    rx.close();
                    break;
                }
                tokio::select! {
                    _ = stop.changed() => {},
                    transition = rx.recv() => match transition {
                        Some(transition) => publish_client_event(api.as_ref(), &transition).await,
                        None => return,
                    },
                }
            }
            while let Some(transition) = rx.recv().await {
                publish_client_event(api.as_ref(), &transition).await;
            }
        });
        *self.inner.publisher.lock().unwrap() = Some(publisher);
    }

    /// Refuse new channels and release all remote waits, even on idle sockets.
    /// Connection guards may subsequently drop; removal is idempotent.
    pub fn begin_shutdown(&self) {
        let ids = {
            let mut state = self.inner.lock();
            state.closed = true;
            state
                .entries
                .iter()
                .map(|entry| entry.id)
                .collect::<Vec<_>>()
        };
        for id in ids {
            if let Some(channel) = self.inner.remove(id) {
                channel.close();
            }
        }
    }

    /// Drain client transitions after request and connection producers settle.
    ///
    /// # Errors
    /// Returns an error if the publisher did not finish normally.
    ///
    /// # Panics
    /// Panics if the publisher mutex is poisoned.
    pub async fn shutdown_publisher(&self) -> Result<(), tokio::task::JoinError> {
        self.inner.publisher_stop.send_replace(true);
        let publisher = self.inner.publisher.lock().unwrap().take();
        if let Some(publisher) = publisher {
            publisher.await?;
        }
        Ok(())
    }

    /// Whether the registry currently has no live entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl AgentReverseDispatch for PrimaryReverseRegistry {
    fn desktop_candidates(
        &self,
        principal: &intent_core::PrincipalId,
    ) -> Vec<intent_core::desktop::DesktopConnection> {
        desktop::candidates(self, principal)
    }
    fn desktop_changes(&self) -> Option<Arc<tokio::sync::Notify>> {
        Some(self.inner.desktop_changes.clone())
    }

    fn desktop_resolve(
        &self,
        target: &ReverseTarget,
        principal: &intent_core::PrincipalId,
    ) -> intent_core::desktop::DesktopResult<intent_core::desktop::DesktopConnection> {
        desktop::resolve(self, target, principal)
    }

    fn desktop_dispatch(
        &self,
        connection: intent_core::desktop::DesktopConnection,
        params: Value,
    ) -> BoxFuture<'_, intent_core::desktop::DesktopResult<Value>> {
        Box::pin(desktop::dispatch(self, connection, params))
    }

    fn is_connected(&self) -> bool {
        if self.primary().is_some() {
            return true;
        }
        self.inner.cluster_bridge().is_some_and(|bridge| {
            bridge
                .cached_remote_entries()
                .iter()
                .any(super::cluster::RemoteDesktopEntry::is_eligible)
        })
    }

    fn resolve(&self, target: &ReverseTarget) -> Result<ResolvedClient, ReverseDispatchError> {
        PrimaryReverseRegistry::resolve(self, target)
    }

    fn resolve_navigation(
        &self,
        target: &ReverseTarget,
        workspace_id: &WorkspaceId,
    ) -> Result<ResolvedClient, ReverseDispatchError> {
        if let ReverseTarget::Preferred(clients) = target {
            if let Some(bridge) = self.inner.cluster_bridge() {
                let remote = bridge.cached_remote_entries();
                let member_scope = member_scoped(workspace_id.as_str());
                let state = self.inner.lock();
                for client_id in clients {
                    if let Some(entry) = state.entries.iter().rev().find(|e| {
                        e.has_client(client_id)
                            && e.navigation_eligible()
                            && (member_scope || e.channel.is_administrator())
                    }) {
                        let identity = entry.identity.as_ref().expect("eligible identity");
                        return Ok(ResolvedClient {
                            client_id: identity.client_id.clone(),
                            name: identity.name.clone(),
                            host: identity.host.clone(),
                        });
                    }
                    if let Some(entry) = select_remote_navigation_candidates(
                        &remote,
                        &ReverseTarget::Client(client_id.clone()),
                        workspace_id,
                    )
                    .into_iter()
                    .next()
                    {
                        return Ok(ResolvedClient {
                            client_id: entry.client_id,
                            name: entry.device_name,
                            host: ClientHostInfo::default(),
                        });
                    }
                }
                drop(state);
                return self.resolve_navigation(&ReverseTarget::Default, workspace_id);
            }
        }
        let local = {
            let state = self.inner.lock();
            resolve_navigation_entry(&state.entries, target, workspace_id).map(|entry| {
                let identity = entry.identity.as_ref().expect("eligible identity");
                ResolvedClient {
                    client_id: identity.client_id.clone(),
                    name: identity.name.clone(),
                    host: identity.host.clone(),
                }
            })
        };
        if local.is_ok() {
            return local;
        }
        if let Some(bridge) = self.inner.cluster_bridge() {
            let remote = bridge.cached_remote_entries();
            if let Some(entry) = select_remote_navigation_candidates(&remote, target, workspace_id)
                .into_iter()
                .next()
            {
                return Ok(ResolvedClient {
                    client_id: entry.client_id,
                    name: entry.device_name,
                    host: ClientHostInfo::default(),
                });
            }
        }
        local
    }

    fn client_active(&self, client_id: &ClientId) -> bool {
        PrimaryReverseRegistry::client_active(self, client_id)
    }

    fn live_clients(&self) -> Vec<ReverseLiveClient> {
        let mut clients: Vec<ReverseLiveClient> = PrimaryReverseRegistry::live_clients(self)
            .iter()
            .map(LiveClient::to_wire)
            .collect();
        if let Some(bridge) = self.inner.cluster_bridge() {
            let remote = bridge.cached_remote_entries();
            let local_ids: HashSet<ClientId> =
                clients.iter().map(|c| c.client_id.clone()).collect();
            let mut remote_groups: Vec<(ReverseLiveClient, u64)> = Vec::new();
            let mut group_idx: HashMap<ClientId, usize> = HashMap::new();
            for entry in remote {
                if !entry.may_host_browser() || local_ids.contains(&entry.client_id) {
                    continue;
                }
                let browser_exec = entry.browser_exec();
                let browser_nav = entry.browser_navigation();
                let idx = *group_idx.entry(entry.client_id.clone()).or_insert_with(|| {
                    remote_groups.push((
                        ReverseLiveClient {
                            principal_id: Some(entry.principal_id.clone()),
                            host_role: None,
                            login: None,
                            display_name: None,
                            avatar_url: None,
                            identity: None,
                            client_id: entry.client_id.clone(),
                            name: entry.device_name.clone(),
                            capabilities: entry.capabilities.clone(),
                            host: ClientHostInfo::default(),
                            connections: 0,
                            transports: Vec::new(),
                            connected_at: entry.connected_at.clone(),
                        },
                        0,
                    ));
                    remote_groups.len() - 1
                });
                let (row, best_seq) = &mut remote_groups[idx];
                row.connections += 1;
                row.transports.push("wss".to_owned());
                let prev_exec = row.capabilities["browserExec"] == true;
                let prev_nav = row.capabilities["browserNavigation"] == true;
                if entry.hello_seq >= *best_seq {
                    *best_seq = entry.hello_seq;
                    row.name.clone_from(&entry.device_name);
                    row.capabilities = match entry.capabilities {
                        Value::Object(map) => Value::Object(map),
                        _ => serde_json::json!({}),
                    };
                }
                row.capabilities["browserExec"] = Value::Bool(prev_exec || browser_exec);
                if prev_nav || browser_nav {
                    row.capabilities["browserNavigation"] = Value::Bool(true);
                }
            }
            clients.extend(remote_groups.into_iter().map(|(row, _)| row));
        }
        clients
    }

    fn connection_snapshot(
        &self,
        workspace_id: &WorkspaceId,
        targets: &[ReverseTarget],
    ) -> ReverseConnectionSnapshot {
        PrimaryReverseRegistry::connection_snapshot(self, workspace_id, targets)
    }

    fn authenticated_clients(&self) -> Vec<ReverseLiveClient> {
        self.inner.lock().devices.clone()
    }

    fn client_profile_changed(&self, principal: &intent_core::PrincipalId) {
        let state = self.inner.lock();
        for row in state
            .devices
            .iter()
            .filter(|row| row.principal_id.as_ref() == Some(principal))
        {
            State::queue_device(
                &self.inner.transitions,
                intent_core::events::CLIENT_UPDATED,
                row,
            );
        }
    }

    fn client_principal_removed(&self, principal: &intent_core::PrincipalId) {
        let mut state = self.inner.lock();
        for entry in &mut state.entries {
            if entry
                .device
                .as_ref()
                .is_some_and(|d| &d.principal_id == principal)
            {
                entry.device = None;
            }
        }
        state.refresh_devices(&self.inner.transitions);
    }

    fn dispatch<'a>(
        &'a self,
        method: &'a str,
        params: Value,
        target: ReverseTarget,
    ) -> BoxFuture<'a, Result<Value, ReverseDispatchError>> {
        let member_scope =
            method == "browser.exec" && params["workspaceId"].as_str().is_some_and(member_scoped);
        let navigation = method == "browser.exec"
            && params["actions"]
                .as_array()
                .is_some_and(|a| intent_core::browser_navigation_actions(a));
        let workspace_id = WorkspaceId::from(params["workspaceId"].as_str().unwrap_or(""));
        let bridge = self.inner.cluster_bridge();
        let resolve_local = |t: &ReverseTarget| {
            let state = self.inner.lock();
            let entry = if navigation {
                resolve_navigation_entry(&state.entries, t, &workspace_id)
            } else {
                resolve_entry_matching(&state.entries, t, |entry| {
                    member_scope || entry.channel.is_administrator()
                })
            };
            entry.map(|e| (e.channel.clone(), ConnectionLabel::of(e)))
        };
        // When `bridge` is set and `target` is `Preferred(clients)`, do not
        // let a local Default fallback preempt a preferred remote desktop.
        let initial_local = if bridge.is_some() && matches!(target, ReverseTarget::Preferred(_)) {
            None
        } else {
            Some(resolve_local(&target))
        };
        Box::pin(async move {
            let timeout = request_timeout(method, &params);
            let dispatch_local =
                |channel: ReverseChannel, connection: ConnectionLabel, params: Value| async move {
                    channel.request(method, params, timeout).await.map_err(|e| {
                        let message = if e.timed_out {
                            format!(
                                "{}: {connection} did not accept or answer the request within {}s",
                                e.message,
                                timeout.as_secs()
                            )
                        } else {
                            e.message
                        };
                        ReverseDispatchError::Transport {
                            code: e.code,
                            message,
                        }
                    })
                };

            if let Some(Ok((channel, connection))) = initial_local {
                return dispatch_local(channel, connection, params).await;
            }
            let Some(bridge) = bridge else {
                return Err(initial_local
                    .expect("non-bridge path always resolves locally")
                    .err()
                    .expect("Ok returned above"));
            };

            let remote_entries = bridge.fetch_remote_entries().await;

            // For `Preferred(clients)`, check each preferred client in order
            // across local + remote before falling back to Default.
            if let ReverseTarget::Preferred(ref clients) = target {
                for client_id in clients {
                    let single = ReverseTarget::Client(client_id.clone());
                    if let Ok((channel, connection)) = {
                        let state = self.inner.lock();
                        let entry = if navigation {
                            resolve_navigation_entry(&state.entries, &single, &workspace_id)
                        } else {
                            resolve_entry_matching(&state.entries, &single, |entry| {
                                member_scope || entry.channel.is_administrator()
                            })
                        };
                        entry.map(|e| (e.channel.clone(), ConnectionLabel::of(e)))
                    } {
                        return dispatch_local(channel, connection, params).await;
                    }
                    let remote_cands = if navigation {
                        select_remote_navigation_candidates(&remote_entries, &single, &workspace_id)
                    } else {
                        select_remote_candidates(&remote_entries, &single, |entry| {
                            entry.is_eligible() && (member_scope || entry.is_administrator())
                        })
                    };
                    for candidate in &remote_cands {
                        match bridge
                            .dispatch_remote(candidate, method, params.clone(), timeout)
                            .await
                        {
                            Ok(val) => return Ok(val),
                            Err(RemoteReverseError::TargetGone) => {}
                            Err(RemoteReverseError::Reverse(e)) => {
                                let message = if e.timed_out {
                                    format!(
                                        "{}: remote browser client {} on {} did not accept or answer the request within {}s",
                                        e.message,
                                        candidate.client_id.as_str(),
                                        candidate.instance_id,
                                        timeout.as_secs()
                                    )
                                } else {
                                    e.message
                                };
                                return Err(ReverseDispatchError::Transport {
                                    code: e.code,
                                    message,
                                });
                            }
                        }
                    }
                }
                // No preferred client was live locally or remotely; fall back
                // to Default (local first, then remote).
                if let Ok((channel, connection)) = {
                    let state = self.inner.lock();
                    let entry = if navigation {
                        resolve_navigation_entry(
                            &state.entries,
                            &ReverseTarget::Default,
                            &workspace_id,
                        )
                    } else {
                        resolve_entry_matching(&state.entries, &ReverseTarget::Default, |entry| {
                            member_scope || entry.channel.is_administrator()
                        })
                    };
                    entry.map(|e| (e.channel.clone(), ConnectionLabel::of(e)))
                } {
                    return dispatch_local(channel, connection, params).await;
                }
            }

            let effective_target = if matches!(target, ReverseTarget::Preferred(_)) {
                &ReverseTarget::Default
            } else {
                &target
            };
            let candidates = if navigation {
                select_remote_navigation_candidates(
                    &remote_entries,
                    effective_target,
                    &workspace_id,
                )
            } else {
                select_remote_candidates(&remote_entries, effective_target, |entry| {
                    entry.is_eligible() && (member_scope || entry.is_administrator())
                })
            };
            for candidate in &candidates {
                match bridge
                    .dispatch_remote(candidate, method, params.clone(), timeout)
                    .await
                {
                    Ok(val) => return Ok(val),
                    Err(RemoteReverseError::TargetGone) => {
                        // Stale registry row: skip this candidate and
                        // fall back to the next live candidate (P0 §6).
                    }
                    Err(RemoteReverseError::Reverse(e)) => {
                        let message = if e.timed_out {
                            format!(
                                "{}: remote browser client {} on {} did not accept or answer the request within {}s",
                                e.message,
                                candidate.client_id.as_str(),
                                candidate.instance_id,
                                timeout.as_secs()
                            )
                        } else {
                            e.message
                        };
                        return Err(ReverseDispatchError::Transport {
                            code: e.code,
                            message,
                        });
                    }
                }
            }
            let remote_err = remote_offline_error(&remote_entries, &target);
            if let Some(Err(
                local_err @ ReverseDispatchError::ClientOffline { name: Some(_), .. },
            )) = initial_local
            {
                if matches!(
                    remote_err,
                    ReverseDispatchError::ClientOffline { name: None, .. }
                ) {
                    return Err(local_err);
                }
            }
            Err(remote_err)
        })
    }
}

/// RAII handle returned by [`PrimaryReverseRegistry::register`]; dropping it
/// removes the registration so the connection is idempotently deregistered
/// when its task returns (normal exit, panic, or abort).
pub struct PrimaryReverseGuard {
    registry: Option<Arc<Inner>>,
    id: u64,
}

/// Publish `transition` as its `client:*` event. Global (empty
/// `workspaceId`) so subscribers that omit a `workspaceId` filter still
/// receive it; best-effort like every other change event.
async fn publish_client_event(api: &dyn WorkspaceApi, transition: &ClientTransition) {
    let event_type = transition.event_type();
    if let Err(e) = api
        .publish_event(intent_core::PublishEvent {
            workspace_id: WorkspaceId::from_string(String::new()),
            event_type: event_type.to_string(),
            data: transition.data(),
        })
        .await
    {
        tracing::warn!(error = %e, event_type, "failed to publish client event");
    }
}

/// A `client.hello` in flight for one `clientId`
/// ([`PrimaryReverseGuard::claim_hello`]); released on drop. Owned by the
/// connection that took it: only that connection can bind with it
/// ([`HelloClaim::complete`], [`PrimaryReverseGuard::bind`]).
pub struct BindingReservation {
    inner: Arc<Inner>,
    connection: u64,
    client_id: ClientId,
}

impl BindingReservation {
    /// The reserved `clientId`.
    #[must_use]
    pub fn client_id(&self) -> &ClientId {
        &self.client_id
    }

    /// Pair this reservation with the profile a successful `client.hello`
    /// presented, producing the only value [`PrimaryReverseGuard::bind`]
    /// accepts. The bound identity takes its `clientId` from the reservation
    /// itself, so a bound host is always one
    /// [`PrimaryReverseRegistry::client_active`] already reports
    /// (intent-hq/intent#8045) — there is no identity to mismatch.
    fn into_hello_binding(
        self,
        name: Option<String>,
        capabilities: Value,
        host: ClientHostInfo,
    ) -> HelloBinding {
        let identity = ReverseClientIdentity {
            client_id: self.client_id.clone(),
            name,
            capabilities,
            host,
        };
        HelloBinding {
            reservation: self,
            identity,
        }
    }
}

/// The `clientId` a `client.hello` resolved, claimed for this connection
/// ([`PrimaryReverseGuard::claim_hello`]) before the hello persists its client
/// row. Holds the id's [`BindingReservation`] — none for a detached guard —
/// and is the only source of the identity the hello binds
/// ([`Self::complete`]), so the bound, reserved and persisted ids are one
/// value by construction. Dropping it releases the reservation.
#[must_use = "dropping a claim releases its reservation"]
pub struct HelloClaim(Claim);

/// A [`HelloClaim`]'s id: the reservation carries it when there is one, so
/// the claimed and reserved ids cannot differ.
enum Claim {
    Reserved(BindingReservation),
    Unreserved(ClientId),
}

impl HelloClaim {
    /// A claim that reserves nothing, as a detached guard's claim does. Its
    /// hello completes without a [`HelloBinding`], so it can never bind.
    #[cfg(test)]
    pub(crate) fn unreserved(client_id: ClientId) -> Self {
        Self(Claim::Unreserved(client_id))
    }

    /// The claimed `clientId`.
    #[must_use]
    pub fn client_id(&self) -> &ClientId {
        match &self.0 {
            Claim::Reserved(reservation) => &reservation.client_id,
            Claim::Unreserved(client_id) => client_id,
        }
    }

    /// Finish a successful hello with the profile it presented: the claimed
    /// id plus that profile, paired with the claim's reservation when it has
    /// one.
    pub fn complete(
        self,
        name: Option<String>,
        capabilities: Value,
        host: ClientHostInfo,
    ) -> ClaimedHello {
        match self.0 {
            Claim::Reserved(reservation) => {
                ClaimedHello::Reserved(reservation.into_hello_binding(name, capabilities, host))
            }
            Claim::Unreserved(client_id) => ClaimedHello::Unreserved(ReverseClientIdentity {
                client_id,
                name,
                capabilities,
                host,
            }),
        }
    }
}

/// A successful `client.hello`'s identity ([`HelloClaim::complete`]):
/// bindable when its claim held a reservation.
#[must_use = "dropping a reserved hello releases its reservation before it binds"]
pub enum ClaimedHello {
    /// Reserved: the connection may bind it ([`PrimaryReverseGuard::bind`]).
    Reserved(HelloBinding),
    /// Unreserved (a detached guard): never bound as a browser host.
    Unreserved(ReverseClientIdentity),
}

impl ClaimedHello {
    /// The hello'd identity.
    #[must_use]
    pub fn identity(&self) -> &ReverseClientIdentity {
        match self {
            Self::Reserved(hello) => hello.identity(),
            Self::Unreserved(identity) => identity,
        }
    }
}

/// A successful `client.hello`'s identity together with the
/// [`BindingReservation`] that keeps its `clientId` active
/// ([`PrimaryReverseRegistry::client_active`]). [`PrimaryReverseGuard::bind`]
/// takes one, so every bind path — the hello itself and a later role change —
/// necessarily holds the reservation the superseded-id tab rehome relies on
/// (intent-hq/intent#8045): a bind path without one does not compile.
/// Built only by [`HelloClaim::complete`], which takes its
/// `clientId` from the reservation; dropping it releases the reservation.
pub struct HelloBinding {
    reservation: BindingReservation,
    identity: ReverseClientIdentity,
}

impl HelloBinding {
    /// The hello'd identity this binding attaches.
    #[must_use]
    pub fn identity(&self) -> &ReverseClientIdentity {
        &self.identity
    }

    /// The bound `clientId` (also the reserved one).
    #[must_use]
    pub fn client_id(&self) -> &ClientId {
        &self.identity.client_id
    }
}

impl Drop for BindingReservation {
    fn drop(&mut self) {
        let mut state = self.inner.lock();
        if let Some(count) = state.binding.get_mut(&self.client_id) {
            *count -= 1;
            if *count == 0 {
                state.binding.remove(&self.client_id);
            }
        }
    }
}

impl PrimaryReverseGuard {
    /// Reserve `client_id` for this connection's in-flight `client.hello`:
    /// take it before the hello persists its client row and hold it until the
    /// bind, so [`PrimaryReverseRegistry::client_active`] reports the id
    /// throughout. `None` for a detached guard.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    fn reserve_binding(&self, client_id: ClientId) -> Option<BindingReservation> {
        let inner = self.registry.as_ref()?;
        *inner.lock().binding.entry(client_id.clone()).or_insert(0) += 1;
        Some(BindingReservation {
            inner: Arc::clone(inner),
            connection: self.id,
            client_id,
        })
    }

    /// Claim `client_id` for this connection's `client.hello`
    /// ([`HelloClaim`]): reserve it ([`Self::reserve_binding`]) and carry it
    /// as the id the hello persists and binds. A detached guard's claim is
    /// unreserved.
    pub fn claim_hello(&self, client_id: ClientId) -> HelloClaim {
        HelloClaim(match self.reserve_binding(client_id.clone()) {
            Some(reservation) => Claim::Reserved(reservation),
            None => Claim::Unreserved(client_id),
        })
    }

    pub(crate) fn desktop_connection(&self) -> Option<intent_core::desktop::DesktopConnection> {
        let inner = self.registry.as_ref()?;
        let state = inner.lock();
        let entry = state.entries.iter().find(|entry| entry.id == self.id)?;
        let device = entry.device.as_ref()?;
        Some(intent_core::desktop::DesktopConnection {
            client_id: device.identity.client_id.clone(),
            principal_id: device.principal_id.clone(),
            connection_epoch: entry.desktop_epoch.clone(),
        })
    }

    /// The registry this guard is registered in (`None` for a detached guard),
    /// so a connection-task fast-path can read presence
    /// ([`PrimaryReverseRegistry::host_presence`]) without threading the
    /// registry handle separately.
    #[must_use]
    pub fn registry(&self) -> Option<PrimaryReverseRegistry> {
        self.registry.as_ref().map(|inner| PrimaryReverseRegistry {
            inner: Arc::clone(inner),
        })
    }

    /// The `clientId` this connection bound through a successful
    /// `client.hello` ([`Self::bind`]), or `None` when it never said hello.
    /// This is the identity the host-only `browser.*` registry methods gate
    /// on — unlike the connection's `client_id` slot, which `drafts.*` also
    /// mints lazily without a handshake. One O(1) index lookup under the
    /// registry lock, independent of how many connections the daemon holds.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn bound_client_id(&self) -> Option<ClientId> {
        let inner = self.registry.as_ref()?;
        let state = inner.lock();
        state.bound.get(&self.id).cloned()
    }

    /// Attach (or replace, on re-hello) this connection's logical identity
    /// after a successful `client.hello`. Requires the connection's own
    /// [`HelloBinding`], so the bound `clientId` is reserved
    /// ([`Self::claim_hello`]) for as long as the caller keeps it; a
    /// binding reserved by another connection or registry is refused.
    /// Queues the resulting logical-client
    /// transitions (a `Disconnected` for a previous `clientId` this
    /// connection was the last of, then a `Connected` for a new `clientId`
    /// with no other live connection) under the registry lock.
    ///
    /// A guest connection's hello is not bound at all: the entry keeps no identity, so it never appears in
    /// [`PrimaryReverseRegistry::live_clients`] / `host_presence`, never
    /// reports as a tab host, and never queues a `client:*` transition —
    /// whatever `clientId` or `browserExec` it advertised.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub fn bind(&self, hello: &HelloBinding) {
        let Some(inner) = &self.registry else {
            return;
        };
        let reservation = &hello.reservation;
        if reservation.connection != self.id || !Arc::ptr_eq(&reservation.inner, inner) {
            tracing::warn!(
                client_id = %hello.client_id().as_str(),
                "reverse: refused a bind with another connection's reservation"
            );
            return;
        }
        inner.desktop_changes.notify_waiters();
        let identity = hello.identity.clone();
        let snapshot = {
            let mut state = inner.lock();
            let Some(pos) = state.entries.iter().position(|e| e.id == self.id) else {
                return;
            };
            if !state.entries[pos].channel.may_host_browser() {
                return;
            }
            let device_managed = state.entries[pos].device_managed;
            state.entries[pos].hello_seq = inner.next_hello_seq.fetch_add(1, Ordering::Relaxed) + 1;
            let previous = state.entries[pos].identity.replace(identity.clone());
            let snapshot = state.entries[pos].to_local_desktop_entry();
            state.bound.insert(self.id, identity.client_id.clone());
            let same_client = previous
                .as_ref()
                .is_some_and(|p| p.client_id == identity.client_id);
            if same_client {
                // Re-hello under the same id: only the display fields move.
                state.presence_refresh_name(&identity.client_id);
            } else {
                if let Some(previous) = previous {
                    state.presence_remove(&previous.client_id);
                    if !device_managed && !state.presence.contains_key(&previous.client_id) {
                        let _ = inner
                            .transitions
                            .send(ClientTransition::Disconnected(previous));
                    }
                }
                let first_connection = !state.presence.contains_key(&identity.client_id);
                state.presence_add(&identity);
                if first_connection && !device_managed {
                    let _ = inner
                        .transitions
                        .send(ClientTransition::Connected(identity));
                }
            }
            snapshot
        };
        if let Some(snapshot) = snapshot {
            if let Some(bridge) = inner.cluster_bridge() {
                bridge.on_local_bound(snapshot);
            }
        }
    }
}

#[cfg(test)]
impl PrimaryReverseGuard {
    /// Test shorthand for a successful hello: reserve `identity`'s
    /// `clientId`, pair it, and [`Self::bind`]. Returns the binding (holding
    /// the reservation) so a test can keep the id reserved or rebind.
    ///
    /// # Panics
    ///
    /// Panics on a detached guard, which has no registry to reserve in.
    pub(crate) fn bind_hello(&self, identity: ReverseClientIdentity) -> HelloBinding {
        let hello = self
            .reserve_binding(identity.client_id)
            .expect("registered guard")
            .into_hello_binding(identity.name, identity.capabilities, identity.host);
        self.bind(&hello);
        hello
    }
}

impl PrimaryReverseGuard {
    /// Withdraw browser hosting after an authority change, retaining the
    /// registration so a later legitimate role upgrade can bind it again.
    pub(crate) fn unbind(&self) {
        let Some(inner) = &self.registry else { return };
        let removed_epoch = {
            let mut state = inner.lock();
            let Some(entry) = state.entries.iter_mut().find(|e| e.id == self.id) else {
                return;
            };
            let Some(identity) = entry.identity.take() else {
                return;
            };
            let removed_epoch = entry.desktop_epoch.clone();
            let device_managed = entry.device_managed;
            state.bound.remove(&self.id);
            state.presence_remove(&identity.client_id);
            if !device_managed && !state.presence.contains_key(&identity.client_id) {
                let _ = inner
                    .transitions
                    .send(ClientTransition::Disconnected(identity));
            }
            state.refresh_devices(&inner.transitions);
            removed_epoch
        };
        if let Some(bridge) = inner.cluster_bridge() {
            bridge.on_local_removed(removed_epoch);
        }
    }
}

impl Drop for PrimaryReverseGuard {
    fn drop(&mut self) {
        if let Some(inner) = self.registry.take() {
            if let Some(channel) = inner.remove(self.id) {
                channel.close();
            }
        }
    }
}

#[cfg(test)]
mod tests;

mod desktop;
mod devices;
pub(crate) mod monitor;
