//! Registry of every RPC method whose handler reads or mutates per-connection
//! state, together with its forwarding treatment on a replica.
//!
//! When a replica forwards a client's call to the tenant's lease holder, the
//! call runs through [`crate::WsApiServer::dispatch_forwarded_unary_with_sessions`]
//! (or a dedicated channel/stream/app-session open path) instead of the
//! direct WebSocket connection loop in [`crate::ws`]. Four bugs in that path
//! escaped unit tests until multi-process end-to-end testing (intentd#4560,
//! #4562, #4558, #4570).
//!
//! This module freezes every method that depends on per-connection state
//! (beyond the universal authenticated [`intent_core::Caller`],
//! [`intent_core::caller::WireCredential`], and `is_tcp` origin carried on
//! every frame) in `tests/goldens/replica_conn_state.txt`.
//!
//! Three layers enforce completeness:
//! 1. `forward_conn_state::tests::conn_state_golden_is_current` freezes this
//!    table in the golden so any change is visible in review.
//! 2. `crates/intent-transport/tests/forward_conn_state_lint.rs` scans
//!    non-test source files and fails if any handler reads `hello`, the bound
//!    `client_id`, `reverse_guard`, `desktop::current_connection`, `subs.app`,
//!    `subs.pairing`, `subs.presence`, subscriptions, stream pumps, or a
//!    direct `reverse.request` without being registered here.
//! 3. `crates/intentd-server/tests/forward_conn_state_parity.rs` iterates over
//!    [`CONN_STATE_METHODS`] and executes every method both directly on a
//!    holder and through a replica over `/internal/forward`, asserting parity
//!    (or the exact documented divergence for [`ForwardTreatment::Unbridged`]).

/// Which per-connection state a handler reads or mutates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnState {
    /// `client.hello` identity (`subs.hello`, `reverse_guard.bound_client_id()`,
    /// `reverse_guard.registry()`, `subs.presence_registry`,
    /// `reverse.may_host_browser()`).
    Hello,
    /// `intent_core::desktop::current_connection()` (derived from
    /// `reverse_guard.desktop_connection()`).
    Desktop,
    /// The per-connection `client_id: &mut Option<ClientId>` slot.
    ClientId,
    /// Direct per-connection `reverse: &ReverseChannel` (daemon→calling-socket
    /// reverse RPC).
    ReverseChannel,
    /// Per-connection app session state (`subs.app`: first-frame attach rule,
    /// bound app principal, opened session lifetimes).
    AppSession,
    /// Per-connection admitted raw bearer credential (`subs.pairing`).
    PairingCredential,
    /// Per-connection presence identity and disconnect hook (`subs.presence`).
    Presence,
    /// Per-connection subscription registry (`subs.subs`, `subs.worker_subs`,
    /// `subs.fences`).
    Subscription,
    /// Per-connection forwarded stream pumps and dedup ledger
    /// (`subs.local_event_subs`, `subs.stream_ledger`, `subs.stream_pumps`,
    /// `subs.traffic_stream_pump`).
    StreamPump,
}

impl ConnState {
    /// The golden's spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hello => "hello",
            Self::Desktop => "desktop",
            Self::ClientId => "client-id",
            Self::ReverseChannel => "reverse-channel",
            Self::AppSession => "app-session",
            Self::PairingCredential => "pairing-credential",
            Self::Presence => "presence",
            Self::Subscription => "subscription",
            Self::StreamPump => "stream-pump",
        }
    }
}

/// How the replica forwarding path treats a method's per-connection state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForwardTreatment {
    /// Served locally on the replica (never crosses `/internal/forward`; reads
    /// and mutates the replica connection's own state).
    Local,
    /// Forwarded unary call carries `ForwardEnvelope.hello`; the holder
    /// re-binds it on its per-call `reverse_guard` + `subs.hello` via
    /// `conn::bind_forwarded_hello` and attaches its live tenant
    /// `presence_registry` for cluster presence.
    CarriedHello,
    /// Forwarded unary call carries `ForwardEnvelope.desktop`; the holder
    /// re-verifies its principal against the caller and binds
    /// `intent_core::desktop::CONNECTION`.
    CarriedDesktop,
    /// Forwarded unary call returns `subs.app.take_opened_session_ids()` from
    /// `dispatch_forwarded_unary_with_sessions` so the holder's
    /// `HolderChannelRegistry` owns those session lifetimes until
    /// `ParentConnDropped`.
    TrackedSessions,
    /// Forwarded via `ForwardKind::AppSessionAttach` + `AppSessionFrame`
    /// (`open_forwarded_app_session`), with replica-side first-frame checking.
    DedicatedAppSession,
    /// Forwarded via `ForwardKind::ChannelOpen` (`open_forwarded_channel`),
    /// tracked in replica `ConnSubs` (and `subs.worker_subs` cap).
    DedicatedChannel,
    /// Forwarded via `ForwardKind::StreamOpen` (`open_forwarded_stream`) with
    /// replica-side `StreamForwardLedger` dedup, synthetic exit on holder
    /// loss, and replica pump abort on `remoteLinkTraffic.stop`.
    DedicatedStream,
    /// Forwarded unary call whose per-connection state is NOT bridged onto the
    /// holder's per-call context. The parity test pins the exact divergence so
    /// fixing it upgrades the row here.
    Unbridged,
}

impl ForwardTreatment {
    /// The golden's spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::CarriedHello => "carried-hello",
            Self::CarriedDesktop => "carried-desktop",
            Self::TrackedSessions => "tracked-sessions",
            Self::DedicatedAppSession => "dedicated-app-session",
            Self::DedicatedChannel => "dedicated-channel",
            Self::DedicatedStream => "dedicated-stream",
            Self::Unbridged => "unbridged",
        }
    }
}

/// One method whose handler reads or mutates per-connection state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnStateEntry {
    pub method: &'static str,
    pub state: &'static [ConnState],
    pub treatment: ForwardTreatment,
    pub note: &'static str,
}

const fn entry(
    method: &'static str,
    state: &'static [ConnState],
    treatment: ForwardTreatment,
    note: &'static str,
) -> ConnStateEntry {
    ConnStateEntry {
        method,
        state,
        treatment,
        note,
    }
}

/// Every client-callable method whose handler reads or mutates per-connection
/// state, sorted strictly by canonical method name.
pub const CONN_STATE_METHODS: &[ConnStateEntry] = &[
    entry(
        "agent.compact",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "browser_message_ingress reads reverse_guard.bound_client_id() for human thenMessage provenance",
    ),
    entry(
        "agent.editAndRegenerate",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "browser_message_ingress reads reverse_guard.bound_client_id() for human message provenance",
    ),
    entry(
        "agent.queueMessage",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "browser_message_ingress reads reverse_guard.bound_client_id() for human message provenance",
    ),
    entry(
        "agent.sendMessage",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "browser_message_ingress reads reverse_guard.bound_client_id() for human message provenance",
    ),
    entry(
        "agent.sendToTask",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "browser_message_ingress reads reverse_guard.bound_client_id() for human message provenance",
    ),
    entry(
        "agent.subscribe",
        &[ConnState::Subscription],
        ForwardTreatment::DedicatedChannel,
        "channel form registers a forwarded subscription in replica ConnSubs via ChannelOpen",
    ),
    entry(
        "agent.unsubscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "channel form removes this connection's subscription from replica ConnSubs",
    ),
    entry(
        "agent.workers.subscribe",
        &[ConnState::Subscription],
        ForwardTreatment::DedicatedChannel,
        "registers in replica ConnSubs via ChannelOpen and enforces per-connection subs.worker_subs cap",
    ),
    entry(
        "app.session.attach",
        &[ConnState::AppSession],
        ForwardTreatment::DedicatedAppSession,
        "enforces subs.app.note_frame() first-frame rule on replica then switches socket via AppSessionAttach",
    ),
    entry(
        "app.session.open",
        &[ConnState::AppSession],
        ForwardTreatment::TrackedSessions,
        "records session id in subs.app.opened; dispatch_forwarded_unary_with_sessions transfers ownership to holder until ParentConnDropped",
    ),
    entry(
        "backends.report",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "reads reverse_guard.bound_client_id() and reverse_guard.registry().client_identity(&id)",
    ),
    entry(
        "browser.closeTab",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "reads subs.hello (guest own-tab check) and reverse.may_host_browser()",
    ),
    entry(
        "browser.exec",
        &[ConnState::ReverseChannel],
        ForwardTreatment::Unbridged,
        "calls reverse.request(\"browser.exec\") on the calling socket's ReverseChannel, which is a closed dummy in dispatch_forwarded_unary_with_sessions",
    ),
    entry(
        "browser.listTabs",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "reads reverse_guard.bound_client_id() (hosted: true), subs.hello (guest), and holder live presence_registry",
    ),
    entry(
        "browser.navigateTab",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "reads subs.hello (guest) and reverse.may_host_browser() in browser::handle",
    ),
    entry(
        "browser.removeTab",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "reads reverse_guard.bound_client_id() (or subs.hello for guest) as reporting tab host",
    ),
    entry(
        "browser.syncTabs",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "reads reverse_guard.bound_client_id() (or subs.hello for guest) as reporting tab host",
    ),
    entry(
        "browser.upsertTab",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "reads reverse_guard.bound_client_id() (or subs.hello for guest) as reporting tab host",
    ),
    entry(
        "chat.subscribe",
        &[ConnState::Subscription],
        ForwardTreatment::DedicatedChannel,
        "registers a forwarded subscription in replica ConnSubs via ChannelOpen",
    ),
    entry(
        "chat.unsubscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "removes this connection's subscription from replica ConnSubs",
    ),
    entry(
        "client.hello",
        &[
            ConnState::Hello,
            ConnState::ClientId,
            ConnState::Desktop,
            ConnState::Presence,
        ],
        ForwardTreatment::Local,
        "binds client_id, reverse_guard, subs.hello, desktop_connection, and subs.presence locally on the replica",
    ),
    entry(
        "comment.subscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "registers a local subscription on replica ConnSubs",
    ),
    entry(
        "comment.unsubscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "removes this connection's subscription from replica ConnSubs",
    ),
    entry(
        "desktop.getState",
        &[ConnState::Desktop],
        ForwardTreatment::CarriedDesktop,
        "reads intent_core::desktop::current_connection() carried in ForwardEnvelope.desktop",
    ),
    entry(
        "desktop.pushFrame",
        &[ConnState::Desktop],
        ForwardTreatment::CarriedDesktop,
        "reads intent_core::desktop::current_connection() carried in ForwardEnvelope.desktop",
    ),
    entry(
        "desktop.respondPermission",
        &[ConnState::Desktop],
        ForwardTreatment::CarriedDesktop,
        "reads intent_core::desktop::current_connection() carried in ForwardEnvelope.desktop",
    ),
    entry(
        "desktop.revoke",
        &[ConnState::Desktop],
        ForwardTreatment::CarriedDesktop,
        "reads intent_core::desktop::current_connection() carried in ForwardEnvelope.desktop",
    ),
    entry(
        "desktop.setPermission",
        &[ConnState::Desktop],
        ForwardTreatment::CarriedDesktop,
        "reads intent_core::desktop::current_connection() carried in ForwardEnvelope.desktop",
    ),
    entry(
        "drafts.clear",
        &[ConnState::ClientId],
        ForwardTreatment::Local,
        "reads or lazily mints the replica connection's client_id slot against the shared store",
    ),
    entry(
        "drafts.get",
        &[ConnState::ClientId],
        ForwardTreatment::Local,
        "reads the replica connection's client_id slot against the shared store",
    ),
    entry(
        "drafts.set",
        &[ConnState::ClientId],
        ForwardTreatment::Local,
        "reads or lazily mints the replica connection's client_id slot against the shared store",
    ),
    entry(
        "event.agentActivity",
        &[ConnState::Desktop],
        ForwardTreatment::CarriedDesktop,
        "event_repo::query_events filters desktop:* events by intent_core::desktop::current_connection()",
    ),
    entry(
        "event.query",
        &[ConnState::Desktop],
        ForwardTreatment::Local,
        "event_repo::query_events filters desktop:* events by the replica connection's desktop::current_connection()",
    ),
    entry(
        "event.workspaceSummary",
        &[ConnState::Desktop],
        ForwardTreatment::Local,
        "event_repo::query_events filters desktop:* events by the replica connection's desktop::current_connection()",
    ),
    entry(
        "events.fence",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "fences this connection's subscriptions in replica ConnSubs",
    ),
    entry(
        "events.subscribe",
        &[ConnState::Subscription, ConnState::StreamPump],
        ForwardTreatment::Local,
        "registers on replica ConnSubs and subs.local_event_subs with StreamForwardLedger dedup",
    ),
    entry(
        "events.unsubscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "removes from replica ConnSubs and subs.local_event_subs",
    ),
    entry(
        "host.execStream",
        &[ConnState::StreamPump],
        ForwardTreatment::DedicatedStream,
        "forwarded via StreamOpen and pumped into replica subs.local_event_subs with synthetic exit on holder loss",
    ),
    entry(
        "host.openInEditor",
        &[ConnState::ReverseChannel],
        ForwardTreatment::Unbridged,
        "on remote (!is_local) calls reverse.request(\"host.openInEditor\") on the calling socket's ReverseChannel, which is a closed dummy in dispatch_forwarded_unary_with_sessions",
    ),
    entry(
        "note.presence.subscribe",
        &[ConnState::Subscription, ConnState::Presence],
        ForwardTreatment::Local,
        "registers viewer lease on replica subs.presence and ConnSubs",
    ),
    entry(
        "note.presence.unsubscribe",
        &[ConnState::Subscription, ConnState::Presence],
        ForwardTreatment::Local,
        "removes viewer lease from replica ConnSubs and subs.presence",
    ),
    entry(
        "note.presence.update",
        &[ConnState::Presence],
        ForwardTreatment::Local,
        "updates cursor using replica subs.presence id",
    ),
    entry(
        "note.subscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "registers a local subscription on replica ConnSubs",
    ),
    entry(
        "note.unsubscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "removes this connection's subscription from replica ConnSubs",
    ),
    entry(
        "pairing.getSelfInfo",
        &[ConnState::PairingCredential],
        ForwardTreatment::Unbridged,
        "reads subs.pairing.admitted (raw admitted bearer token), which is None in dispatch_forwarded_unary_with_sessions",
    ),
    entry(
        "presence.focus.subscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "registers a local subscription on replica ConnSubs",
    ),
    entry(
        "presence.focus.unsubscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "removes this connection's subscription from replica ConnSubs",
    ),
    entry(
        "presence.update",
        &[ConnState::Presence],
        ForwardTreatment::Local,
        "updates presence using replica subs.presence id",
    ),
    entry(
        "remoteLinkTraffic.start",
        &[ConnState::StreamPump],
        ForwardTreatment::DedicatedStream,
        "forwarded via StreamOpen and tracked in replica subs.traffic_stream_pump with synthetic stop on holder loss",
    ),
    entry(
        "remoteLinkTraffic.stop",
        &[ConnState::StreamPump],
        ForwardTreatment::DedicatedStream,
        "aborts replica subs.traffic_stream_pump before forwarding unary stop to holder",
    ),
    entry(
        "search.events",
        &[ConnState::Desktop],
        ForwardTreatment::CarriedDesktop,
        "event_repo::query_event_search_chunk filters desktop:* events by intent_core::desktop::current_connection()",
    ),
    entry(
        "task.subscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "registers a local subscription on replica ConnSubs",
    ),
    entry(
        "task.unsubscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "removes this connection's subscription from replica ConnSubs",
    ),
    entry(
        "terminal.create",
        &[ConnState::StreamPump],
        ForwardTreatment::DedicatedStream,
        "forwarded via StreamOpen and pumped into replica subs.local_event_subs with synthetic exit on holder loss",
    ),
    entry(
        "workspace.create",
        &[ConnState::Hello],
        ForwardTreatment::CarriedHello,
        "browser_message_ingress reads reverse_guard.bound_client_id() for initialAgent/importSession provenance",
    ),
    entry(
        "workspace.subscribe",
        &[ConnState::Subscription],
        ForwardTreatment::DedicatedChannel,
        "registers a forwarded subscription in replica ConnSubs via ChannelOpen",
    ),
    entry(
        "workspace.unsubscribe",
        &[ConnState::Subscription],
        ForwardTreatment::Local,
        "removes this connection's subscription from replica ConnSubs",
    ),
];

/// Look up the connection-state entry for canonical `method`, if any.
#[must_use]
pub fn lookup(method: &str) -> Option<&'static ConnStateEntry> {
    let method = crate::catalog::canonical_method(method);
    CONN_STATE_METHODS
        .binary_search_by(|entry| entry.method.cmp(method))
        .ok()
        .map(|idx| &CONN_STATE_METHODS[idx])
}

#[cfg(test)]
mod tests;
