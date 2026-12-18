//! Unit tests for [`PrimaryReverseRegistry`] (REV-2): capability-gated
//! eligibility, `ReverseTarget` resolution (`Default` = first-connected
//! eligible client via its newest eligible connection, `Client`/`Pinned` =
//! newest eligible connection of that client),
//! typed offline errors, logical-client transitions (`bind` / drop, queued in
//! mutation order), and RAII deregistration. Channel identity is checked
//! functionally — a
//! `dispatch` call sends the outbound frame to the resolved channel's queue
//! and no other, so the receivers themselves witness the routing decision.

use std::collections::HashSet;
use std::time::Duration;

use intent_core::{
    AgentReverseDispatch, ClientHostInfo, ClientId, ReverseDispatchError, ReverseTarget,
};
use serde_json::json;
use tokio::sync::mpsc;

use super::{ClientTransition, PrimaryReverseRegistry, ReverseClientIdentity, ReverseTransport};
use crate::reverse::ReverseChannel;

/// Build a `ReverseChannel` whose outbound queue is deep enough that
/// `request()` succeeds up to the timeout.
fn idle_channel() -> (ReverseChannel, mpsc::Receiver<crate::OutboundFrame>) {
    let (tx, rx) = mpsc::channel::<crate::OutboundFrame>(4);
    (ReverseChannel::new(tx), rx)
}

/// Complete `reservation` with [`identity`]'s profile for its own id.
fn complete(reservation: super::BindingReservation, browser_exec: bool) -> super::HelloBinding {
    let profile = identity(reservation.client_id().as_str(), browser_exec);
    reservation.into_hello_binding(profile.name, profile.capabilities, profile.host)
}

/// A `client.hello` identity for logical client `id`, advertising (or not)
/// the `browserExec` capability, with a `hostname` derived from `id`.
fn identity(id: &str, browser_exec: bool) -> ReverseClientIdentity {
    ReverseClientIdentity {
        client_id: ClientId::from_string(id),
        name: Some(format!("client {id}")),
        capabilities: json!({ "browserExec": browser_exec }),
        host: ClientHostInfo {
            hostname: Some(format!("{id}.local")),
            pretty_hostname: None,
            device_kind: None,
        },
    }
}

fn client(id: &str) -> ReverseTarget {
    ReverseTarget::Client(ClientId::from_string(id))
}

fn pinned(id: &str) -> ReverseTarget {
    ReverseTarget::Pinned(ClientId::from_string(id))
}

/// Drive one `dispatch` for `target` and answer with `result` via
/// `route_response` on the receiver whose channel is expected to be
/// resolved. Returns the observed reply.
async fn dispatch_and_reply(
    reg: &PrimaryReverseRegistry,
    target: ReverseTarget,
    channel: &ReverseChannel,
    rx: &mut mpsc::Receiver<crate::OutboundFrame>,
    result: serde_json::Value,
) -> Result<serde_json::Value, ReverseDispatchError> {
    let dispatch = tokio::spawn({
        let reg = reg.clone();
        async move {
            reg.dispatch("browser.exec", json!({ "actions": [] }), target)
                .await
        }
    });
    let frame = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_millis(500)),
        rx.recv(),
    )
    .await
    .expect("frame arrives")
    .expect("outbound frame");
    let value: serde_json::Value = serde_json::from_str(&frame).expect("json");
    let id = value
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap()
        .to_string();
    channel.route_response(&json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    }));
    dispatch.await.expect("join")
}

#[test]
fn empty_registry_reports_no_primary() {
    let reg = PrimaryReverseRegistry::new();
    assert!(reg.primary().is_none());
    assert!(!reg.is_connected());
    assert!(reg.live_clients().is_empty());
    assert_eq!(
        reg.resolve(&ReverseTarget::Default),
        Err(ReverseDispatchError::NoClient)
    );
}

/// Regression for the iOS / auxiliary-connection misrouting (REV-1): a
/// connection that never sends `client.hello` (iOS) and one that hellos
/// without `browserExec` (an FE auxiliary `JsonRpcClient`) both arrive before
/// the desktop main connection. Under REV-1 the first arrival was primary and
/// the agent's `browser.exec` hung on iOS; under REV-2 both are ineligible and
/// the dispatch lands on the desktop regardless of arrival order.
#[tokio::test]
async fn ineligible_and_unhelloed_connections_never_receive_default_dispatch() {
    let reg = PrimaryReverseRegistry::new();
    let (ios, mut rx_ios) = idle_channel();
    let (aux, mut rx_aux) = idle_channel();
    let (desktop, mut rx_desktop) = idle_channel();
    let _g_ios = reg.register(ios, ReverseTransport::Wss);
    let g_aux = reg.register(aux, ReverseTransport::Uds);
    g_aux.bind_hello(identity("fe-aux", false));
    assert!(
        !reg.is_connected(),
        "no eligible client yet: un-hello'd and capability-less connections do not count"
    );
    let g_desktop = reg.register(desktop.clone(), ReverseTransport::Wss);
    g_desktop.bind_hello(identity("fe-desktop", true));
    assert_eq!(reg.len(), 3);
    assert!(reg.is_connected());

    let out = dispatch_and_reply(
        &reg,
        ReverseTarget::Default,
        &desktop,
        &mut rx_desktop,
        json!({ "primary": "desktop" }),
    )
    .await
    .expect("ok");
    assert_eq!(out, json!({ "primary": "desktop" }));
    assert!(
        rx_ios.try_recv().is_err(),
        "iOS must never see browser.exec"
    );
    assert!(
        rx_aux.try_recv().is_err(),
        "auxiliary connection must never see browser.exec"
    );
}

/// Multiplayer w3: a connection bound to a non-administrator principal is
/// never an eligible reverse target, even when its `client.hello` advertises
/// `browserExec` — `Default`, `Client`, and `Pinned` resolution all skip it.
#[tokio::test]
async fn non_administrator_connections_are_never_eligible_reverse_targets() {
    let reg = PrimaryReverseRegistry::new();
    let (guest_tx, mut rx_guest) = mpsc::channel::<crate::OutboundFrame>(4);
    let guest = ReverseChannel::new(guest_tx).with_administrator(false);
    let (owner, mut rx_owner) = idle_channel();
    let g_guest = reg.register(guest, ReverseTransport::Wss);
    g_guest.bind_hello(identity("guest", true));
    assert!(
        !reg.is_connected(),
        "a non-administrator connection must not count as an eligible client"
    );
    assert!(matches!(
        reg.resolve(&client("guest")),
        Err(ReverseDispatchError::ClientOffline { client_id, pinned: false, .. })
            if client_id.as_str() == "guest"
    ));

    let g_owner = reg.register(owner.clone(), ReverseTransport::Wss);
    g_owner.bind_hello(identity("owner", true));
    assert!(reg.is_connected());
    let out = dispatch_and_reply(
        &reg,
        ReverseTarget::Default,
        &owner,
        &mut rx_owner,
        json!({ "primary": "owner" }),
    )
    .await
    .expect("ok");
    assert_eq!(out, json!({ "primary": "owner" }));
    assert!(
        rx_guest.try_recv().is_err(),
        "a non-administrator connection must never see browser.exec"
    );
    assert!(reg
        .dispatch("browser.exec", json!({ "actions": [] }), pinned("guest"))
        .await
        .is_err());
    assert!(rx_guest.try_recv().is_err());
}

#[tokio::test]
async fn default_dispatch_routes_to_the_first_connected_eligible_channel() {
    let reg = PrimaryReverseRegistry::new();
    let (a, mut rx_a) = idle_channel();
    let (b, mut rx_b) = idle_channel();
    let g_a = reg.register(a.clone(), ReverseTransport::Wss);
    let g_b = reg.register(b, ReverseTransport::Wss);
    // Hello order is the reverse of arrival order: arrival still wins.
    g_b.bind_hello(identity("b", true));
    g_a.bind_hello(identity("a", true));

    let out = dispatch_and_reply(
        &reg,
        ReverseTarget::Default,
        &a,
        &mut rx_a,
        json!({ "primary": "a" }),
    )
    .await
    .expect("ok");
    assert_eq!(out, json!({ "primary": "a" }));
    assert!(rx_b.try_recv().is_err());
    assert_eq!(
        reg.resolve(&ReverseTarget::Default)
            .expect("resolves")
            .client_id
            .as_str(),
        "a"
    );
}

/// Regression (intent-hq/intent#7902): `Default` keeps the first-connected
/// *client* but uses that client's newest eligible connection, like
/// `Client` / `Pinned`. An older connection of the same app that stopped
/// answering must not keep receiving every unpinned `browser.exec`.
#[tokio::test]
async fn default_dispatch_uses_the_newest_connection_of_the_first_connected_client() {
    let reg = PrimaryReverseRegistry::new();
    let (stale, mut rx_stale) = idle_channel();
    let (other, mut rx_other) = idle_channel();
    let (fresh, mut rx_fresh) = idle_channel();
    let g_stale = reg.register(stale, ReverseTransport::Uds);
    g_stale.bind_hello(identity("x", true));
    let g_other = reg.register(other, ReverseTransport::Wss);
    g_other.bind_hello(identity("y", true));
    let g_fresh = reg.register(fresh.clone(), ReverseTransport::Uds);
    g_fresh.bind_hello(identity("x", true));

    let out = dispatch_and_reply(
        &reg,
        ReverseTarget::Default,
        &fresh,
        &mut rx_fresh,
        json!({ "host": "fresh" }),
    )
    .await
    .expect("ok");
    assert_eq!(out, json!({ "host": "fresh" }));
    assert!(
        rx_stale.try_recv().is_err(),
        "the stale connection is skipped"
    );
    assert!(
        rx_other.try_recv().is_err(),
        "the first-connected client still wins"
    );
    assert_eq!(
        reg.resolve(&ReverseTarget::Default)
            .expect("resolves")
            .client_id
            .as_str(),
        "x"
    );
}

/// Regression (intent-hq/intent#7902): a reverse `browser.exec` that times
/// out names the client and connection that never answered, instead of a
/// bare "reverse request timed out".
#[tokio::test(start_paused = true)]
async fn dispatch_timeout_names_the_silent_client_and_connection() {
    let reg = PrimaryReverseRegistry::new();
    let (silent, _rx_silent) = idle_channel();
    let (later, _rx_later) = idle_channel();
    let g_silent = reg.register(silent, ReverseTransport::Uds);
    g_silent.bind_hello(identity("a", true));
    let g_later = reg.register(later, ReverseTransport::Wss);
    g_later.bind_hello(identity("b", true));

    let err = reg
        .dispatch(
            "browser.exec",
            json!({ "actions": [] }),
            ReverseTarget::Default,
        )
        .await
        .expect_err("times out");
    let ReverseDispatchError::Transport { message, .. } = err else {
        panic!("unexpected error: {err:?}");
    };
    assert!(
        message.starts_with("reverse request timed out: browser.exec"),
        "keeps the stable prefix: {message}"
    );
    assert!(
        message.contains("\"client a\" (a)"),
        "names the client: {message}"
    );
    // `ws.browser.exec` (intent-acp `DAEMON_TIMEOUT_MARKER`) keys its
    // `ws.browser.clients()` hint on this exact daemon-only phrase.
    assert!(
        message.contains(" did not accept or answer the request within 30s"),
        "states the deadline: {message}"
    );
    assert!(
        message.contains("over uds"),
        "names the transport: {message}"
    );
    assert!(
        message.contains("on connection 0"),
        "names the connection: {message}"
    );
}

/// A client that *answers* with an error whose text happens to match the
/// daemon's timeout wording is not relabeled as silent, and a hello name with
/// quotes is escaped in the timeout diagnostic.
#[tokio::test]
async fn client_error_replies_are_never_relabeled_as_timeouts() {
    let reg = PrimaryReverseRegistry::new();
    let (a, mut rx_a) = idle_channel();
    let g_a = reg.register(a.clone(), ReverseTransport::Uds);
    g_a.bind_hello(identity("a", true));
    let dispatch = tokio::spawn({
        let reg = reg.clone();
        async move {
            reg.dispatch(
                "browser.exec",
                json!({ "actions": [] }),
                ReverseTarget::Default,
            )
            .await
        }
    });
    let frame = rx_a.recv().await.expect("frame");
    let value: serde_json::Value = serde_json::from_str(&frame).expect("json");
    a.route_response(&json!({
        "jsonrpc": "2.0",
        "id": value["id"],
        "error": { "code": -32603, "message": "reverse request timed out: browser.exec" },
    }));
    let err = dispatch.await.expect("join").expect_err("client error");
    assert_eq!(
        err,
        ReverseDispatchError::Transport {
            code: -32603,
            message: "reverse request timed out: browser.exec".to_string(),
        }
    );
}

#[tokio::test(start_paused = true)]
async fn dispatch_timeout_escapes_the_hello_name() {
    let reg = PrimaryReverseRegistry::new();
    let (a, _rx_a) = idle_channel();
    let g_a = reg.register(a, ReverseTransport::Wss);
    let mut quoted = identity("a", true);
    quoted.name = Some("Bob\" (admin) on connection 9".to_string());
    g_a.bind_hello(quoted);
    let err = reg
        .dispatch(
            "browser.exec",
            json!({ "actions": [] }),
            ReverseTarget::Default,
        )
        .await
        .expect_err("times out");
    let message = err.to_string();
    assert!(
        message.contains(
            r#"browser client "Bob\" (admin) on connection 9" (a) on connection 0 over wss"#
        ),
        "escapes the name: {message}"
    );
}

#[tokio::test]
async fn dropping_the_primary_promotes_the_next_eligible_registration() {
    let reg = PrimaryReverseRegistry::new();
    let (a, mut _rx_a) = idle_channel();
    let (aux, mut rx_aux) = idle_channel();
    let (b, mut rx_b) = idle_channel();
    let g_a = reg.register(a, ReverseTransport::Wss);
    g_a.bind_hello(identity("a", true));
    let g_aux = reg.register(aux, ReverseTransport::Uds);
    g_aux.bind_hello(identity("aux", false));
    let g_b = reg.register(b.clone(), ReverseTransport::Wss);
    g_b.bind_hello(identity("b", true));
    drop(g_a);
    assert_eq!(reg.len(), 2);

    let out = dispatch_and_reply(
        &reg,
        ReverseTarget::Default,
        &b,
        &mut rx_b,
        json!({ "primary": "b" }),
    )
    .await
    .expect("ok");
    assert_eq!(out, json!({ "primary": "b" }));
    assert!(rx_aux.try_recv().is_err());
}

#[tokio::test]
async fn dropping_a_non_primary_leaves_the_head_unchanged() {
    let reg = PrimaryReverseRegistry::new();
    let (a, mut rx_a) = idle_channel();
    let (b, mut _rx_b) = idle_channel();
    let g_a = reg.register(a.clone(), ReverseTransport::Wss);
    g_a.bind_hello(identity("a", true));
    let g_b = reg.register(b, ReverseTransport::Wss);
    g_b.bind_hello(identity("b", true));
    drop(g_b);
    assert_eq!(reg.len(), 1);

    let out = dispatch_and_reply(
        &reg,
        ReverseTarget::Default,
        &a,
        &mut rx_a,
        json!({ "primary": "a" }),
    )
    .await
    .expect("ok");
    assert_eq!(out, json!({ "primary": "a" }));
}

#[tokio::test]
async fn client_target_routes_to_the_newest_eligible_connection_of_that_client() {
    let reg = PrimaryReverseRegistry::new();
    let (other, mut rx_other) = idle_channel();
    let (old, mut rx_old) = idle_channel();
    let (new, mut rx_new) = idle_channel();
    let (aux, mut rx_aux) = idle_channel();
    let g_other = reg.register(other, ReverseTransport::Wss);
    g_other.bind_hello(identity("other", true));
    let g_old = reg.register(old, ReverseTransport::Wss);
    g_old.bind_hello(identity("x", true));
    let g_new = reg.register(new.clone(), ReverseTransport::Uds);
    g_new.bind_hello(identity("x", true));
    // A newer connection of the same logical client WITHOUT the capability
    // (an FE auxiliary socket sharing the clientId) is skipped.
    let g_aux = reg.register(aux, ReverseTransport::Uds);
    g_aux.bind_hello(identity("x", false));

    for target in [client("x"), pinned("x")] {
        let out = dispatch_and_reply(&reg, target, &new, &mut rx_new, json!({ "host": "new" }))
            .await
            .expect("ok");
        assert_eq!(out, json!({ "host": "new" }));
    }
    assert!(rx_other.try_recv().is_err());
    assert!(rx_old.try_recv().is_err());
    assert!(rx_aux.try_recv().is_err());
    // `Default` is unaffected by the explicit target: still first-connected.
    assert_eq!(
        reg.resolve(&ReverseTarget::Default)
            .expect("resolves")
            .client_id
            .as_str(),
        "other"
    );
    let resolved = reg.resolve(&client("x")).expect("resolves");
    assert_eq!(resolved.client_id.as_str(), "x");
    assert_eq!(resolved.name.as_deref(), Some("client x"));
}

#[tokio::test]
async fn client_and_pinned_targets_report_typed_offline_errors() {
    let reg = PrimaryReverseRegistry::new();
    let (a, _rx_a) = idle_channel();
    let g_a = reg.register(a, ReverseTransport::Wss);
    g_a.bind_hello(identity("a", true));

    // Never-seen client: no name is known.
    let err = reg
        .dispatch("browser.exec", json!({}), client("ghost"))
        .await
        .expect_err("offline");
    assert_eq!(
        err,
        ReverseDispatchError::ClientOffline {
            client_id: ClientId::from_string("ghost"),
            name: None,
            pinned: false,
        }
    );
    assert_eq!(err.to_string(), "browser client ghost is not connected");
    let err = reg
        .dispatch("browser.exec", json!({}), pinned("ghost"))
        .await
        .expect_err("offline");
    assert_eq!(
        err,
        ReverseDispatchError::ClientOffline {
            client_id: ClientId::from_string("ghost"),
            name: None,
            pinned: true,
        }
    );
    assert_eq!(
        err.to_string(),
        "pinned browser client ghost is not connected"
    );

    // A client that is connected but only through ineligible connections is
    // offline for browser purposes — and its name is known.
    let (aux, _rx_aux) = idle_channel();
    let g_aux = reg.register(aux, ReverseTransport::Uds);
    g_aux.bind_hello(identity("b", false));
    let err = reg.resolve(&pinned("b")).expect_err("offline");
    assert_eq!(
        err,
        ReverseDispatchError::ClientOffline {
            client_id: ClientId::from_string("b"),
            name: Some("client b".to_string()),
            pinned: true,
        }
    );
    assert_eq!(
        err.to_string(),
        "pinned browser client \"client b\" (b) is not connected"
    );

    // A previously eligible client whose connection dropped.
    drop(g_a);
    assert_eq!(
        reg.resolve(&client("a")),
        Err(ReverseDispatchError::ClientOffline {
            client_id: ClientId::from_string("a"),
            name: None,
            pinned: false,
        })
    );
}

#[tokio::test]
async fn default_without_an_eligible_client_reports_no_client() {
    let reg = PrimaryReverseRegistry::new();
    let (aux, _rx_aux) = idle_channel();
    let g_aux = reg.register(aux, ReverseTransport::Uds);
    g_aux.bind_hello(identity("aux", false));
    let err = reg
        .dispatch("browser.exec", json!({}), ReverseTarget::Default)
        .await
        .expect_err("no client");
    assert_eq!(err, ReverseDispatchError::NoClient);
    assert!(!reg.is_connected());
}

/// Drain every transition queued so far (no await: the queue is fed
/// synchronously under the registry lock).
fn drain(rx: &mut mpsc::UnboundedReceiver<ClientTransition>) -> Vec<ClientTransition> {
    let mut out = Vec::new();
    while let Ok(t) = rx.try_recv() {
        out.push(t);
    }
    out
}

#[test]
fn bind_and_drop_queue_logical_client_transitions_in_mutation_order() {
    let reg = PrimaryReverseRegistry::new();
    let mut rx = reg.take_transitions().expect("first claim gets the queue");
    assert!(
        reg.take_transitions().is_none(),
        "the queue has exactly one consumer"
    );
    let (c1, _rx1) = idle_channel();
    let (c2, _rx2) = idle_channel();
    let g1 = reg.register(c1, ReverseTransport::Wss);
    let g2 = reg.register(c2, ReverseTransport::Uds);
    assert!(drain(&mut rx).is_empty(), "registration alone is silent");

    // First hello of a client ⇒ it becomes live.
    g1.bind_hello(identity("x", true));
    assert_eq!(
        drain(&mut rx),
        vec![ClientTransition::Connected(identity("x", true))]
    );
    // A second connection of the same client ⇒ no transition.
    g2.bind_hello(identity("x", false));
    // Re-hello on the same connection ⇒ no transition (entry updated).
    g1.bind_hello(identity("x", true));
    assert!(drain(&mut rx).is_empty());
    // Re-hello with a different clientId ⇒ the old client stays live through
    // g2, the new one comes up.
    g1.bind_hello(identity("y", true));
    assert_eq!(
        drain(&mut rx),
        vec![ClientTransition::Connected(identity("y", true))]
    );
    // Dropping the only connection of `y` announces it gone; `x` is still
    // live through g2 until that drops too. Plain `drop` is the same path
    // the WSS heartbeat abort and panic-unwind take.
    drop(g1);
    assert_eq!(reg.len(), 1);
    assert_eq!(
        drain(&mut rx),
        vec![ClientTransition::Disconnected(identity("y", true))]
    );
    drop(g2);
    assert!(reg.is_empty());
    assert_eq!(
        drain(&mut rx),
        vec![ClientTransition::Disconnected(identity("x", false))]
    );

    // An un-hello'd connection drops silently.
    let (c3, _rx3) = idle_channel();
    let g3 = reg.register(c3, ReverseTransport::Uds);
    drop(g3);
    assert!(reg.is_empty());
    assert!(drain(&mut rx).is_empty());
}

/// Multiplayer w3: a non-administrator connection that hellos as an owner's
/// `clientId` with `browserExec: true` is never bound — no `client:*`
/// transition, no `live_clients` row, no `host_presence` entry, no tab-host
/// binding — and it cannot keep the owner's presence alive once the real
/// owner connection is gone.
#[test]
fn non_administrator_hellos_never_enter_presence_projections() {
    let reg = PrimaryReverseRegistry::new();
    let mut rx = reg.take_transitions().expect("queue");
    let (guest_tx, _rx_guest) = mpsc::channel::<crate::OutboundFrame>(4);
    let guest = ReverseChannel::new(guest_tx).with_administrator(false);
    let g_guest = reg.register(guest, ReverseTransport::Wss);
    g_guest.bind_hello(identity("owner", true));

    let owner_id = ClientId::from_string("owner");
    assert!(
        drain(&mut rx).is_empty(),
        "a guest hello queues no transition"
    );
    assert!(
        reg.live_clients().is_empty(),
        "a guest hello lists no client"
    );
    assert!(
        reg.host_presence(&HashSet::from([&owner_id])).is_empty(),
        "a guest hello is not host presence"
    );
    assert!(
        g_guest.bound_client_id().is_none(),
        "a guest is never a tab host"
    );
    assert!(!reg.is_connected());

    // The real owner comes and goes; the guest sharing the id changes nothing.
    let (owner, _rx_owner) = idle_channel();
    let g_owner = reg.register(owner, ReverseTransport::Wss);
    g_owner.bind_hello(identity("owner", true));
    assert_eq!(
        drain(&mut rx),
        vec![ClientTransition::Connected(identity("owner", true))]
    );
    let live = reg.live_clients();
    assert_eq!(live.len(), 1);
    assert_eq!(
        live[0].connections, 1,
        "the guest connection is not counted"
    );
    assert!(reg
        .host_presence(&HashSet::from([&owner_id]))
        .contains_key(&owner_id));
    drop(g_owner);
    assert_eq!(
        drain(&mut rx),
        vec![ClientTransition::Disconnected(identity("owner", true))],
        "the owner goes offline even though a guest still hellos as it"
    );
    assert!(reg.live_clients().is_empty());
    assert!(reg.host_presence(&HashSet::from([&owner_id])).is_empty());

    // The guest leaving is as silent as an un-hello'd connection.
    drop(g_guest);
    assert!(reg.is_empty());
    assert!(drain(&mut rx).is_empty());
}

/// A re-hello that moves a connection off the last live connection of one
/// client onto a brand-new one queues `Disconnected(old)` before
/// `Connected(new)`; a same-client reconnect after a drop queues
/// `Disconnected` before `Connected` — the order subscribers must observe.
#[test]
fn transitions_keep_disconnect_before_reconnect_order() {
    let reg = PrimaryReverseRegistry::new();
    let mut rx = reg.take_transitions().expect("queue");
    let (c1, _rx1) = idle_channel();
    let g1 = reg.register(c1, ReverseTransport::Wss);
    g1.bind_hello(identity("x", true));
    g1.bind_hello(identity("y", true));
    assert_eq!(
        drain(&mut rx),
        vec![
            ClientTransition::Connected(identity("x", true)),
            ClientTransition::Disconnected(identity("x", true)),
            ClientTransition::Connected(identity("y", true)),
        ]
    );

    // Same-client reconnect: the stale connection drops, the replacement
    // hellos — whichever task runs first, the queue reflects the registry
    // mutation order, so the disconnect can never trail the reconnect.
    drop(g1);
    let (c2, _rx2) = idle_channel();
    let g2 = reg.register(c2, ReverseTransport::Wss);
    g2.bind_hello(identity("y", true));
    assert_eq!(
        drain(&mut rx),
        vec![
            ClientTransition::Disconnected(identity("y", true)),
            ClientTransition::Connected(identity("y", true)),
        ]
    );
    // The reverse interleaving (replacement hellos while the stale
    // connection is still registered) is a silent hand-over: the client
    // never went offline.
    let (c3, _rx3) = idle_channel();
    let g3 = reg.register(c3, ReverseTransport::Wss);
    g3.bind_hello(identity("y", true));
    drop(g2);
    assert!(drain(&mut rx).is_empty());
    drop(g3);
    assert_eq!(
        drain(&mut rx),
        vec![ClientTransition::Disconnected(identity("y", true))]
    );
}

/// Transitions recorded before a publisher claims the queue are retained,
/// and the event types map one-to-one onto the `client:*` names.
#[test]
fn transitions_queued_before_the_claim_are_retained() {
    let reg = PrimaryReverseRegistry::new();
    let (c1, _rx1) = idle_channel();
    let g1 = reg.register(c1, ReverseTransport::Uds);
    g1.bind_hello(identity("x", true));
    drop(g1);
    let mut rx = reg.take_transitions().expect("queue");
    let transitions = drain(&mut rx);
    assert_eq!(
        transitions
            .iter()
            .map(ClientTransition::event_type)
            .collect::<Vec<_>>(),
        vec!["client:connected", "client:disconnected"]
    );
    assert!(transitions
        .iter()
        .all(|t| t.identity() == Some(&identity("x", true))));
}

#[test]
fn live_clients_groups_hellod_connections_by_client() {
    let reg = PrimaryReverseRegistry::new();
    let (silent, _rx0) = idle_channel();
    let (a1, _rx1) = idle_channel();
    let (b1, _rx2) = idle_channel();
    let (a2, _rx3) = idle_channel();
    let _g_silent = reg.register(silent, ReverseTransport::Uds);
    let guard_a_first = reg.register(a1, ReverseTransport::Wss);
    let guard_b = reg.register(b1, ReverseTransport::Uds);
    let guard_a_second = reg.register(a2, ReverseTransport::Uds);
    guard_b.bind_hello(identity("b", false));
    guard_a_first.bind_hello(identity("a", true));
    guard_a_second.bind_hello(identity("a", true));

    let clients = reg.live_clients();
    assert_eq!(clients.len(), 2, "un-hello'd connections are not clients");
    let a = &clients[0];
    assert_eq!(a.client_id.as_str(), "a", "ordered by first connection");
    assert_eq!(a.name.as_deref(), Some("client a"));
    assert_eq!(a.capabilities, json!({ "browserExec": true }));
    assert_eq!(a.host.hostname.as_deref(), Some("a.local"));
    assert_eq!(a.connections, 2);
    assert_eq!(
        a.transports,
        vec![ReverseTransport::Wss, ReverseTransport::Uds]
    );
    assert!(!a.connected_at.is_empty());
    let b = &clients[1];
    assert_eq!(b.client_id.as_str(), "b");
    assert_eq!(b.connections, 1);
    assert_eq!(b.transports, vec![ReverseTransport::Uds]);
    assert_eq!(b.capabilities, json!({ "browserExec": false }));

    // Dropping a's oldest connection re-orders by the surviving connections
    // (b's connection now predates a's) and shrinks a's group.
    drop(guard_a_first);
    let clients = reg.live_clients();
    assert_eq!(clients[0].client_id.as_str(), "b");
    assert_eq!(clients[1].client_id.as_str(), "a");
    assert_eq!(clients[1].connections, 1);
    assert_eq!(clients[1].transports, vec![ReverseTransport::Uds]);
}

/// Regression (#1756 review): a client is `browserExec`-eligible when ANY of
/// its live connections advertises the capability. A later auxiliary socket
/// sharing the `clientId` without `browserExec` must not mask an earlier
/// eligible connection in the `client.list` projection — and the aggregate
/// must agree with what `resolve` / `dispatch` actually route to.
#[test]
fn live_clients_aggregate_browser_exec_across_connections() {
    let reg = PrimaryReverseRegistry::new();
    let (main, _rx_main) = idle_channel();
    let (aux, _rx_aux) = idle_channel();
    let g_main = reg.register(main, ReverseTransport::Wss);
    g_main.bind_hello(identity("x", true));
    // Newest hello lacks the capability (e.g. an FE auxiliary JsonRpcClient).
    let g_aux = reg.register(aux, ReverseTransport::Uds);
    g_aux.bind_hello(identity("x", false));

    let clients = reg.live_clients();
    assert_eq!(clients.len(), 1);
    let x = &clients[0];
    assert_eq!(x.connections, 2);
    assert!(
        x.browser_exec,
        "any eligible connection makes the client eligible"
    );
    assert_eq!(
        x.capabilities["browserExec"],
        json!(true),
        "the projected capability bag reports the aggregate, not the newest hello"
    );
    assert!(reg.resolve(&pinned("x")).is_ok());
    assert_eq!(
        reg.resolve(&ReverseTarget::Default)
            .unwrap()
            .client_id
            .as_str(),
        "x"
    );

    // Same aggregate when the eligible connection is the NEWER one.
    let reg = PrimaryReverseRegistry::new();
    let (aux, _rx_aux) = idle_channel();
    let (main, _rx_main) = idle_channel();
    let g_aux = reg.register(aux, ReverseTransport::Uds);
    g_aux.bind_hello(identity("y", false));
    let g_main = reg.register(main, ReverseTransport::Wss);
    g_main.bind_hello(identity("y", true));
    let clients = reg.live_clients();
    assert!(clients[0].browser_exec);
    assert_eq!(clients[0].capabilities["browserExec"], json!(true));

    // Dropping the only eligible connection flips the aggregate back.
    drop(g_main);
    let clients = reg.live_clients();
    assert_eq!(clients[0].connections, 1);
    assert!(!clients[0].browser_exec);
    assert_eq!(clients[0].capabilities["browserExec"], json!(false));
    assert!(matches!(
        reg.resolve(&pinned("y")),
        Err(ReverseDispatchError::ClientOffline { pinned: true, .. })
    ));
}

/// Regression (#1760 review): "newest hello wins" for the display fields
/// keys on hello order, not connection-registration order. An older
/// connection that re-hellos later carries the client's current identity.
#[test]
fn live_clients_project_the_most_recent_hello_regardless_of_registration_order() {
    let reg = PrimaryReverseRegistry::new();
    let (first, _rx_first) = idle_channel();
    let (second, _rx_second) = idle_channel();
    let g_first = reg.register(first, ReverseTransport::Wss);
    let g_second = reg.register(second, ReverseTransport::Uds);
    // The later-registered connection hellos first ...
    g_second.bind_hello(ReverseClientIdentity {
        name: Some("stale".into()),
        capabilities: json!({ "browserExec": false, "rev": 1 }),
        ..identity("x", false)
    });
    // ... then the earlier-registered connection hellos with newer data.
    g_first.bind_hello(ReverseClientIdentity {
        name: Some("fresh".into()),
        capabilities: json!({ "browserExec": true, "rev": 2 }),
        host: ClientHostInfo {
            hostname: Some("fresh.local".into()),
            pretty_hostname: Some("Fresh".into()),
            device_kind: Some("laptop".into()),
        },
        ..identity("x", true)
    });

    let clients = reg.live_clients();
    assert_eq!(clients.len(), 1);
    let x = &clients[0];
    assert_eq!(x.connections, 2);
    assert_eq!(x.name.as_deref(), Some("fresh"));
    assert_eq!(x.capabilities["rev"], json!(2));
    assert_eq!(x.host.hostname.as_deref(), Some("fresh.local"));
    assert_eq!(x.host.pretty_hostname.as_deref(), Some("Fresh"));
    assert_eq!(x.host.device_kind.as_deref(), Some("laptop"));

    // A re-hello on the older-registered connection supersedes again.
    g_second.bind_hello(ReverseClientIdentity {
        name: Some("freshest".into()),
        capabilities: json!({ "browserExec": false, "rev": 3 }),
        ..identity("x", false)
    });
    let clients = reg.live_clients();
    let x = &clients[0];
    assert_eq!(x.name.as_deref(), Some("freshest"));
    assert_eq!(x.capabilities["rev"], json!(3));
    assert_eq!(x.host.hostname.as_deref(), Some("x.local"));
    assert_eq!(
        x.capabilities["browserExec"],
        json!(true),
        "the aggregate still reflects the eligible connection"
    );
}

/// The presence index behind `browser.listTabs` decoration tracks every
/// registry mutation: bind, multi-connection clients, re-hello under another
/// id, and drop — and only answers for the ids asked about.
#[test]
fn host_presence_follows_bind_rehello_and_drop() {
    let reg = PrimaryReverseRegistry::new();
    let (a1, _rx1) = idle_channel();
    let (a2, _rx2) = idle_channel();
    let (b1, _rx3) = idle_channel();
    let guard_a_first = reg.register(a1, ReverseTransport::Wss);
    let guard_a_second = reg.register(a2, ReverseTransport::Uds);
    let guard_b = reg.register(b1, ReverseTransport::Uds);
    let a_id = ClientId::from_string("a");
    let b_id = ClientId::from_string("b");
    let c_id = ClientId::from_string("c");
    let ask = |ids: &[&ClientId]| reg.host_presence(&ids.iter().copied().collect());

    assert!(
        ask(&[&a_id, &b_id]).is_empty(),
        "un-hello'd connections are not present"
    );

    guard_a_first.bind_hello(identity("a", true));
    guard_a_second.bind_hello(identity("a", false));
    guard_b.bind_hello(identity("b", false));
    let presence = ask(&[&a_id, &b_id, &c_id]);
    assert_eq!(presence.len(), 2, "unknown ids are simply absent");
    assert_eq!(presence[&a_id].connections, 2);
    assert_eq!(presence[&a_id].name.as_deref(), Some("client a"));
    assert_eq!(presence[&b_id].connections, 1);
    assert_eq!(ask(&[&b_id]).len(), 1, "only the asked ids are looked up");

    // Re-hello under the same id refreshes the display name only.
    guard_a_second.bind_hello(ReverseClientIdentity {
        name: Some("renamed a".to_string()),
        ..identity("a", false)
    });
    let presence = ask(&[&a_id]);
    assert_eq!(presence[&a_id].connections, 2);
    assert_eq!(presence[&a_id].name.as_deref(), Some("renamed a"));

    // Re-hello under another id moves the connection between clients; a's
    // name falls back to its remaining (older) hello instead of keeping the
    // departed connection's "renamed a".
    guard_a_second.bind_hello(identity("c", false));
    let presence = ask(&[&a_id, &c_id]);
    assert_eq!(presence[&a_id].connections, 1);
    assert_eq!(presence[&a_id].name.as_deref(), Some("client a"));
    assert_eq!(presence[&c_id].connections, 1);
    assert_eq!(presence[&c_id].name.as_deref(), Some("client c"));

    // Dropping the newest connection of a multi-connection client reverts
    // the name to the newest surviving hello — the same rule `live_clients`
    // applies — rather than keeping the dropped connection's name.
    let (a3, _rx4) = idle_channel();
    let guard_a_third = reg.register(a3, ReverseTransport::Wss);
    guard_a_third.bind_hello(ReverseClientIdentity {
        name: Some("third a".to_string()),
        ..identity("a", false)
    });
    assert_eq!(ask(&[&a_id])[&a_id].name.as_deref(), Some("third a"));
    drop(guard_a_third);
    let presence = ask(&[&a_id]);
    assert_eq!(presence[&a_id].connections, 1);
    assert_eq!(presence[&a_id].name.as_deref(), Some("client a"));
    assert_eq!(
        presence[&a_id].name,
        reg.live_clients()
            .iter()
            .find(|c| c.client_id == a_id)
            .and_then(|c| c.name.clone()),
        "presence name agrees with live_clients"
    );

    // Dropping the last connection removes the client.
    drop(guard_a_first);
    let presence = ask(&[&a_id, &b_id, &c_id]);
    assert!(!presence.contains_key(&a_id));
    assert_eq!(presence[&b_id].connections, 1);
    assert_eq!(presence[&c_id].connections, 1);
    drop(guard_b);
    drop(guard_a_second);
    assert!(ask(&[&a_id, &b_id, &c_id]).is_empty());
}

/// The presence name keys on hello order, not registration order, so it
/// agrees with `live_clients` when an earlier-registered connection hellos
/// (or re-hellos) after a later-registered one — including after the
/// newest-hello'd connection drops.
#[test]
fn host_presence_name_follows_highest_hello_seq_not_registration_order() {
    let reg = PrimaryReverseRegistry::new();
    let (first, _rx_first) = idle_channel();
    let (second, _rx_second) = idle_channel();
    let g_first = reg.register(first, ReverseTransport::Wss);
    let g_second = reg.register(second, ReverseTransport::Uds);
    let x_id = ClientId::from_string("x");
    let ask = || reg.host_presence(&[&x_id].into_iter().collect());
    let live_name = || {
        reg.live_clients()
            .iter()
            .find(|c| c.client_id == x_id)
            .and_then(|c| c.name.clone())
    };

    // The later-registered connection hellos first ...
    g_second.bind_hello(ReverseClientIdentity {
        name: Some("stale".into()),
        ..identity("x", false)
    });
    // ... then the earlier-registered one hellos with the newer name.
    g_first.bind_hello(ReverseClientIdentity {
        name: Some("fresh".into()),
        ..identity("x", true)
    });
    let presence = ask();
    assert_eq!(presence[&x_id].connections, 2);
    assert_eq!(presence[&x_id].name.as_deref(), Some("fresh"));
    assert_eq!(presence[&x_id].name, live_name());

    // A re-hello on the later-registered connection supersedes again.
    g_second.bind_hello(ReverseClientIdentity {
        name: Some("freshest".into()),
        ..identity("x", false)
    });
    assert_eq!(ask()[&x_id].name.as_deref(), Some("freshest"));
    assert_eq!(ask()[&x_id].name, live_name());

    // Dropping the newest-hello'd connection falls back to the surviving
    // hello even though it sits earlier in registration order.
    drop(g_second);
    let presence = ask();
    assert_eq!(presence[&x_id].connections, 1);
    assert_eq!(presence[&x_id].name.as_deref(), Some("fresh"));
    assert_eq!(presence[&x_id].name, live_name());
    drop(g_first);
    assert!(ask().is_empty());
}

/// `bound_client_id` reports only what `client.hello` bound onto this
/// connection's entry: nothing before a hello, the latest id after a
/// re-hello, and nothing once the entry is gone — per guard, not per registry.
#[test]
fn bound_client_id_tracks_this_connections_hello() {
    let reg = PrimaryReverseRegistry::new();
    let (a, _rx_a) = idle_channel();
    let (b, _rx_b) = idle_channel();
    let guard_a = reg.register(a, ReverseTransport::Wss);
    let guard_b = reg.register(b, ReverseTransport::Uds);

    assert_eq!(guard_a.bound_client_id(), None);
    guard_b.bind_hello(identity("b", false));
    assert_eq!(
        guard_a.bound_client_id(),
        None,
        "another connection's hello does not qualify this one"
    );
    assert_eq!(guard_b.bound_client_id(), Some(ClientId::from_string("b")));

    guard_a.bind_hello(identity("a", true));
    assert_eq!(guard_a.bound_client_id(), Some(ClientId::from_string("a")));
    guard_a.bind_hello(identity("c", true));
    assert_eq!(guard_a.bound_client_id(), Some(ClientId::from_string("c")));
    drop(guard_b);
    assert_eq!(guard_a.bound_client_id(), Some(ClientId::from_string("c")));
    assert_eq!(
        reg.inner.lock().bound.len(),
        1,
        "the index forgets a dropped connection"
    );
    drop(guard_a);
    assert!(reg.inner.lock().bound.is_empty());
}

#[tokio::test]
async fn dropping_guard_closes_an_accepted_request() {
    let reg = PrimaryReverseRegistry::new();
    let (channel, mut rx) = idle_channel();
    let guard = reg.register(channel, ReverseTransport::Wss);
    guard.bind_hello(identity("a", true));
    let dispatch = tokio::spawn({
        let reg = reg.clone();
        async move {
            reg.dispatch(
                "browser.exec",
                json!({ "actions": [{ "action": "screenshot" }] }),
                ReverseTarget::Default,
            )
            .await
        }
    });
    let frame = rx.recv().await.expect("accepted frame");
    assert!(frame.contains("screenshot"));

    drop(guard);
    let err = dispatch
        .await
        .expect("join")
        .expect_err("guard drop closes request");
    assert!(matches!(err, ReverseDispatchError::Transport { .. }));
    assert!(reg.is_empty());
}

#[tokio::test]
async fn stale_primary_clone_cannot_request_after_guard_drop() {
    let reg = PrimaryReverseRegistry::new();
    let (channel, mut rx) = idle_channel();
    let guard = reg.register(channel, ReverseTransport::Wss);
    guard.bind_hello(identity("a", true));
    let stale = reg.primary().expect("primary clone");

    drop(guard);
    let err = stale
        .request(
            "browser.exec",
            json!({ "actions": [{ "action": "screenshot" }] }),
            Duration::from_secs(5),
        )
        .await
        .expect_err("closed state rejects stale clone");
    assert!(err.message.contains("closed"));
    assert!(
        rx.try_recv().is_err(),
        "closed clone cannot enqueue a frame"
    );
    assert!(reg.is_empty());
}

#[tokio::test]
async fn dispatch_without_clients_reports_no_client() {
    let reg = PrimaryReverseRegistry::new();
    let err = reg
        .dispatch("browser.exec", json!({}), ReverseTarget::Default)
        .await
        .expect_err("no client");
    assert_eq!(err, ReverseDispatchError::NoClient);
}

#[tokio::test]
async fn dispatch_reports_transport_error_when_channel_is_closed() {
    let reg = PrimaryReverseRegistry::new();
    let (a, rx_a) = idle_channel();
    let g_a = reg.register(a, ReverseTransport::Wss);
    g_a.bind_hello(identity("a", true));
    // Drop the receiver so the outbound queue is closed; `request` should
    // surface a transport error rather than `NoClient`.
    drop(rx_a);
    let err = reg
        .dispatch("browser.exec", json!({}), ReverseTarget::Default)
        .await
        .expect_err("transport error");
    assert!(
        matches!(err, ReverseDispatchError::Transport { .. }),
        "unexpected error: {err:?}"
    );
}

/// Fail closed for stale raw/scoped targets even with an eligible connected
/// desktop sharing the suffix; no implicit pin or tab-host authority transfer.
#[tokio::test]
async fn identity_drift_never_resolves_stale_targets_by_suffix() {
    let reg = PrimaryReverseRegistry::new();
    let (desktop, mut rx) = idle_channel();
    let guard = reg.register(desktop.clone(), ReverseTransport::Wss);
    guard.bind_hello(identity("desktop", true));
    assert_eq!(
        dispatch_and_reply(
            &reg,
            pinned("desktop"),
            &desktop,
            &mut rx,
            json!({"host": "before-rehello"})
        )
        .await
        .unwrap(),
        json!({"host": "before-rehello"})
    );
    // The same healthy physical connection re-hellos with a changed logical ID.
    guard.bind_hello(identity("alice:bob:desktop", true));
    for id in ["desktop", "bob:desktop", "alice:desktop"] {
        for target in [client(id), pinned(id)] {
            let err = reg
                .dispatch("browser.exec", json!({"actions": []}), target)
                .await;
            assert!(
                matches!(err, Err(ReverseDispatchError::ClientOffline { client_id, .. })
                if client_id.as_str() == id)
            );
            assert!(
                rx.try_recv().is_err(),
                "suffix collision must send no action"
            );
        }
    }
    assert_eq!(
        dispatch_and_reply(
            &reg,
            pinned("alice:bob:desktop"),
            &desktop,
            &mut rx,
            json!({"host": "intended"})
        )
        .await
        .unwrap(),
        json!({"host": "intended"})
    );
}

#[tokio::test]
async fn identity_drift_unauthorized_exact_collision_cannot_capture_reverse_authority() {
    let reg = PrimaryReverseRegistry::new();
    let (owner, mut owner_rx) = idle_channel();
    let owner_guard = reg.register(owner.clone(), ReverseTransport::Wss);
    owner_guard.bind_hello(identity("alice:desktop", true));
    let (foreign, mut foreign_rx) = idle_channel();
    let foreign_guard = reg.register(foreign.with_administrator(false), ReverseTransport::Wss);
    // Deliberately bypass hello's namespace protection: reverse routing must
    // independently reject an unauthorized newest connection with an exact ID.
    foreign_guard.bind_hello(identity("alice:desktop", true));
    for target in [client("alice:desktop"), pinned("alice:desktop")] {
        assert_eq!(
            dispatch_and_reply(
                &reg,
                target,
                &owner,
                &mut owner_rx,
                json!({"host": "owner"})
            )
            .await
            .unwrap(),
            json!({"host": "owner"})
        );
        assert!(foreign_rx.try_recv().is_err());
    }
    drop(owner_guard);
    assert!(matches!(
        reg.resolve(&pinned("alice:desktop")),
        Err(ReverseDispatchError::ClientOffline { .. })
    ));
    assert!(foreign_rx.try_recv().is_err());
}

// ---------------------------------------------------------------------------
// The shared REV-2 routing cases. `tests/fixtures/browser-routing.json` mirrors
// `docs/protocol/fixtures/browser-routing/routing.json` (monorepo); every case
// runs here against the real registry, and the docs contract test checks the
// same cases against the protocol text, so a rule change that skips either
// side fails. intent-services runs the workspace half (`expect.target`).
// ---------------------------------------------------------------------------

const ROUTING_FIXTURE: &str = include_str!("../../../tests/fixtures/browser-routing.json");

fn routing_cases() -> Vec<serde_json::Value> {
    let fixture: serde_json::Value =
        serde_json::from_str(ROUTING_FIXTURE).expect("routing fixture json");
    assert_eq!(fixture["schema"], "browser-routing/v1");
    let cases = fixture["cases"].as_array().expect("cases").clone();
    assert!(!cases.is_empty(), "the routing fixture has no cases");
    cases
}

fn fixture_target(case: &serde_json::Value) -> ReverseTarget {
    let target = &case["expect"]["target"];
    let client_id = || {
        ClientId::from_string(
            target["clientId"]
                .as_str()
                .unwrap_or_else(|| panic!("{}: target without clientId", case["id"])),
        )
    };
    match target["kind"].as_str() {
        Some("default") => ReverseTarget::Default,
        Some("client") => ReverseTarget::Client(client_id()),
        Some("pinned") => ReverseTarget::Pinned(client_id()),
        Some("preferred") => ReverseTarget::Preferred(
            target["clientIds"]
                .as_array()
                .unwrap_or_else(|| panic!("{}: preferred target without clientIds", case["id"]))
                .iter()
                .map(|id| ClientId::from_string(id.as_str().expect("clientIds are strings")))
                .collect(),
        ),
        other => panic!("{}: unknown target kind {other:?}", case["id"]),
    }
}

/// `Ok` when `got` is the error `want` describes; unknown kinds are a fixture
/// bug and panic.
fn check_fixture_error(got: &ReverseDispatchError, want: &serde_json::Value) -> Result<(), String> {
    let matches = match (want["kind"].as_str(), got) {
        (Some("no-client"), ReverseDispatchError::NoClient) => true,
        (
            Some("client-offline"),
            ReverseDispatchError::ClientOffline {
                client_id, pinned, ..
            },
        ) => {
            Some(client_id.as_str()) == want["clientId"].as_str()
                && Some(*pinned) == want["pinned"].as_bool()
        }
        (Some("no-client" | "client-offline"), _) => false,
        (other, _) => panic!("unknown error kind {other:?} in {want}"),
    };
    if matches {
        Ok(())
    } else {
        Err(format!("expected {want}, got {got:?}"))
    }
}

struct FixtureConnection {
    id: String,
    client: Option<String>,
    browser_exec: bool,
    channel: ReverseChannel,
    rx: mpsc::Receiver<crate::OutboundFrame>,
    guard: Option<super::PrimaryReverseGuard>,
}

/// Build the registry a case describes: register every connection in
/// arrival order, hello in `helloOrder` (default: arrival order; it must
/// list every hello'd connection exactly once), then drop the `drops`.
fn fixture_registry(case: &serde_json::Value) -> (PrimaryReverseRegistry, Vec<FixtureConnection>) {
    let name = case["id"].as_str().expect("case id");
    let reg = PrimaryReverseRegistry::new();
    let mut conns: Vec<FixtureConnection> = case["connections"]
        .as_array()
        .expect("connections")
        .iter()
        .map(|c| {
            let (channel, rx) = idle_channel();
            let guard = reg.register(channel.clone(), ReverseTransport::Uds);
            assert_eq!(
                c["hello"].as_bool(),
                Some(c["client"].is_string()),
                "{name}: a connection has a client iff it hello'd"
            );
            FixtureConnection {
                id: c["id"].as_str().expect("connection id").to_string(),
                client: c["client"].as_str().map(str::to_string),
                browser_exec: c["browserExec"].as_bool().expect("browserExec"),
                channel,
                rx,
                guard: Some(guard),
            }
        })
        .collect();
    let hellod: Vec<String> = conns
        .iter()
        .filter(|c| c.client.is_some())
        .map(|c| c.id.clone())
        .collect();
    let hello_order: Vec<String> = match case.get("helloOrder") {
        Some(order) => order
            .as_array()
            .expect("helloOrder")
            .iter()
            .map(|v| v.as_str().expect("helloOrder id").to_string())
            .collect(),
        None => hellod.clone(),
    };
    let mut sorted_order = hello_order.clone();
    sorted_order.sort();
    let mut sorted_hellod = hellod;
    sorted_hellod.sort();
    assert_eq!(
        sorted_order, sorted_hellod,
        "{name}: helloOrder must list every hello'd connection exactly once"
    );
    for id in &hello_order {
        let conn = conns
            .iter()
            .find(|c| &c.id == id)
            .expect("checked against the connections above");
        conn.guard
            .as_ref()
            .expect("live guard")
            .bind_hello(identity(
                conn.client.as_deref().expect("hello'd"),
                conn.browser_exec,
            ));
    }
    for drop_id in case["drops"].as_array().expect("drops") {
        let conn = conns
            .iter_mut()
            .find(|c| c.id == drop_id.as_str().expect("drop id"))
            .unwrap_or_else(|| panic!("{name}: drops names unknown connection {drop_id}"));
        drop(conn.guard.take());
    }
    (reg, conns)
}

#[test]
fn routing_fixture_copy_matches_the_protocol_fixture_when_in_the_monorepo() {
    let protocol = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../../docs/protocol/fixtures/browser-routing/routing.json");
    if let Ok(text) = std::fs::read_to_string(&protocol) {
        let parsed: serde_json::Value = serde_json::from_str(&text).expect("protocol fixture json");
        let copy: serde_json::Value = serde_json::from_str(ROUTING_FIXTURE).expect("copy json");
        let revision = |v: &serde_json::Value| v["revision"].as_u64().expect("integer revision");
        // Docs lead: the protocol file may be ahead of this copy, never behind,
        // and the same revision must mean the same cases.
        assert!(
            revision(&copy) <= revision(&parsed),
            "tests/fixtures/browser-routing.json is ahead of {}; land the docs change first",
            protocol.display()
        );
        if revision(&copy) == revision(&parsed) {
            assert_eq!(
                parsed,
                copy,
                "tests/fixtures/browser-routing.json differs from {} at the same revision",
                protocol.display()
            );
        }
    }
}

/// Run one case: the registry resolves its `expect.target` to the expected
/// connection (witnessed by a real dispatch landing on that channel and no
/// other) or to the expected typed error. The dispatch carries the case's
/// `workspaceId`, so ordinary workspaces take the member-scope filter and
/// Chief the administrator-only one, as in production.
async fn run_routing_case(case: &serde_json::Value) -> Result<(), String> {
    let (reg, mut conns) = fixture_registry(case);
    let target = fixture_target(case);
    let workspace_id = if case["workspace"]["chief"].as_bool() == Some(true) {
        intent_core::CHIEF_WORKSPACE_ID
    } else {
        "routing-fixture-workspace"
    };
    let params = json!({ "workspaceId": workspace_id, "actions": [] });
    if let Some(want) = case["expect"].get("error") {
        match reg.resolve(&target) {
            Err(err) => check_fixture_error(&err, want).map_err(|e| format!("resolve: {e}"))?,
            Ok(got) => return Err(format!("resolve: expected {want}, got {got:?}")),
        }
        return match reg.dispatch("browser.exec", params, target).await {
            Err(err) => check_fixture_error(&err, want).map_err(|e| format!("dispatch: {e}")),
            Ok(got) => Err(format!("dispatch: expected {want}, got {got}")),
        };
    }
    let want = case["expect"]["connection"].as_str().expect("connection");
    let idx = conns
        .iter()
        .position(|c| c.id == want)
        .unwrap_or_else(|| panic!("expect names unknown connection {want}"));
    let want_client = conns[idx].client.clone().expect("hello'd");
    match reg.resolve(&target) {
        Ok(got) if got.client_id.as_str() == want_client => {}
        other => {
            return Err(format!(
                "resolve: expected client {want_client}, got {other:?}"
            ))
        }
    }
    let dispatch = tokio::spawn({
        let reg = reg.clone();
        async move { reg.dispatch("browser.exec", params, target).await }
    });
    let frame = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_millis(500)),
        conns[idx].rx.recv(),
    )
    .await;
    let Ok(Some(frame)) = frame else {
        dispatch.abort();
        let got: Vec<String> = conns
            .iter_mut()
            .filter_map(|c| c.rx.try_recv().is_ok().then(|| c.id.clone()))
            .collect();
        return Err(format!(
            "expected the request on {want}, it went to {got:?}"
        ));
    };
    let frame: serde_json::Value = serde_json::from_str(&frame).expect("json");
    conns[idx].channel.route_response(&json!({
        "jsonrpc": "2.0",
        "id": frame["id"],
        "result": { "routed": want },
    }));
    match dispatch.await.expect("join") {
        Ok(reply) if reply == json!({ "routed": want }) => {}
        other => return Err(format!("dispatch reply: {other:?}")),
    }
    let extra: Vec<String> = conns
        .iter_mut()
        .enumerate()
        .filter_map(|(i, c)| (i != idx && c.rx.try_recv().is_ok()).then(|| c.id.clone()))
        .collect();
    if extra.is_empty() {
        Ok(())
    } else {
        Err(format!("{extra:?} also received the request"))
    }
}

/// Every shared case, reporting all failing cases at once.
#[tokio::test]
async fn routing_fixture_every_case_reaches_the_expected_connection() {
    let mut failures = Vec::new();
    for case in routing_cases() {
        if let Err(e) = run_routing_case(&case).await {
            failures.push(format!("{}: {e}", case["id"].as_str().expect("case id")));
        }
    }
    assert!(
        failures.is_empty(),
        "routing fixture cases failed:\n{}",
        failures.join("\n")
    );
}

fn workspace(id: &str) -> intent_core::WorkspaceId {
    intent_core::WorkspaceId::from(id)
}

/// `ws.browser.clients()` source: every hello'd connection is listed under
/// its client (oldest first, un-hello'd omitted, browser eligibility per
/// connection), and both a `Default` and a `Client` route name the newest
/// eligible connection — the same one `dispatch` uses (#7902).
#[test]
fn connection_snapshot_lists_connections_and_names_the_routed_one() {
    let reg = PrimaryReverseRegistry::new();
    let (old_desk, _rx_old) = idle_channel();
    let (unhelloed, _rx_unhelloed) = idle_channel();
    let (aux, _rx_aux) = idle_channel();
    let (new_desk, _rx_new) = idle_channel();
    let g_old = reg.register(old_desk, ReverseTransport::Wss);
    g_old.bind_hello(identity("desk", true));
    let _g_unhelloed = reg.register(unhelloed, ReverseTransport::Wss);
    let g_aux = reg.register(aux, ReverseTransport::Uds);
    g_aux.bind_hello(identity("desk", false));
    let g_new = reg.register(new_desk, ReverseTransport::Wss);
    g_new.bind_hello(identity("desk", true));

    let snapshot = reg.connection_snapshot(
        &workspace("ws-1"),
        &[ReverseTarget::Default, client("desk")],
    );
    let value = serde_json::to_value(&snapshot).expect("serializes");
    let connected_at = |n: usize| value["clients"][0]["connections"][n]["connectedAt"].clone();
    assert_eq!(
        value,
        json!({
            "clients": [{
                "clientId": "desk",
                "name": "client desk",
                "hostname": "desk.local",
                "canHostBrowser": true,
                "canHostDesktop": false,
                "connections": [
                    { "connectionId": 0, "transport": "wss", "connectedAt": connected_at(0), "canHostBrowser": true, "canHostDesktop": false },
                    { "connectionId": 2, "transport": "uds", "connectedAt": connected_at(1), "canHostBrowser": false, "canHostDesktop": false },
                    { "connectionId": 3, "transport": "wss", "connectedAt": connected_at(2), "canHostBrowser": true, "canHostDesktop": false },
                ],
            }],
            "routes": [
                { "clientId": "desk", "name": "client desk", "connectionId": 3 },
                { "clientId": "desk", "name": "client desk", "connectionId": 3 },
            ],
        })
    );
    assert!(connected_at(0).is_string());

    drop(g_new);
    let snapshot = reg.connection_snapshot(&workspace("ws-1"), &[ReverseTarget::Default]);
    assert_eq!(
        snapshot.routes[0].connection_id,
        Some(0),
        "with the newest gone, the route falls back to the remaining eligible connection"
    );
}

#[test]
fn connection_snapshot_includes_host_identity_and_desktop_capability() {
    let reg = PrimaryReverseRegistry::new();
    let (mbp, _rx_mbp) = idle_channel();
    let (web, _rx_web) = idle_channel();
    let g_mbp = reg.register(mbp, ReverseTransport::Wss);
    g_mbp.bind_hello(ReverseClientIdentity {
        client_id: ClientId::from_string("cli-mbp"),
        name: Some("Intent Desktop".to_string()),
        capabilities: json!({ "browserExec": true, "desktopControl": 1 }),
        host: intent_core::ClientHostInfo {
            hostname: Some("Mac.localdomain".to_string()),
            pretty_hostname: Some("Clement’s MacBook Pro".to_string()),
            device_kind: Some("laptop".to_string()),
        },
    });
    let g_web = reg.register(web, ReverseTransport::Wss);
    g_web.bind_hello(ReverseClientIdentity {
        client_id: ClientId::from_string("cli-web"),
        name: Some("Web Client".to_string()),
        capabilities: json!({ "browserExec": true }),
        host: intent_core::ClientHostInfo::default(),
    });

    let snapshot = reg.connection_snapshot(&workspace("ws-1"), &[ReverseTarget::Default]);
    let value = serde_json::to_value(&snapshot).expect("serializes");
    assert_eq!(value["clients"][0]["clientId"], json!("cli-mbp"));
    assert_eq!(value["clients"][0]["hostname"], json!("Mac.localdomain"));
    assert_eq!(
        value["clients"][0]["prettyHostname"],
        json!("Clement’s MacBook Pro")
    );
    assert_eq!(value["clients"][0]["deviceKind"], json!("laptop"));
    assert_eq!(value["clients"][0]["canHostBrowser"], json!(true));
    assert_eq!(value["clients"][0]["canHostDesktop"], json!(true));
    assert_eq!(
        value["clients"][0]["connections"][0]["canHostDesktop"],
        json!(true)
    );
    assert_eq!(value["clients"][1]["clientId"], json!("cli-web"));
    assert!(value["clients"][1].get("hostname").is_none());
    assert_eq!(value["clients"][1]["canHostBrowser"], json!(true));
    assert_eq!(value["clients"][1]["canHostDesktop"], json!(false));
    drop((g_mbp, g_web));
}

/// Several clients keep first-connection order, and a client whose
/// connections cannot host a browser is still listed.
#[test]
fn connection_snapshot_orders_clients_by_first_connection() {
    let reg = PrimaryReverseRegistry::new();
    let (a, _rx_a) = idle_channel();
    let (b, _rx_b) = idle_channel();
    let (a2, _rx_a2) = idle_channel();
    let g_b = reg.register(b, ReverseTransport::Uds);
    g_b.bind_hello(identity("cli", false));
    let g_a = reg.register(a, ReverseTransport::Wss);
    g_a.bind_hello(identity("desk", true));
    let g_a2 = reg.register(a2, ReverseTransport::Wss);
    g_a2.bind_hello(identity("desk", true));

    let snapshot = reg.connection_snapshot(&workspace("ws-1"), &[ReverseTarget::Default]);
    let ids: Vec<_> = snapshot
        .clients
        .iter()
        .map(|c| {
            (
                c.client_id.as_str().to_string(),
                c.can_host_browser,
                c.connections.len(),
            )
        })
        .collect();
    assert_eq!(
        ids,
        vec![("cli".to_string(), false, 1), ("desk".to_string(), true, 2)]
    );
    assert_eq!(snapshot.routes[0].connection_id, Some(2));
}

/// Targets nothing can receive report the dispatch error text, keeping the
/// named client of a pin.
#[test]
fn connection_snapshot_reports_unroutable_targets() {
    let reg = PrimaryReverseRegistry::new();
    let snapshot = reg.connection_snapshot(
        &workspace("ws-1"),
        &[ReverseTarget::Default, pinned("gone")],
    );
    assert!(snapshot.clients.is_empty());
    assert_eq!(
        serde_json::to_value(&snapshot.routes).expect("serializes"),
        json!([
            { "clientId": null, "connectionId": null, "error": "no client connected" },
            {
                "clientId": "gone",
                "connectionId": null,
                "error": "pinned browser client gone is not connected",
            },
        ])
    );
}

struct NoApi;
impl intent_core::WorkspaceApi for NoApi {}

/// A member connection may host a workspace's browser but not Chief's
/// (administrator only), so the routes follow `dispatch`'s scope.
#[test]
fn connection_snapshot_routes_chief_to_administrator_connections_only() {
    let reg = PrimaryReverseRegistry::new();
    let (member_tx, _rx_member) = mpsc::channel::<crate::OutboundFrame>(4);
    let member = ReverseChannel::new(member_tx).with_member_authority(
        std::sync::Arc::new(NoApi),
        Some(&intent_core::Caller::Wire {
            principal_id: intent_core::PrincipalId::new(),
            host_role: intent_core::HostRole::Member,
        }),
    );
    member.set_browser_member(true);
    let g_member = reg.register(member, ReverseTransport::Wss);
    g_member.bind_hello(identity("member", true));

    let workspace_route = reg.connection_snapshot(&workspace("ws-1"), &[ReverseTarget::Default]);
    assert_eq!(workspace_route.routes[0].connection_id, Some(0));
    assert!(workspace_route.clients[0].connections[0].can_host_browser);

    let chief = reg.connection_snapshot(
        &intent_core::WorkspaceId::chief(),
        &[ReverseTarget::Default],
    );
    assert_eq!(chief.routes[0].connection_id, None);
    assert!(
        !chief.clients[0].can_host_browser && !chief.clients[0].connections[0].can_host_browser,
        "the list applies the same Chief scope as the routes"
    );
    assert_eq!(
        chief.routes[0].error.as_deref(),
        Some("no client connected")
    );
}

/// A route names its client the way the list does (newest hello), even when
/// the routed connection's own hello carried an older name.
#[test]
fn connection_snapshot_route_uses_the_listed_client_name() {
    let reg = PrimaryReverseRegistry::new();
    let (desk, _rx_desk) = idle_channel();
    let (aux, _rx_aux) = idle_channel();
    let g_desk = reg.register(desk, ReverseTransport::Wss);
    g_desk.bind_hello(ReverseClientIdentity {
        name: Some("Old".to_string()),
        ..identity("desk", true)
    });
    let g_aux = reg.register(aux, ReverseTransport::Uds);
    g_aux.bind_hello(ReverseClientIdentity {
        name: Some("New".to_string()),
        ..identity("desk", false)
    });

    let snapshot = reg.connection_snapshot(&workspace("ws-1"), &[ReverseTarget::Default]);
    assert_eq!(snapshot.clients[0].name.as_deref(), Some("New"));
    assert_eq!(snapshot.routes[0].connection_id, Some(0));
    assert_eq!(snapshot.routes[0].name.as_deref(), Some("New"));
}

/// intent-hq/intent#8045: an id with a `client.hello` in flight counts as
/// active from its reservation until it is released, and stays active once
/// bound — so the superseded-id rehome never moves a host about to bind.
#[test]
fn client_active_covers_in_flight_hellos_and_bound_clients() {
    let reg = PrimaryReverseRegistry::new();
    let (desktop, _rx) = idle_channel();
    let guard = reg.register(desktop, ReverseTransport::Wss);
    let id = ClientId::from_string("dev-1");
    assert!(!reg.client_active(&id));

    let first = guard.reserve_binding(id.clone()).expect("registered guard");
    let second = guard.reserve_binding(id.clone()).expect("registered guard");
    assert!(reg.client_active(&id), "reserved before the hello persists");
    drop(first);
    assert!(reg.client_active(&id), "reservations are counted");
    let hello = complete(second, true);
    guard.bind(&hello);
    drop(hello);
    assert!(reg.client_active(&id), "bound after the reservation");
    drop(guard);
    assert!(!reg.client_active(&id), "gone with its last connection");
}

/// The [`super::HelloBinding`] a reservation produces takes its `clientId`
/// from the reservation, so a bound id is always one `client_active` already
/// reports (intent-hq/intent#8045).
#[test]
fn hello_binding_takes_the_reserved_client_id() {
    let reg = PrimaryReverseRegistry::new();
    let (desktop, _rx) = idle_channel();
    let guard = reg.register(desktop, ReverseTransport::Wss);
    let hello = complete(
        guard
            .reserve_binding(ClientId::from_string("dev-1"))
            .expect("registered guard"),
        true,
    );
    assert_eq!(hello.client_id().as_str(), "dev-1");
    assert_eq!(hello.identity().client_id.as_str(), "dev-1");
    assert_eq!(hello.identity().name.as_deref(), Some("client dev-1"));
    guard.bind(&hello);
    assert_eq!(
        guard.bound_client_id().as_ref().map(ClientId::as_str),
        Some("dev-1")
    );
    assert!(reg.client_active(&ClientId::from_string("dev-1")));
}

/// A [`super::HelloClaim`] reserves its id for as long as it — and the
/// binding it completes into — lives, and completes into a bindable identity
/// for that same id.
#[test]
fn hello_claim_reserves_and_completes_into_its_own_id() {
    let reg = PrimaryReverseRegistry::new();
    let (desktop, _rx) = idle_channel();
    let guard = reg.register(desktop, ReverseTransport::Wss);
    let id = ClientId::from_string("dev-1");
    let claim = guard.claim_hello(id.clone());
    assert_eq!(claim.client_id(), &id);
    assert!(reg.client_active(&id), "claimed before the hello persists");
    let profile = identity("dev-1", true);
    let super::ClaimedHello::Reserved(hello) =
        claim.complete(profile.name, profile.capabilities, profile.host)
    else {
        panic!("a registered guard's claim is reserved");
    };
    assert_eq!(hello.client_id(), &id);
    guard.bind(&hello);
    assert_eq!(guard.bound_client_id().as_ref(), Some(&id));
    drop(hello);
    assert!(reg.client_active(&id), "bound after the claim is released");

    let failed = guard.claim_hello(ClientId::from_string("dev-2"));
    assert!(reg.client_active(&ClientId::from_string("dev-2")));
    drop(failed);
    assert!(
        !reg.client_active(&ClientId::from_string("dev-2")),
        "a failed hello's dropped claim releases its id"
    );
}

/// A detached guard's claim — like [`super::HelloClaim::unreserved`] —
/// reserves nothing and completes into an identity that cannot be bound.
#[test]
fn detached_guard_claim_completes_unreserved() {
    let reg = PrimaryReverseRegistry::new();
    reg.begin_shutdown();
    let (channel, _rx) = idle_channel();
    let guard = reg.register(channel, ReverseTransport::Wss);
    let profile = identity("dev-1", true);
    let claimed = guard.claim_hello(ClientId::from_string("dev-1")).complete(
        profile.name,
        profile.capabilities,
        profile.host,
    );
    assert!(matches!(claimed, super::ClaimedHello::Unreserved(_)));
    assert_eq!(claimed.identity().client_id.as_str(), "dev-1");
    assert_eq!(guard.bound_client_id(), None);
}

/// Only the connection that reserved an id can bind with it: another live
/// connection — same registry or not — holding that binding stays unbound.
#[test]
fn foreign_reservation_cannot_bind_another_connection() {
    let reg = PrimaryReverseRegistry::new();
    let (a_channel, _a_rx) = idle_channel();
    let (b_channel, _b_rx) = idle_channel();
    let a = reg.register(a_channel, ReverseTransport::Wss);
    let b = reg.register(b_channel, ReverseTransport::Wss);
    let hello = complete(
        a.reserve_binding(ClientId::from_string("dev-1"))
            .expect("registered guard"),
        true,
    );
    b.bind(&hello);
    assert_eq!(b.bound_client_id(), None, "b never reserved dev-1");
    assert!(reg.live_clients().is_empty());

    let other = PrimaryReverseRegistry::new();
    let (c_channel, _c_rx) = idle_channel();
    let c = other.register(c_channel, ReverseTransport::Wss);
    c.bind(&hello);
    assert_eq!(c.bound_client_id(), None, "a reservation is per registry");
    assert!(other.live_clients().is_empty());

    a.bind(&hello);
    assert_eq!(
        a.bound_client_id().as_ref().map(ClientId::as_str),
        Some("dev-1")
    );
}

/// A guard detached from a closed registry cannot reserve, so it has no
/// [`super::HelloBinding`] to bind with.
#[test]
fn detached_guard_cannot_reserve_a_binding() {
    let reg = PrimaryReverseRegistry::new();
    reg.begin_shutdown();
    let (channel, _rx) = idle_channel();
    let guard = reg.register(channel, ReverseTransport::Wss);
    assert!(guard
        .reserve_binding(ClientId::from_string("dev-1"))
        .is_none());
    assert_eq!(guard.bound_client_id(), None);
}

#[tokio::test]
async fn native_navigation_prefers_desktop_and_never_widens_automation() {
    use intent_core::WorkspaceId;
    let reg = PrimaryReverseRegistry::new();
    let (phone, mut phone_rx) = idle_channel();
    let phone_guard = reg.register(phone.clone(), ReverseTransport::Wss);
    let mut native = identity("phone", false);
    native.capabilities["browserNavigation"] = true.into();
    phone_guard.bind_hello(native.clone());
    let ws = WorkspaceId::from("workspace");
    assert!(reg.resolve(&ReverseTarget::Default).is_err());
    assert_eq!(
        reg.resolve_navigation(&ReverseTarget::Default, &ws)
            .unwrap()
            .client_id
            .as_str(),
        "phone"
    );
    let (desktop, _desktop_rx) = idle_channel();
    let desktop_guard = reg.register(desktop, ReverseTransport::Wss);
    desktop_guard.bind_hello(identity("desktop", true));
    assert_eq!(
        reg.resolve_navigation(&ReverseTarget::Default, &ws)
            .unwrap()
            .client_id
            .as_str(),
        "desktop"
    );
    assert_eq!(
        reg.resolve_navigation(&pinned("phone"), &ws)
            .unwrap()
            .client_id
            .as_str(),
        "phone"
    );
    assert!(reg.resolve_navigation(&pinned("offline"), &ws).is_err());
    let (aux, _aux_rx) = idle_channel();
    let aux_guard = reg.register(aux, ReverseTransport::Wss);
    aux_guard.bind_hello(identity("phone", false));
    assert_eq!(
        reg.live_clients()[0].capabilities["browserNavigation"],
        true
    );
    let request = reg.dispatch("browser.exec", json!({"workspaceId":"workspace","actions":[{"action":"openTab","url":"https://example.test"}]}), pinned("phone"));
    let reply = async {
        let frame = phone_rx.recv().await.unwrap();
        let frame: serde_json::Value = serde_json::from_str(&frame).unwrap();
        phone.route_response(&json!({"jsonrpc":"2.0","id":frame["id"],"result":{"success":true}}));
    };
    let (result, ()) = tokio::join!(request, reply);
    assert_eq!(result.unwrap()["success"], true);
    for actions in [
        json!([{"action":"evaluate"}]),
        json!([{"action":"openTab"},{"action":"screenshot"}]),
        json!([{"action":"unknown"}]),
    ] {
        assert!(reg
            .dispatch(
                "browser.exec",
                json!({"workspaceId":"workspace","actions":actions}),
                pinned("phone")
            )
            .await
            .is_err());
        assert!(phone_rx.try_recv().is_err());
    }
    drop(phone_guard);
    assert!(
        reg.resolve_navigation(&pinned("phone"), &ws).is_err(),
        "auxiliary socket cannot navigate"
    );
}

#[test]
fn native_navigation_preserves_guest_and_chief_authority() {
    let reg = PrimaryReverseRegistry::new();
    let (guest_tx, _guest_rx) = mpsc::channel::<crate::OutboundFrame>(4);
    let guest = reg.register(
        ReverseChannel::new(guest_tx).with_administrator(false),
        ReverseTransport::Wss,
    );
    let mut native = identity("phone", false);
    native.capabilities["browserNavigation"] = true.into();
    guest.bind_hello(native.clone());
    assert!(reg
        .resolve_navigation(&ReverseTarget::Default, &workspace("ws-1"))
        .is_err());
    assert!(guest.bound_client_id().is_none());
    let (member_tx, _member_rx) = mpsc::channel::<crate::OutboundFrame>(4);
    let channel = ReverseChannel::new(member_tx).with_member_authority(
        std::sync::Arc::new(NoApi),
        Some(&intent_core::Caller::Wire {
            principal_id: intent_core::PrincipalId::new(),
            host_role: intent_core::HostRole::Member,
        }),
    );
    channel.set_browser_member(true);
    let member = reg.register(channel.clone(), ReverseTransport::Wss);
    member.bind_hello(native);
    assert!(reg
        .resolve_navigation(&ReverseTarget::Default, &workspace("ws-1"))
        .is_ok());
    assert!(reg
        .resolve_navigation(&ReverseTarget::Default, &intent_core::WorkspaceId::chief())
        .is_err());
    channel.set_browser_member(false);
    assert!(reg
        .resolve_navigation(&ReverseTarget::Default, &workspace("ws-1"))
        .is_err());
}

#[test]
fn native_navigation_focus_respects_capability_and_default_fallback() {
    let reg = PrimaryReverseRegistry::new();
    let (phone, _phone_rx) = idle_channel();
    let phone_guard = reg.register(phone, ReverseTransport::Wss);
    let mut native = identity("phone", false);
    native.capabilities["browserNavigation"] = true.into();
    phone_guard.bind_hello(native);
    let (desktop, _desktop_rx) = idle_channel();
    let desktop_guard = reg.register(desktop, ReverseTransport::Wss);
    desktop_guard.bind_hello(identity("desktop", true));
    let (aux, _aux_rx) = idle_channel();
    let aux_guard = reg.register(aux, ReverseTransport::Wss);
    aux_guard.bind_hello(identity("phone", false));
    let ws = workspace("ws-focus");
    let focus = ReverseTarget::Preferred(vec!["offline".into(), "phone".into()]);
    assert_eq!(
        reg.resolve_navigation(&focus, &ws)
            .unwrap()
            .client_id
            .as_str(),
        "phone"
    );
    assert_eq!(reg.resolve(&focus).unwrap().client_id.as_str(), "desktop");
    let absent = ReverseTarget::Preferred(vec!["offline".into()]);
    assert_eq!(
        reg.resolve_navigation(&absent, &ws)
            .unwrap()
            .client_id
            .as_str(),
        "desktop"
    );
    drop(desktop_guard);
    assert!(
        reg.resolve(&focus).is_err(),
        "focus must not enable native automation"
    );
    assert_eq!(
        reg.resolve_navigation(&absent, &ws)
            .unwrap()
            .client_id
            .as_str(),
        "phone"
    );
    drop(phone_guard);
    assert!(
        reg.resolve_navigation(&focus, &ws).is_err(),
        "an auxiliary socket cannot satisfy focus"
    );
}
