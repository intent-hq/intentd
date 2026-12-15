//! The NATS fabric against a real `nats-server` (skipped without one,
//! unless `INTENTD_REQUIRE_NATS=1`), over an in-memory log.
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt as _;
use intentd_test_support::nats::{FaultProxy, NatsServer};
use tokio::sync::broadcast;

use super::super::fabric::{contract, EventFabric};
use super::super::sequenced::testing::{event, FakeLog};
use super::*;
use crate::events::monitor_delivery::EnvelopeOrigin;
use intent_store::EventLink;

/// The hang guard of each wait.
fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(30))
}

async fn link(url: &str, instance: &str) -> NatsLink {
    let config = NatsConfig::parse(url, None).unwrap().unwrap();
    NatsLink::connect(&config, instance).await.unwrap()
}

fn tenant() -> String {
    format!("tenant-{}", uuid::Uuid::new_v4().simple())
}

fn durable(id: &str, link: EventLink) -> Arc<BroadcastEvent> {
    Arc::new(BroadcastEvent::Public(
        Arc::new(event(id)),
        Some(link),
        EnvelopeOrigin::Local,
    ))
}

fn transient(id: &str) -> Arc<BroadcastEvent> {
    Arc::new(BroadcastEvent::Public(
        Arc::new(event(id)),
        None,
        EnvelopeOrigin::Local,
    ))
}

/// `id` for a local envelope, `id@remote` for another process's, `id@log`
/// for a log copy, `LOST` for a marker.
fn label(envelope: &BroadcastEvent) -> String {
    match envelope {
        BroadcastEvent::Public(event, _, EnvelopeOrigin::Local) => event.id.clone(),
        BroadcastEvent::Public(event, _, EnvelopeOrigin::Remote(origin)) => {
            let from = if &**origin == super::super::sequencer::LOG_ORIGIN {
                "log"
            } else {
                "remote"
            };
            format!("{}@{from}", event.id)
        }
        BroadcastEvent::Lost(_) => "LOST".into(),
        BroadcastEvent::HistoryChanged(_) => "history".into(),
        BroadcastEvent::Monitor(_) => "monitor".into(),
    }
}

/// Read `n` envelopes, then make sure nothing else follows for a moment.
async fn take(rx: &mut broadcast::Receiver<Arc<BroadcastEvent>>, n: usize) -> Vec<String> {
    let mut seen = Vec::new();
    while seen.len() < n {
        let envelope = tokio::time::timeout(wait(), rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out after {seen:?}"))
            .expect("ring open");
        seen.push(label(&envelope));
    }
    if let Ok(Ok(extra)) = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_millis(300)),
        rx.recv(),
    )
    .await
    {
        panic!("unexpected {} after {seen:?}", label(&extra));
    }
    seen
}

fn ids(seen: &[String]) -> Vec<&str> {
    seen.iter()
        .map(|label| label.split('@').next().unwrap())
        .collect()
}

fn position(seen: &[String], id: &str) -> usize {
    ids(seen)
        .iter()
        .position(|got| *got == id)
        .unwrap_or_else(|| panic!("{id} missing from {seen:?}"))
}

async fn wait_connected(link: &NatsLink, up: bool) {
    let mut state = link.connected.clone();
    tokio::time::timeout(wait(), state.wait_for(|now| *now == up))
        .await
        .expect("connection state")
        .expect("link open");
}

#[test]
fn the_config_requires_tls_off_loopback() {
    assert_eq!(NatsConfig::parse("  ", None), Ok(None));
    let local = NatsConfig::parse("nats://127.0.0.1:4222, localhost:4223,[::1]:4224", None)
        .unwrap()
        .unwrap();
    assert_eq!(local.servers.len(), 3);
    assert!(!local.require_tls);
    let remote = NatsConfig::parse("tls://nats.internal:4222", Some("/etc/nats/o.creds"))
        .unwrap()
        .unwrap();
    assert!(remote.require_tls);
    assert_eq!(remote.creds, Some(PathBuf::from("/etc/nats/o.creds")));
    for bad in [
        "nats://nats.internal:4222",
        "10.0.0.2:4222",
        "ws://127.0.0.1:80",
        "nats://127.0.0.1:4222,",
        "nats://",
    ] {
        assert!(NatsConfig::parse(bad, None).is_err(), "{bad:?}");
    }
    assert!(NatsConfig::parse("nats://127.0.0.1:4222", Some(" ")).is_err());
}

#[tokio::test]
async fn nats_fabric_cursor_counts_prior_publishes_and_preserves_order() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let link = link(&server.url(), "proc-a").await;
    let fabric = start(Arc::new(FakeLog::default()), &link, &tenant())
        .await
        .unwrap();
    contract::cursor_counts_prior_publishes_and_preserves_order(Arc::new(fabric)).await;
}

#[tokio::test]
async fn nats_fabric_fence_boundary_tracks_publishes() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let link = link(&server.url(), "proc-a").await;
    let fabric = start(Arc::new(FakeLog::default()), &link, &tenant())
        .await
        .unwrap();
    contract::fence_boundary_tracks_publishes(&fabric);
}

/// Two processes on one NATS server see each other's durable events in seq
/// order, each publisher's events in its own order, and nothing twice.
#[tokio::test]
async fn two_fabrics_on_one_nats_server_see_each_others_durable_events_in_seq_order() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let log = Arc::new(FakeLog::default());
    let tenant = tenant();
    let a = start(log.clone(), &link(&server.url(), "proc-a").await, &tenant)
        .await
        .unwrap();
    let b = start(log.clone(), &link(&server.url(), "proc-b").await, &tenant)
        .await
        .unwrap();
    let (mut a_rx, ..) = a.receiver();
    let (mut b_rx, ..) = b.receiver();
    let a1 = log.commit("a1", 3);
    let b1 = log.commit("b1", 5);
    let a2 = log.commit("a2", 8);
    b.publish(durable("b1", b1));
    a.publish(durable("a1", a1));
    a.publish(transient("a-delta"));
    a.publish(durable("a2", a2));
    for (who, seen) in [
        ("a", take(&mut a_rx, 4).await),
        ("b", take(&mut b_rx, 4).await),
    ] {
        assert!(
            position(&seen, "a1") < position(&seen, "b1")
                && position(&seen, "b1") < position(&seen, "a2"),
            "{who}: durable events in seq order: {seen:?}"
        );
        assert!(
            position(&seen, "a1") < position(&seen, "a-delta")
                && position(&seen, "a-delta") < position(&seen, "a2"),
            "{who}: a's events in a's order: {seen:?}"
        );
        let local: Vec<&String> = seen.iter().filter(|label| !label.contains('@')).collect();
        let want: &[&str] = if who == "a" {
            &["a1", "a-delta", "a2"]
        } else {
            &["b1"]
        };
        assert_eq!(local, want, "{who}: its own events are local, no echo");
    }
}

/// A bus sees the other processes' envelopes from the moment `start`
/// returns, also when its bytes reach the server late: a written socket is
/// not a subscription the server has. Without the wait, the server routes
/// these two envelopes before it has `b`'s subscription: the log fills in
/// the durable one seconds later and the transient one never comes.
#[tokio::test]
async fn a_started_bus_misses_no_envelope_on_a_slow_path_to_the_server() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let proxy = FaultProxy::start(server.addr()).await;
    let log = Arc::new(FakeLog::default());
    let tenant = tenant();
    let a = start(log.clone(), &link(&server.url(), "proc-a").await, &tenant)
        .await
        .unwrap();
    let b_link = link(&proxy.url(), "proc-b").await;
    proxy.set_delay(Duration::from_millis(200));
    let b = start(log.clone(), &b_link, &tenant).await.unwrap();
    let (mut b_rx, ..) = b.receiver();
    a.publish(transient("a-delta"));
    a.publish(durable("a1", log.commit("a1", 1)));
    assert_eq!(take(&mut b_rx, 2).await, ["a-delta@remote", "a1@remote"]);
}

/// A client subscribed to all the fabric's subjects takes the confirmation
/// request, so the server never answers it: the bus starts after the wait
/// and receives as usual.
#[tokio::test]
async fn a_bus_starts_without_the_confirmation_when_another_client_takes_the_request() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let tenant = tenant();
    let listener = async_nats::connect(server.url()).await.unwrap();
    let mut all = listener.subscribe("intentd.ev.v1.>").await.unwrap();
    // The server's own answer shows it has the listener's subscription.
    let unserved = listener.request("unserved", "".into()).await.unwrap_err();
    assert_eq!(unserved.kind(), async_nats::RequestErrorKind::NoResponders);
    let b = start(
        Arc::new(FakeLog::default()),
        &link(&server.url(), "proc-b").await,
        &tenant,
    )
    .await
    .unwrap();
    // The request came after the subscribe on `b`'s connection, so the
    // server has `b`'s subscription once the listener holds the request.
    let taken = tokio::time::timeout(wait(), all.next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        taken.subject.starts_with("intentd.ev.v1.q_"),
        "{}",
        taken.subject
    );
    let (mut b_rx, ..) = b.receiver();
    let envelope = wire::encode("other", 1, &tenant, &event("ok"), None, true).unwrap();
    listener
        .publish(wire::subject(&tenant), envelope.into())
        .await
        .unwrap();
    assert_eq!(take(&mut b_rx, 1).await, ["ok@remote"]);
}

/// Two buses of one tenant on one connection (a replica that claimed its
/// tenant keeps serving beside the new owner): `no_echo` keeps NATS from
/// returning their envelopes, so they hand them to each other in process,
/// and another process still gets each once (intentd#4368 review).
#[tokio::test]
async fn two_buses_of_a_tenant_on_one_connection_see_each_others_events() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let log = Arc::new(FakeLog::default());
    let tenant = tenant();
    let shared = link(&server.url(), "proc-a").await;
    let owner = start(log.clone(), &shared, &tenant).await.unwrap();
    let replica = start(log.clone(), &shared, &tenant).await.unwrap();
    let other = start(log.clone(), &link(&server.url(), "proc-b").await, &tenant)
        .await
        .unwrap();
    let (mut owner_rx, ..) = owner.receiver();
    let (mut replica_rx, ..) = replica.receiver();
    let (mut other_rx, ..) = other.receiver();
    owner.publish(durable("o1", log.commit("o1", 1)));
    owner.publish(transient("o-delta"));
    replica.publish(durable("r2", log.commit("r2", 2)));
    // Durable events in seq order and each bus's events in its order; the
    // owner's transient and the replica's durable event are unordered.
    for (who, seen, want) in [
        (
            "owner",
            take(&mut owner_rx, 3).await,
            ["o1", "o-delta", "r2@remote"],
        ),
        (
            "replica",
            take(&mut replica_rx, 3).await,
            ["o1@remote", "o-delta@remote", "r2"],
        ),
        (
            "other",
            take(&mut other_rx, 3).await,
            ["o1@remote", "o-delta@remote", "r2@remote"],
        ),
    ] {
        assert!(
            position(&seen, "o1") < position(&seen, "o-delta")
                && position(&seen, "o1") < position(&seen, "r2"),
            "{who}: {seen:?}"
        );
        let mut sorted = seen.clone();
        sorted.sort();
        let mut want: Vec<String> = want.iter().map(|s| (*s).to_owned()).collect();
        want.sort();
        assert_eq!(sorted, want, "{who}: each event once, with its origin");
    }
}

/// A durable event whose envelope never reached NATS (its publisher
/// crashed after the commit) is filled from the log.
#[tokio::test]
async fn a_dropped_message_is_filled_from_the_log() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let log = Arc::new(FakeLog::default());
    let tenant = tenant();
    let a = start(log.clone(), &link(&server.url(), "proc-a").await, &tenant)
        .await
        .unwrap();
    let b = start(log.clone(), &link(&server.url(), "proc-b").await, &tenant)
        .await
        .unwrap();
    let (mut a_rx, ..) = a.receiver();
    let (mut b_rx, ..) = b.receiver();
    log.commit("crashed", 2);
    let a2 = log.commit("a2", 4);
    a.publish(durable("a2", a2));
    assert_eq!(take(&mut a_rx, 2).await, ["crashed@log", "a2"]);
    assert_eq!(take(&mut b_rx, 2).await, ["crashed@log", "a2@remote"]);
}

/// The fleet credentials allow only `intentd.ev.v1.>` (design note N0):
/// the subscription's round trip is answered there (a request with an
/// `_INBOX` reply is not), and the fabric works.
#[tokio::test]
async fn the_fabric_works_with_the_fleet_subject_permissions() {
    let Some(server) = NatsServer::start_with_config(
        r#"
authorization {
  users = [{
    user: fleet, password: fleet,
    permissions: {
      publish: { allow: ["intentd.ev.v1.>"], deny: ["_INBOX.>"] },
      subscribe: { allow: ["intentd.ev.v1.>"], deny: ["_INBOX.>"] }
    }
  }]
}
no_auth_user: fleet
"#,
    )
    .await
    else {
        return;
    };
    // The permissions hold: a plain client's request gets no reply.
    let plain = async_nats::ConnectOptions::new()
        .request_timeout(Some(Duration::from_millis(500)))
        .connect(server.url())
        .await
        .unwrap();
    let denied = plain
        .request(wire::probe_subjects().0, Vec::new().into())
        .await
        .expect_err("no reply on _INBOX");
    assert_eq!(denied.kind(), async_nats::RequestErrorKind::TimedOut);

    let log = Arc::new(FakeLog::default());
    let tenant = tenant();
    let a = start(log.clone(), &link(&server.url(), "proc-a").await, &tenant)
        .await
        .unwrap();
    let b_link = link(&server.url(), "proc-b").await;
    tokio::time::timeout(wait(), server_round_trip(&b_link.client))
        .await
        .expect("the server answers under the fleet permissions")
        .unwrap();
    let b = start(log.clone(), &b_link, &tenant).await.unwrap();
    let (mut b_rx, ..) = b.receiver();
    a.publish(transient("first"));
    a.publish(durable("d1", log.commit("d1", 1)));
    assert_eq!(take(&mut b_rx, 2).await, ["first@remote", "d1@remote"]);
}

/// NATS goes away and comes back: no durable event is lost (polled from the
/// log meanwhile), none is placed twice, and one lost marker reports the
/// other process's transient events of the outage.
#[tokio::test]
async fn a_nats_restart_loses_no_durable_event_and_places_one_lost_marker() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let proxy = FaultProxy::start(server.addr()).await;
    let log = Arc::new(FakeLog::default());
    let tenant = tenant();
    let a = start(log.clone(), &link(&server.url(), "proc-a").await, &tenant)
        .await
        .unwrap();
    let b_link = link(&proxy.url(), "proc-b").await;
    let b = start(log.clone(), &b_link, &tenant).await.unwrap();
    let (mut b_rx, ..) = b.receiver();
    a.publish(durable("d1", log.commit("d1", 1)));
    assert_eq!(take(&mut b_rx, 1).await, ["d1@remote"]);

    proxy.set_down(true);
    proxy.cut();
    wait_connected(&b_link, false).await;
    a.publish(durable("d2", log.commit("d2", 2)));
    a.publish(transient("gone"));
    a.publish(durable("d3", log.commit("d3", 3)));
    assert_eq!(take(&mut b_rx, 2).await, ["d2@log", "d3@log"]);

    proxy.set_down(false);
    wait_connected(&b_link, true).await;
    // Let the reconnect's catch-up polls run.
    tokio::time::sleep(super::super::sequencer::POLL_INTERVAL * 3).await;
    a.publish(durable("d4", log.commit("d4", 4)));
    assert_eq!(take(&mut b_rx, 2).await, ["LOST", "d4@remote"]);
}

/// An envelope over the server's payload limit: a durable one goes as a
/// reference and the receiver reads the row; a transient one is skipped,
/// and the receiver sees the gap.
#[tokio::test]
async fn an_oversize_durable_envelope_goes_as_a_reference() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let log = Arc::new(FakeLog::default());
    let tenant = tenant();
    let spy = async_nats::connect(server.url()).await.unwrap();
    let mut wire = spy.subscribe(wire::subject(&tenant)).await.unwrap();
    server_round_trip(&spy).await.unwrap();
    let a = start(log.clone(), &link(&server.url(), "proc-a").await, &tenant)
        .await
        .unwrap();
    let b = start(log.clone(), &link(&server.url(), "proc-b").await, &tenant)
        .await
        .unwrap();
    let (mut b_rx, ..) = b.receiver();
    let mut big = event("big");
    big.data = serde_json::json!({ "blob": "x".repeat(2 * 1024 * 1024) });
    let link = log.commit_event(big.clone(), 7);
    a.publish(Arc::new(BroadcastEvent::Public(
        Arc::new(big.clone()),
        Some(link),
        EnvelopeOrigin::Local,
    )));
    let mut huge = event("huge-delta");
    huge.data = big.data.clone();
    a.publish(Arc::new(BroadcastEvent::Public(
        Arc::new(huge),
        None,
        EnvelopeOrigin::Local,
    )));
    a.publish(transient("after"));

    let sent = tokio::time::timeout(wait(), wire.next())
        .await
        .unwrap()
        .unwrap();
    assert!(sent.payload.len() < 1024, "a reference, not the payload");
    let (head, body) = wire::decode(&sent.payload).unwrap();
    assert_eq!(head.oseq, 1);
    assert!(matches!(body, super::super::sequencer::RemoteBody::Reference(got) if got == link));

    let mut seen = Vec::new();
    while seen.len() < 3 {
        let envelope = tokio::time::timeout(wait(), b_rx.recv())
            .await
            .unwrap()
            .unwrap();
        if let BroadcastEvent::Public(event, _, EnvelopeOrigin::Remote(origin)) = envelope.as_ref()
        {
            if event.id == "big" {
                assert!(
                    origin.starts_with("proc-a."),
                    "keeps the true origin: {origin}"
                );
                assert_eq!(event.data, big.data, "the full row from the log");
            }
        }
        seen.push(label(&envelope));
    }
    assert_eq!(seen, ["big@remote", "LOST", "after@remote"]);
}

/// An envelope whose tenant field differs from its subject is dropped.
#[tokio::test]
async fn an_envelope_for_another_tenant_is_dropped() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let tenant = tenant();
    let b = start(
        Arc::new(FakeLog::default()),
        &link(&server.url(), "proc-b").await,
        &tenant,
    )
    .await
    .unwrap();
    let (mut b_rx, ..) = b.receiver();
    let intruder = async_nats::connect(server.url()).await.unwrap();
    let subject = wire::subject(&tenant);
    let wrong = wire::encode("intruder", 1, "other", &event("leak"), None, true).unwrap();
    intruder
        .publish(subject.clone(), wrong.into())
        .await
        .unwrap();
    let right = wire::encode("intruder", 2, &tenant, &event("ok"), None, true).unwrap();
    intruder.publish(subject, right.into()).await.unwrap();
    intruder.flush().await.unwrap();
    assert_eq!(take(&mut b_rx, 1).await, ["ok@remote"]);
}

/// After a reconnect, the client resends the subscription on its own, and
/// it can reach the server after another process's transient envelope
/// (here a delaying proxy holds it back). That envelope never comes, so
/// the reconnect's lost marker must come after it: placed once the server
/// confirms the resubscribe, not on the `Connected` callback, where the
/// baseline reset would hide the gap from the next envelope.
#[tokio::test]
async fn a_transient_envelope_in_the_resubscribe_window_is_received_or_reported() {
    resubscribe_window(Both(Duration::from_millis(300)), Duration::from_millis(50)).await;
}

/// The same when the resubscribe takes longer than the confirmation wait:
/// the buses stay degraded until the server answers, instead of placing
/// the marker when the wait runs out, before the resubscribe. Only the
/// uplink is slow, so the reconnect's handshake stays within the client's
/// connect timeout.
#[tokio::test]
async fn a_resubscribe_slower_than_the_confirmation_wait_still_orders_the_marker() {
    let wait = SUBSCRIBE_CONFIRM_WAIT;
    resubscribe_window(Uplink(wait + wait / 2), wait + wait / 4).await;
}

/// How `resubscribe_window` slows `b`'s path to the server.
#[derive(Clone, Copy)]
enum Slow {
    Both(Duration),
    Uplink(Duration),
}
use Slow::{Both, Uplink};

/// Cut `b`'s connection, slow its path to the server, and publish a
/// transient `publish_at` after `b` reconnects: it must arrive or be
/// followed by a lost marker.
async fn resubscribe_window(slow: Slow, publish_at: Duration) {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let proxy = FaultProxy::start(server.addr()).await;
    let log = Arc::new(FakeLog::default());
    let tenant = tenant();
    let a = start(log.clone(), &link(&server.url(), "proc-a").await, &tenant)
        .await
        .unwrap();
    let b_link = link(&proxy.url(), "proc-b").await;
    let b = start(log.clone(), &b_link, &tenant).await.unwrap();
    let (mut b_rx, ..) = b.receiver();
    a.publish(transient("before"));
    assert_eq!(take(&mut b_rx, 1).await, ["before@remote"]);

    proxy.set_down(true);
    proxy.cut();
    wait_connected(&b_link, false).await;
    let delay = match slow {
        Both(delay) => {
            proxy.set_delay(delay);
            delay
        }
        Uplink(delay) => {
            proxy.set_to_server_delay(delay);
            delay
        }
    };
    proxy.set_down(false);
    wait_connected(&b_link, true).await;
    // Inside the delayed resubscribe; a marker placed without the server's
    // answer is placed by now.
    tokio::time::sleep(publish_at).await;
    let mut earlier = Vec::new();
    while let Ok(envelope) = b_rx.try_recv() {
        earlier.push(label(&envelope));
    }
    a.publish(transient("window"));

    // The server has the resubscribe by then; with the fix the marker shows
    // the round trip is done.
    tokio::time::sleep(delay * 4).await;
    let mut later = Vec::new();
    if !earlier.iter().any(|seen| seen == "LOST") {
        while !later.iter().any(|seen| seen == "LOST") {
            let envelope = tokio::time::timeout(wait(), b_rx.recv())
                .await
                .unwrap_or_else(|_| panic!("no marker after {earlier:?} / {later:?}"))
                .expect("ring open");
            later.push(label(&envelope));
        }
    }
    a.publish(transient("after"));
    while !later.iter().any(|seen| seen == "after@remote") {
        let envelope = tokio::time::timeout(wait(), b_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("no `after` in {earlier:?} / {later:?}"))
            .expect("ring open");
        later.push(label(&envelope));
    }
    let after = position(&later, "after");
    assert!(
        later[..after]
            .iter()
            .any(|seen| seen == "window@remote" || seen == "LOST"),
        "`window` neither arrived nor was reported by a marker after it: \
         before its publish {earlier:?}, after it {later:?}"
    );
}

/// Dropping a link and its buses releases the connection: the event
/// callback must not keep the link's state (and through it the client)
/// alive, or an abandoned connection keeps reconnecting.
#[tokio::test]
async fn dropping_the_link_and_its_buses_releases_the_connection() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let tenant = tenant();
    let shared = link(&server.url(), "proc-a").await;
    let bus = start(Arc::new(FakeLog::default()), &shared, &tenant)
        .await
        .unwrap();
    let fabrics = Arc::downgrade(&shared.fabrics);
    drop(bus);
    drop(shared);
    tokio::time::timeout(wait(), async {
        while fabrics.upgrade().is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the link's state and client are released");
}

/// A bus that starts while a reconnect is unconfirmed, and whose own
/// confirmation request times out (the slow uplink holds it), must not
/// start connected: the server may not have its subscription yet, and a
/// transient routed before it would be missed with no marker after it.
#[tokio::test]
async fn a_bus_started_during_an_unconfirmed_reconnect_waits_for_its_own_confirmation() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let proxy = FaultProxy::start(server.addr()).await;
    let log = Arc::new(FakeLog::default());
    let other_tenant = tenant();
    let tenant = tenant();
    let a = start(log.clone(), &link(&server.url(), "proc-a").await, &tenant)
        .await
        .unwrap();
    let b_link = link(&proxy.url(), "proc-b").await;
    // Another tenant's bus, so the reconnect has a subscription to resend.
    let _other = start(log.clone(), &b_link, &other_tenant).await.unwrap();

    proxy.set_down(true);
    proxy.cut();
    wait_connected(&b_link, false).await;
    let delay = SUBSCRIBE_CONFIRM_WAIT + SUBSCRIBE_CONFIRM_WAIT / 2;
    proxy.set_to_server_delay(delay);
    proxy.set_down(false);
    wait_connected(&b_link, true).await;
    // Its own request times out behind the slow uplink.
    let c = start(log.clone(), &b_link, &tenant).await.unwrap();
    let (mut c_rx, ..) = c.receiver();
    a.publish(transient("window"));

    tokio::time::sleep(delay * 4).await;
    let mut seen = Vec::new();
    while !seen
        .iter()
        .any(|label| label == "LOST" || label == "window@remote")
    {
        let envelope = tokio::time::timeout(wait(), c_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("no marker in {seen:?}"))
            .expect("ring open");
        seen.push(label(&envelope));
    }
    a.publish(transient("after"));
    while !seen.iter().any(|label| label == "after@remote") {
        let envelope = tokio::time::timeout(wait(), c_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("no `after` in {seen:?}"))
            .expect("ring open");
        seen.push(label(&envelope));
    }
    let after = position(&seen, "after");
    assert!(
        seen[..after]
            .iter()
            .any(|label| label == "window@remote" || label == "LOST"),
        "`window` neither arrived nor was reported by a marker after it: {seen:?}"
    );
}
