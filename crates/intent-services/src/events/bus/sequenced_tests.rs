//! [`SequencedFabric`] with its driver: the fabric contract, and two fabrics
//! joined by an in-process hub over one fake log.
use std::sync::Arc;
use std::time::Duration;

use intent_store::EventLink;
use tokio::sync::{broadcast, mpsc};

use super::super::fabric::{contract, EventFabric};
use super::super::sequencer::{
    Outbound, RemoteBody, GAP_GRACE, POLL_INTERVAL, REPAIR_CAP, TAIL_CHECK_INTERVAL,
    TAIL_CHECK_MAX_INTERVAL,
};
use super::testing::{event, FakeLog};
use super::*;
use crate::events::monitor_delivery::{BroadcastEvent, EnvelopeOrigin};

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

/// A started fabric and its outbound queue.
async fn fabric(log: &Arc<FakeLog>) -> (SequencedFabric, mpsc::Receiver<Outbound>) {
    let (tx, rx) = mpsc::channel(64);
    let fabric = SequencedFabric::new(64, tx, true);
    fabric.start(log.clone(), "tenant-a".into()).await.unwrap();
    (fabric, rx)
}

/// Forward `from`'s outbound envelopes to `to` as process `origin`,
/// skipping those `drop` picks.
fn hub(
    mut from: mpsc::Receiver<Outbound>,
    to: SequencedFabric,
    origin: &str,
    drop: impl Fn(&Outbound) -> bool + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let origin: Arc<str> = origin.into();
    tokio::spawn(async move {
        while let Some(out) = from.recv().await {
            if drop(&out) {
                continue;
            }
            let BroadcastEvent::Public(event, link, _) = out.envelope.as_ref() else {
                panic!("only public envelopes leave a process");
            };
            to.receive(
                &origin,
                out.oseq,
                RemoteBody::Event(Box::new((**event).clone()), *link),
            );
        }
    })
}

/// What a receiver saw, as `id@origin` (`LOST(n)` for a marker).
fn drain(rx: &mut broadcast::Receiver<Arc<BroadcastEvent>>) -> Vec<String> {
    let mut seen = Vec::new();
    while let Ok(envelope) = rx.try_recv() {
        seen.push(match envelope.as_ref() {
            BroadcastEvent::Public(event, _, EnvelopeOrigin::Local) => event.id.clone(),
            BroadcastEvent::Public(event, _, EnvelopeOrigin::Remote(origin)) => {
                format!("{}@{origin}", event.id)
            }
            BroadcastEvent::Lost(n) => format!("LOST({n})"),
            BroadcastEvent::HistoryChanged(agent) => format!("history({agent})"),
            BroadcastEvent::Monitor(_) => "monitor".into(),
        });
    }
    seen
}

/// Let spawned tasks (the hub, the driver) run.
async fn settle() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn sequenced_fabric_cursor_counts_prior_publishes_and_preserves_order() {
    let (fabric, _outbound) = fabric(&Arc::new(FakeLog::default())).await;
    contract::cursor_counts_prior_publishes_and_preserves_order(Arc::new(fabric)).await;
}

#[tokio::test]
async fn sequenced_fabric_fence_boundary_tracks_publishes() {
    let (fabric, _outbound) = fabric(&Arc::new(FakeLog::default())).await;
    contract::fence_boundary_tracks_publishes(&fabric);
}

/// Two processes over one log see each other's durable events in seq
/// order, each its own as local.
#[tokio::test(start_paused = true)]
async fn two_fabrics_see_each_others_durable_events_in_seq_order() {
    let log = Arc::new(FakeLog::default());
    let (a, a_out) = fabric(&log).await;
    let (b, b_out) = fabric(&log).await;
    let _ab = hub(a_out, b.clone(), "proc-a", |_| false);
    let _ba = hub(b_out, a.clone(), "proc-b", |_| false);
    let (mut a_rx, ..) = a.receiver();
    let (mut b_rx, ..) = b.receiver();

    let a1 = log.commit("a1", 3);
    let b1 = log.commit("b1", 5);
    let a2 = log.commit("a2", 8);
    // B publishes first: its event waits for a1 on A, and on B too.
    b.publish(durable("b1", b1));
    a.publish(durable("a1", a1));
    a.publish(transient("a-delta"));
    a.publish(durable("a2", a2));
    settle().await;
    assert_eq!(drain(&mut a_rx), ["a1", "a-delta", "b1@proc-b", "a2"]);
    assert_eq!(
        drain(&mut b_rx),
        ["a1@proc-a", "b1", "a-delta@proc-a", "a2@proc-a"]
    );
}

/// A message the transport dropped is filled from the log after the grace
/// time; a lost transient becomes one lost marker.
#[tokio::test(start_paused = true)]
async fn a_dropped_message_is_filled_from_the_log() {
    let log = Arc::new(FakeLog::default());
    let (a, a_out) = fabric(&log).await;
    let (b, _b_out) = fabric(&log).await;
    // The transport loses oseq 1 (a durable) and 3 (a transient).
    let _ab = hub(a_out, b.clone(), "proc-a", |out| {
        out.oseq == 1 || out.oseq == 3
    });
    let (mut b_rx, ..) = b.receiver();
    let a1 = log.commit("a1", 2);
    let a2 = log.commit("a2", 4);
    a.publish(durable("a1", a1));
    a.publish(durable("a2", a2));
    a.publish(transient("lost-delta"));
    a.publish(transient("delta"));
    settle().await;
    assert!(drain(&mut b_rx).is_empty(), "a2 waits for a1");
    tokio::time::sleep(GAP_GRACE).await;
    settle().await;
    assert_eq!(
        drain(&mut b_rx),
        ["a1@log", "a2@proc-a", "LOST(1)", "delta@proc-a"]
    );
}

/// While the transport is down, the log is polled; the reconnect places
/// one lost marker and nothing twice.
#[tokio::test(start_paused = true)]
async fn a_disconnected_fabric_polls_the_log_and_reconnects_with_one_lost_marker() {
    let log = Arc::new(FakeLog::default());
    let (a, _a_out) = fabric(&log).await;
    let (mut a_rx, ..) = a.receiver();
    a.set_connected(false);
    settle().await;
    log.commit("remote-1", 4);
    tokio::time::sleep(POLL_INTERVAL * 2).await;
    settle().await;
    assert_eq!(drain(&mut a_rx), ["remote-1@log"]);
    log.commit("remote-2", 6);
    a.set_connected(true);
    tokio::time::sleep(POLL_INTERVAL * 3).await;
    settle().await;
    assert_eq!(drain(&mut a_rx), ["LOST(1)", "remote-2@log"]);
    tokio::time::sleep(POLL_INTERVAL * 4).await;
    settle().await;
    assert!(
        drain(&mut a_rx).is_empty(),
        "no duplicate after the reconnect"
    );
}

/// The bus writer committed a batch but has not published it yet when a
/// poll reads the row: the poll waits for the writer, so the event is
/// placed once, from memory, as local (intentd#4368 review).
#[tokio::test(start_paused = true)]
async fn a_batch_published_after_the_log_read_is_placed_once_as_local() {
    let warnings = crate::test_tracing::Warnings::default();
    let _capture = warnings.install();
    let log = Arc::new(FakeLog::default());
    let (a, _a_out) = fabric(&log).await;
    let (mut a_rx, ..) = a.receiver();
    a.set_connected(false);
    let ticket = a.commit_ticket();
    let e1 = log.commit("e1", 1);
    // Two polls: the first marks the head, the second would place e1. The
    // writer then stalls for seconds.
    tokio::time::sleep(POLL_INTERVAL * 8).await;
    settle().await;
    assert!(drain(&mut a_rx).is_empty(), "the poll waits for the writer");
    a.publish(durable("e1", e1));
    drop(ticket);
    settle().await;
    tokio::time::sleep(POLL_INTERVAL * 3).await;
    settle().await;
    assert_eq!(drain(&mut a_rx), ["e1"]);
    let stalls = warnings.containing("waits for this process's writers");
    assert_eq!(stalls.len(), 1, "one WARN per stall: {:?}", warnings.all());
    assert!(stalls[0].contains("tenant-a"), "{stalls:?}");
}

/// The same for a domain write, which hands its events off while it holds
/// the tenant's writer slot.
#[tokio::test(start_paused = true)]
async fn a_domain_write_handed_off_after_the_log_read_is_placed_once_as_local() {
    let log = Arc::new(FakeLog::default());
    let (a, _a_out) = fabric(&log).await;
    let (mut a_rx, ..) = a.receiver();
    a.set_connected(false);
    let slot = log.hold_writer_slot();
    let e1 = log.commit("e1", 1);
    tokio::time::sleep(POLL_INTERVAL * 3).await;
    settle().await;
    assert!(drain(&mut a_rx).is_empty(), "the poll waits for the slot");
    a.publish(durable("e1", e1));
    drop(slot);
    settle().await;
    tokio::time::sleep(POLL_INTERVAL * 3).await;
    settle().await;
    assert_eq!(drain(&mut a_rx), ["e1"]);
}

/// Only the publisher lost its connection: its last durable event never
/// reaches the connected receiver, and no later envelope names it, yet
/// the receiver's tail checks place it from the log (intentd#4368 review).
#[tokio::test(start_paused = true)]
async fn a_last_event_of_a_disconnected_publisher_reaches_a_connected_receiver() {
    let log = Arc::new(FakeLog::default());
    let (a, a_out) = fabric(&log).await;
    let (b, _b_out) = fabric(&log).await;
    let _ab = hub(a_out, b.clone(), "proc-a", |out| out.oseq >= 2);
    let (mut b_rx, ..) = b.receiver();
    a.publish(durable("a1", log.commit("a1", 1)));
    settle().await;
    assert_eq!(drain(&mut b_rx), ["a1@proc-a"]);
    a.publish(durable("a2", log.commit("a2", 2)));
    tokio::time::sleep(TAIL_CHECK_INTERVAL * 2).await;
    settle().await;
    assert_eq!(drain(&mut b_rx), ["a2@log"]);
}

/// A repair past its cap jumps over the other processes' rows, but this
/// process's own waiting event still reaches a subscriber of local events
/// only, which skips the loss marker (intentd#4368 review).
#[tokio::test]
async fn a_repair_past_its_cap_still_delivers_local_events_to_a_local_only_subscriber() {
    let log = Arc::new(FakeLog::default());
    let (tx, _out) = mpsc::channel(64);
    // Room for every log copy, so the ring itself never lags.
    let fabric = SequencedFabric::new(32_768, tx, true);
    fabric.start(log.clone(), "tenant-a".into()).await.unwrap();
    let dir = crate::test_support::test_tempdir("intentd-cap-");
    let store = intent_store::Store::open(&dir.path().join("bus.db"))
        .await
        .unwrap();
    let bus = crate::events::EventBus::with_fabric(store, Arc::new(fabric.clone()));
    let mut local = bus.subscribe(crate::events::SubscriptionFilter {
        local_origin_only: true,
        ..Default::default()
    });
    // Other processes' rows the transport never delivered, more than one
    // repair reads, then this process's event right after them.
    let rows = u64::try_from(REPAIR_CAP).unwrap() + 1;
    for seq in 1..=rows {
        log.commit(&format!("r{seq}"), seq);
    }
    let mine = log.commit("mine", rows + 1);
    fabric.publish(durable("mine", mine));
    let wait = intentd_test_support::test_timeout(Duration::from_secs(30));
    let delivery = tokio::time::timeout(wait, local.recv_delivery())
        .await
        .expect("delivery")
        .expect("open");
    let crate::events::Delivery::Batch(batch) = delivery else {
        panic!("expected the local event first");
    };
    assert_eq!(batch[0].id, "mine");
}

/// A local write that commits just as a capped repair reads the head it
/// jumps to, and publishes only later: the jump waits for it, so a
/// subscriber of local events only still gets it (intentd#4368 review).
#[tokio::test]
async fn a_local_write_committed_at_the_cap_head_read_is_not_jumped_over() {
    let log = Arc::new(FakeLog::default());
    let (tx, _out) = mpsc::channel(64);
    // Room for every log copy, so the ring itself never lags.
    let fabric = SequencedFabric::new(32_768, tx, true);
    fabric.start(log.clone(), "tenant-a".into()).await.unwrap();
    let dir = crate::test_support::test_tempdir("intentd-cap-head-");
    let store = intent_store::Store::open(&dir.path().join("bus.db"))
        .await
        .unwrap();
    let bus = crate::events::EventBus::with_fabric(store, Arc::new(fabric.clone()));
    let mut local = bus.subscribe(crate::events::SubscriptionFilter {
        local_origin_only: true,
        ..Default::default()
    });
    let rows = u64::try_from(REPAIR_CAP).unwrap() + 1;
    for seq in 1..=rows {
        log.commit(&format!("r{seq}"), seq);
    }
    let remote = log.commit("remote", rows + 1);
    // The bus writer starts a batch and commits it right as the repair
    // reads the head to jump to; it publishes only after that.
    let (committed_tx, committed) = tokio::sync::oneshot::channel();
    let writer = fabric.clone();
    log.on_next_head(move |log| {
        let ticket = writer.commit_ticket();
        let mine = log.commit("mine", rows + 2);
        let _ = committed_tx.send((ticket, mine));
    });
    fabric.receive(
        &Arc::from("proc-b"),
        1,
        RemoteBody::Event(Box::new(event("remote")), Some(remote)),
    );
    let wait = intentd_test_support::test_timeout(Duration::from_secs(30));
    let (ticket, mine) = tokio::time::timeout(wait, committed)
        .await
        .expect("the capped repair reads the head")
        .unwrap();
    settle().await;
    fabric.publish(durable("mine", mine));
    drop(ticket);
    let delivery = tokio::time::timeout(wait, local.recv_delivery())
        .await
        .expect("delivery")
        .expect("open");
    let crate::events::Delivery::Batch(batch) = delivery else {
        panic!("expected the local event first");
    };
    assert_eq!(batch[0].id, "mine");
}

/// A fence requested while a local durable event waits for a missing
/// remote one completes only after it.
#[tokio::test(start_paused = true)]
async fn a_fence_waits_behind_a_local_event_that_waits_for_the_log() {
    let log = Arc::new(FakeLog::default());
    let (a, _a_out) = fabric(&log).await;
    let (_rx, _cursor, fence, mut controls) = a.receiver();
    log.commit("remote", 2);
    let mine = log.commit("mine", 3);
    a.publish(durable("mine", mine));
    let _receipt = fence.request().expect("fence queued");
    assert!(controls.try_recv().is_err(), "the fence waits behind mine");
    tokio::time::sleep(GAP_GRACE).await;
    settle().await;
    assert_eq!(controls.try_recv().expect("fence").boundary, 2);
}

/// Local-only lanes stay on this process; a full outbound queue drops the
/// envelope but spends its number, so receivers see the gap.
#[tokio::test(start_paused = true)]
async fn local_only_lanes_stay_local_and_overflow_spends_the_oseq() {
    let log = Arc::new(FakeLog::default());
    let (tx, mut out) = mpsc::channel(1);
    let a = SequencedFabric::new(64, tx, true);
    a.start(log.clone(), "tenant-a".into()).await.unwrap();
    a.publish(Arc::new(BroadcastEvent::HistoryChanged("agent-1".into())));
    a.publish(transient("first"));
    a.publish(transient("overflow"));
    assert_eq!(a.dropped_outbound(), 1);
    let first = out.try_recv().unwrap();
    assert_eq!((first.oseq, first.envelope.id.as_str()), (1, "first"));
    assert!(out.try_recv().is_err());
    a.publish(transient("third"));
    assert_eq!(out.try_recv().unwrap().oseq, 3);
}

/// The driver stops with the last fabric clone.
#[tokio::test(start_paused = true)]
async fn the_driver_stops_with_the_fabric() {
    let log = Arc::new(FakeLog::default());
    let (a, _out) = fabric(&log).await;
    let weak = Arc::downgrade(&a.core);
    drop(a);
    settle().await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(weak.upgrade().is_none());
}

/// Only buses backed by a cross-process fabric report `is_networked() == true`.
#[tokio::test]
async fn event_bus_is_networked_reflects_its_fabric() {
    let dir = crate::test_support::test_tempdir("bus-is-networked");
    let store = intent_store::Store::open(&dir.path().join("bus.db"))
        .await
        .unwrap();
    let local_bus = crate::EventBus::new(store.clone());
    assert!(!local_bus.is_networked());
    local_bus.shutdown().await.unwrap();

    let (tx, _out) = mpsc::channel(8);
    let seq = SequencedFabric::new(64, tx, true);
    let networked_bus = crate::EventBus::with_fabric(store, Arc::new(seq));
    assert!(networked_bus.is_networked());
    networked_bus.shutdown().await.unwrap();
}

/// An idle `SequencedFabric` backs off `max_event_seq` reads instead of
/// polling every 5 s, yet still recovers a lost remote tail within the
/// bounded 65 s window (`TAIL_CHECK_MAX_INTERVAL + TAIL_CHECK_INTERVAL`).
#[tokio::test(start_paused = true)]
async fn idle_fabric_backs_off_max_event_seq_reads_and_recovers_lost_tail() {
    let log = Arc::new(FakeLog::default());
    let (a, _a_out) = fabric(&log).await;
    let (mut a_rx, ..) = a.receiver();
    let initial_reads = log.head_reads();
    assert_eq!(initial_reads, 1, "start() reads the initial head once");

    // 75 s completely idle: fixed 5 s polling would do 15 reads; backed-off
    // checks run at 5 s, 15 s, 35 s, 75 s (4 reads total) and enter the 60 s cap.
    tokio::time::sleep(Duration::from_secs(75)).await;
    settle().await;
    let idle_reads = log.head_reads() - initial_reads;
    assert_eq!(
        idle_reads, 4,
        "idle fabric must back off max_event_seq reads (5s, 15s, 35s, 75s = 4 reads; got {idle_reads})"
    );

    // Commit a remote event right after the 75 s check (full 60 s + 5 s worst case).
    log.commit("lost-tail", 1);
    tokio::time::sleep(TAIL_CHECK_MAX_INTERVAL + TAIL_CHECK_INTERVAL).await;
    settle().await;
    assert_eq!(
        drain(&mut a_rx),
        ["lost-tail@log"],
        "lost tail on a fully backed-off idle fabric is placed within the 65 s bound"
    );
}

/// Publishing or receiving an event while the driver is sleeping on a 60 s
/// idle tail check wakes the driver and pulls the next `max_event_seq` read
/// in to `TAIL_CHECK_INTERVAL` (5 s).
#[tokio::test(start_paused = true)]
async fn activity_on_backed_off_fabric_wakes_driver_and_pulls_tail_check_in() {
    let log = Arc::new(FakeLog::default());
    let (a, _a_out) = fabric(&log).await;

    // Reach the 60 s steady-state backoff (checks at 5 s, 15 s, 35 s, 75 s).
    tokio::time::sleep(Duration::from_secs(75)).await;
    settle().await;
    let reads_before = log.head_reads();

    // Sleep 2 s into the 60 s window, then publish a local public event.
    tokio::time::sleep(Duration::from_secs(2)).await;
    a.publish(transient("wake-me"));
    settle().await;

    // Driver must wake and run a tail check at +5 s instead of waiting 58 s.
    tokio::time::sleep(TAIL_CHECK_INTERVAL).await;
    settle().await;
    assert_eq!(
        log.head_reads(),
        reads_before + 1,
        "local publish wakes backed-off driver to run tail check after TAIL_CHECK_INTERVAL"
    );
}
