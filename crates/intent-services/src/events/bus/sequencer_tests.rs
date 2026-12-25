//! The sequencer as a pure state machine: a paused clock, a fake log and a
//! ring that records what was placed.
use std::cell::RefCell;
use std::sync::Arc;
use std::time::Duration;

use intent_core::Event;
use intent_store::{EventLink, EventSeq};
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::*;
use crate::events::monitor_delivery::{BroadcastEvent, EnvelopeOrigin};

#[derive(Default)]
struct TestRing {
    placed: RefCell<Vec<Arc<BroadcastEvent>>>,
}

impl Ring for TestRing {
    fn place(&self, envelope: Arc<BroadcastEvent>) {
        self.placed.borrow_mut().push(envelope);
    }

    fn tail(&self) -> u128 {
        self.placed.borrow().len() as u128
    }
}

impl TestRing {
    /// What was placed, as `id@origin` (`LOST(n)` for a marker).
    fn seen(&self) -> Vec<String> {
        self.placed
            .borrow()
            .iter()
            .map(|envelope| match envelope.as_ref() {
                BroadcastEvent::Public(event, _, EnvelopeOrigin::Local) => event.id.clone(),
                BroadcastEvent::Public(event, _, EnvelopeOrigin::Remote(origin)) => {
                    format!("{}@{origin}", event.id)
                }
                BroadcastEvent::Lost(n) => format!("LOST({n})"),
                BroadcastEvent::HistoryChanged(agent) => format!("history({agent})"),
                BroadcastEvent::Monitor(_) => "monitor".into(),
            })
            .collect()
    }
}

/// The log: every committed event, in seq order.
#[derive(Default)]
struct FakeLog {
    rows: Vec<(Event, EventSeq)>,
    reads: usize,
}

impl FakeLog {
    fn commit(&mut self, id: &str, seq: EventSeq) {
        self.rows.push((event(id), seq));
    }

    fn events_after(&mut self, after: EventSeq, limit: i64) -> Vec<(Event, EventSeq)> {
        self.reads += 1;
        self.rows
            .iter()
            .filter(|(_, seq)| *seq > after)
            .take(usize::try_from(limit).unwrap())
            .cloned()
            .collect()
    }

    fn head(&self) -> EventSeq {
        self.rows.last().map_or(0, |(_, seq)| *seq)
    }
}

fn event(id: &str) -> Event {
    Event {
        id: id.into(),
        workspace_id: intent_core::WorkspaceId::from("ws-a"),
        timestamp: "now".into(),
        event_type: "note:updated".into(),
        actor: intent_core::EventActor::default(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: serde_json::json!({}),
    }
}

fn link(seq: EventSeq, prev: EventSeq) -> EventLink {
    EventLink {
        seq,
        prev: Some(prev),
    }
}

fn local_durable(id: &str, seq: EventSeq, prev: EventSeq) -> Arc<BroadcastEvent> {
    Arc::new(BroadcastEvent::Public(
        Arc::new(event(id)),
        Some(link(seq, prev)),
        EnvelopeOrigin::Local,
    ))
}

fn local_transient(id: &str) -> Arc<BroadcastEvent> {
    Arc::new(BroadcastEvent::Public(
        Arc::new(event(id)),
        None,
        EnvelopeOrigin::Local,
    ))
}

fn durable(id: &str, seq: EventSeq, prev: EventSeq) -> RemoteBody {
    RemoteBody::Event(Box::new(event(id)), Some(link(seq, prev)))
}

fn transient(id: &str) -> RemoteBody {
    RemoteBody::Event(Box::new(event(id)), None)
}

fn origin(name: &str) -> Arc<str> {
    name.into()
}

/// Run every log read due now against `log`, as the fabric's driver does.
fn run_due(seq: &mut Sequencer, log: &mut FakeLog, ring: &TestRing) {
    while let Some(work) = seq.due(Instant::now()) {
        match work {
            Work::Repair { after, upto } => repair(seq, log, ring, after, upto),
            Work::Poll { repair: range } => {
                let head = log.head();
                if let Some((after, upto)) = range {
                    repair(seq, log, ring, after, upto);
                }
                seq.polled(head, Instant::now());
            }
        }
    }
}

fn repair(
    seq: &mut Sequencer,
    log: &mut FakeLog,
    ring: &TestRing,
    after: EventSeq,
    upto: EventSeq,
) {
    let mut after = after;
    loop {
        let page = log.events_after(after, REPAIR_PAGE);
        let exhausted = page.len() < usize::try_from(REPAIR_PAGE).unwrap();
        match seq.apply_log(page, upto, exhausted, ring, Instant::now()) {
            LogProgress::Done => return,
            LogProgress::More(next) => after = next,
        }
    }
}

fn started(cursor: EventSeq, ring: &TestRing) -> Sequencer {
    let mut seq = Sequencer::new(true, Instant::now());
    seq.init(cursor, ring, Instant::now());
    seq
}

/// Design case 1: out-of-order durable events from two origins are placed
/// in seq order.
#[tokio::test(start_paused = true)]
async fn out_of_order_durable_events_from_two_origins_are_placed_in_seq_order() {
    let ring = TestRing::default();
    let mut seq = started(10, &ring);
    let now = Instant::now();
    seq.remote(&origin("b"), 1, durable("b14", 14, 12), &ring, now);
    seq.remote(&origin("b"), 2, durable("b16", 16, 14), &ring, now);
    assert!(ring.seen().is_empty(), "b14 waits for 12");
    seq.remote(&origin("a"), 1, durable("a12", 12, 10), &ring, now);
    assert_eq!(ring.seen(), ["a12@a", "b14@b", "b16@b"]);
    assert_eq!(seq.cursor(), Some(16));
    assert_eq!(seq.due(Instant::now()), None, "no gap is left");
}

/// Design case 2: a missing `prev` is read from the log after
/// [`GAP_GRACE`], not before; the waiting envelope keeps its payload.
#[tokio::test(start_paused = true)]
async fn missing_prev_is_repaired_from_the_log_after_the_grace_time() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(10, &ring);
    log.commit("a12", 12);
    log.commit("b14", 14);
    seq.remote(
        &origin("b"),
        1,
        durable("b14", 14, 12),
        &ring,
        Instant::now(),
    );
    assert_eq!(seq.due(Instant::now()), None);
    assert_eq!(seq.next_wake(), Some(Instant::now() + GAP_GRACE));
    tokio::time::advance(GAP_GRACE.checked_sub(Duration::from_millis(1)).unwrap()).await;
    assert_eq!(seq.due(Instant::now()), None, "the grace time is not over");
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        seq.due(Instant::now()),
        Some(Work::Repair {
            after: 10,
            upto: 12
        })
    );
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(ring.seen(), ["a12@log", "b14@b"]);
    assert_eq!(log.reads, 1);
    assert_eq!(seq.cursor(), Some(14));
}

/// Design case 3: an event both repaired from the log and delivered by the
/// transport is placed once.
#[tokio::test(start_paused = true)]
async fn an_event_from_the_log_and_the_transport_is_placed_once() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(10, &ring);
    log.commit("a12", 12);
    seq.remote(
        &origin("b"),
        1,
        durable("b14", 14, 12),
        &ring,
        Instant::now(),
    );
    tokio::time::advance(GAP_GRACE).await;
    run_due(&mut seq, &mut log, &ring);
    // The transport's copy of 12 arrives late, then 14 again.
    seq.remote(
        &origin("a"),
        1,
        durable("a12", 12, 10),
        &ring,
        Instant::now(),
    );
    seq.remote(
        &origin("b"),
        1,
        durable("b14", 14, 12),
        &ring,
        Instant::now(),
    );
    // A local durable already placed from the log is dropped too.
    seq.local(local_durable("a12", 12, 10), &ring, Instant::now());
    assert_eq!(ring.seen(), ["a12@log", "b14@b"]);
    assert_eq!(seq.waiting(), 0);
}

/// Design case 4: a transient event waits behind a durable event of its own
/// origin; another origin's transient event does not.
#[tokio::test(start_paused = true)]
async fn a_transient_event_stays_behind_its_origins_waiting_durable_event() {
    let ring = TestRing::default();
    let mut seq = started(10, &ring);
    let now = Instant::now();
    seq.remote(&origin("b"), 1, durable("b14", 14, 12), &ring, now);
    seq.remote(&origin("b"), 2, transient("b-delta"), &ring, now);
    seq.remote(&origin("c"), 1, transient("c-delta"), &ring, now);
    assert_eq!(ring.seen(), ["c-delta@c"]);
    seq.remote(&origin("a"), 1, durable("a12", 12, 10), &ring, now);
    assert_eq!(ring.seen(), ["c-delta@c", "a12@a", "b14@b", "b-delta@b"]);
}

/// Design case 5: a gap in an origin's `oseq` places one
/// [`BroadcastEvent::Lost`] marker at the gap; a marker right after it
/// merges.
#[tokio::test(start_paused = true)]
async fn an_oseq_gap_places_one_lost_marker() {
    let ring = TestRing::default();
    let mut seq = started(10, &ring);
    let now = Instant::now();
    seq.remote(&origin("b"), 1, transient("t1"), &ring, now);
    seq.remote(&origin("b"), 4, transient("t4"), &ring, now);
    // A stale or repeated number is dropped.
    seq.remote(&origin("b"), 3, transient("t3"), &ring, now);
    seq.remote(&origin("b"), 4, transient("t4"), &ring, now);
    assert_eq!(ring.seen(), ["t1@b", "LOST(2)", "t4@b"]);
    // An undecodable message counts as lost; a gap right after is a
    // second marker (markers never merge).
    seq.remote(&origin("b"), 5, RemoteBody::Undecodable, &ring, now);
    seq.remote(&origin("b"), 7, transient("t7"), &ring, now);
    assert_eq!(
        ring.seen(),
        ["t1@b", "LOST(2)", "t4@b", "LOST(1)", "LOST(1)", "t7@b"]
    );
}

/// Design case 6: a fence requested while local envelopes wait completes
/// only after them, at the ring tail they reach.
#[tokio::test(start_paused = true)]
async fn a_fence_while_local_envelopes_wait_completes_only_after_them() {
    let ring = TestRing::default();
    let mut seq = started(10, &ring);
    let (tx, mut controls) = mpsc::channel(4);
    // Nothing waits: the fence captures the tail at once.
    let _first = seq.fence(&tx, &ring).unwrap();
    assert_eq!(controls.try_recv().unwrap().boundary, 0);

    assert!(seq
        .local(local_durable("l14", 14, 12), &ring, Instant::now())
        .is_some());
    seq.local(local_transient("l-delta"), &ring, Instant::now());
    let mut receipt = seq.fence(&tx, &ring).unwrap();
    assert!(ring.seen().is_empty(), "l14 waits for 12");
    assert!(controls.try_recv().is_err(), "the fence waits behind them");
    seq.remote(
        &origin("a"),
        1,
        durable("a12", 12, 10),
        &ring,
        Instant::now(),
    );
    assert_eq!(ring.seen(), ["a12@a", "l14", "l-delta"]);
    let request = controls.try_recv().expect("fence placed");
    assert_eq!(request.boundary, 3, "after every local envelope before it");
    assert!(
        receipt.try_recv().is_err(),
        "the consumer acks, not the sequencer"
    );
}

/// Design case 7: local-only lanes and remote envelopes never reach the
/// outbound queue; public local envelopes are numbered in publish order.
#[tokio::test(start_paused = true)]
async fn local_only_lanes_never_reach_the_outbound_queue() {
    let ring = TestRing::default();
    let mut seq = started(10, &ring);
    let now = Instant::now();
    let history = Arc::new(BroadcastEvent::HistoryChanged("agent-1".into()));
    assert!(seq.local(history, &ring, now).is_none());
    assert!(seq
        .local(Arc::new(BroadcastEvent::Lost(1)), &ring, now)
        .is_none());
    let relayed = Arc::new(BroadcastEvent::Public(
        Arc::new(event("relayed")),
        None,
        EnvelopeOrigin::Remote(origin("b")),
    ));
    assert!(seq.local(relayed, &ring, now).is_none());
    let first = seq.local(local_transient("t1"), &ring, now).unwrap();
    let second = seq.local(local_durable("d11", 11, 10), &ring, now).unwrap();
    assert_eq!((first.oseq, second.oseq), (1, 2));
    assert_eq!(
        ring.seen(),
        ["history(agent-1)", "LOST(1)", "relayed@b", "t1", "d11"]
    );
}

/// Durable envelopes received before the cursor is set wait; those at or
/// below the start cursor are dropped.
#[tokio::test(start_paused = true)]
async fn envelopes_buffered_before_start_are_dropped_up_to_the_start_cursor() {
    let ring = TestRing::default();
    let mut seq = Sequencer::new(true, Instant::now());
    let now = Instant::now();
    seq.remote(&origin("b"), 1, durable("b9", 9, 7), &ring, now);
    seq.remote(&origin("b"), 2, durable("b12", 12, 9), &ring, now);
    assert!(ring.seen().is_empty());
    assert_eq!(seq.due(now), None, "no repair before the cursor is set");
    seq.init(9, &ring, now);
    assert_eq!(ring.seen(), ["b12@b"]);
}

/// An oversize durable envelope arrives as a reference: it is read from the
/// log at once (no grace time) and keeps its true origin.
#[tokio::test(start_paused = true)]
async fn a_reference_is_read_from_the_log_at_once() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(10, &ring);
    log.commit("big", 11);
    seq.remote(
        &origin("b"),
        1,
        RemoteBody::Reference(link(11, 10)),
        &ring,
        Instant::now(),
    );
    seq.remote(&origin("b"), 2, transient("after"), &ring, Instant::now());
    assert_eq!(
        seq.due(Instant::now()),
        Some(Work::Repair {
            after: 10,
            upto: 11
        })
    );
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(ring.seen(), ["big@b", "after@b"]);
}

/// Too many waiting envelopes repair at once.
#[tokio::test(start_paused = true)]
async fn the_waiting_cap_repairs_at_once() {
    let ring = TestRing::default();
    let mut seq = started(10, &ring);
    let now = Instant::now();
    seq.remote(&origin("b"), 1, durable("b14", 14, 12), &ring, now);
    for oseq in 2..=u64::try_from(WAITING_CAP).unwrap() {
        seq.remote(&origin("b"), oseq, transient("t"), &ring, now);
    }
    assert_eq!(
        seq.due(now),
        None,
        "at the cap, the grace time still applies"
    );
    seq.remote(&origin("b"), 5000, transient("t"), &ring, now);
    assert!(matches!(seq.due(now), Some(Work::Repair { .. })));
}

/// A repair past its cap places a lost marker and jumps to the log head.
#[tokio::test(start_paused = true)]
async fn a_jump_places_one_lost_marker_and_moves_the_cursor() {
    let ring = TestRing::default();
    let mut seq = started(10, &ring);
    let now = Instant::now();
    seq.remote(&origin("b"), 1, durable("b90", 90, 80), &ring, now);
    seq.remote(&origin("b"), 2, durable("b99", 99, 95), &ring, now);
    seq.jump(95, &ring, now);
    assert_eq!(ring.seen(), ["LOST(1)", "b99@b"], "b90 is below the head");
    assert_eq!(seq.cursor(), Some(99));
}

/// A repair past its cap skips the remote rows, but never this process's
/// own waiting events: they are placed from memory after the marker, and a
/// fence behind them completes after them (intentd#4368 review). A
/// subscriber of local events only (which skips the marker) still gets
/// every local event.
#[tokio::test(start_paused = true)]
async fn a_jump_keeps_this_processs_waiting_events() {
    let ring = TestRing::default();
    let mut seq = started(0, &ring);
    let now = Instant::now();
    let (tx, mut controls) = mpsc::channel(4);
    seq.local(local_durable("mine", 10_002, 10_001), &ring, now);
    seq.local(local_transient("mine-delta"), &ring, now);
    let _receipt = seq.fence(&tx, &ring).unwrap();
    assert!(controls.try_recv().is_err(), "the fence waits behind mine");
    seq.remote(&origin("b"), 1, durable("b90", 90, 80), &ring, now);
    seq.jump(10_002, &ring, now);
    assert_eq!(ring.seen(), ["LOST(1)", "mine", "mine-delta"]);
    assert_eq!(controls.try_recv().unwrap().boundary, 3, "after mine");
    assert_eq!(seq.cursor(), Some(10_002));
    assert_eq!(seq.waiting(), 0, "b90 is below the head");
}

/// While disconnected, the log is polled; a poll places only what the
/// previous poll saw, so a local event is never placed from the log ahead
/// of its publisher.
#[tokio::test(start_paused = true)]
async fn a_disconnected_sequencer_polls_the_log_one_round_behind() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = Sequencer::new(false, Instant::now());
    seq.init(10, &ring, Instant::now());
    log.commit("r11", 11);
    run_due(&mut seq, &mut log, &ring);
    assert!(ring.seen().is_empty(), "the first poll only marks the head");
    // A local event commits; its publisher places it before the next poll.
    log.commit("l12", 12);
    tokio::time::advance(POLL_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(ring.seen(), ["r11@log"]);
    seq.local(local_durable("l12", 12, 11), &ring, Instant::now());
    tokio::time::advance(POLL_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(ring.seen(), ["r11@log", "l12"]);
}

/// A reconnect places one lost marker and polls twice more at the fast
/// interval, then falls back to tail checks.
#[tokio::test(start_paused = true)]
async fn a_reconnect_places_one_lost_marker_and_catches_up() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(10, &ring);
    assert_eq!(
        seq.next_wake(),
        Some(Instant::now() + TAIL_CHECK_INTERVAL),
        "a connected sequencer checks the tail"
    );
    seq.set_connected(false, &ring, Instant::now());
    run_due(&mut seq, &mut log, &ring);
    log.commit("r11", 11);
    seq.set_connected(true, &ring, Instant::now());
    seq.set_connected(true, &ring, Instant::now());
    run_due(&mut seq, &mut log, &ring);
    tokio::time::advance(POLL_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(ring.seen(), ["LOST(1)", "r11@log"]);
    tokio::time::advance(POLL_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(
        seq.next_wake(),
        Some(Instant::now() + TAIL_CHECK_INTERVAL),
        "back to tail checks"
    );
}

/// A publisher that lost its connection (or crashed) right after its last
/// event: no envelope ever names it, yet a connected receiver places it
/// from the log within two tail checks.
#[tokio::test(start_paused = true)]
async fn a_connected_sequencer_places_a_last_event_whose_envelope_never_came() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(10, &ring);
    log.commit("r11", 11);
    tokio::time::advance(TAIL_CHECK_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    assert!(
        ring.seen().is_empty(),
        "the first check only marks the head"
    );
    tokio::time::advance(TAIL_CHECK_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(ring.seen(), ["r11@log"]);
}

/// An envelope that arrives within one tail-check interval of its commit
/// is placed from memory, not as a log copy.
#[tokio::test(start_paused = true)]
async fn a_tail_check_leaves_an_envelope_on_its_way_one_interval() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(10, &ring);
    log.commit("r11", 11);
    tokio::time::advance(TAIL_CHECK_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    seq.remote(
        &origin("b"),
        1,
        durable("r11", 11, 10),
        &ring,
        Instant::now(),
    );
    tokio::time::advance(TAIL_CHECK_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(ring.seen(), ["r11@b"]);
}

/// The transport dropped messages: one lost marker, and the dropped last
/// event is placed within two fast polls although no envelope names it.
#[tokio::test(start_paused = true)]
async fn a_lag_places_one_lost_marker_and_polls_fast() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(10, &ring);
    log.commit("r11", 11);
    seq.remote(&origin("b"), 1, transient("t1"), &ring, Instant::now());
    seq.set_lagged(&ring, Instant::now());
    run_due(&mut seq, &mut log, &ring);
    tokio::time::advance(POLL_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    seq.remote(&origin("b"), 5, transient("t5"), &ring, Instant::now());
    assert_eq!(
        ring.seen(),
        ["t1@b", "LOST(1)", "r11@log", "t5@b"],
        "the marker covers b's missed envelopes"
    );
}

/// Two losses are two markers: a receiver registered between them must see
/// the second.
#[tokio::test(start_paused = true)]
async fn lost_markers_are_never_merged() {
    let ring = TestRing::default();
    let mut seq = started(10, &ring);
    let now = Instant::now();
    seq.remote(&origin("b"), 1, transient("t1"), &ring, now);
    seq.remote(&origin("b"), 3, RemoteBody::Undecodable, &ring, now);
    assert_eq!(ring.seen(), ["t1@b", "LOST(1)", "LOST(1)"]);
}

/// A reference whose row retention removed before the repair read it: its
/// payload is gone, so it is lost, not silently dropped; a held envelope
/// whose row is gone is placed from memory.
#[tokio::test(start_paused = true)]
async fn a_held_entry_whose_row_is_gone_is_placed_or_lost() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(10, &ring);
    log.commit("r14", 14);
    let now = Instant::now();
    seq.remote(
        &origin("b"),
        1,
        RemoteBody::Reference(link(12, 11)),
        &ring,
        now,
    );
    seq.remote(&origin("c"), 1, durable("c13", 13, 12), &ring, now);
    seq.remote(&origin("c"), 2, durable("c15", 15, 14), &ring, now);
    run_due(&mut seq, &mut log, &ring);
    tokio::time::advance(GAP_GRACE).await;
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(ring.seen(), ["LOST(1)", "c13@c", "r14@log", "c15@c"]);
    assert_eq!(seq.cursor(), Some(15));
}

/// A long repair reads in pages and fills every hole in seq order, using
/// the in-memory copy of each event a waiting envelope holds.
#[tokio::test(start_paused = true)]
async fn a_repair_reads_pages_and_prefers_held_payloads() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(0, &ring);
    let page = u64::try_from(REPAIR_PAGE).unwrap();
    for s in 1..=page * 2 {
        log.commit(&format!("e{s}"), s * 2);
    }
    let last = page * 4;
    seq.remote(
        &origin("b"),
        1,
        durable("held", page * 2, page * 2 - 2),
        &ring,
        Instant::now(),
    );
    seq.remote(
        &origin("b"),
        2,
        durable("tail", last + 1, last),
        &ring,
        Instant::now(),
    );
    tokio::time::advance(GAP_GRACE).await;
    run_due(&mut seq, &mut log, &ring);
    let seen = ring.seen();
    assert_eq!(seen.len(), usize::try_from(page * 2).unwrap() + 1);
    assert_eq!(seen[usize::try_from(page).unwrap() - 1], "held@b");
    assert_eq!(seen.last().unwrap(), "tail@b");
    assert_eq!(
        log.reads, 2,
        "two full pages, the second ending at the target"
    );
}

/// An idle connected sequencer backs off its tail-check interval instead of
/// polling `max_event_seq` every 5 s, and resets immediately on local or
/// remote activity, reconnect, or lag.
#[tokio::test(start_paused = true)]
async fn idle_tail_checks_back_off_to_cap_and_reset_on_activity() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(10, &ring);

    // Connected idle progression: 5 s -> 10 s -> 20 s -> 40 s -> 60 s -> 60 s.
    let expected = [
        TAIL_CHECK_INTERVAL,
        Duration::from_secs(10),
        Duration::from_secs(20),
        Duration::from_secs(40),
        TAIL_CHECK_MAX_INTERVAL,
        TAIL_CHECK_MAX_INTERVAL,
    ];
    for delay in expected {
        assert_eq!(
            seq.next_wake(),
            Some(Instant::now() + delay),
            "expected idle tail check after {delay:?}"
        );
        tokio::time::advance(delay).await;
        run_due(&mut seq, &mut log, &ring);
    }

    // Backed off at 60 s: a local public event pulls the next wake in to 5 s.
    assert_eq!(
        seq.next_wake(),
        Some(Instant::now() + TAIL_CHECK_MAX_INTERVAL)
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    seq.local(local_transient("l-ping"), &ring, Instant::now());
    assert_eq!(
        seq.next_wake(),
        Some(Instant::now() + TAIL_CHECK_INTERVAL),
        "local activity pulls in a backed-off tail check"
    );

    // Back off again and confirm remote activity also pulls in the wake.
    for delay in [
        TAIL_CHECK_INTERVAL,
        TAIL_CHECK_INTERVAL,
        Duration::from_secs(10),
        Duration::from_secs(20),
        Duration::from_secs(40),
        TAIL_CHECK_MAX_INTERVAL,
    ] {
        tokio::time::advance(delay).await;
        run_due(&mut seq, &mut log, &ring);
    }
    assert_eq!(
        seq.next_wake(),
        Some(Instant::now() + TAIL_CHECK_MAX_INTERVAL)
    );
    seq.remote(&origin("b"), 1, transient("r-ping"), &ring, Instant::now());
    assert_eq!(
        seq.next_wake(),
        Some(Instant::now() + TAIL_CHECK_INTERVAL),
        "remote activity pulls in a backed-off tail check"
    );

    // Back off again and confirm lag resets to fast polls then base interval.
    for delay in [
        TAIL_CHECK_INTERVAL,
        TAIL_CHECK_INTERVAL,
        Duration::from_secs(10),
        Duration::from_secs(20),
        Duration::from_secs(40),
        TAIL_CHECK_MAX_INTERVAL,
    ] {
        tokio::time::advance(delay).await;
        run_due(&mut seq, &mut log, &ring);
    }
    assert_eq!(
        seq.next_wake(),
        Some(Instant::now() + TAIL_CHECK_MAX_INTERVAL)
    );
    seq.set_lagged(&ring, Instant::now());
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(seq.next_wake(), Some(Instant::now() + POLL_INTERVAL));
    tokio::time::advance(POLL_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(seq.next_wake(), Some(Instant::now() + POLL_INTERVAL));
    tokio::time::advance(POLL_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(
        seq.next_wake(),
        Some(Instant::now() + TAIL_CHECK_INTERVAL),
        "after lag fast polls, tail check resumes at base interval"
    );
}

/// Worst-case lost-tail detection on a fully backed-off idle tenant stays
/// bounded by `TAIL_CHECK_MAX_INTERVAL + TAIL_CHECK_INTERVAL` (65 s).
#[tokio::test(start_paused = true)]
async fn lost_tail_on_backed_off_idle_tenant_is_detected_within_bound() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(10, &ring);

    // Reach maximum idle backoff (60 s).
    for delay in [
        TAIL_CHECK_INTERVAL,
        Duration::from_secs(10),
        Duration::from_secs(20),
        Duration::from_secs(40),
        TAIL_CHECK_MAX_INTERVAL,
    ] {
        tokio::time::advance(delay).await;
        run_due(&mut seq, &mut log, &ring);
    }
    assert_eq!(
        seq.next_wake(),
        Some(Instant::now() + TAIL_CHECK_MAX_INTERVAL)
    );

    // Commit a lost tail right after an idle check (worst-case timing).
    let committed_at = Instant::now();
    log.commit("r11", 11);

    // First check at +60 s observes head=11 > cursor=10, marks it, and drops
    // the next check back to TAIL_CHECK_INTERVAL (5 s) rather than waiting
    // another 60 s.
    tokio::time::advance(TAIL_CHECK_MAX_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    assert!(ring.seen().is_empty(), "first check only marks the head");
    assert_eq!(
        seq.next_wake(),
        Some(Instant::now() + TAIL_CHECK_INTERVAL),
        "observing a higher head resets next check to base interval"
    );

    tokio::time::advance(TAIL_CHECK_INTERVAL).await;
    run_due(&mut seq, &mut log, &ring);
    assert_eq!(ring.seen(), ["r11@log"]);
    assert_eq!(
        Instant::now().duration_since(committed_at),
        TAIL_CHECK_MAX_INTERVAL + TAIL_CHECK_INTERVAL,
        "lost tail is placed at exactly TAIL_CHECK_MAX_INTERVAL + TAIL_CHECK_INTERVAL on the paused clock"
    );
}

/// Duplicate remote envelopes and non-public local lanes do not reset idle
/// backoff, and steady busy traffic never pushes the next tail check forward
/// (preventing starvation of lost-tail detection).
#[tokio::test(start_paused = true)]
async fn duplicate_remote_non_public_and_busy_traffic_preserve_tail_check_invariants() {
    let ring = TestRing::default();
    let mut log = FakeLog::default();
    let mut seq = started(10, &ring);

    // Seed remote origin "b" at oseq 1, then back off to 60 s.
    seq.remote(&origin("b"), 1, transient("r1"), &ring, Instant::now());
    for delay in [
        TAIL_CHECK_INTERVAL,
        TAIL_CHECK_INTERVAL,
        Duration::from_secs(10),
        Duration::from_secs(20),
        Duration::from_secs(40),
        TAIL_CHECK_MAX_INTERVAL,
    ] {
        tokio::time::advance(delay).await;
        run_due(&mut seq, &mut log, &ring);
    }
    let backed_off_wake = seq.next_wake().expect("backed-off wake");
    assert_eq!(backed_off_wake, Instant::now() + TAIL_CHECK_MAX_INTERVAL);

    // Duplicate remote oseq and non-public local envelopes must not pull in wake.
    seq.remote(&origin("b"), 1, transient("dup"), &ring, Instant::now());
    seq.local(
        Arc::new(BroadcastEvent::HistoryChanged("agent-1".into())),
        &ring,
        Instant::now(),
    );
    seq.local(Arc::new(BroadcastEvent::Lost(1)), &ring, Instant::now());
    assert_eq!(
        seq.next_wake(),
        Some(backed_off_wake),
        "duplicate remote oseq and non-public local lanes must not reset idle backoff"
    );

    // Steady 1 s local traffic must pull wake in once, then never push it past
    // the 5 s deadline so tail checks are never starved.
    seq.local(local_transient("busy-0"), &ring, Instant::now());
    let first_due = Instant::now() + TAIL_CHECK_INTERVAL;
    assert_eq!(seq.next_wake(), Some(first_due));
    for i in 1..=4 {
        tokio::time::advance(Duration::from_secs(1)).await;
        seq.local(local_transient(&format!("busy-{i}")), &ring, Instant::now());
        assert_eq!(
            seq.next_wake(),
            Some(first_due),
            "continuous traffic must not push the pending tail check forward"
        );
    }
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(
        matches!(seq.due(Instant::now()), Some(Work::Poll { .. })),
        "tail check fires on schedule despite continuous 1 s traffic"
    );
}
