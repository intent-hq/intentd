//! Integration tests for the [`EventBus`] over a temp `SQLite` store: publish
//! appends-to-store-and-broadcasts, type-glob matching, `excludeSelf`, and
//! `batchWindow` coalescing. Pure matching semantics live in `filter`.

use std::path::PathBuf;
use std::time::Duration;

use intent_core::{ActorType, Event, EventActor, WorkspaceId};
use intent_store::{EventQuery, NewEvent, Store};
use serde_json::json;
use tokio::time::timeout;

use super::bus::{Delivery, EventBus, LagWarnThrottle, BROADCAST_CAPACITY, LAG_WARN_INTERVAL};
use super::filter::SubscriptionFilter;

/// `SQLite` db inside an RAII temp dir; the dir sweep on drop also covers the
/// `-wal`/`-shm` sidecars.
struct TempDb {
    path: PathBuf,
    _dir: tempfile::TempDir,
}

impl TempDb {
    fn new() -> Self {
        let dir = crate::test_support::test_tempdir("intentd-bus-");
        let path = dir.path().join("bus.db");
        Self { path, _dir: dir }
    }
}

fn new_event(event_type: &str, actor_id: Option<&str>, actor_type: ActorType) -> NewEvent {
    NewEvent {
        workspace_id: WorkspaceId::from("ws-1"),
        timestamp: "2026-01-01T00:00:00Z".to_string(),
        event_type: event_type.to_string(),
        actor: EventActor {
            actor_type,
            id: actor_id.map(std::string::ToString::to_string),
            ..Default::default()
        },
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({}),
    }
}

async fn bus() -> (TempDb, EventBus) {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    (tmp, EventBus::new(store))
}

#[tokio::test]
async fn publish_appends_to_store_and_broadcasts() {
    let (_tmp, bus) = bus().await;
    // Subscribe before publishing; no batching → immediate single-event batch.
    let mut sub = bus.subscribe(SubscriptionFilter::default());

    let stored = bus
        .publish(&new_event(
            "note:created",
            Some("agent-1"),
            ActorType::Agent,
        ))
        .await
        .expect("publish");

    // Broadcast leg: the subscriber receives the persisted event.
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("recv timed out")
    .expect("subscription closed");
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].id, stored.id);
    assert_eq!(batch[0].event_type, "note:created");

    // Store leg: the event is durably queryable.
    let rows = bus
        .store()
        .query_events(&EventQuery {
            workspace_id: Some(WorkspaceId::from("ws-1")),
            ..Default::default()
        })
        .await
        .expect("query");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, stored.id);
}

/// Hybrid `file:*` persistence: non-agent file events broadcast but are never
/// written to `SQLite`, while agent-attributed ones stay durable.
#[tokio::test]
async fn non_agent_file_events_broadcast_without_persisting() {
    let (_tmp, bus) = bus().await;
    let mut filter = SubscriptionFilter::for_subscriber(&["file:*".to_string()], None, false, None);
    filter.batch_window = None;
    let mut sub = bus.subscribe(filter);

    for (event_type, actor) in [
        ("file:changed", ActorType::System),
        ("file:created", ActorType::User),
        ("file:deleted", ActorType::System),
    ] {
        let ev = bus
            .publish(&new_event(event_type, Some("system"), actor))
            .await
            .expect("publish");
        // The returned event still carries a minted id, as for persisted events.
        assert!(!ev.id.is_empty());
    }
    // Agent-attributed file event: persisted.
    let agent_ev = bus
        .publish(&new_event(
            "file:changed",
            Some("agent-1"),
            ActorType::Agent,
        ))
        .await
        .expect("publish agent file event");

    // Broadcast leg: all four events reached the subscriber.
    let mut seen = Vec::new();
    for _ in 0..4 {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("recv timed out")
        .expect("subscription closed");
        seen.extend(batch);
    }
    assert_eq!(seen.len(), 4);

    // Store leg: only the agent-attributed event is durable.
    let rows = bus
        .store()
        .query_events(&EventQuery {
            workspace_id: Some(WorkspaceId::from("ws-1")),
            ..Default::default()
        })
        .await
        .expect("query");
    assert_eq!(rows.len(), 1, "only agent file:* events persist: {rows:?}");
    assert_eq!(rows[0].id, agent_ev.id);
    assert_eq!(rows[0].actor.actor_type, ActorType::Agent);
}

/// A non-agent `file:*` burst larger than the broadcast buffer must still reach a
/// subscriber that is actively draining. Transient events are unrecoverable once
/// dropped (nothing to re-read from the log), so unlike the persisted path — which
/// yields on `writer_tx.send()` — the transient path must yield explicitly to let
/// delivery tasks keep up with a non-collapsing burst such as the watcher's
/// shutdown `flush_all`.
#[tokio::test]
async fn large_transient_file_burst_reaches_a_draining_subscriber() {
    // Exceed BROADCAST_CAPACITY (1024) in one uninterrupted publish loop.
    const BURST: usize = 1500;
    let (_tmp, bus) = bus().await;
    let mut filter = SubscriptionFilter::for_subscriber(&["file:*".to_string()], None, false, None);
    filter.batch_window = None;
    let mut sub = bus.subscribe(filter);

    let consumer = tokio::spawn(async move {
        let mut received = 0usize;
        while received < BURST {
            match timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                sub.recv(),
            )
            .await
            {
                Ok(Some(batch)) => received += batch.len(),
                _ => break,
            }
        }
        received
    });

    for _ in 0..BURST {
        bus.publish(&new_event(
            "file:changed",
            Some("system"),
            ActorType::System,
        ))
        .await
        .expect("publish");
    }

    let received = consumer.await.expect("consumer task");
    assert_eq!(received, BURST, "no transient file event may be dropped");
}

/// The transient downgrade is scoped to `file:*` — non-agent events in other
/// categories keep persisting.
#[tokio::test]
async fn non_agent_non_file_events_still_persist() {
    let (_tmp, bus) = bus().await;
    bus.publish(&new_event("note:created", Some("u"), ActorType::User))
        .await
        .expect("publish note");
    bus.publish(&new_event("git:commit", Some("system"), ActorType::System))
        .await
        .expect("publish git");

    let rows = bus
        .store()
        .query_events(&EventQuery {
            workspace_id: Some(WorkspaceId::from("ws-1")),
            ..Default::default()
        })
        .await
        .expect("query");
    assert_eq!(rows.len(), 2);
}

#[tokio::test]
async fn type_glob_and_exclude_self() {
    let (_tmp, bus) = bus().await;
    // agent:* with excludeSelf for agent-self; no batching for determinism.
    let mut filter = SubscriptionFilter::for_subscriber(
        &["agent:*".to_string()],
        Some("agent-self"),
        true,
        None,
    );
    filter.batch_window = None;
    let mut sub = bus.subscribe(filter);

    // Dropped: own event (excludeSelf) and a non-matching type.
    bus.publish(&new_event(
        "agent:idle",
        Some("agent-self"),
        ActorType::Agent,
    ))
    .await
    .expect("publish self");
    bus.publish(&new_event(
        "file:changed",
        Some("agent-other"),
        ActorType::System,
    ))
    .await
    .expect("publish file");
    // Kept: matching type from a different actor.
    let kept = bus
        .publish(&new_event(
            "agent:idle",
            Some("agent-other"),
            ActorType::Agent,
        ))
        .await
        .expect("publish other");

    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("recv timed out")
    .expect("subscription closed");
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].id, kept.id);
    assert_eq!(batch[0].actor.id.as_deref(), Some("agent-other"));
}

/// Events matched within `batch_window` coalesce into a single batch. The
/// window is fired by advancing a paused clock, not by waiting it out, so the
/// test does not depend on how long the three publishes take under load.
#[tokio::test]
async fn batch_window_coalesces_matched_events() {
    // A window no realistic publish latency can reach: the three events are
    // guaranteed to land inside it, and it never elapses on its own.
    const WINDOW: Duration = Duration::from_secs(60);
    let (_tmp, bus) = bus().await;
    let filter =
        SubscriptionFilter::for_subscriber(&["note:*".to_string()], None, false, Some(WINDOW));
    let mut sub = bus.subscribe(filter);

    for _ in 0..3 {
        bus.publish(&new_event("note:created", Some("u"), ActorType::User))
            .await
            .expect("publish");
    }
    // Wait until the delivery task has read every broadcast: a value stays
    // queued until each live receiver has taken it, and the task buffers a
    // matched event and arms the deadline in the same poll that receives it,
    // so an empty queue means all three sit behind the one deadline.
    for _ in 0..1_000 {
        if bus.undelivered_broadcasts() == 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        bus.undelivered_broadcasts(),
        0,
        "delivery task did not drain the broadcast"
    );

    // Pause only now, after every publish (real SQLite I/O) has resolved: a
    // paused runtime auto-advances to the next pending timer whenever it goes
    // idle, and the store's pool reapers/acquire timeouts are such timers, so
    // pausing around real I/O would fire them instead of our deadline.
    tokio::time::pause();
    tokio::time::advance(WINDOW).await;

    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("recv timed out")
    .expect("subscription closed");
    assert_eq!(batch.len(), 3, "events within the window should coalesce");
}

#[tokio::test]
async fn subscriber_count_tracks_live_subscriptions() {
    let (_tmp, bus) = bus().await;
    assert_eq!(bus.subscriber_count(), 0);
    let s1 = bus.subscribe(SubscriptionFilter::default());
    let s2 = bus.subscribe(SubscriptionFilter::default());
    assert_eq!(bus.subscriber_count(), 2);
    // Dropping a Subscription aborts its delivery task, which drops the
    // broadcast receiver and decrements the live-subscriber count.
    drop(s1);
    // The abort is asynchronous; yield until the receiver actually drops.
    for _ in 0..50 {
        if bus.subscriber_count() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(bus.subscriber_count(), 1);
    drop(s2);
}

#[tokio::test]
async fn non_matching_events_are_filtered_out_silently() {
    let (_tmp, bus) = bus().await;
    // Filter that matches nothing the test publishes; the delivery task must
    // simply skip each event (the `continue` branch) without surfacing them.
    let mut filter = SubscriptionFilter::for_subscriber(&["task:*".to_string()], None, false, None);
    filter.batch_window = None;
    let mut sub = bus.subscribe(filter);

    bus.publish(&new_event("note:created", None, ActorType::User))
        .await
        .expect("publish");
    bus.publish(&new_event("file:changed", None, ActorType::System))
        .await
        .expect("publish");

    // Nothing matches → recv must time out rather than deliver a stray batch.
    let got = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(150)),
        sub.recv(),
    )
    .await;
    assert!(
        got.is_err(),
        "non-matching events must not be delivered: {got:?}"
    );
}

#[tokio::test]
async fn dropping_bus_flushes_buffered_batch_before_close() {
    let (_tmp, bus) = bus().await;
    // Long batch window so the published events stay buffered in the delivery
    // task; dropping the bus must trigger the `Closed`-branch flush instead of
    // discarding the in-flight batch.
    let filter = SubscriptionFilter::for_subscriber(
        &["note:*".to_string()],
        None,
        false,
        Some(Duration::from_secs(30)),
    );
    let mut sub = bus.subscribe(filter);

    bus.publish(&new_event("note:created", Some("u"), ActorType::User))
        .await
        .expect("publish");
    bus.publish(&new_event("note:updated", Some("u"), ActorType::User))
        .await
        .expect("publish");

    // Drop the bus → broadcast Sender drops → delivery task observes Closed,
    // flushes the buffered batch, then returns.
    drop(bus);

    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("flush timed out")
    .expect("flush yielded no batch");
    assert_eq!(batch.len(), 2, "buffered events must flush on bus close");
    // After the flush the channel is closed; no further batches arrive.
    assert!(sub.recv().await.is_none());
}

/// An admitted event is owned by the bus even if its publisher is cancelled.
/// Hold the only write connection so the close checkpoint can overtake the
/// detached writer deterministically, without sleeps or a busy database.
#[tokio::test]
async fn store_close_preserves_an_admitted_event_after_publisher_cancellation() {
    let (tmp, bus) = bus().await;
    let store = bus.store().clone();
    let held = store.write_pool().acquire().await.unwrap();
    let event = new_event("agent:stream:end", Some("agent-1"), ActorType::Agent);
    {
        let publish = bus.publish(&event);
        tokio::pin!(publish);
        tokio::select! {
            biased;
            result = &mut publish => panic!("writer passed the held connection: {result:?}"),
            () = std::future::ready(()) => {}
        }
        // Cancelling the publisher must not revoke the already-enqueued event.
    }
    let close = async {
        bus.shutdown().await.unwrap();
        store.close().await;
    };
    tokio::pin!(close);
    tokio::select! {
        biased;
        () = &mut close => panic!("close passed the held connection"),
        () = std::future::ready(()) => {}
    }
    drop(held);
    close.await;
    assert!(
        bus.publish(&event).await.is_err(),
        "late admission must fail"
    );
    let reopened = Store::open(&tmp.path).await.unwrap();
    let events = reopened.query_events(&EventQuery::default()).await.unwrap();
    assert_eq!(
        events.len(),
        1,
        "shutdown lost an already-admitted durable event"
    );
    assert_eq!(events[0].event_type, event.event_type);
    reopened.close().await;
}

/// A lone serial publisher must not pay an artificial batch-window wait on
/// every publish: the writer's idle path flushes as soon as a request is
/// received. Regression guard for the earlier 20 ms window, under which N
/// sequential publishes cost at least N × 20 ms by construction.
///
/// Deterministic form: the writer loop runs under a paused clock with a no-I/O
/// insert. A paused runtime auto-advances to the next pending timer whenever it
/// goes idle, so any `sleep`/window wait inside the loop would move
/// `tokio::time::Instant::now()`; asserting it did not move after N awaited
/// publishes proves the loop contains no timer wait, with no wall-clock budget.
#[tokio::test(start_paused = true)]
async fn idle_publish_resolves_without_batch_window_delay() {
    const PUBLISHES: usize = 20;
    let (btx, mut brx) = tokio::sync::broadcast::channel(BROADCAST_CAPACITY);
    let btx = super::bus::RawBus::from(btx);
    let (wtx, wrx) = tokio::sync::mpsc::channel::<super::bus::WriterRequest>(16);

    let inserted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let insert_count = inserted.clone();
    let writer = tokio::spawn(super::bus::writer_loop(
        move |events: std::sync::Arc<[NewEvent]>| {
            let base = insert_count.fetch_add(events.len(), std::sync::atomic::Ordering::SeqCst);
            let stored: Vec<(Event, intent_store::EventLink)> = events
                .iter()
                .enumerate()
                .map(|(i, ev)| {
                    (
                        stored_event(&format!("evt-{}", base + i), ev),
                        intent_store::EventLink::unchained(
                            (base + i + 1) as intent_store::EventSeq,
                        ),
                    )
                })
                .collect();
            async move { Ok(stored) }
        },
        wrx,
        btx,
        |_: &intent_core::Error| false,
    ));

    let start = tokio::time::Instant::now();
    for i in 0..PUBLISHES {
        let (otx, orx) = tokio::sync::oneshot::channel();
        let ev = new_event(
            "test:idle",
            Some(&format!("publisher-{i}")),
            ActorType::Agent,
        );
        wtx.send((ev, otx)).await.expect("writer loop alive");
        let stored = orx
            .await
            .expect("oneshot resolved")
            .expect("insert succeeds");
        assert_eq!(stored.id, format!("evt-{i}"));
    }
    assert_eq!(
        tokio::time::Instant::now(),
        start,
        "idle publishes must resolve without any timer wait in the writer loop"
    );
    assert_eq!(
        inserted.load(std::sync::atomic::Ordering::SeqCst),
        PUBLISHES,
        "every publish was persisted"
    );
    for i in 0..PUBLISHES {
        let ev = brx.try_recv().expect("each publish was broadcast");
        assert_eq!(ev.id, format!("evt-{i}"));
    }

    // Shutdown invariant: closing the channel ends the loop.
    drop(wtx);
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        writer,
    )
    .await
    .expect("writer loop exits on channel close")
    .expect("writer loop task");
}

#[tokio::test]
async fn concurrent_burst_batches_events_correctly() {
    const PUBLISHERS: usize = 30;
    const EVENTS_PER_PUBLISHER: usize = 17; // ~510 total events
    const TOTAL_EVENTS: usize = PUBLISHERS * EVENTS_PER_PUBLISHER;
    let (_tmp, bus) = bus().await;
    // Subscribe to capture all events (no batching for simpler per-publisher assertions).
    let filter = SubscriptionFilter {
        batch_window: None,
        ..Default::default()
    };
    let mut sub = bus.subscribe(filter);

    // Spawn 30 concurrent tasks, each publishing 17 events.
    let handles: Vec<_> = (0..PUBLISHERS)
        .map(|publisher_id| {
            let bus = bus.clone();
            tokio::spawn(async move {
                let mut results = Vec::new();
                for seq in 0..EVENTS_PER_PUBLISHER {
                    let ev = new_event(
                        "test:burst",
                        Some(&format!("publisher-{publisher_id}")),
                        ActorType::Agent,
                    );
                    let mut ev_with_seq = ev;
                    ev_with_seq.data = serde_json::json!({
                        "publisher_id": publisher_id,
                        "seq": seq,
                    });
                    let stored = bus.publish(&ev_with_seq).await.expect("publish");
                    results.push((stored.id.clone(), publisher_id, seq));
                }
                results
            })
        })
        .collect();

    // Await all publishers; collect the IDs each returned.
    let mut all_published = Vec::new();
    for h in handles {
        all_published.extend(h.await.expect("join"));
    }
    assert_eq!(
        all_published.len(),
        TOTAL_EVENTS,
        "all concurrent publishes should succeed"
    );

    // Collect all events from the subscriber.
    let mut received = Vec::new();
    for _ in 0..TOTAL_EVENTS {
        let batch = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            sub.recv(),
        )
        .await
        .expect("subscriber recv timed out")
        .expect("subscription closed early");
        assert_eq!(batch.len(), 1, "no batching; each event is single-element");
        received.push(batch.into_iter().next().unwrap());
    }

    // All published events should be received (check by id set equality).
    let published_ids: std::collections::HashSet<_> =
        all_published.iter().map(|(id, _, _)| id.as_str()).collect();
    let received_ids: std::collections::HashSet<_> =
        received.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(
        published_ids, received_ids,
        "subscriber should receive all published events"
    );

    // Verify per-publisher ordering: for each publisher, the received events
    // with that publisher_id should have monotonically increasing seq.
    for publisher_id in 0..PUBLISHERS {
        let seqs: Vec<_> = received
            .iter()
            .filter_map(|e| {
                if e.data["publisher_id"] == publisher_id {
                    Some(e.data["seq"].as_u64().unwrap())
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(
            seqs.len(),
            EVENTS_PER_PUBLISHER,
            "publisher {publisher_id} should have {EVENTS_PER_PUBLISHER} events"
        );
        let mut sorted = seqs.clone();
        sorted.sort_unstable();
        assert_eq!(
            seqs, sorted,
            "publisher {publisher_id} events should be in order"
        );
    }

    // Verify all events are in the store.
    let queried = bus
        .store()
        .query_events(&EventQuery {
            workspace_id: Some(WorkspaceId::from("ws-1")),
            event_types: vec!["test:burst".to_string()],
            ..Default::default()
        })
        .await
        .expect("query");
    assert_eq!(
        queried.len(),
        TOTAL_EVENTS,
        "all events should be durably stored"
    );
}

/// Publishes already queued when the writer looks are persisted together:
/// one insert call per `WRITER_BATCH_SIZE` events, not one per event. This
/// is the batching the burst test above relies on, asserted by counting
/// insert calls rather than timing the burst (a wall-clock bound failed on
/// loaded CI runners, intentd#2917).
#[tokio::test]
async fn queued_publishes_are_persisted_in_full_batches() {
    use super::bus::WRITER_BATCH_SIZE;
    const QUEUED: usize = 2 * WRITER_BATCH_SIZE + 5;
    let (btx, mut brx) = tokio::sync::broadcast::channel(BROADCAST_CAPACITY);
    let btx = super::bus::RawBus::from(btx);
    let (wtx, wrx) = tokio::sync::mpsc::channel::<super::bus::WriterRequest>(QUEUED);
    let mut replies = Vec::new();
    for i in 0..QUEUED {
        let (otx, orx) = tokio::sync::oneshot::channel();
        let ev = new_event("test:queued", Some(&format!("p-{i}")), ActorType::Agent);
        wtx.send((ev, otx)).await.expect("queue publish");
        replies.push(orx);
    }

    let batches = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = batches.clone();
    let writer = tokio::spawn(super::bus::writer_loop(
        move |events: std::sync::Arc<[NewEvent]>| {
            let mut seen = seen.lock().expect("batches lock");
            let base: usize = seen.iter().sum();
            seen.push(events.len());
            let stored: Vec<(Event, intent_store::EventLink)> = events
                .iter()
                .enumerate()
                .map(|(i, ev)| {
                    (
                        stored_event(&format!("evt-{}", base + i), ev),
                        intent_store::EventLink::unchained(
                            (base + i + 1) as intent_store::EventSeq,
                        ),
                    )
                })
                .collect();
            async move { Ok(stored) }
        },
        wrx,
        btx,
        |_: &intent_core::Error| false,
    ));

    for (i, reply) in replies.into_iter().enumerate() {
        let stored = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            reply,
        )
        .await
        .expect("publish resolved")
        .expect("oneshot resolved")
        .expect("insert succeeds");
        assert_eq!(stored.id, format!("evt-{i}"), "publish order is kept");
        assert_eq!(brx.try_recv().expect("broadcast").id, format!("evt-{i}"));
    }
    assert_eq!(
        *batches.lock().expect("batches lock"),
        vec![WRITER_BATCH_SIZE, WRITER_BATCH_SIZE, 5],
        "queued publishes must be drained into full batches"
    );

    drop(wtx);
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        writer,
    )
    .await
    .expect("writer loop exits on channel close")
    .expect("writer loop task");
}

#[tokio::test]
async fn insert_events_failure_resolves_oneshots_with_error() {
    let (_tmp, bus) = bus().await;
    // Subscribe to verify nothing is broadcast on failure.
    let filter = SubscriptionFilter {
        batch_window: None,
        ..Default::default()
    };
    let mut sub = bus.subscribe(filter);

    // Close the store's pools to force insert_events to fail.
    bus.store().write_pool().close().await;
    bus.store().read_pool().close().await;

    // Try to publish 3 events; all should fail with the same error.
    let mut errors = Vec::new();
    for i in 0..3 {
        let result = bus
            .publish(&new_event(
                "test:failure",
                Some(&format!("publisher-{i}")),
                ActorType::Agent,
            ))
            .await;
        assert!(result.is_err(), "publish should fail with closed pool");
        errors.push(result.unwrap_err().to_string());
    }

    // All errors should mention the batch insert failure.
    for err in &errors {
        assert!(
            err.contains("batch insert failed"),
            "error should indicate batch insert failure: {err}"
        );
    }

    // Verify nothing was broadcast to subscribers (no events succeed on failure).
    let got = timeout(
        intentd_test_support::test_timeout(Duration::from_millis(150)),
        sub.recv(),
    )
    .await;
    assert!(
        got.is_err(),
        "no events should be broadcast on insert_events failure"
    );
}

/// A `NewEvent` for `agent:tool:call` with the given `output` payload.
fn tool_call_event(output: &serde_json::Value) -> NewEvent {
    let mut ev = new_event("agent:tool:call", Some("agent-1"), ActorType::Agent);
    ev.data = json!({
        "toolCallId": "tc-1",
        "toolName": "launch-process",
        "title": "run tests",
        "status": "completed",
        "input": { "command": "cargo test" },
        "output": output,
    });
    ev
}

#[tokio::test]
async fn oversized_tool_call_payload_is_capped_in_store_but_full_on_broadcast() {
    let (_tmp, bus) = bus().await;
    let filter = SubscriptionFilter {
        batch_window: None,
        ..Default::default()
    };
    let mut sub = bus.subscribe(filter);

    // Output alone (~64 KiB) pushes the payload well past the 16 KiB cap.
    let big_output = "x".repeat(64 * 1024);
    let stored = bus
        .publish(&tool_call_event(&json!(big_output)))
        .await
        .expect("publish");

    // Publisher's returned event and the broadcast keep the FULL payload.
    assert_eq!(stored.data["output"], json!(big_output));
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("recv timed out")
    .expect("subscription closed");
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].data["output"], json!(big_output));

    // The durable row is capped: output replaced with a truncation marker.
    let rows = bus
        .store()
        .query_events(&EventQuery {
            workspace_id: Some(WorkspaceId::from("ws-1")),
            ..Default::default()
        })
        .await
        .expect("query");
    assert_eq!(rows.len(), 1);
    let data = &rows[0].data;
    assert_eq!(data["output"]["truncated"], json!(true));
    assert_eq!(data["output"]["originalBytes"], json!(64 * 1024 + 2)); // + JSON quotes
    let preview = data["output"]["preview"].as_str().expect("preview string");
    assert!(preview.len() <= 2 * 1024, "preview bounded to 2 KiB");
    // Identity + small fields persist verbatim.
    assert_eq!(data["toolCallId"], json!("tc-1"));
    assert_eq!(data["toolName"], json!("launch-process"));
    assert_eq!(data["status"], json!("completed"));
    assert_eq!(data["input"], json!({ "command": "cargo test" }));
    // Overall persisted payload is within the cap.
    assert!(serde_json::to_string(data).unwrap().len() <= 16 * 1024);
}

#[tokio::test]
async fn small_tool_call_payload_persists_verbatim() {
    let (_tmp, bus) = bus().await;
    let stored = bus
        .publish(&tool_call_event(&json!("short output")))
        .await
        .expect("publish");

    let rows = bus
        .store()
        .query_events(&EventQuery {
            workspace_id: Some(WorkspaceId::from("ws-1")),
            ..Default::default()
        })
        .await
        .expect("query");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].data, stored.data, "under-cap payload is untouched");
    assert_eq!(rows[0].data["output"], json!("short output"));
}

#[tokio::test]
async fn oversized_non_tool_call_event_is_not_truncated() {
    let (_tmp, bus) = bus().await;
    let mut ev = new_event("note:created", Some("agent-1"), ActorType::Agent);
    let big = "y".repeat(32 * 1024);
    ev.data = json!({ "content": big });
    bus.publish(&ev).await.expect("publish");

    let rows = bus
        .store()
        .query_events(&EventQuery {
            workspace_id: Some(WorkspaceId::from("ws-1")),
            ..Default::default()
        })
        .await
        .expect("query");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].data["content"].as_str().map(str::len),
        Some(32 * 1024),
        "only agent:tool:call payloads are capped"
    );
}

#[tokio::test]
async fn tool_call_fallback_drops_unexpected_huge_fields() {
    let (_tmp, bus) = bus().await;
    // Huge payload in a field outside output/input/registeredAttachments:
    // per-field truncation cannot bound it, so the fallback keeps only
    // identity fields and sets a top-level truncated flag.
    let mut ev = new_event("agent:tool:call", Some("agent-1"), ActorType::Agent);
    ev.data = json!({
        "toolCallId": "tc-2",
        "toolName": "custom",
        "toolKind": "execute",
        "status": "completed",
        "unexpectedBlob": "z".repeat(64 * 1024),
    });
    bus.publish(&ev).await.expect("publish");

    let rows = bus
        .store()
        .query_events(&EventQuery {
            workspace_id: Some(WorkspaceId::from("ws-1")),
            ..Default::default()
        })
        .await
        .expect("query");
    assert_eq!(rows.len(), 1);
    let data = &rows[0].data;
    assert_eq!(data["truncated"], json!(true));
    assert_eq!(data["toolCallId"], json!("tc-2"));
    assert_eq!(data["toolName"], json!("custom"));
    assert_eq!(data["toolKind"], json!("execute"));
    assert!(data.get("unexpectedBlob").is_none(), "huge field dropped");
    assert!(serde_json::to_string(data).unwrap().len() <= 16 * 1024);
}

#[tokio::test]
async fn oneshot_receiver_drop_is_handled_gracefully() {
    let (_tmp, bus) = bus().await;
    // Publish an event, but drop the returned future immediately (drops the oneshot receiver).
    // The writer task should handle the dropped receiver gracefully (the oneshot send fails,
    // but the task continues processing other events).
    let event = new_event("test:dropped", Some("agent-1"), ActorType::Agent);
    let publish_fut = bus.publish(&event);
    drop(publish_fut);

    // Wait a bit for the writer task to process the dropped event.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Now publish a normal event; it should succeed despite the prior dropped receiver.
    let result = bus
        .publish(&new_event("test:normal", Some("agent-2"), ActorType::Agent))
        .await;
    assert!(
        result.is_ok(),
        "subsequent publish should succeed after oneshot receiver drop"
    );
}

// --- Batch-insert retry on transient failure (monorepo#2673) ---------------
//
// `flush_prepared` is the insert-retry + broadcast/resolve core of the writer
// task's `flush_batch`, generic over the insert operation so these tests can
// inject failures without a real contended pool. `start_paused` auto-advances
// the retry backoff sleeps.

/// A stored `Event` as `insert_events` would return it for `ev`.
fn stored_event(id: &str, ev: &NewEvent) -> Event {
    Event {
        id: id.to_string(),
        workspace_id: ev.workspace_id.clone(),
        timestamp: ev.timestamp.clone(),
        event_type: ev.event_type.clone(),
        actor: ev.actor.clone(),
        session_id: ev.session_id.clone(),
        correlation_id: ev.correlation_id.clone(),
        parent_event_id: ev.parent_event_id.clone(),
        metadata: ev.metadata.clone(),
        data: ev.data.clone(),
    }
}

/// The observed failure mode: `pool.acquire()` timing out under contention.
fn transient_error() -> intent_core::Error {
    intent_core::Error::Internal(
        "acquire connection failed: pool timed out while waiting for an open connection"
            .to_string(),
    )
}

/// Drift guard: classify an error built through the SAME construction path as
/// `insert_events` — `format!("acquire connection failed: {e}")` over a real
/// `sqlx::Error::PoolTimedOut` — so a wording change on either side (the
/// `event_repo.rs` prefix or sqlx's Display) breaks this test instead of
/// silently disabling retries.
#[test]
fn transient_classification_matches_insert_events_wording() {
    let sqlx_err = sqlx::Error::PoolTimedOut;
    let as_insert_events_builds_it =
        intent_core::Error::Internal(format!("acquire connection failed: {sqlx_err}"));
    assert!(
        super::bus::is_transient_insert_error(&as_insert_events_builds_it),
        "acquire-timeout error must classify as transient: {as_insert_events_builds_it}"
    );
    // And a permanent failure through the same lens stays permanent.
    let permanent =
        intent_core::Error::Internal("insert failed: UNIQUE constraint failed: event.id".into());
    assert!(!super::bus::is_transient_insert_error(&permanent));
    // A closed pool (daemon shutdown) shares the `acquire connection failed`
    // prefix but never recovers; retrying it for the full deadline would stall
    // every pending publisher instead of failing them promptly.
    let closed = intent_core::Error::Internal(format!(
        "acquire connection failed: {}",
        sqlx::Error::PoolClosed
    ));
    assert!(
        !super::bus::is_transient_insert_error(&closed),
        "closed-pool acquire failure must classify as permanent: {closed}"
    );
}

/// Regression (monorepo#2673): a transient acquire failure must not drop the
/// batch — the retry succeeds and the events are delivered both to the
/// publisher (oneshot) and to live subscribers (broadcast).
#[tokio::test(start_paused = true)]
async fn transient_batch_insert_failure_retries_and_delivers() {
    let (btx, mut brx) = tokio::sync::broadcast::channel(16);
    let btx = super::bus::RawBus::from(btx);
    let (otx, orx) = tokio::sync::oneshot::channel();
    let ev = new_event("note:created", Some("agent-1"), ActorType::Agent);
    let stored = stored_event("evt-1", &ev);
    let mut pending: Vec<super::bus::WriterRequest> = vec![(ev, otx)];

    let attempts = std::cell::Cell::new(0u32);
    super::bus::flush_prepared(
        || {
            attempts.set(attempts.get() + 1);
            let fail = attempts.get() == 1;
            let stored = stored.clone();
            async move {
                if fail {
                    Err(transient_error())
                } else {
                    Ok(vec![(stored, intent_store::EventLink::unchained(1))])
                }
            }
        },
        &mut pending,
        &btx,
        |_: &intent_core::Error| false,
    )
    .await;

    assert_eq!(attempts.get(), 2, "one transient failure, one retry");
    assert!(pending.is_empty());
    let resolved = orx
        .await
        .expect("oneshot resolved")
        .expect("publisher sees Ok after retry");
    assert_eq!(resolved.id, "evt-1");
    let broadcast = brx.recv().await.expect("broadcast delivered");
    assert_eq!(broadcast.id, "evt-1");
}

/// Permanent failures (e.g. a constraint violation) must NOT retry: one
/// attempt, publishers resolve with the error, nothing broadcast.
#[tokio::test(start_paused = true)]
async fn permanent_batch_insert_failure_does_not_retry() {
    let (btx, mut brx) = tokio::sync::broadcast::channel(16);
    let btx = super::bus::RawBus::from(btx);
    let (otx, orx) = tokio::sync::oneshot::channel();
    let ev = new_event("note:created", Some("agent-1"), ActorType::Agent);
    let mut pending: Vec<super::bus::WriterRequest> = vec![(ev, otx)];

    let attempts = std::cell::Cell::new(0u32);
    super::bus::flush_prepared(
        || {
            attempts.set(attempts.get() + 1);
            async {
                Err(intent_core::Error::Internal(
                    "insert events failed: UNIQUE constraint failed: event.id".to_string(),
                ))
            }
        },
        &mut pending,
        &btx,
        |_: &intent_core::Error| false,
    )
    .await;

    assert_eq!(attempts.get(), 1, "permanent failures never retry");
    assert!(pending.is_empty());
    let err = orx
        .await
        .expect("oneshot resolved")
        .expect_err("publisher sees the error");
    assert!(
        err.to_string().contains("batch insert failed"),
        "existing error shape preserved: {err}"
    );
    assert!(
        matches!(
            brx.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ),
        "nothing broadcast on durable failure"
    );
}

/// The write pool's `acquire_timeout` (`connect_write`): every attempt against
/// a saturated pool blocks this long before failing, so the retry budget must
/// be reasoned about in wall-clock time, not attempt counts.
const WRITE_POOL_ACQUIRE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Regression (intent-hq/intent#5337): a bulk `workspace.delete` (31 in ~2
/// min) saturated the single-connection write pool for well over 30s — each
/// bus attempt waited out the 10s acquire timeout, and the old 3-attempt
/// budget dropped a batch. Ordinary foreground RPC load must never drop a
/// batch: a starvation window comfortably longer than that old budget still
/// delivers once the pool frees up. Each injected attempt simulates the real
/// acquire timeout under a paused clock.
#[tokio::test(start_paused = true)]
async fn sustained_pool_starvation_beyond_three_attempts_still_delivers() {
    const STARVED_FOR: std::time::Duration = std::time::Duration::from_secs(45);
    let (btx, mut brx) = tokio::sync::broadcast::channel(16);
    let btx = super::bus::RawBus::from(btx);
    let (otx, orx) = tokio::sync::oneshot::channel();
    let ev = new_event("note:created", Some("agent-1"), ActorType::Agent);
    let stored = stored_event("evt-1", &ev);
    let mut pending: Vec<super::bus::WriterRequest> = vec![(ev, otx)];

    let started = tokio::time::Instant::now();
    let attempts = std::cell::Cell::new(0u32);
    super::bus::flush_prepared(
        || {
            attempts.set(attempts.get() + 1);
            let stored = stored.clone();
            async move {
                if started.elapsed() < STARVED_FOR {
                    tokio::time::sleep(WRITE_POOL_ACQUIRE_TIMEOUT).await;
                    Err(transient_error())
                } else {
                    Ok(vec![(stored, intent_store::EventLink::unchained(1))])
                }
            }
        },
        &mut pending,
        &btx,
        |_: &intent_core::Error| false,
    )
    .await;

    assert!(
        attempts.get() > 3,
        "the starvation window outlasts the old 3-attempt budget (attempts={})",
        attempts.get()
    );
    assert!(pending.is_empty());
    let resolved = orx
        .await
        .expect("oneshot resolved")
        .expect("publisher sees Ok once the pool frees up");
    assert_eq!(resolved.id, "evt-1");
    let broadcast = brx.recv().await.expect("broadcast delivered, not dropped");
    assert_eq!(broadcast.id, "evt-1");
}

/// A persistently transient failure exhausts the bounded retry budget
/// ([`super::bus::INSERT_RETRY_DEADLINE`] of wall-clock time), then resolves
/// publishers with the error (existing behavior) without broadcast. Each
/// attempt simulates the write pool's acquire timeout so the bound is
/// exercised in the unit the daemon actually pays.
#[tokio::test(start_paused = true)]
async fn transient_batch_insert_failure_exhausts_retries() {
    let (btx, mut brx) = tokio::sync::broadcast::channel(16);
    let btx = super::bus::RawBus::from(btx);
    let (otx, orx) = tokio::sync::oneshot::channel();
    let ev = new_event("note:created", Some("agent-1"), ActorType::Agent);
    let mut pending: Vec<super::bus::WriterRequest> = vec![(ev, otx)];

    let started = tokio::time::Instant::now();
    let attempts = std::cell::Cell::new(0u32);
    super::bus::flush_prepared(
        || {
            attempts.set(attempts.get() + 1);
            async {
                tokio::time::sleep(WRITE_POOL_ACQUIRE_TIMEOUT).await;
                Err(transient_error())
            }
        },
        &mut pending,
        &btx,
        |_: &intent_core::Error| false,
    )
    .await;

    let elapsed = started.elapsed();
    assert!(
        elapsed >= super::bus::INSERT_RETRY_DEADLINE,
        "retries span the whole deadline before dropping (elapsed={elapsed:?})"
    );
    // elapsed-assert: allow — start_paused: tokio::time::Instant is virtual
    assert!(
        elapsed < super::bus::INSERT_RETRY_DEADLINE + 2 * WRITE_POOL_ACQUIRE_TIMEOUT,
        "retry budget is bounded: at most one attempt past the deadline (elapsed={elapsed:?})"
    );
    assert!(attempts.get() > 3, "attempts={}", attempts.get());
    assert!(pending.is_empty());
    let err = orx
        .await
        .expect("oneshot resolved")
        .expect_err("publisher sees the error after exhausted retries");
    assert!(err.to_string().contains("batch insert failed"));
    assert!(
        matches!(
            brx.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ),
        "nothing broadcast when retries are exhausted"
    );
}

/// Test-only capturing `tracing` subscriber (mirrors the hand-rolled
/// `test_capture` in `intent-transport/src/protocol.rs`; `tracing-subscriber`
/// is not a dependency of this crate). Records `(level, rendered fields)` per
/// event.
#[derive(Clone, Default)]
struct Capture(std::sync::Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

impl Capture {
    fn warns(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(level, _)| *level == tracing::Level::WARN)
            .map(|(_, line)| line.clone())
            .collect()
    }
}

impl tracing::Subscriber for Capture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Visitor(String);
        impl tracing::field::Visit for Visitor {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write as _;
                let _ = write!(self.0, "{}={:?} ", field.name(), value);
            }
        }
        let mut visitor = Visitor(String::new());
        event.record(&mut visitor);
        self.0
            .lock()
            .unwrap()
            .push((*event.metadata().level(), visitor.0));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// Deterministic throttle semantics: the first lag warns immediately, reports
/// inside [`LAG_WARN_INTERVAL`] are suppressed with their counts accumulated,
/// and the next allowed WARN carries the accumulated total.
#[test]
fn lag_warn_throttle_rate_limits_and_accumulates() {
    let t0 = std::time::Instant::now();
    let mut throttle = LagWarnThrottle::default();
    assert_eq!(
        throttle.record(5, t0),
        Some(5),
        "first lag warns immediately"
    );
    assert_eq!(throttle.record(3, t0 + LAG_WARN_INTERVAL / 2), None);
    assert_eq!(throttle.record(2, t0 + LAG_WARN_INTERVAL / 2), None);
    assert_eq!(
        throttle.record(1, t0 + LAG_WARN_INTERVAL),
        Some(6),
        "post-interval WARN carries the counts accumulated while throttled"
    );
}

/// A subscriber driven past `BROADCAST_CAPACITY` must surface the loss: the
/// delivery task's `Lagged` arm emits a WARN carrying the skipped count and
/// the subscription's filter scope (event types + workspace).
#[tokio::test]
async fn broadcast_lag_emits_warn_with_skipped_count_and_filter_context() {
    // Flood the broadcast ring in one non-yielding loop (`publish_transient`
    // never awaits) so the delivery task cannot drain in between: its receiver
    // falls exactly OVERFLOW events behind and reports `Lagged` on next recv.
    const OVERFLOW: usize = 64;
    let (_tmp, bus) = bus().await;
    let mut filter = SubscriptionFilter::for_subscriber(&["note:*".to_string()], None, false, None);
    filter.batch_window = None;
    filter.workspace_id = Some("ws-1".to_string());
    let mut sub = bus.subscribe(filter);

    let capture = Capture::default();
    let _guard = crate::test_tracing::set_capture_default(capture.clone());

    for _ in 0..(BROADCAST_CAPACITY + OVERFLOW) {
        let _ = bus.publish_transient(&new_event("note:created", Some("u"), ActorType::User));
    }

    // Delivery resumes after the lag report: the surviving events arrive.
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        sub.recv(),
    )
    .await
    .expect("recv timed out")
    .expect("subscription closed");
    assert!(!batch.is_empty());

    let warns = capture.warns();
    let warn = warns
        .iter()
        .find(|l| l.contains("skipped="))
        .unwrap_or_else(|| panic!("no broadcast-lag WARN captured; got: {warns:?}"));
    assert!(
        warn.contains(&format!("skipped={OVERFLOW}")),
        "WARN must carry the exact skipped count, got: {warn}"
    );
    assert!(
        warn.contains("note:*"),
        "WARN must carry the filter's event types, got: {warn}"
    );
    assert!(
        warn.contains("ws-1"),
        "WARN must carry the workspace scope, got: {warn}"
    );
    assert!(
        warn.contains("subscriber lagged"),
        "WARN must describe the lag drop, got: {warn}"
    );
}

/// A subscriber driven past `BROADCAST_CAPACITY` must ALSO see the loss in-band:
/// `recv_delivery` yields a `Delivery::Lagged(n)` marker at the gap position
/// (before the surviving post-drop events), carrying the ring's skipped count,
/// so consumers like the chat forwarder can run a bounded recovery. Plain
/// `recv` consumers keep seeing only event batches.
#[tokio::test]
async fn broadcast_lag_yields_in_band_lagged_marker_before_surviving_events() {
    const OVERFLOW: usize = 64;
    let (_tmp, bus) = bus().await;
    let mut filter = SubscriptionFilter::for_subscriber(&["note:*".to_string()], None, false, None);
    filter.batch_window = None;
    let mut sub = bus.subscribe(filter);

    for _ in 0..(BROADCAST_CAPACITY + OVERFLOW) {
        let _ = bus.publish_transient(&new_event("note:created", Some("u"), ActorType::User));
    }

    let first = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        sub.recv_delivery(),
    )
    .await
    .expect("recv_delivery timed out")
    .expect("subscription closed");
    match first {
        Delivery::Lagged(n) => assert_eq!(
            n, OVERFLOW as u64,
            "marker carries the ring's exact skipped count"
        ),
        Delivery::Batch(_)
        | Delivery::Fence(_)
        | Delivery::Monitor(_)
        | Delivery::HistoryChanged => {
            panic!("expected the lag marker before any surviving event")
        }
    }
    let second = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        sub.recv_delivery(),
    )
    .await
    .expect("recv_delivery timed out")
    .expect("subscription closed");
    assert!(
        matches!(second, Delivery::Batch(ref b) if !b.is_empty()),
        "surviving events follow the marker"
    );
}

/// [`Subscription::recv`] must skip lag markers transparently: existing
/// consumers (watchers, script/terminal streams) see only event batches.
#[tokio::test]
async fn recv_skips_lag_markers_transparently() {
    let (_tmp, bus) = bus().await;
    let mut filter = SubscriptionFilter::for_subscriber(&["note:*".to_string()], None, false, None);
    filter.batch_window = None;
    let mut sub = bus.subscribe(filter);

    for _ in 0..(BROADCAST_CAPACITY + 8) {
        let _ = bus.publish_transient(&new_event("note:created", Some("u"), ActorType::User));
    }

    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        sub.recv(),
    )
    .await
    .expect("recv timed out")
    .expect("subscription closed");
    assert!(
        !batch.is_empty(),
        "recv yields the surviving events, never a marker"
    );
}

/// A fence covers the finite raw tail, including transient/filtered entries,
/// and flushes batching without waiting for another matching event.
#[tokio::test]
async fn recovery_fence_flushes_filtered_quiet_tail() {
    let (_tmp, bus) = bus().await;
    let mut sub = bus.subscribe(SubscriptionFilter {
        event_types: vec!["file:*".into()],
        batch_window: Some(Duration::from_secs(60)),
        ..Default::default()
    });
    let _ = bus.publish_transient(&new_event("file:changed", None, ActorType::System));
    let _ = bus.publish_transient(&new_event("note:updated", None, ActorType::System));
    let mut receipt = sub.fence_handle().request().expect("capture tail");
    assert!(receipt.try_recv().is_err());
    assert!(matches!(sub.recv_delivery().await, Some(Delivery::Batch(ref b)) if b.len() == 1));
    let Some(Delivery::Fence(ack)) = sub.recv_delivery().await else {
        panic!("ordered fence")
    };
    ack.send(()).unwrap();
    receipt.await.unwrap();
    assert!(
        sub.try_recv_delivery().is_none(),
        "no domain frame for control/filtered items"
    );
}

#[tokio::test]
async fn recovery_fence_cannot_skip_lost_filtered_tail() {
    let (_tmp, bus) = bus().await;
    let mut sub = bus.subscribe(SubscriptionFilter {
        event_types: vec!["file:*".into()],
        ..Default::default()
    });
    for _ in 0..(BROADCAST_CAPACITY + 8) {
        let _ = bus.publish_transient(&new_event("note:updated", None, ActorType::System));
    }
    let receipt = sub.fence_handle().request().unwrap();
    assert!(matches!(
        sub.recv_delivery().await,
        Some(Delivery::Lagged(8))
    ));
    let Some(Delivery::Fence(ack)) = sub.recv_delivery().await else {
        panic!("loss before fence")
    };
    ack.send(()).unwrap();
    receipt.await.unwrap();
}

#[tokio::test]
async fn private_history_change_only_notifies_matching_opted_in_chat() {
    use intent_core::repository_request::{
        RepositoryMonitorHistoryRecipient, RepositoryPrivateOutput,
    };
    use std::sync::Arc;
    struct History;
    impl RepositoryMonitorHistoryRecipient for History {
        fn scope<'a>(
            &'a self,
            body: intent_core::BoxFuture<'a, ()>,
        ) -> intent_core::BoxFuture<'a, ()> {
            body
        }
        fn bind_output(&self, _: String) -> Arc<dyn RepositoryPrivateOutput> {
            panic!("a history invalidation must not bind or expose any private output")
        }
        fn begin_generation(&self) {
            panic!("the bus does not read history")
        }
        fn retire(&self) {}
    }
    let (_tmp, bus) = bus().await;
    let mut ordinary = bus.subscribe(SubscriptionFilter::default());
    let mut matching = bus.subscribe_history(
        SubscriptionFilter::default(),
        "agent-original".into(),
        Arc::new(History),
    );
    let mut other = bus.subscribe_history(
        SubscriptionFilter::default(),
        "agent-other".into(),
        Arc::new(History),
    );
    let mut generic = bus.subscribe_history(
        SubscriptionFilter::default(),
        "agent-original".into(),
        Arc::new(History),
    );
    bus.notify_monitor_history("agent-original");
    let barrier = bus.publish_transient(&new_event("workspace:updated", None, ActorType::System));
    assert!(matches!(
        matching.recv_delivery().await,
        Some(Delivery::HistoryChanged)
    ));
    for sub in [&mut ordinary, &mut matching, &mut other] {
        let Some(Delivery::Batch(events)) = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv_delivery(),
        )
        .await
        .unwrap() else {
            panic!("only the matching opted-in subscriber may receive the private notification")
        };
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].id, barrier.id);
        assert!(sub.try_recv_delivery().is_none());
    }
    // Generic consumers cannot accidentally flatten a private notification.
    assert_eq!(generic.recv().await.unwrap()[0].id, barrier.id);
}

/// A quiet raw tail includes private envelopes, but gives a generic subscriber
/// neither their payload nor a public marker carrying their routing identity.
#[tokio::test]
async fn recovery_fence_covers_private_quiet_tail_without_projection() {
    use intent_core::repository_request::RepositoryMonitorEventSource;
    use std::sync::Arc;
    struct Source;
    impl RepositoryMonitorEventSource for Source {
        fn with_current(
            &self,
            action: &mut (dyn FnMut() -> intent_core::Result<()> + Send),
        ) -> intent_core::Result<()> {
            action()
        }
    }
    let (_tmp, bus) = bus().await;
    let mut ordinary = bus.subscribe(SubscriptionFilter::default());
    let mut filtered = bus.subscribe(SubscriptionFilter {
        event_types: vec!["file:*".into()],
        batch_window: Some(Duration::from_secs(60)),
        ..Default::default()
    });
    let public = bus.publish_transient(&new_event("file:changed", None, ActorType::System));
    let mut private = stored_event(
        "private-id",
        &new_event("note:updated", None, ActorType::System),
    );
    private.workspace_id = WorkspaceId::from("private-workspace");
    private.data = json!({"secret":"withheld"});
    bus.publish_monitor(private, None, Arc::new(Source))
        .unwrap();
    bus.notify_monitor_history("private-agent");
    for sub in [&mut ordinary, &mut filtered] {
        let receipt = sub.fence_handle().request().unwrap();
        let delivery = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv_delivery(),
        )
        .await
        .unwrap();
        assert!(
            matches!(delivery, Some(Delivery::Batch(ref batch)) if batch.len() == 1 && batch[0].id == public.id)
        );
        let Some(Delivery::Fence(ack)) = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv_delivery(),
        )
        .await
        .unwrap() else {
            panic!("private quiet tail must reach its fence without a public projection");
        };
        ack.send(()).unwrap();
        receipt.await.unwrap();
        assert!(sub.try_recv_delivery().is_none());
    }
    // Registration after a nonzero tail starts at that cursor. A following
    // private-only tail must not need a public event to release any receipt.
    let mut late = bus.subscribe(SubscriptionFilter::default());
    bus.notify_monitor_history("private-agent-only");
    for sub in [&mut ordinary, &mut filtered, &mut late] {
        let receipt = sub.fence_handle().request().unwrap();
        let Some(Delivery::Fence(ack)) = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv_delivery(),
        )
        .await
        .unwrap() else {
            panic!("private-only tail has no public marker");
        };
        ack.send(()).unwrap();
        receipt.await.unwrap();
        assert!(sub.try_recv_delivery().is_none());
    }
}

/// What one publisher could already see on the broadcast channel at the
/// instant its oneshot woke it: the waker runs synchronously inside the
/// writer's `oneshot::Sender::send`, so the ids drained here are exactly the
/// events broadcast BEFORE the publisher was released.
struct WakeProbe {
    brx: std::sync::Mutex<
        tokio::sync::broadcast::Receiver<std::sync::Arc<super::monitor_delivery::BroadcastEvent>>,
    >,
    visible_at_wake: std::sync::Mutex<Option<Vec<String>>>,
}

impl std::task::Wake for WakeProbe {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        let mut brx = self.brx.lock().unwrap();
        let mut ids = Vec::new();
        while let Ok(event) = brx.try_recv() {
            ids.push(event.id.clone());
        }
        self.visible_at_wake
            .lock()
            .unwrap()
            .get_or_insert_with(Vec::new)
            .extend(ids);
    }
}

/// Regression (intent-hq/intent#7296): a persisted event must be broadcast
/// BEFORE its publisher's oneshot resolves. On the multi-threaded runtime a
/// woken publisher resumes immediately on another worker; if the broadcast
/// still trailed the wake, the publisher's NEXT event — a transient
/// `chat:stream:delta` that skips the writer — could overtake it. That let an
/// agent's closing text reach `chat.subscribe` ahead of the parallel
/// `tool_result` it follows in the durable transcript, breaking the bus's
/// single-publisher ordering guarantee. Each publisher here records what was
/// broadcast at the exact moment it was woken (no timing involved).
#[tokio::test]
async fn persisted_event_is_broadcast_before_its_publisher_wakes() {
    use std::future::Future;

    let (btx, _keep) = tokio::sync::broadcast::channel(16);
    let btx = super::bus::RawBus::from(btx);
    let mut pending: Vec<super::bus::WriterRequest> = Vec::new();
    let mut stored = Vec::new();
    let mut publishers = Vec::new();
    for (idx, id) in ["evt-1", "evt-2"].into_iter().enumerate() {
        let ev = new_event("agent:tool:call", Some("agent-1"), ActorType::Agent);
        stored.push((
            stored_event(id, &ev),
            intent_store::EventLink::unchained((idx + 1) as intent_store::EventSeq),
        ));
        let (otx, mut orx) = tokio::sync::oneshot::channel::<intent_core::Result<Event>>();
        let probe = std::sync::Arc::new(WakeProbe {
            brx: std::sync::Mutex::new(btx.subscribe()),
            visible_at_wake: std::sync::Mutex::new(None),
        });
        let waker = std::task::Waker::from(probe.clone());
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(
            std::pin::Pin::new(&mut orx).poll(&mut cx).is_pending(),
            "publisher parks on its oneshot before the flush"
        );
        pending.push((ev, otx));
        publishers.push((id, orx, probe));
    }

    super::bus::flush_prepared(
        || {
            let stored = stored.clone();
            async move { Ok(stored) }
        },
        &mut pending,
        &btx,
        |_: &intent_core::Error| false,
    )
    .await;

    for (id, orx, probe) in publishers {
        let visible = probe
            .visible_at_wake
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| panic!("{id}'s publisher was woken"));
        assert!(
            visible.iter().any(|v| v == id),
            "{id} must already be broadcast when its publisher wakes (saw {visible:?}); \
             otherwise the publisher's next transient event can overtake it"
        );
        assert_eq!(orx.await.expect("resolved").expect("ok").id, id);
    }
}

/// A machine's hidden home record never publishes: its events, persisted
/// or transient, are neither stored nor broadcast, while another
/// workspace's still are.
#[tokio::test]
async fn home_record_events_are_never_published() {
    let (_tmp, bus) = bus().await;
    let mut sub = bus.subscribe(SubscriptionFilter::default());
    let mut tap = bus.subscribe_home_records();
    let hidden = WorkspaceId::new_home_record();
    let mut persisted = new_event("file:changed", None, ActorType::System);
    persisted.workspace_id = hidden.clone();
    bus.publish(&persisted).await.expect("publish");
    let mut transient = new_event("chat:stream:delta", None, ActorType::System);
    transient.workspace_id = hidden.clone();
    let _ = bus.publish_transient(&transient);
    let shown = bus
        .publish(&new_event("note:created", None, ActorType::System))
        .await
        .expect("publish");
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("recv timed out")
    .expect("subscription closed");
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].id, shown.id);
    // Only the machine's home relay sees them, in order, and nothing else.
    let tapped: Vec<String> = (0..2)
        .map(|_| tap.try_recv().expect("tapped").event_type.clone())
        .collect();
    assert_eq!(tapped, ["file:changed", "chat:stream:delta"]);
    assert!(
        tap.try_recv().is_err(),
        "another workspace's event was tapped"
    );
    let stored = bus
        .store()
        .query_events(&EventQuery {
            workspace_id: Some(hidden),
            ..Default::default()
        })
        .await
        .expect("query");
    assert!(stored.is_empty(), "{stored:?}");
}

/// Self-fence: once the tenant fence fired (or another process took the
/// tenant over), the store's `insert_events` fails `NotOwner` from
/// `begin_write`. The bus writer must treat that as permanent: one attempt,
/// the batch is neither retried, persisted nor broadcast, and the publisher
/// sees the error. (The store side is proven against Postgres in
/// `intent-store`'s `self_fence` tests.)
#[tokio::test(start_paused = true)]
async fn a_fenced_store_drops_the_batch_without_retry_or_broadcast() {
    let (btx, mut brx) = tokio::sync::broadcast::channel(16);
    let btx = super::bus::RawBus::from(btx);
    let (otx, orx) = tokio::sync::oneshot::channel();
    let ev = new_event("note:created", Some("agent-1"), ActorType::Agent);
    let mut pending: Vec<super::bus::WriterRequest> = vec![(ev, otx)];
    let not_owner = || {
        intent_core::Error::NotOwner(
            "tenant t: this process fenced itself (instance a at epoch 1) and no longer serves \
             it: lost; nothing was written"
                .to_owned(),
        )
    };
    assert!(!super::bus::is_transient_insert_error(&not_owner()));
    let attempts = std::cell::Cell::new(0u32);
    super::bus::flush_prepared(
        || {
            attempts.set(attempts.get() + 1);
            let e = not_owner();
            async move { Err(e) }
        },
        &mut pending,
        &btx,
        |_: &intent_core::Error| false,
    )
    .await;
    assert_eq!(attempts.get(), 1, "NotOwner is never retried");
    assert!(pending.is_empty());
    let resolved = orx.await.expect("oneshot resolved");
    assert!(resolved
        .expect_err("the publisher sees the failure")
        .to_string()
        .contains("fenced"),);
    assert!(
        matches!(
            brx.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ),
        "nothing is broadcast"
    );
}

/// F7: once this process's own fence fired, its refusal of a batch (the
/// `client:disconnected` of a connection a clean stop closed) is the
/// expected end of the tenant here, not an error: it is dropped like any
/// permanent failure, logged below WARN, and the publisher keeps the
/// `NotOwner` variant so it can tell the refusal apart. A refusal the
/// writer does not classify as the fence's own still logs at ERROR.
#[tokio::test(start_paused = true)]
async fn the_fences_own_refusal_is_dropped_quietly() {
    let warnings = crate::test_tracing::Warnings::default();
    let _guard = warnings.install();
    for own in [true, false] {
        let (btx, mut brx) = tokio::sync::broadcast::channel(16);
        let btx = super::bus::RawBus::from(btx);
        let (otx, orx) = tokio::sync::oneshot::channel();
        let ev = new_event("client:disconnected", None, ActorType::System);
        let mut pending: Vec<super::bus::WriterRequest> = vec![(ev, otx)];
        let attempts = std::cell::Cell::new(0u32);
        super::bus::flush_prepared(
            || {
                attempts.set(attempts.get() + 1);
                async {
                    Err(intent_core::Error::NotOwner(
                        "tenant t: this process fenced itself (instance a at epoch 1) and no \
                         longer serves it: the orchestrator is stopping; nothing was written"
                            .to_owned(),
                    ))
                }
            },
            &mut pending,
            &btx,
            |e: &intent_core::Error| own && matches!(e, intent_core::Error::NotOwner(_)),
        )
        .await;
        assert_eq!(attempts.get(), 1, "never retried");
        let resolved = orx
            .await
            .expect("oneshot resolved")
            .expect_err("the publisher sees the refusal");
        assert_eq!(
            matches!(resolved, intent_core::Error::NotOwner(_)),
            own,
            "{resolved:?}"
        );
        assert!(brx.try_recv().is_err(), "nothing is broadcast");
        let loud = warnings.containing("dropping batch");
        assert_eq!(loud.len(), usize::from(!own), "own={own}: {loud:?}");
    }
}

/// A public event as another process would have published it (N4 seam).
fn remote_event(id: &str, event_type: &str) -> Event {
    Event {
        id: id.into(),
        workspace_id: WorkspaceId::from("ws-1"),
        timestamp: "2026-01-01T00:00:00Z".into(),
        event_type: event_type.into(),
        actor: EventActor::default(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({}),
    }
}

/// A remote envelope injected on the fabric reaches an ordinary subscriber
/// with its stored seq, like a local one. A `local_origin_only` subscriber
/// skips it and still gets this process's next event.
#[tokio::test]
async fn remote_envelopes_reach_subscribers_unless_local_origin_only() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let (bus, fabric) = EventBus::with_remote_seam(store);
    let mut all = bus.subscribe(SubscriptionFilter {
        event_types: vec!["file:*".into()],
        ..Default::default()
    });
    let mut local = bus.subscribe(SubscriptionFilter {
        event_types: vec!["file:*".into()],
        local_origin_only: true,
        ..Default::default()
    });

    fabric.inject_remote(remote_event("remote-1", "file:changed"), Some(41), "proc-b");
    let local_event = bus.publish_transient(&new_event("file:changed", None, ActorType::System));

    let wait = intentd_test_support::test_timeout(Duration::from_secs(5));
    let (batch, seq) = timeout(wait, all.recv_batch_with_seq())
        .await
        .expect("remote delivery timed out")
        .expect("subscription open");
    assert_eq!(batch[0].id, "remote-1");
    assert_eq!(seq, Some(41), "a remote durable event keeps its seq");
    let batch = timeout(wait, all.recv())
        .await
        .expect("local")
        .expect("open");
    assert_eq!(batch[0].id, local_event.id);

    let batch = timeout(wait, local.recv())
        .await
        .expect("local")
        .expect("open");
    assert_eq!(
        batch.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
        vec![local_event.id.as_str()],
        "a local-origin-only subscriber must skip the remote envelope"
    );
}

#[tokio::test]
async fn fanout_shares_single_arc_event_across_subscribers() {
    use std::sync::Arc;

    let (_tmp, bus) = bus().await;
    let mut sub_immediate_a = bus.subscribe(SubscriptionFilter::default());
    let mut sub_immediate_b = bus.subscribe(SubscriptionFilter::default());
    let mut sub_batched = bus.subscribe(SubscriptionFilter {
        batch_window: Some(Duration::from_millis(10)),
        ..Default::default()
    });
    let wait = intentd_test_support::test_timeout(Duration::from_secs(2));

    // Transient event fanout shares one Arc<Event> across all subscribers.
    let transient = bus.publish_transient(&new_event("chat:stream:delta", None, ActorType::Agent));
    let a = timeout(wait, sub_immediate_a.recv_shared())
        .await
        .unwrap()
        .unwrap();
    let b = timeout(wait, sub_immediate_b.recv_shared())
        .await
        .unwrap()
        .unwrap();
    let c = timeout(wait, sub_batched.recv_shared())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a[0].id, transient.id);
    assert!(
        Arc::ptr_eq(&a[0], &b[0]),
        "unbatched subscribers share the same Arc<Event>"
    );
    assert!(
        Arc::ptr_eq(&a[0], &c[0]),
        "batched subscriber shares the same Arc<Event>"
    );

    // Persisted event fanout also shares one Arc<Event> across all subscribers.
    let persisted = bus
        .publish(&new_event("note:updated", Some("u1"), ActorType::User))
        .await
        .unwrap();
    let pa = timeout(wait, sub_immediate_a.recv_shared())
        .await
        .unwrap()
        .unwrap();
    let pb = timeout(wait, sub_immediate_b.recv_shared())
        .await
        .unwrap()
        .unwrap();
    let pc = timeout(wait, sub_batched.recv_shared())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pa[0].id, persisted.id);
    assert!(Arc::ptr_eq(&pa[0], &pb[0]));
    assert!(Arc::ptr_eq(&pa[0], &pc[0]));
}
