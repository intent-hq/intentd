//! The event transport seam under [`super::EventBus`].
//!
//! [`EventBus`](super::EventBus) owns everything above the transport: the
//! durable writer (append-then-broadcast), attribution, filtering, batching,
//! fences and [`Delivery::Lagged`](super::Delivery::Lagged). An
//! [`EventFabric`] owns only the raw ring the writer and the transient
//! publishers put envelopes on and every subscription's delivery task reads.
//! [`LocalFabric`] is the in-process `tokio::broadcast` ring every build
//! uses. The orchestrator's NATS fabric (`nats` feature) is a
//! `SequencedFabric` over a [`LocalFabric`]: it joins
//! other processes' envelopes to this process's in one order, without
//! touching the bus or its consumers.
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{broadcast, mpsc};

use super::fence::{FenceHandle, FenceRequest, FenceSource};
#[cfg(any(test, feature = "nats"))]
use super::sequencer::Ring;
use super::BroadcastEvent;

/// What one subscription reads from a fabric: the raw receiver, the raw
/// cursor at registration (the count of envelopes published before it), the
/// subscription's [`FenceHandle`], and the receiving side of its fence
/// controls. The bus's delivery task consumes all four unchanged.
pub(crate) type RawSubscription = (
    broadcast::Receiver<Arc<BroadcastEvent>>,
    u128,
    FenceHandle,
    mpsc::Receiver<FenceRequest>,
);

/// The raw transport under [`super::EventBus`].
///
/// # Contract
///
/// 1. **Order.** Envelopes passed to [`Self::publish`] reach every receiver
///    in publish order. The bus's single-publisher guarantee (a persisted
///    event is on the ring before its publisher wakes) depends on `publish`
///    having placed the envelope before it returns. "Placed" means in the
///    fabric's total order: a networked fabric may hold a durable event
///    until the other processes' earlier events arrive, but the publisher's
///    next envelope queues behind it and can never overtake it.
/// 2. **Cursor.** The cursor in [`Self::receiver`] and the boundary a
///    [`FenceHandle::request`] captures count raw envelopes in the same
///    sequence the receiver yields, so a fence completes exactly after every
///    envelope published before it. Registration and publication must be
///    atomic with respect to that count. A fence requested while this
///    process's envelopes wait is captured when the last of them is placed.
/// 3. **Loss.** A receiver that falls behind reports
///    `RecvError::Lagged(n)`; the bus turns that into
///    [`Delivery::Lagged`](super::Delivery::Lagged) and consumers recover
///    from the durable log. A networked fabric that loses another process's
///    envelopes places a [`BroadcastEvent::Lost`] marker, which the bus
///    reports the same way. A fabric never drops silently.
///
/// # Local-only lanes
///
/// [`BroadcastEvent::Monitor`] carries an `Arc<dyn
/// RepositoryMonitorEventSource>` and is not serializable;
/// [`BroadcastEvent::HistoryChanged`] addresses in-process qualified
/// recipients. Both are local-only: a non-local fabric must still deliver
/// them to this process's receivers, in order with the public envelopes, and
/// must never send them off the process. The machine home-record tap
/// ([`super::EventBus::subscribe_home_records`]) is not on the fabric at
/// all; it stays an in-process channel on the bus.
///
/// Local-only loses nothing a client could receive today: both lanes'
/// recipients (`events.subscribe`'s monitor recipient, `chat.subscribe`'s
/// history recipient) come from the native repository wire, which needs the
/// store's repository lifecycle observer, and a Postgres store (every
/// process of a multi-process tenant) refuses it; `chat.subscribe` is also
/// refused on a replica. Pinned by the orchestrator's
/// `replica_mode::no_process_of_a_postgres_tenant_has_a_monitor_recipient`.
/// Two changes need these lanes carried across processes first, with the
/// receiving process re-checking authority itself: enabling the repository
/// lifecycle observer on Postgres, or serving `chat.subscribe` on a replica.
pub(crate) trait EventFabric: Send + Sync + 'static {
    /// Put one envelope on the ring for every live receiver.
    fn publish(&self, envelope: Arc<BroadcastEvent>);

    /// Register a new receiver at the current raw tail.
    fn receiver(&self) -> RawSubscription;

    /// Number of live receivers.
    fn receiver_count(&self) -> usize;

    /// Taken by the bus writer before it inserts a batch and dropped after
    /// it published the batch: a networked fabric does not place a log
    /// copy of a row this process may still publish itself.
    fn commit_ticket(&self) -> CommitTicket {
        CommitTicket::none()
    }

    /// Whether this fabric forwards events across processes (e.g. NATS)
    /// rather than delivering only within this process.
    fn is_networked(&self) -> bool {
        false
    }

    /// Envelopes not yet read by every live receiver.
    #[cfg(test)]
    fn undelivered(&self) -> usize;
}

/// See [`EventFabric::commit_ticket`]. Held while it lives.
#[must_use]
pub(crate) struct CommitTicket {
    _guard: Option<Box<dyn Send + Sync>>,
}

impl CommitTicket {
    /// A ticket that holds nothing back.
    pub(crate) fn none() -> Self {
        Self { _guard: None }
    }

    /// A ticket held until `guard` is dropped.
    #[cfg(any(test, feature = "nats"))]
    pub(crate) fn holding(guard: impl Send + Sync + 'static) -> Self {
        Self {
            _guard: Some(Box::new(guard)),
        }
    }
}

impl<T: EventFabric + ?Sized> EventFabric for Arc<T> {
    fn publish(&self, envelope: Arc<BroadcastEvent>) {
        (**self).publish(envelope);
    }

    fn receiver(&self) -> RawSubscription {
        (**self).receiver()
    }

    fn receiver_count(&self) -> usize {
        (**self).receiver_count()
    }

    fn commit_ticket(&self) -> CommitTicket {
        (**self).commit_ticket()
    }

    fn is_networked(&self) -> bool {
        (**self).is_networked()
    }

    #[cfg(test)]
    fn undelivered(&self) -> usize {
        (**self).undelivered()
    }
}

/// The in-process fabric: one `tokio::broadcast` ring plus the raw cursor.
/// Publication and subscription registration share one short synchronous
/// lock. A captured cursor counts raw deliveries, including filtered
/// transient events.
#[derive(Clone)]
pub(crate) struct LocalFabric {
    sender: broadcast::Sender<Arc<BroadcastEvent>>,
    tail: Arc<Mutex<u128>>,
}

impl LocalFabric {
    /// A ring of `capacity` envelopes.
    ///
    /// # Panics
    /// Panics when `capacity` is zero.
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self::from(broadcast::channel(capacity).0)
    }

    pub(super) fn send(&self, event: Arc<BroadcastEvent>) {
        let mut tail = self.tail.lock().expect("raw bus cursor");
        *tail += 1;
        let _ = self.sender.send(event);
    }

    pub(super) fn receiver(&self) -> RawSubscription {
        let source: Arc<dyn FenceSource> = self.tail.clone();
        self.receiver_fenced_by(Arc::downgrade(&source))
    }

    /// A receiver at the current raw tail whose fences go through `source`
    /// (a sequenced fabric's order rather than this ring's raw cursor).
    pub(super) fn receiver_fenced_by(&self, source: Weak<dyn FenceSource>) -> RawSubscription {
        let tail = self.tail.lock().expect("raw bus cursor");
        let receiver = self.sender.subscribe();
        let (tx, rx) = mpsc::channel(64);
        (receiver, *tail, FenceHandle::new(source, tx), rx)
    }

    /// The raw cursor: envelopes sent so far.
    #[cfg(any(test, feature = "nats"))]
    pub(super) fn tail(&self) -> u128 {
        *self.tail.lock().expect("raw bus cursor")
    }
}

/// A sequencer places envelopes straight on the ring.
#[cfg(any(test, feature = "nats"))]
impl Ring for LocalFabric {
    fn place(&self, envelope: Arc<BroadcastEvent>) {
        self.send(envelope);
    }

    fn tail(&self) -> u128 {
        LocalFabric::tail(self)
    }
}

impl From<broadcast::Sender<Arc<BroadcastEvent>>> for LocalFabric {
    fn from(sender: broadcast::Sender<Arc<BroadcastEvent>>) -> Self {
        Self {
            sender,
            tail: Arc::new(Mutex::new(0)),
        }
    }
}

/// Test seam for consumers of remote events: put an envelope on this ring as
/// a networked fabric would after receiving it from process `origin`. It
/// goes through [`EventFabric::publish`], so order, cursor and fences count
/// it like any other envelope.
#[cfg(test)]
impl LocalFabric {
    pub(crate) fn inject_remote(
        &self,
        event: intent_core::Event,
        seq: Option<intent_store::EventSeq>,
        origin: &str,
    ) {
        EventFabric::publish(
            self,
            Arc::new(BroadcastEvent::Public(
                Arc::new(event),
                seq.map(intent_store::EventLink::unchained),
                crate::events::monitor_delivery::EnvelopeOrigin::Remote(origin.into()),
            )),
        );
    }
}

/// Test-only: a raw send through the sender skips the tail counter that
/// fences rely on.
#[cfg(test)]
impl std::ops::Deref for LocalFabric {
    type Target = broadcast::Sender<Arc<BroadcastEvent>>;
    fn deref(&self) -> &Self::Target {
        &self.sender
    }
}

impl EventFabric for LocalFabric {
    fn publish(&self, envelope: Arc<BroadcastEvent>) {
        // Only this process's subscribers see the envelope: accepted
        // owner-local state for stage C (`request_scope`).
        intent_core::request_scope::accepted_owner_local("event_fanout");
        self.send(envelope);
    }

    fn receiver(&self) -> RawSubscription {
        // A subscription on this process's ring only: accepted owner-local
        // state for stage C (`request_scope`).
        intent_core::request_scope::accepted_owner_local("event_fanout");
        LocalFabric::receiver(self)
    }

    fn receiver_count(&self) -> usize {
        self.sender.receiver_count()
    }

    #[cfg(test)]
    fn undelivered(&self) -> usize {
        self.sender.len()
    }
}

/// The fabric contract (see [`EventFabric`]) as checks every
/// implementation runs.
#[cfg(test)]
pub(crate) mod contract {
    use super::*;
    use intent_core::Event;

    pub(crate) fn event(id: &str) -> Arc<BroadcastEvent> {
        Arc::new(BroadcastEvent::Public(
            Arc::new(Event {
                id: id.into(),
                workspace_id: intent_core::WorkspaceId::from("ws-a"),
                timestamp: "now".into(),
                event_type: "file:changed".into(),
                actor: intent_core::EventActor::default(),
                session_id: None,
                correlation_id: None,
                parent_event_id: None,
                metadata: None,
                data: serde_json::json!({}),
            }),
            None,
            crate::events::monitor_delivery::EnvelopeOrigin::Local,
        ))
    }

    /// Through the trait object the bus holds, a receiver starts at the raw
    /// tail and sees later envelopes in publish order.
    pub(crate) async fn cursor_counts_prior_publishes_and_preserves_order(
        fabric: Arc<dyn EventFabric>,
    ) {
        fabric.publish(event("before"));
        let (mut rx, cursor, _fence, _controls) = fabric.receiver();
        assert_eq!(cursor, 1, "cursor counts envelopes published before");
        assert_eq!(fabric.receiver_count(), 1);
        fabric.publish(event("a"));
        fabric.publish(event("b"));
        assert_eq!(fabric.undelivered(), 2);
        assert_eq!(rx.recv().await.unwrap().id, "a");
        assert_eq!(rx.recv().await.unwrap().id, "b");
        drop(rx);
        assert_eq!(fabric.receiver_count(), 0);
    }

    /// A fence captured through the trait object resolves against the same
    /// cursor the fabric advances on publish.
    pub(crate) fn fence_boundary_tracks_publishes(fabric: &dyn EventFabric) {
        let (_rx, _cursor, fence, mut controls) = fabric.receiver();
        fabric.publish(event("a"));
        fabric.publish(event("b"));
        let _receipt = fence.request().expect("fence queued");
        let request = controls.try_recv().expect("fence request");
        assert_eq!(request.boundary, 2);
    }
}

#[cfg(test)]
mod tests {
    use super::contract;
    use super::*;

    #[tokio::test]
    async fn local_fabric_cursor_counts_prior_publishes_and_preserves_order() {
        contract::cursor_counts_prior_publishes_and_preserves_order(Arc::new(
            LocalFabric::with_capacity(8),
        ))
        .await;
    }

    #[test]
    fn local_fabric_fence_boundary_tracks_publishes() {
        contract::fence_boundary_tracks_publishes(&LocalFabric::with_capacity(8));
    }
}
