//! Private raw-delivery receipts. Controls never occupy the broadcast ring.
use super::{Delivery, Event, QueuedDelivery};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{mpsc, oneshot};

/// Where a fence captures its boundary: the fabric's total order.
pub(super) trait FenceSource: Send + Sync {
    /// Queue a fence request on `tx` whose boundary counts every envelope
    /// this process put in the fabric's order before it.
    ///
    /// # Errors
    /// When the subscription's bounded control queue is full or closed.
    fn fence(&self, tx: &mpsc::Sender<FenceRequest>)
        -> Result<oneshot::Receiver<()>, &'static str>;
}

/// A ring whose raw cursor is its whole order ([`super::LocalFabric`]).
impl FenceSource for Mutex<u128> {
    fn fence(
        &self,
        tx: &mpsc::Sender<FenceRequest>,
    ) -> Result<oneshot::Receiver<()>, &'static str> {
        let boundary = *self.lock().expect("raw bus cursor");
        let (ack, receipt) = oneshot::channel();
        tx.try_send(FenceRequest { boundary, ack })
            .map_err(|_| "fence queue unavailable")?;
        Ok(receipt)
    }
}

pub(crate) struct FenceRequest {
    pub(super) boundary: u128,
    pub(super) ack: oneshot::Sender<()>,
}

/// A bounded, nonblocking control handle for one subscription. It does not keep
/// the source bus alive. A receipt completes only when the consumer acknowledges
/// its ordered `Delivery::Fence`, never just because the raw worker caught up.
#[derive(Clone)]
pub struct FenceHandle {
    source: Weak<dyn FenceSource>,
    tx: mpsc::Sender<FenceRequest>,
}

impl FenceHandle {
    /// A handle over a fabric's order and one subscription's control queue.
    pub(super) fn new(source: Weak<dyn FenceSource>, tx: mpsc::Sender<FenceRequest>) -> Self {
        Self { source, tx }
    }

    /// Request an in-band receipt after every envelope this process put in
    /// the fabric's order so far. On a networked fabric, a fence requested
    /// while local envelopes wait for a missing remote event is queued
    /// behind them; it never waits for remote events still in flight.
    ///
    /// # Errors
    /// Fails if the source/subscription closed or its bounded control queue is full.
    ///
    /// # Panics
    /// Panics if the fabric's lock is poisoned.
    pub fn request(&self) -> Result<oneshot::Receiver<()>, &'static str> {
        // Fences this process's ring only: accepted owner-local state for
        // stage C (`request_scope`).
        intent_core::request_scope::accepted_owner_local("event_fanout");
        let source = self.source.upgrade().ok_or("source closed")?;
        source.fence(&self.tx)
    }
}

pub(super) async fn flush_fence(
    request: FenceRequest,
    buffer: &mut Vec<Arc<Event>>,
    buffer_max_seq: &mut Option<intent_store::EventSeq>,
    out: &mpsc::Sender<QueuedDelivery>,
) -> bool {
    if request.ack.is_closed() {
        return true;
    }
    if !buffer.is_empty()
        && out
            .send(QueuedDelivery {
                delivery: Delivery::Batch(std::mem::take(buffer)),
                max_seq: buffer_max_seq.take(),
            })
            .await
            .is_err()
    {
        return false;
    }
    out.send(QueuedDelivery::other(Delivery::Fence(request.ack)))
        .await
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::super::{BroadcastEvent, RawBus};
    use super::*;
    use std::future::Future as _;
    use std::sync::Arc;
    use std::task::{Context, Waker};
    use std::time::Duration;
    use tokio::sync::broadcast;

    #[tokio::test(start_paused = true)]
    async fn recovery_cancelled_fence_preserves_batch_deadline() {
        let raw = RawBus::from(broadcast::channel(4).0);
        let (rx, observed, controls, requests) = raw.receiver();
        let (out, mut deliveries) = mpsc::channel(4);
        let window = Duration::from_secs(60);
        let filter = crate::events::SubscriptionFilter {
            batch_window: Some(window),
            ..Default::default()
        };
        let worker = super::super::delivery_task(rx, filter, out, observed, requests, None, None);
        tokio::pin!(worker);
        let event = Event {
            id: "buffered".into(),
            workspace_id: intent_core::WorkspaceId::from("ws-a"),
            timestamp: "now".into(),
            event_type: "file:changed".into(),
            actor: intent_core::EventActor::default(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: serde_json::json!({}),
        };
        raw.send(Arc::new(BroadcastEvent::Public(
            Arc::new(event),
            None,
            crate::events::monitor_delivery::EnvelopeOrigin::Local,
        )));
        assert!(worker
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        assert!(deliveries.try_recv().is_err());
        drop(controls.request().unwrap());
        assert!(worker
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        tokio::time::advance(window).await;
        assert!(worker
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        assert!(
            matches!(
                deliveries.try_recv(),
                Ok(QueuedDelivery {
                    delivery: Delivery::Batch(batch),
                    ..
                }) if batch.len() == 1
            ),
            "cancelled fence must leave the ordinary batch timer armed"
        );
    }
}
