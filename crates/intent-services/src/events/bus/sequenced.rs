//! [`SequencedFabric`]: the local ring behind a per-tenant [`Sequencer`],
//! so envelopes of other processes join this process's in one order.
//!
//! The transport (NATS in the orchestrator, an in-process hub in tests)
//! sits on both sides: it drains the [`Outbound`] queue this fabric fills
//! and feeds what other processes sent into [`SequencedFabric::receive`].
//! A driver task does the log reads the sequencer asks for (gap repair,
//! and polling while the transport is disconnected) against the primary
//! ([`EventLog`]).
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use intent_core::{Event, Result};
use intent_store::{EventSeq, Store};
#[cfg(feature = "nats")]
use tokio::sync::watch;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::time::Instant;

use super::fabric::{EventFabric, LocalFabric, RawSubscription};
use super::fence::{FenceRequest, FenceSource};
use super::sequencer::{
    LogProgress, Outbound, RemoteBody, Sequencer, Work, REPAIR_CAP, REPAIR_PAGE,
};
use super::BroadcastEvent;

/// A log read's future.
pub(crate) type LogFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// The durable event log the sequencer repairs from. Reads must go to the
/// primary: a lagging replica could miss committed events.
pub(crate) trait EventLog: Send + Sync + 'static {
    /// Up to `limit` events after `after`, in seq order.
    fn events_after(&self, after: EventSeq, limit: i64) -> LogFuture<'_, Vec<(Event, EventSeq)>>;
    /// The log's head seq.
    fn max_event_seq(&self) -> LogFuture<'_, EventSeq>;
}

impl EventLog for Store {
    fn events_after(&self, after: EventSeq, limit: i64) -> LogFuture<'_, Vec<(Event, EventSeq)>> {
        Box::pin(Store::events_after(self, after, limit))
    }

    fn max_event_seq(&self) -> LogFuture<'_, EventSeq> {
        Box::pin(Store::max_event_seq(self))
    }
}

/// First backoff after a failed log read; doubles up to
/// [`REPAIR_BACKOFF_CAP`].
const REPAIR_BACKOFF: Duration = Duration::from_millis(100);
const REPAIR_BACKOFF_CAP: Duration = Duration::from_secs(5);

/// Minimum interval between outbound-overflow WARNs.
const OVERFLOW_WARN_INTERVAL: Duration = Duration::from_secs(10);

struct Core {
    state: Mutex<Sequencer>,
    ring: LocalFabric,
    outbound: mpsc::Sender<Outbound>,
    wake: Arc<Notify>,
    dropped_outbound: AtomicU64,
    overflow_warned: Mutex<Option<Instant>>,
    /// Dropped with the fabric: the transport's tasks stop on it.
    #[cfg(feature = "nats")]
    closed: watch::Sender<()>,
}

impl Drop for Core {
    fn drop(&mut self) {
        // Stop the driver.
        self.wake.notify_one();
    }
}

impl FenceSource for Core {
    fn fence(
        &self,
        tx: &mpsc::Sender<FenceRequest>,
    ) -> std::result::Result<oneshot::Receiver<()>, &'static str> {
        self.state.lock().expect("sequencer").fence(tx, &self.ring)
    }
}

impl Core {
    fn send_outbound(&self, outbound: Outbound) {
        if self.outbound.try_send(outbound).is_ok() {
            return;
        }
        // Full or closed: the `oseq` is spent, so receivers see the gap.
        let dropped = self.dropped_outbound.fetch_add(1, Ordering::Relaxed) + 1;
        let mut warned = self.overflow_warned.lock().expect("overflow warn");
        let now = Instant::now();
        if warned.is_none_or(|at| now >= at + OVERFLOW_WARN_INTERVAL) {
            *warned = Some(now);
            tracing::warn!(
                dropped,
                "event fabric outbound queue full; envelope not sent to other processes"
            );
        }
    }
}

/// See the module docs. Cheap to clone.
#[derive(Clone)]
pub(crate) struct SequencedFabric {
    core: Arc<Core>,
}

impl SequencedFabric {
    /// A fabric over a ring of `capacity` envelopes that queues envelopes
    /// for other processes on `outbound`. Durable envelopes wait until
    /// [`Self::start`] sets the cursor, so the transport can subscribe (and
    /// buffer) first.
    pub(crate) fn new(capacity: usize, outbound: mpsc::Sender<Outbound>, connected: bool) -> Self {
        Self {
            core: Arc::new(Core {
                state: Mutex::new(Sequencer::new(connected, Instant::now())),
                ring: LocalFabric::with_capacity(capacity),
                outbound,
                wake: Arc::new(Notify::new()),
                dropped_outbound: AtomicU64::new(0),
                overflow_warned: Mutex::new(None),
                #[cfg(feature = "nats")]
                closed: watch::channel(()).0,
            }),
        }
    }

    /// Set the cursor to the log's head and start the driver task, which
    /// stops when the last clone of this fabric is dropped.
    ///
    /// # Errors
    /// When the log's head cannot be read.
    pub(crate) async fn start(&self, log: Arc<dyn EventLog>) -> Result<()> {
        let head = log.max_event_seq().await?;
        self.core
            .state
            .lock()
            .expect("sequencer")
            .init(head, &self.core.ring, Instant::now());
        intent_core::spawn_daemon(drive(
            Arc::downgrade(&self.core),
            Arc::clone(&self.core.wake),
            log,
        ));
        Ok(())
    }

    /// Take one envelope another process of the tenant sent.
    pub(crate) fn receive(&self, origin: &Arc<str>, oseq: u64, body: RemoteBody) {
        self.core.state.lock().expect("sequencer").remote(
            origin,
            oseq,
            body,
            &self.core.ring,
            Instant::now(),
        );
        self.core.wake.notify_one();
    }

    /// The transport connected or disconnected.
    pub(crate) fn set_connected(&self, connected: bool) {
        self.core.state.lock().expect("sequencer").set_connected(
            connected,
            &self.core.ring,
            Instant::now(),
        );
        self.core.wake.notify_one();
    }

    /// A handle that does not keep the fabric alive.
    #[cfg(feature = "nats")]
    pub(crate) fn downgrade(&self) -> WeakSequencedFabric {
        WeakSequencedFabric {
            core: Arc::downgrade(&self.core),
        }
    }

    /// Resolves once the last clone of this fabric is dropped.
    #[cfg(feature = "nats")]
    pub(crate) fn closed(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut closed = self.core.closed.subscribe();
        async move {
            // Only the sender's drop ends this wait: nothing sends.
            while closed.changed().await.is_ok() {}
        }
    }

    /// Envelopes not sent to other processes because the outbound queue
    /// was full or closed.
    #[cfg(test)]
    pub(crate) fn dropped_outbound(&self) -> u64 {
        self.core.dropped_outbound.load(Ordering::Relaxed)
    }
}

/// See `SequencedFabric::downgrade`.
#[cfg(feature = "nats")]
#[derive(Clone)]
pub(crate) struct WeakSequencedFabric {
    core: Weak<Core>,
}

#[cfg(feature = "nats")]
impl WeakSequencedFabric {
    /// The fabric, while any clone of it lives.
    pub(crate) fn upgrade(&self) -> Option<SequencedFabric> {
        self.core.upgrade().map(|core| SequencedFabric { core })
    }
}

impl EventFabric for SequencedFabric {
    fn publish(&self, envelope: Arc<BroadcastEvent>) {
        // The local ring first, then the other processes: the outbound
        // send stays under the lock so `oseq` order is send order.
        let mut state = self.core.state.lock().expect("sequencer");
        if let Some(outbound) = state.local(envelope, &self.core.ring, Instant::now()) {
            self.core.send_outbound(outbound);
        }
        let waits = state.next_wake().is_some();
        drop(state);
        if waits {
            self.core.wake.notify_one();
        }
    }

    fn receiver(&self) -> RawSubscription {
        let source: Arc<dyn FenceSource> = self.core.clone();
        self.core.ring.receiver_fenced_by(Arc::downgrade(&source))
    }

    fn receiver_count(&self) -> usize {
        EventFabric::receiver_count(&self.core.ring)
    }

    #[cfg(test)]
    fn undelivered(&self) -> usize {
        EventFabric::undelivered(&self.core.ring)
    }
}

/// The driver: sleep until the sequencer has log work, do it, repeat.
async fn drive(core: Weak<Core>, wake: Arc<Notify>, log: Arc<dyn EventLog>) {
    let mut backoff = REPAIR_BACKOFF;
    loop {
        let next = {
            let Some(core) = core.upgrade() else { return };
            let state = core.state.lock().expect("sequencer");
            let now = Instant::now();
            state.due(now).ok_or_else(|| state.next_wake())
        };
        match next {
            Ok(work) => match run(&core, log.as_ref(), work).await {
                Ok(()) => backoff = REPAIR_BACKOFF,
                Err(error) => {
                    tracing::warn!(%error, ?work, "event fabric log read failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(REPAIR_BACKOFF_CAP);
                }
            },
            Err(Some(at)) => {
                tokio::select! {
                    () = wake.notified() => {}
                    () = tokio::time::sleep_until(at) => {}
                }
            }
            Err(None) => wake.notified().await,
        }
    }
}

async fn run(core: &Weak<Core>, log: &dyn EventLog, work: Work) -> Result<()> {
    match work {
        Work::Repair { after, upto } => repair(core, log, after, upto).await,
        Work::Poll { repair: range } => {
            let head = log.max_event_seq().await?;
            if let Some((after, upto)) = range {
                repair(core, log, after, upto).await?;
            }
            if let Some(core) = core.upgrade() {
                core.state
                    .lock()
                    .expect("sequencer")
                    .polled(head, Instant::now());
            }
            Ok(())
        }
    }
}

/// Read the log after `after` up to `upto` in pages; past [`REPAIR_CAP`]
/// rows, give up and jump to the log's head.
async fn repair(
    core: &Weak<Core>,
    log: &dyn EventLog,
    after: EventSeq,
    upto: EventSeq,
) -> Result<()> {
    let page_rows = usize::try_from(REPAIR_PAGE).expect("page size");
    let mut after = after;
    let mut read = 0usize;
    loop {
        let page = log.events_after(after, REPAIR_PAGE).await?;
        read += page.len();
        let exhausted = page.len() < page_rows;
        {
            let Some(strong) = core.upgrade() else {
                return Ok(());
            };
            let progress = strong.state.lock().expect("sequencer").apply_log(
                page,
                upto,
                exhausted,
                &strong.ring,
                Instant::now(),
            );
            match progress {
                LogProgress::Done => return Ok(()),
                LogProgress::More(next) => after = next,
            }
        }
        if read >= REPAIR_CAP {
            let head = log.max_event_seq().await?;
            tracing::warn!(
                read,
                head,
                "event fabric repair hit its cap; jumping to the log head"
            );
            if let Some(strong) = core.upgrade() {
                strong
                    .state
                    .lock()
                    .expect("sequencer")
                    .jump(head, &strong.ring, Instant::now());
            }
            return Ok(());
        }
    }
}

/// A log in memory for the fabric's tests.
#[cfg(test)]
pub(crate) mod testing {
    use super::{EventLog, LogFuture};
    use intent_core::{Event, Result};
    use intent_store::{EventLink, EventSeq};
    use std::sync::Mutex;

    #[derive(Default)]
    pub(crate) struct FakeLog {
        rows: Mutex<Vec<(Event, EventSeq)>>,
    }

    impl FakeLog {
        /// Commit `id` as the next event: returns its link.
        pub(crate) fn commit(&self, id: &str, seq: EventSeq) -> EventLink {
            self.commit_event(event(id), seq)
        }

        /// Commit `event` as the next event: returns its link.
        pub(crate) fn commit_event(&self, event: Event, seq: EventSeq) -> EventLink {
            let mut rows = self.rows.lock().unwrap();
            let prev = rows.last().map_or(0, |(_, seq)| *seq);
            assert!(seq > prev);
            rows.push((event, seq));
            EventLink {
                seq,
                prev: Some(prev),
            }
        }
    }

    impl EventLog for FakeLog {
        fn events_after(
            &self,
            after: EventSeq,
            limit: i64,
        ) -> LogFuture<'_, Vec<(Event, EventSeq)>> {
            let rows = self
                .rows
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, seq)| *seq > after)
                .take(usize::try_from(limit).unwrap())
                .cloned()
                .collect();
            Box::pin(async move { Ok(rows) })
        }

        fn max_event_seq(&self) -> LogFuture<'_, EventSeq> {
            let head = self.rows.lock().unwrap().last().map_or(0, |(_, seq)| *seq);
            Box::pin(async move { Result::Ok(head) })
        }
    }

    pub(crate) fn event(id: &str) -> Event {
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
}

#[cfg(test)]
#[path = "sequenced_tests.rs"]
mod tests;
