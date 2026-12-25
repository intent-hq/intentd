//! [`SequencedFabric`]: the local ring behind a per-tenant [`Sequencer`],
//! so envelopes of other processes join this process's in one order.
//!
//! The transport (NATS in the orchestrator, an in-process hub in tests)
//! sits on both sides: it drains the [`Outbound`] queue this fabric fills
//! and feeds what other processes sent into [`SequencedFabric::receive`].
//! A driver task does the log reads the sequencer asks for (gap repair,
//! polls and tail checks) against the primary ([`EventLog`]). Before it
//! hands a page to the sequencer it waits until every event of this
//! process the page may hold has been published: the domain writes that
//! held the tenant's writer slot ([`EventLog::local_writes_settled`]) and
//! the bus writer's batches that started before the read
//! ([`EventFabric::commit_ticket`]). So a log copy is never placed for an
//! event this process is about to publish.
use std::collections::BTreeSet;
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

use super::fabric::{CommitTicket, EventFabric, LocalFabric, RawSubscription};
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
    /// Resolves once every write of this process that could hold an event
    /// committed by now has handed its events to the bus.
    fn local_writes_settled(&self) -> LogFuture<'_, ()>;
}

impl EventLog for Store {
    fn events_after(&self, after: EventSeq, limit: i64) -> LogFuture<'_, Vec<(Event, EventSeq)>> {
        Box::pin(Store::events_after(self, after, limit))
    }

    fn max_event_seq(&self) -> LogFuture<'_, EventSeq> {
        Box::pin(Store::max_event_seq(self))
    }

    fn local_writes_settled(&self) -> LogFuture<'_, ()> {
        Box::pin(Store::local_writers_settled(self))
    }
}

/// The bus writer's batches in flight, numbered in start order.
#[derive(Default)]
struct Commits {
    state: Mutex<(u64, BTreeSet<u64>)>,
    done: Notify,
}

impl Commits {
    fn begin(self: &Arc<Self>) -> CommitGuard {
        let mut state = self.state.lock().expect("commits");
        let id = state.0;
        state.0 += 1;
        state.1.insert(id);
        CommitGuard {
            commits: Arc::clone(self),
            id,
        }
    }

    /// The number the next batch will take.
    fn next(&self) -> u64 {
        self.state.lock().expect("commits").0
    }

    /// Resolves once every batch numbered below `barrier` has ended.
    async fn ended_before(&self, barrier: u64) {
        loop {
            let done = self.done.notified();
            tokio::pin!(done);
            done.as_mut().enable();
            let open = self.state.lock().expect("commits").1.first().copied();
            if open.is_none_or(|first| first >= barrier) {
                return;
            }
            done.await;
        }
    }
}

struct CommitGuard {
    commits: Arc<Commits>,
    id: u64,
}

impl Drop for CommitGuard {
    fn drop(&mut self) {
        self.commits
            .state
            .lock()
            .expect("commits")
            .1
            .remove(&self.id);
        self.commits.done.notify_waiters();
    }
}

/// First backoff after a failed log read; doubles up to
/// [`REPAIR_BACKOFF_CAP`].
const REPAIR_BACKOFF: Duration = Duration::from_millis(100);
const REPAIR_BACKOFF_CAP: Duration = Duration::from_secs(5);

/// A wait for this process's writers before a log page is applied that
/// lasts longer logs one WARN (the wait goes on: a log copy is never placed
/// early).
const SETTLE_WARN_AFTER: Duration = Duration::from_secs(1);

/// Minimum interval between outbound-overflow WARNs.
const OVERFLOW_WARN_INTERVAL: Duration = Duration::from_secs(10);

struct Core {
    state: Mutex<Sequencer>,
    ring: LocalFabric,
    outbound: mpsc::Sender<Outbound>,
    wake: Arc<Notify>,
    commits: Arc<Commits>,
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
                commits: Arc::default(),
                dropped_outbound: AtomicU64::new(0),
                overflow_warned: Mutex::new(None),
                #[cfg(feature = "nats")]
                closed: watch::channel(()).0,
            }),
        }
    }

    /// Set the cursor to the log's head and start the driver task for
    /// `tenant` (named in its logs), which stops when the last clone of
    /// this fabric is dropped.
    ///
    /// # Errors
    /// When the log's head cannot be read.
    pub(crate) async fn start(&self, log: Arc<dyn EventLog>, tenant: Arc<str>) -> Result<()> {
        let head = log.max_event_seq().await?;
        self.core
            .state
            .lock()
            .expect("sequencer")
            .init(head, &self.core.ring, Instant::now());
        intent_core::spawn_daemon(drive(
            Arc::downgrade(&self.core),
            Arc::clone(&self.core.wake),
            Arc::clone(&self.core.commits),
            log,
            tenant,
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

    /// The transport dropped messages for this process.
    #[cfg(feature = "nats")]
    pub(crate) fn set_lagged(&self) {
        self.core
            .state
            .lock()
            .expect("sequencer")
            .set_lagged(&self.core.ring, Instant::now());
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

    fn commit_ticket(&self) -> CommitTicket {
        CommitTicket::holding(self.core.commits.begin())
    }

    fn is_networked(&self) -> bool {
        true
    }

    #[cfg(test)]
    fn undelivered(&self) -> usize {
        EventFabric::undelivered(&self.core.ring)
    }
}

/// The driver: sleep until the sequencer has log work, do it, repeat.
async fn drive(
    core: Weak<Core>,
    wake: Arc<Notify>,
    commits: Arc<Commits>,
    log: Arc<dyn EventLog>,
    tenant: Arc<str>,
) {
    let driver = Driver {
        log: log.as_ref(),
        commits: &commits,
        tenant: &tenant,
    };
    let mut backoff = REPAIR_BACKOFF;
    loop {
        let next = {
            let Some(core) = core.upgrade() else { return };
            let state = core.state.lock().expect("sequencer");
            let now = Instant::now();
            state.due(now).ok_or_else(|| state.next_wake())
        };
        match next {
            Ok(work) => match run(&core, &driver, work).await {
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

/// What the driver's log reads use.
struct Driver<'a> {
    log: &'a dyn EventLog,
    commits: &'a Commits,
    tenant: &'a str,
}

impl Driver<'_> {
    /// Wait until every event of this process a log read that just
    /// returned may hold has been published: the domain writes that held
    /// the writer slot, and the bus writer's batches that started before
    /// the read returned.
    async fn local_published(&self) -> Result<()> {
        let barrier = self.commits.next();
        let started = Instant::now();
        let wait = async {
            self.log.local_writes_settled().await?;
            self.commits.ended_before(barrier).await;
            Ok(())
        };
        tokio::pin!(wait);
        if let Ok(done) = tokio::time::timeout(SETTLE_WARN_AFTER, &mut wait).await {
            return done;
        }
        tracing::warn!(
            tenant = self.tenant,
            waited = ?started.elapsed(),
            "event fabric log read waits for this process's writers to publish"
        );
        let done = wait.await;
        tracing::info!(
            tenant = self.tenant,
            waited = ?started.elapsed(),
            "event fabric log read stopped waiting for this process's writers"
        );
        done
    }
}

async fn run(core: &Weak<Core>, driver: &Driver<'_>, work: Work) -> Result<()> {
    match work {
        Work::Repair { after, upto } => repair(core, driver, after, upto).await,
        Work::Poll { repair: range } => {
            let head = driver.log.max_event_seq().await?;
            if let Some((after, upto)) = range {
                repair(core, driver, after, upto).await?;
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
    driver: &Driver<'_>,
    after: EventSeq,
    upto: EventSeq,
) -> Result<()> {
    let log = driver.log;
    let page_rows = usize::try_from(REPAIR_PAGE).expect("page size");
    let mut after = after;
    let mut read = 0usize;
    loop {
        let page = log.events_after(after, REPAIR_PAGE).await?;
        driver.local_published().await?;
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
            // A local event up to the head is queued (and kept by the jump)
            // or placed before the cursor moves past it.
            driver.local_published().await?;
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::sync::{OwnedSemaphorePermit, Semaphore};

    /// Runs once at the next head read, before it reads.
    type HeadHook = Box<dyn FnOnce(&FakeLog) + Send>;

    pub(crate) struct FakeLog {
        rows: Mutex<Vec<(Event, EventSeq)>>,
        /// The tenant's writer slot, as `Store::local_writers_settled`
        /// waits for it.
        slot: Arc<Semaphore>,
        on_head: Mutex<Option<HeadHook>>,
        head_reads: AtomicUsize,
    }

    impl Default for FakeLog {
        fn default() -> Self {
            Self {
                rows: Mutex::default(),
                slot: Arc::new(Semaphore::new(1)),
                on_head: Mutex::default(),
                head_reads: AtomicUsize::new(0),
            }
        }
    }

    impl FakeLog {
        /// Number of `max_event_seq` calls performed on this log.
        pub(crate) fn head_reads(&self) -> usize {
            self.head_reads.load(Ordering::Relaxed)
        }
        /// Run `hook` at the next head read, just before it reads: a write
        /// that commits right then.
        pub(crate) fn on_next_head(&self, hook: impl FnOnce(&FakeLog) + Send + 'static) {
            *self.on_head.lock().unwrap() = Some(Box::new(hook));
        }

        /// Hold the writer slot, as a domain write does from before its
        /// commit until it handed its events off.
        pub(crate) fn hold_writer_slot(&self) -> OwnedSemaphorePermit {
            Arc::clone(&self.slot)
                .try_acquire_owned()
                .expect("slot free")
        }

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
            self.head_reads.fetch_add(1, Ordering::Relaxed);
            let hook = self.on_head.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(self);
            }
            let head = self.rows.lock().unwrap().last().map_or(0, |(_, seq)| *seq);
            Box::pin(async move { Result::Ok(head) })
        }

        fn local_writes_settled(&self) -> LogFuture<'_, ()> {
            let slot = Arc::clone(&self.slot);
            Box::pin(async move {
                drop(slot.acquire_owned().await.expect("slot open"));
                Result::Ok(())
            })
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
