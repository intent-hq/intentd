//! The per-tenant sequencer of a networked fabric: one total order for this
//! process's envelopes and the envelopes other processes of the tenant sent.
//!
//! A pure state machine. It never reads the log or the clock itself: the
//! caller passes `now`, and [`Sequencer::due`] says when the log must be read
//! ([`Work`]); the caller reads it and hands the rows back through
//! [`Sequencer::apply_log`]. It places envelopes on a [`Ring`] (the local
//! broadcast ring in production) while the caller holds its lock, so a
//! placement and the ring's raw cursor move together.
//!
//! # Order
//!
//! Every origin (this process, or one other process) has a FIFO queue. A
//! durable event carries its chain link `(seq, prev)`
//! ([`intent_store::EventLink`]); the sequencer keeps the last durable seq it
//! placed (the cursor) and places a durable event only when its `prev` is at
//! or below the cursor, so durable events reach the ring in seq order. Every
//! other envelope (a transient event, a local-only lane, a fence) is placed
//! as soon as it reaches the head of its queue: it waits only behind a
//! durable event of its own origin, which keeps each publisher's order.
//!
//! A durable event whose `prev` is above the cursor waits. After
//! [`GAP_GRACE`] (at once when [`WAITING_CAP`] envelopes wait, or for a
//! reference whose payload only the log has) the sequencer asks for a log
//! read up to the highest waiting `prev`: every event up to a committed
//! event's `prev` is already committed, so the read returns the whole gap.
//!
//! # Loss
//!
//! Each remote origin numbers its envelopes (`oseq`). A gap in that count,
//! an undecodable message, a reconnect, a transport that dropped messages
//! ([`Sequencer::set_lagged`]), a reference whose row is gone, or a repair
//! past [`REPAIR_CAP`] places one local-only [`BroadcastEvent::Lost`]
//! marker. Markers are never merged: a receiver registered between two
//! must still see the second. Durable events are never lost: the log
//! fills them in.
//!
//! # Tail checks
//!
//! A durable event whose envelope never arrives and that no later envelope
//! names as `prev` (the publisher's last event before it lost its
//! connection or crashed) would wait forever. So the log's head is read on
//! a timer: every [`POLL_INTERVAL`] while the transport is disconnected
//! (and twice after a reconnect or a lag), and starting at
//! [`TAIL_CHECK_INTERVAL`] while connected, doubling up to
//! [`TAIL_CHECK_MAX_INTERVAL`] while idle (no local or remote events, no
//! repair, and an unchanged log head). Local or remote activity, a log
//! repair, a reconnect, a lag, or seeing a log head above the cursor resets
//! the interval to [`TAIL_CHECK_INTERVAL`] (and pulls a backed-off wake in
//! to at most `now + TAIL_CHECK_INTERVAL`). Each read places the events up
//! to the head the read before saw ([`Sequencer::polled`]), so an envelope
//! still on its way wins over the log copy. Worst-case lost-tail placement
//! stays bounded at `2 * TAIL_CHECK_INTERVAL` (10 s) when active and
//! `TAIL_CHECK_MAX_INTERVAL + TAIL_CHECK_INTERVAL` (65 s) when idle.
//!
//! # Local commits
//!
//! The caller must not hand [`Sequencer::apply_log`] a page until every
//! event of this process that the page holds has been published
//! ([`Sequencer::local`]): the event is then held (placed from memory,
//! with its full payload and local origin) or already placed. A log copy
//! is only ever placed for another process's event.
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use intent_core::Event;
use intent_store::{EventLink, EventSeq};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use super::fence::FenceRequest;
use super::{BroadcastEvent, EnvelopeOrigin};

/// How long a durable event waits for a missing earlier event before the
/// sequencer reads the gap from the log.
pub(crate) const GAP_GRACE: Duration = Duration::from_millis(50);

/// How often the log is polled while the transport is disconnected. A poll
/// places only events an earlier poll already saw (see
/// [`Sequencer::polled`]), so a remote event arrives within two intervals.
pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Base interval between connected log-head tail checks when active, and
/// grace window after observing a higher log head before repairing it: an
/// active tenant places a lost tail within two intervals (10 s).
pub(crate) const TAIL_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// Maximum interval between connected log-head tail checks on an idle
/// tenant. Idle checks double from [`TAIL_CHECK_INTERVAL`] up to this cap;
/// observing a higher log head resets the next check to
/// [`TAIL_CHECK_INTERVAL`], keeping worst-case idle lost-tail placement
/// bounded at `TAIL_CHECK_MAX_INTERVAL + TAIL_CHECK_INTERVAL` (65 s).
pub(crate) const TAIL_CHECK_MAX_INTERVAL: Duration = Duration::from_secs(60);

fn next_tail_interval(current: Duration) -> Duration {
    current
        .saturating_mul(2)
        .clamp(TAIL_CHECK_INTERVAL, TAIL_CHECK_MAX_INTERVAL)
}

/// Fast polls after a reconnect or a lag, so the events of the outage are
/// placed within two [`POLL_INTERVAL`]s.
const FAST_POLLS: u8 = 2;

/// Envelopes that may wait across all queues before the sequencer repairs
/// from the log at once.
pub(crate) const WAITING_CAP: usize = 4096;

/// Events one repair reads before it gives up: it places a
/// [`BroadcastEvent::Lost`] marker and moves the cursor to the log's head.
pub(crate) const REPAIR_CAP: usize = 10_000;

/// Rows per log read.
pub(crate) const REPAIR_PAGE: i64 = 500;

/// Origin of an event placed from the log, whose publisher the sequencer
/// does not know. Not a process id: a `local_origin_only` subscriber skips
/// it like any remote envelope.
pub(crate) const LOG_ORIGIN: &str = "log";

/// Remote origins remembered for `oseq` gap detection. Origins carry a boot
/// nonce, so restarts add new ones; the least recently seen go first.
const REMOTE_ORIGIN_CAP: usize = 1024;

/// Where the sequencer places envelopes: the local broadcast ring.
pub(crate) trait Ring {
    /// Put one envelope on the ring for every live receiver.
    fn place(&self, envelope: Arc<BroadcastEvent>);
    /// The ring's raw cursor: envelopes placed so far.
    fn tail(&self) -> u128;
}

/// A remote envelope as the transport decoded it.
pub(crate) enum RemoteBody {
    /// An event with its chain link (`None` when transient).
    Event(Box<Event>, Option<EventLink>),
    /// A durable event too large for the transport: its row is in the log.
    Reference(EventLink),
    /// A message the transport could not decode: counted as lost.
    Undecodable,
}

/// One envelope this process sends to the other processes of the tenant,
/// numbered in publish order.
pub(crate) struct Outbound {
    /// The per-origin counter: every remote-eligible envelope takes the
    /// next one, also one the transport later drops.
    pub(crate) oseq: u64,
    /// The envelope ([`BroadcastEvent::Public`] with a local origin).
    pub(crate) envelope: Arc<BroadcastEvent>,
}

/// A log read the sequencer needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Work {
    /// Read `events_after(after)` up to and including `upto`, then hand
    /// each page to [`Sequencer::apply_log`].
    Repair { after: EventSeq, upto: EventSeq },
    /// A poll or tail check: read the log's head seq, run `repair` if set,
    /// then call [`Sequencer::polled`].
    Poll {
        repair: Option<(EventSeq, EventSeq)>,
    },
}

/// What [`Sequencer::apply_log`] still needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LogProgress {
    /// The repair reached its target.
    Done,
    /// Read the next page after this seq.
    More(EventSeq),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Source {
    Local,
    Remote(Arc<str>),
}

enum Entry {
    Envelope(Arc<BroadcastEvent>),
    Reference(EventLink, Arc<str>),
    Fence {
        tx: mpsc::Sender<FenceRequest>,
        ack: oneshot::Sender<()>,
    },
}

impl Entry {
    /// `(seq, prev)` of a chained durable entry.
    fn chained(&self) -> Option<(EventSeq, EventSeq)> {
        let link = match self {
            Self::Envelope(envelope) => match envelope.as_ref() {
                BroadcastEvent::Public(_, Some(link), _) => *link,
                _ => return None,
            },
            Self::Reference(link, _) => *link,
            Self::Fence { .. } => return None,
        };
        link.prev.map(|prev| (link.seq, prev))
    }
}

enum Step {
    Place,
    Drop,
    /// Waits for the log up to this seq.
    Wait(EventSeq),
    /// Waits for the cursor to be initialized.
    Hold,
}

fn step(entry: &Entry, cursor: Option<EventSeq>) -> Step {
    let Some((seq, prev)) = entry.chained() else {
        return Step::Place;
    };
    let Some(cursor) = cursor else {
        return Step::Hold;
    };
    if seq <= cursor {
        Step::Drop
    } else if prev <= cursor {
        match entry {
            // Only the log has the payload.
            Entry::Reference(..) => Step::Wait(seq),
            _ => Step::Place,
        }
    } else {
        Step::Wait(prev)
    }
}

struct Poll {
    next: Instant,
    /// The log's head seq at the previous poll.
    mark: Option<EventSeq>,
    /// Polls at [`POLL_INTERVAL`] left after a reconnect or a lag.
    fast: u8,
    /// Next connected tail-check delay once idle; doubles up to
    /// [`TAIL_CHECK_MAX_INTERVAL`] and resets to [`TAIL_CHECK_INTERVAL`] on
    /// activity, repair, reconnect, lag, or seeing `head > cursor`.
    tail_interval: Duration,
}

/// See the module docs.
pub(crate) struct Sequencer {
    /// The last durable seq placed; `None` until [`Self::init`].
    cursor: Option<EventSeq>,
    queues: BTreeMap<Source, VecDeque<Entry>>,
    remote_oseq: HashMap<Arc<str>, (u64, Instant)>,
    next_oseq: u64,
    /// Since when a durable head waits for the log.
    gap_since: Option<Instant>,
    /// The highest seq a waiting head needs from the log.
    gap_target: Option<EventSeq>,
    /// Repair without waiting out [`GAP_GRACE`].
    repair_now: bool,
    connected: bool,
    poll: Poll,
}

impl Sequencer {
    /// A sequencer whose transport is (or is not yet) `connected`. The
    /// cursor stays unset until [`Self::init`]: durable envelopes wait.
    pub(crate) fn new(connected: bool, now: Instant) -> Self {
        Self {
            cursor: None,
            queues: BTreeMap::new(),
            remote_oseq: HashMap::new(),
            next_oseq: 1,
            gap_since: None,
            gap_target: None,
            repair_now: false,
            connected,
            poll: Poll {
                next: if connected {
                    now + TAIL_CHECK_INTERVAL
                } else {
                    now
                },
                mark: None,
                fast: 0,
                tail_interval: if connected {
                    next_tail_interval(TAIL_CHECK_INTERVAL)
                } else {
                    TAIL_CHECK_INTERVAL
                },
            },
        }
    }

    /// Set the cursor to the log's head at start, after the transport
    /// subscribed: buffered durable envelopes at or below it are dropped.
    pub(crate) fn init(&mut self, cursor: EventSeq, ring: &impl Ring, now: Instant) {
        self.cursor = Some(self.cursor.map_or(cursor, |c| c.max(cursor)));
        self.drain(ring, now);
    }

    /// The last durable seq placed.
    #[cfg(test)]
    pub(crate) fn cursor(&self) -> Option<EventSeq> {
        self.cursor
    }

    /// Envelopes waiting across all queues.
    pub(crate) fn waiting(&self) -> usize {
        self.queues.values().map(VecDeque::len).sum()
    }

    /// Publish one envelope of this process. It is placed at once unless an
    /// earlier local envelope waits or it is a durable event whose `prev`
    /// has not been placed yet. Returns the envelope to send to the other
    /// processes, numbered, when it is a public event of this process:
    /// local-only lanes never leave it.
    pub(crate) fn local(
        &mut self,
        envelope: Arc<BroadcastEvent>,
        ring: &impl Ring,
        now: Instant,
    ) -> Option<Outbound> {
        let outbound = match envelope.as_ref() {
            BroadcastEvent::Public(_, _, origin) if origin.is_local() => {
                let oseq = self.next_oseq;
                self.next_oseq += 1;
                Some(Outbound {
                    oseq,
                    envelope: Arc::clone(&envelope),
                })
            }
            _ => None,
        };
        if matches!(envelope.as_ref(), BroadcastEvent::Public(..)) {
            self.note_activity(now);
        }
        let entry = Entry::Envelope(envelope);
        let queue_empty = self
            .queues
            .get(&Source::Local)
            .is_none_or(VecDeque::is_empty);
        if queue_empty {
            match step(&entry, self.cursor) {
                Step::Place => {
                    let unblocks = self.place(entry, ring);
                    if unblocks && !self.queues.is_empty() {
                        self.drain(ring, now);
                    }
                    return outbound;
                }
                Step::Drop => return outbound,
                Step::Wait(_) | Step::Hold => {}
            }
        }
        self.queues
            .entry(Source::Local)
            .or_default()
            .push_back(entry);
        self.drain(ring, now);
        outbound
    }

    /// Request a fence for a subscription: it completes after every local
    /// envelope published before it. With nothing waiting, it captures the
    /// ring's tail at once; otherwise it queues behind the last waiting
    /// local envelope and captures the tail when it is placed.
    ///
    /// # Errors
    /// When the subscription's bounded control queue is full or closed.
    pub(crate) fn fence(
        &mut self,
        tx: &mpsc::Sender<FenceRequest>,
        ring: &impl Ring,
    ) -> Result<oneshot::Receiver<()>, &'static str> {
        let (ack, receipt) = oneshot::channel();
        match self.queues.get_mut(&Source::Local) {
            Some(queue) if !queue.is_empty() => {
                if tx.is_closed() {
                    return Err("fence queue unavailable");
                }
                queue.push_back(Entry::Fence {
                    tx: tx.clone(),
                    ack,
                });
            }
            _ => {
                tx.try_send(FenceRequest {
                    boundary: ring.tail(),
                    ack,
                })
                .map_err(|_| "fence queue unavailable")?;
            }
        }
        Ok(receipt)
    }

    /// Take one envelope another process of the tenant sent.
    pub(crate) fn remote(
        &mut self,
        origin: &Arc<str>,
        oseq: u64,
        body: RemoteBody,
        ring: &impl Ring,
        now: Instant,
    ) {
        let missed = match self.remote_oseq.get(origin) {
            Some(&(last, _)) if oseq <= last => return,
            Some(&(last, _)) => oseq - last - 1,
            None => 0,
        };
        self.remember_origin(origin, oseq, now);
        self.note_activity(now);
        let queue = self
            .queues
            .entry(Source::Remote(Arc::clone(origin)))
            .or_default();
        if missed > 0 {
            queue.push_back(Entry::Envelope(Arc::new(BroadcastEvent::Lost(missed))));
        }
        queue.push_back(match body {
            RemoteBody::Event(event, link) => Entry::Envelope(Arc::new(BroadcastEvent::Public(
                Arc::new(*event),
                link,
                EnvelopeOrigin::Remote(Arc::clone(origin)),
            ))),
            RemoteBody::Reference(link) => Entry::Reference(link, Arc::clone(origin)),
            RemoteBody::Undecodable => Entry::Envelope(Arc::new(BroadcastEvent::Lost(1))),
        });
        self.drain(ring, now);
    }

    fn remember_origin(&mut self, origin: &Arc<str>, oseq: u64, now: Instant) {
        if self.remote_oseq.len() >= REMOTE_ORIGIN_CAP && !self.remote_oseq.contains_key(origin) {
            if let Some(oldest) = self
                .remote_oseq
                .iter()
                .min_by_key(|(_, (_, seen))| *seen)
                .map(|(origin, _)| Arc::clone(origin))
            {
                self.remote_oseq.remove(&oldest);
            }
        }
        self.remote_oseq.insert(Arc::clone(origin), (oseq, now));
    }

    /// Reset idle tail-check backoff on event activity and pull a backed-off
    /// connected wake in to at most `now + TAIL_CHECK_INTERVAL` without
    /// pushing an already-sooner wake forward.
    fn note_activity(&mut self, now: Instant) {
        self.poll.tail_interval = TAIL_CHECK_INTERVAL;
        if self.connected && self.poll.fast == 0 {
            let soonest = now + TAIL_CHECK_INTERVAL;
            if self.poll.next > soonest {
                self.poll.next = soonest;
            }
        }
    }

    /// The transport connected or disconnected. A disconnect starts polling
    /// the log; a reconnect places one [`BroadcastEvent::Lost`] marker (the
    /// other processes' transient events of the outage are gone) and polls
    /// twice more, so every durable event of the outage is placed.
    pub(crate) fn set_connected(&mut self, connected: bool, ring: &impl Ring, now: Instant) {
        if connected == self.connected {
            return;
        }
        self.connected = connected;
        if connected {
            self.set_lagged(ring, now);
        } else {
            self.poll.next = now;
            self.poll.tail_interval = TAIL_CHECK_INTERVAL;
        }
    }

    /// The transport dropped messages for this process (a slow consumer):
    /// place one [`BroadcastEvent::Lost`] marker and poll twice, so the
    /// dropped durable events are placed even when no later envelope
    /// names them. The marker stands for every envelope missed so far, so
    /// each origin's next `oseq` starts a new count instead of placing a
    /// second marker for the same loss.
    pub(crate) fn set_lagged(&mut self, ring: &impl Ring, now: Instant) {
        self.remote_oseq.clear();
        self.place(Entry::Envelope(Arc::new(BroadcastEvent::Lost(1))), ring);
        self.poll.next = now;
        self.poll.fast = FAST_POLLS;
        self.poll.tail_interval = TAIL_CHECK_INTERVAL;
    }

    /// The log read due at `now`, if any.
    pub(crate) fn due(&self, now: Instant) -> Option<Work> {
        let cursor = self.cursor?;
        if let (Some(upto), Some(since)) = (self.gap_target, self.gap_since) {
            if self.repair_now || now >= since + GAP_GRACE {
                return Some(Work::Repair {
                    after: cursor,
                    upto,
                });
            }
        }
        let poll = &self.poll;
        (now >= poll.next).then(|| Work::Poll {
            repair: poll
                .mark
                .filter(|&mark| mark > cursor)
                .map(|mark| (cursor, mark)),
        })
    }

    /// When [`Self::due`] next returns work, if nothing else happens first.
    pub(crate) fn next_wake(&self) -> Option<Instant> {
        let gap = self.cursor.and(self.gap_since).map(|since| {
            if self.repair_now {
                since
            } else {
                since + GAP_GRACE
            }
        });
        let poll = self.cursor.map(|_| self.poll.next);
        match (gap, poll) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// A poll read the log's `head` seq. The next poll places events up to
    /// it, so an envelope on its way has one interval to arrive first.
    pub(crate) fn polled(&mut self, head: EventSeq, now: Instant) {
        let poll = &mut self.poll;
        poll.mark = Some(poll.mark.map_or(head, |mark| mark.max(head)));
        let fast = !self.connected || poll.fast > 0;
        poll.fast = poll.fast.saturating_sub(1);
        let delay = if fast {
            poll.tail_interval = TAIL_CHECK_INTERVAL;
            POLL_INTERVAL
        } else if poll
            .mark
            .is_some_and(|mark| self.cursor.is_none_or(|cursor| mark > cursor))
        {
            poll.tail_interval = TAIL_CHECK_INTERVAL;
            TAIL_CHECK_INTERVAL
        } else {
            let interval = poll.tail_interval;
            poll.tail_interval = next_tail_interval(interval);
            interval
        };
        poll.next = now + delay;
    }

    /// Place one page of a log read (`events_after`, in seq order) up to
    /// `upto`. An event a waiting envelope already holds is placed from
    /// memory (full payload, true origin); the rest as log copies. When the
    /// page reaches `upto` or the log is `exhausted`, the cursor moves to
    /// `upto`: every event up to it is committed, so a missing row was
    /// removed by retention. A waiting envelope of such a row is placed
    /// from memory; a waiting reference (whose payload only the row had)
    /// becomes a [`BroadcastEvent::Lost`] marker.
    ///
    /// Every event of this process in `page` must have been published
    /// first (see the module docs).
    pub(crate) fn apply_log(
        &mut self,
        page: Vec<(Event, EventSeq)>,
        upto: EventSeq,
        exhausted: bool,
        ring: &impl Ring,
        now: Instant,
    ) -> LogProgress {
        let mut last = None;
        let mut reached = false;
        for (event, seq) in page {
            if seq > upto {
                reached = true;
                break;
            }
            last = Some(seq);
            if self.cursor.is_some_and(|cursor| seq <= cursor) {
                continue;
            }
            let held = self.queues.values_mut().find_map(|queue| {
                let head = queue.front()?;
                (head.chained()?.0 == seq).then(|| queue.pop_front().expect("head"))
            });
            let entry = match held {
                Some(Entry::Reference(link, origin)) => {
                    Entry::Envelope(Arc::new(BroadcastEvent::Public(
                        Arc::new(event),
                        Some(link),
                        EnvelopeOrigin::Remote(origin),
                    )))
                }
                Some(entry) => entry,
                None => Entry::Envelope(Arc::new(BroadcastEvent::Public(
                    Arc::new(event),
                    Some(EventLink::unchained(seq)),
                    EnvelopeOrigin::Remote(LOG_ORIGIN.into()),
                ))),
            };
            self.place(entry, ring);
            self.cursor = Some(self.cursor.map_or(seq, |cursor| cursor.max(seq)));
            self.drain(ring, now);
        }
        if last.is_some() {
            self.note_activity(now);
        }
        match last {
            Some(last) if !reached && last != upto && !exhausted => LogProgress::More(last),
            _ => {
                self.settle_missing(upto, ring, now);
                self.cursor = Some(self.cursor.map_or(upto, |cursor| cursor.max(upto)));
                self.drain(ring, now);
                LogProgress::Done
            }
        }
    }

    /// Place, in seq order, the waiting heads whose row a finished log read
    /// up to `upto` did not return.
    fn settle_missing(&mut self, upto: EventSeq, ring: &impl Ring, now: Instant) {
        loop {
            let cursor = self.cursor;
            let missing = self
                .queues
                .iter()
                .filter_map(|(source, queue)| {
                    let (seq, _) = queue.front()?.chained()?;
                    (cursor.is_none_or(|cursor| seq > cursor) && seq <= upto)
                        .then(|| (seq, source.clone()))
                })
                .min();
            let Some((seq, source)) = missing else { return };
            let entry = self
                .queues
                .get_mut(&source)
                .and_then(VecDeque::pop_front)
                .expect("head");
            match entry {
                Entry::Reference(..) => {
                    self.place(Entry::Envelope(Arc::new(BroadcastEvent::Lost(1))), ring);
                }
                entry => {
                    self.place(entry, ring);
                }
            }
            self.cursor = Some(self.cursor.map_or(seq, |cursor| cursor.max(seq)));
            self.drain(ring, now);
        }
    }

    /// A repair hit [`REPAIR_CAP`]: place one [`BroadcastEvent::Lost`]
    /// marker and move the cursor to the log's `head`. The marker covers
    /// other processes' events only: this process's waiting events up to
    /// the head (and whatever queues behind them) are placed from memory
    /// right after it, so a subscriber of local events only, which skips
    /// the marker, loses nothing.
    pub(crate) fn jump(&mut self, head: EventSeq, ring: &impl Ring, now: Instant) {
        self.place(Entry::Envelope(Arc::new(BroadcastEvent::Lost(1))), ring);
        while let Some(queue) = self.queues.get_mut(&Source::Local) {
            let Some(entry) = queue.front() else { break };
            if entry.chained().is_some_and(|(seq, _)| seq > head) {
                break;
            }
            let entry = queue.pop_front().expect("head");
            self.place(entry, ring);
        }
        self.cursor = Some(self.cursor.map_or(head, |cursor| cursor.max(head)));
        self.note_activity(now);
        self.drain(ring, now);
    }

    /// Place one entry. Returns whether it moved the cursor.
    fn place(&mut self, entry: Entry, ring: &impl Ring) -> bool {
        match entry {
            Entry::Envelope(envelope) => {
                let seq = match envelope.as_ref() {
                    BroadcastEvent::Public(_, Some(link), _) if link.prev.is_some() => {
                        Some(link.seq)
                    }
                    _ => None,
                };
                ring.place(envelope);
                if let Some(seq) = seq {
                    self.cursor = Some(self.cursor.map_or(seq, |cursor| cursor.max(seq)));
                    return true;
                }
                false
            }
            Entry::Fence { tx, ack } => {
                // A full or closed control queue drops the ack: the
                // receipt reports the subscription gone.
                let _ = tx.try_send(FenceRequest {
                    boundary: ring.tail(),
                    ack,
                });
                false
            }
            Entry::Reference(..) => unreachable!("a reference is placed from the log"),
        }
    }

    /// Place every queue head that can go, until nothing moves; then track
    /// the gap the remaining heads wait on.
    fn drain(&mut self, ring: &impl Ring, now: Instant) {
        loop {
            let mut moved = false;
            let sources: Vec<Source> = self.queues.keys().cloned().collect();
            for source in sources {
                while let Some(queue) = self.queues.get_mut(&source) {
                    let Some(head) = queue.front() else { break };
                    match step(head, self.cursor) {
                        Step::Place => {
                            let entry = queue.pop_front().expect("head");
                            self.place(entry, ring);
                            moved = true;
                        }
                        Step::Drop => {
                            queue.pop_front();
                            moved = true;
                        }
                        Step::Wait(_) | Step::Hold => break,
                    }
                }
            }
            if !moved {
                break;
            }
        }
        self.queues
            .retain(|source, queue| *source == Source::Local || !queue.is_empty());
        let mut target = None;
        let mut immediate = false;
        for queue in self.queues.values() {
            if let Some(head) = queue.front() {
                if let Step::Wait(upto) = step(head, self.cursor) {
                    target = Some(target.map_or(upto, |t: EventSeq| t.max(upto)));
                    immediate |= matches!(head, Entry::Reference(..));
                }
            }
        }
        self.gap_target = target;
        self.gap_since = target.map(|_| self.gap_since.unwrap_or(now));
        self.repair_now = target.is_some() && (immediate || self.waiting() > WAITING_CAP);
    }
}

#[cfg(test)]
#[path = "sequencer_tests.rs"]
mod tests;
