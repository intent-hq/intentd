//! In-process event bus (§10).
//!
//! Append-then-broadcast over the M2.1 `event` store, mirroring
//! `~/src/intent/src/main/websocket-event-bridge.ts`: [`EventBus::publish`]
//! persists the event first (so the durable log is the source of truth), then
//! fans it out to live subscribers. [`EventBus::publish_transient`] mints an
//! event id and broadcasts WITHOUT persisting (for high-volume ephemeral events
//! like `chat:stream:delta`). [`EventBus::subscribe`] returns a
//! [`Subscription`] whose per-subscriber delivery task applies the
//! [`SubscriptionFilter`] and coalesces matched events within `batch_window`
//! (the TS `batchFlushWorker`: the timer starts on the first matched event).
//!
//! `file:*` events are the one family with hybrid persistence (see
//! [`is_transient_file_event`]): only agent-attributed file changes are durable
//! (they feed `event.agentActivity` / `event.workspaceSummary`); watcher-observed
//! changes attributed to the system/user are broadcast-only, since they are
//! high-volume noise that no read path queries back out of the log.
//!
//! The raw ring under all of this is an [`EventFabric`]; [`LocalFabric`] is
//! the in-process `tokio::broadcast` implementation every build uses.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use intent_core::{ActorType, Error, Event, EventActor, PrincipalId, Result};
use intent_store::{NewEvent, Store};
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::filter::{event_matches, SubscriptionFilter};
use super::monitor_delivery::{
    BroadcastEvent, EnvelopeOrigin, MonitorEvent, PrivateEventDelivery, Recipient,
};
use crate::stack_frame::boxed_await;

mod fabric;
pub(crate) use fabric::{EventFabric, LocalFabric};
mod fence;
pub use fence::FenceHandle;
#[cfg(feature = "nats")]
mod nats;
#[cfg(feature = "nats")]
pub use nats::{NatsConfig, NatsLink};
#[cfg(any(test, feature = "nats"))]
mod sequenced;
#[cfg(any(test, feature = "nats"))]
mod sequencer;
use fence::FenceRequest;

/// Former name of [`LocalFabric`], kept for the writer tests.
#[cfg(test)]
pub(crate) type RawBus = LocalFabric;

mod task_push;

/// Capacity of the broadcast channel that fans published events out to every
/// subscriber's delivery task. Slow subscribers that fall this far behind are
/// signalled via `Lagged` and skip the dropped events (they remain in the log).
pub(crate) const BROADCAST_CAPACITY: usize = 1024;

/// Minimum interval between broadcast-lag WARNs per subscriber. Lag reports
/// arrive once per `recv()` that fell behind, so a sustained burst would spam
/// the log without this throttle; skipped counts accumulate across suppressed
/// reports and ride the next allowed WARN.
pub(crate) const LAG_WARN_INTERVAL: Duration = Duration::from_secs(1);

/// Capacity of each subscriber's outbound batch queue.
const SUBSCRIBER_QUEUE_CAPACITY: usize = 256;

/// Capacity of the home-record tap ([`EventBus::subscribe_home_records`]).
/// A machine's relay reads it; a reader that lags past it loses the oldest
/// events and resyncs from a fresh git status.
const HOME_TAP_CAPACITY: usize = 1024;

/// Capacity of the writer task's inbound channel. Controls backpressure when
/// publishers send events faster than the writer task can batch-persist them.
/// At 512 slots, the channel can buffer ~8 full batches (64 events each) before
/// backpressure kicks in. When the channel is full, `EventBus::publish()` awaits
/// the `send()` until a slot opens (blocking the publisher until the writer task
/// drains a batch). This prevents unbounded memory growth under sustained bursts
/// while keeping typical publish calls non-blocking.
const WRITER_CHANNEL_CAPACITY: usize = 512;

/// Max events drained per batch by the writer task (to bound transaction size).
pub(crate) const WRITER_BATCH_SIZE: usize = 64;

/// How long a principal's attribution name is reused by
/// [`EventBus::publish`] before it is re-read from the store. Sized for one
/// request's burst (a cascade such as `workspace.delete` publishes tens of
/// events in milliseconds) so re-stamping costs one principal read per
/// request rather than one per event, while a login change surfaces within
/// this window.
const ATTRIBUTION_NAME_TTL: Duration = Duration::from_secs(2);

/// Wall-clock retry budget for a batch insert that fails transiently
/// (write-pool acquire timeout / `SQLITE_BUSY` under contention — the write
/// pool has `max_connections=1`, so bursts serialize at `pool.acquire()`).
/// Because the bus is append-then-broadcast, a failed batch is lost for live
/// subscribers too (monorepo#2673), so the budget must outlast any ordinary
/// foreground burst. A fixed 3-attempt budget did not (intent-hq/intent#5337):
/// a bulk `workspace.delete` (31 in ~2 min) kept the pool saturated for well
/// over 30s, each attempt waited out the 10s acquire timeout — and, because a
/// timed-out waiter forfeits its FIFO slot and re-queues behind every
/// steady-flow writer, the bus starved while the deletes kept flowing — and
/// a batch was dropped. Two minutes covers such a burst with margin; the
/// bound still exists so a wedged database cannot stall the writer forever.
/// Permanent failures (constraint violations, serialization errors) never
/// retry.
pub(crate) const INSERT_RETRY_DEADLINE: Duration = Duration::from_secs(120);

/// Base backoff between insert retry attempts; attempt N sleeps
/// `2^(N-1)` times this, capped at [`INSERT_RETRY_BACKOFF_CAP`]. Short on
/// purpose: momentary contention clears in tens of milliseconds, and while
/// retrying the writer task is not draining its channel, so publishers feel
/// backpressure sooner.
const INSERT_RETRY_BACKOFF: Duration = Duration::from_millis(25);

/// Per-sleep cap on the exponential retry backoff, so a long starvation
/// re-probes the pool at least once a second on top of each attempt's own
/// acquire wait.
const INSERT_RETRY_BACKOFF_CAP: Duration = Duration::from_secs(1);

/// Byte cap on the persisted `data_json` of `agent:tool:call` events. Payloads
/// at or under the cap persist verbatim; larger ones have their free-form
/// fields (`output`, `input`, `registeredAttachments`) replaced with a bounded
/// preview + original byte count before the row is written. 16 KiB sits at the
/// low end of the 16–64 KiB range considered: on the dev seat the mean payload
/// is ~3 KiB (so >96% of events persist untouched) while the ~3% of rows above
/// 16 KiB carried ~33% of all tool-call bytes — the cap bounds those outliers
/// (historically multi-MB tool outputs) without losing signal for any reader.
/// No consumer reads persisted `input`/`output` back: conversation replay uses
/// `agent_message` rows, `event.agentActivity`/`event.workspaceSummary` read
/// only `data.filesModified`, and the FE synthesizes live tool blocks from the
/// broadcast, which keeps the FULL payload — only the durable row is capped.
pub(crate) const TOOL_CALL_PERSIST_CAP_BYTES: usize = 16 * 1024;

/// Serialized-JSON prefix retained as `preview` on each truncated field.
const TOOL_CALL_FIELD_PREVIEW_BYTES: usize = 2 * 1024;

/// Request sent to the writer task: the event to persist and a oneshot to
/// return the result (or error).
pub(crate) type WriterRequest = (NewEvent, oneshot::Sender<Result<Event>>);

/// Event bus layered over the durable event [`Store`], publishing through an
/// [`EventFabric`] ([`LocalFabric`] in every build today). Cheap to clone
/// (the store handle, fabric, and writer channel are all shared).
#[derive(Clone)]
pub struct EventBus {
    store: Store,
    tx: Arc<dyn EventFabric>,
    writer_tx: Arc<Mutex<Option<mpsc::Sender<WriterRequest>>>>,
    writer: Arc<tokio::sync::Mutex<Option<JoinHandle<()>>>>,
    /// Attribution names by principal, each with its load time; entries
    /// older than [`ATTRIBUTION_NAME_TTL`] are reloaded on next use.
    attribution_names: Arc<Mutex<HashMap<PrincipalId, (Instant, String)>>>,
    task_event_baselines: Arc<intent_store::TaskEventBaselines>,
    /// Events of a machine's hidden home records, for the machine's relay
    /// to its backend only: never stored, never broadcast to subscribers.
    home_tap: broadcast::Sender<Arc<Event>>,
    /// Test seam: parks a shared-store task projection right before its
    /// baseline compare-and-swap (`task_push`).
    #[cfg(any(test, feature = "test-hooks"))]
    projection_commit_park: Arc<std::sync::OnceLock<Arc<intentd_test_support::PausePoint>>>,
}

impl EventBus {
    /// Wire a bus over a persistence handle and spawn the writer task.
    #[must_use]
    pub fn new(store: Store) -> Self {
        Self::with_broadcast_capacity(store, BROADCAST_CAPACITY)
    }

    /// Wire a bus with an explicit raw ring capacity for deterministic loss tests.
    /// Production callers use [`Self::new`].
    ///
    /// # Panics
    /// Panics when `capacity` is zero.
    #[doc(hidden)]
    #[must_use]
    pub fn with_broadcast_capacity(store: Store, capacity: usize) -> Self {
        Self::with_fabric(store, Arc::new(LocalFabric::with_capacity(capacity)))
    }

    /// Test seam: a bus over a [`LocalFabric`] the test keeps, so it can
    /// [`LocalFabric::inject_remote`] envelopes as if another process had
    /// published them.
    #[cfg(test)]
    pub(crate) fn with_remote_seam(store: Store) -> (Self, LocalFabric) {
        let fabric = LocalFabric::with_capacity(BROADCAST_CAPACITY);
        (Self::with_fabric(store, Arc::new(fabric.clone())), fabric)
    }

    /// Wire `tenant`'s bus over the process's NATS connection, so it sees
    /// the events every other process of the tenant publishes, in the
    /// log's order (orchestrator only; see [`NatsLink`]). Gaps are read
    /// from `store`, which must read the primary.
    ///
    /// # Errors
    /// When the subscription or the log's head read fails.
    #[cfg(feature = "nats")]
    pub async fn with_nats(store: Store, link: &NatsLink, tenant: &str) -> Result<Self> {
        let fabric = nats::start(Arc::new(store.clone()), link, tenant).await?;
        Ok(Self::with_fabric(store, Arc::new(fabric)))
    }

    /// Wire a bus over `fabric` and spawn the writer task. The writer, the
    /// transient and monitor lanes, and every subscription share it.
    pub(crate) fn with_fabric(store: Store, tx: Arc<dyn EventFabric>) -> Self {
        let task_event_baselines = store.task_event_baselines();
        let (writer_tx, writer_rx) = mpsc::channel(WRITER_CHANNEL_CAPACITY);
        // Spawn the writer task that drains events and batch-persists them.
        let writer = intent_core::spawn_daemon(writer_task(store.clone(), writer_rx, tx.clone()));
        Self {
            store,
            tx,
            writer_tx: Arc::new(Mutex::new(Some(writer_tx))),
            writer: Arc::new(tokio::sync::Mutex::new(Some(writer))),
            attribution_names: Arc::default(),
            task_event_baselines,
            home_tap: broadcast::channel(HOME_TAP_CAPACITY).0,
            #[cfg(any(test, feature = "test-hooks"))]
            projection_commit_park: Arc::default(),
        }
    }

    /// Test seam: park every shared-store task projection of this bus right
    /// before its baseline compare-and-swap, each attempt an arrival.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    #[must_use]
    pub fn with_projection_commit_park_for_test(
        self,
        park: Arc<intentd_test_support::PausePoint>,
    ) -> Self {
        let _ = self.projection_commit_park.set(park);
        self
    }

    /// Wait at the projection commit park, when a test set one.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(super) async fn projection_commit_parked(&self) {
        if let Some(park) = self.projection_commit_park.get() {
            park.pause().await;
        }
    }

    /// The events published for a machine's hidden home records
    /// ([`intent_core::WorkspaceId::is_home_record`]), which no subscriber
    /// and no store ever sees: the machine relays a home's file and git
    /// events to its backend from here (monorepo
    /// `docs/protocol/node-link.md`, "File and git events of a home").
    #[must_use]
    pub fn subscribe_home_records(&self) -> broadcast::Receiver<Arc<Event>> {
        self.home_tap.subscribe()
    }

    /// Hand a home record's event to the tap only.
    fn tap_home_record(&self, ev: &NewEvent) -> Event {
        // An in-process channel to this machine's relay: accepted
        // owner-local state for stage C (`request_scope`).
        intent_core::request_scope::accepted_owner_local("event_fanout");
        let event = unpublished(ev);
        if self.home_tap.receiver_count() > 0 {
            let _ = self.home_tap.send(Arc::new(event.clone()));
        }
        event
    }

    /// Borrow the underlying store.
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Refuse new durable publications and drain every admitted event before
    /// the composition root closes the store. Producers must settle first.
    /// A publisher cancelled after enqueue does not revoke its event.
    ///
    /// # Errors
    /// Returns an error if the writer panicked or was cancelled.
    ///
    /// # Panics
    /// Panics if the admission mutex is poisoned.
    pub async fn shutdown(&self) -> Result<()> {
        self.writer_tx.lock().unwrap().take();
        let mut writer = self.writer.lock().await;
        if let Some(handle) = writer.as_mut() {
            // Retain the handle across the await so cancelling this shutdown
            // caller cannot make a later caller mistake an unfinished drain
            // for completion.
            let result = handle.await;
            writer.take();
            result.map_err(|error| Error::Internal(format!("event writer failed: {error}")))?;
        }
        Ok(())
    }

    /// Number of live subscribers (active delivery tasks). Read-only
    /// observability used to assert per-connection subscription cleanup; each
    /// [`EventBus::subscribe`] adds one and dropping the [`Subscription`]
    /// removes it.
    #[must_use]
    pub fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
    }

    /// Whether this bus is backed by a cross-process networked fabric (e.g.
    /// NATS) rather than an in-process-only broadcast ring.
    #[must_use]
    pub fn is_networked(&self) -> bool {
        self.tx.is_networked()
    }

    /// Broadcast values not yet read by every live subscriber's delivery task.
    #[cfg(test)]
    pub(super) fn undelivered_broadcasts(&self) -> usize {
        self.tx.undelivered()
    }

    /// Append `ev` to the durable log, then broadcast the persisted event to
    /// live subscribers. Round-trips through the writer task that coalesces
    /// high-volume inserts into batched transactions. Returns an error if the
    /// writer task has shut down or the send fails.
    ///
    /// Non-agent `file:*` events are downgraded to a transient broadcast
    /// ([`is_transient_file_event`]) so watcher noise never reaches `SQLite`;
    /// callers see the same `Ok(Event)` shape either way.
    ///
    /// An event published inside a bound wire principal's request — the
    /// owner over UDS as much as a collaborator — is re-stamped with that
    /// principal, `{ type: user, id: principalId, name }` (multiplayer w4),
    /// whatever actor the emitting path set, so subscribers see who acted
    /// and no code path can attribute a person's action to someone else.
    /// Only an agent-actored event keeps its actor: the agent is the event's
    /// subject (`getAgentActivity` groups by it), not the person who prodded
    /// it. Agent and daemon callers' actors are kept as supplied.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the event writer task has shut down or dropped the response.
    ///
    /// # Panics
    /// Panics if the writer admission mutex is poisoned.
    pub async fn publish(&self, ev: &NewEvent) -> Result<Event> {
        // A machine's hidden home record is never seen: its events are
        // neither stored nor broadcast, only handed to the home relay.
        if ev.workspace_id.is_home_record() {
            return Ok(self.tap_home_record(ev));
        }
        if TASK_PROJECTION_EVENT_TYPES.contains(&ev.event_type.as_str()) {
            // Keep projection futures off the deeply nested agent delivery
            // and `workspace.create` stacks (see `crate::stack_frame`).
            return boxed_await(|| self.publish_note_and_task_changes(ev)).await;
        }
        if ev.event_type == intent_core::events::WORKSPACE_DELETED {
            self.task_event_baselines.remove(&ev.workspace_id);
        }
        boxed_await(|| self.publish_raw(ev)).await
    }

    /// `ev` as [`Self::publish`] would persist it, for a domain write that
    /// appends it in its own transaction and hands it back to this bus
    /// through [`intent_store::CommittedEvents`] (the store's after-commit
    /// hand-off) instead of publishing it: re-stamped with the bound wire
    /// principal as `publish` does.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an event `publish` routes specially
    /// ([`EventBus::routes_specially`]), which must keep going through it;
    /// `Error::Internal` after [`Self::shutdown`], as `publish`.
    ///
    /// # Panics
    /// Panics if the writer admission mutex is poisoned.
    pub async fn prepare_append(&self, ev: &NewEvent) -> Result<NewEvent> {
        if publish_routes_specially(ev) {
            return Err(Error::InvalidParams(format!(
                "{} events go through EventBus::publish, not a transaction append",
                ev.event_type
            )));
        }
        Ok(self.append_stamp().await?.stamped(ev.clone()))
    }

    /// The attribution [`Self::publish`] would give this caller's events,
    /// resolved once (it may read the store), for a write that builds its
    /// events inside its transaction and stamps them there without waiting
    /// ([`AppendStamp::appendable`]).
    ///
    /// # Errors
    ///
    /// `Error::Internal` after [`Self::shutdown`], as `publish`: no new
    /// durable publication is admitted.
    ///
    /// # Panics
    /// Panics if the writer admission mutex is poisoned.
    pub async fn append_stamp(&self) -> Result<AppendStamp> {
        if self.writer_tx.lock().unwrap().is_none() {
            return Err(Error::Internal("event writer task closed".to_string()));
        }
        let principal = match crate::principal_ops::attributed_caller_id() {
            Some(principal_id) => {
                let name = self
                    .attribution_name(&principal_id)
                    .await
                    .unwrap_or_else(|| principal_id.0.clone());
                Some(EventActor {
                    actor_type: ActorType::User,
                    id: Some(principal_id.0),
                    name: Some(name),
                    ..Default::default()
                })
            }
            None => None,
        };
        Ok(AppendStamp { principal })
    }

    /// Whether [`Self::publish`] does more for `ev` than persist and
    /// broadcast it, so it cannot be appended in a domain transaction: see
    /// [`publish_routes_specially`].
    #[must_use]
    pub fn routes_specially(ev: &NewEvent) -> bool {
        publish_routes_specially(ev)
    }

    async fn publish_raw(&self, ev: &NewEvent) -> Result<Event> {
        // Admission also covers the attribution lookup, which uses the store.
        // The admitted sender keeps the receiver alive through enqueue; no
        // new sender can be obtained once shutdown takes the shared sender.
        let writer_tx = self
            .writer_tx
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| Error::Internal("event writer task closed".to_string()))?;
        let attributed = self.attribute_to_caller(ev).await;
        let ev = attributed.as_ref().unwrap_or(ev);
        if is_transient_file_event(ev) {
            let event = self.publish_transient(ev);
            // The persisted path awaits `writer_tx.send()`, which yields and lets
            // delivery tasks drain the broadcast buffer. The transient path never
            // pends, so a non-collapsing burst (e.g. the watcher's shutdown
            // `flush_all`) could otherwise push past BROADCAST_CAPACITY in one
            // non-yielding loop and lag every subscriber off events that — being
            // transient — are not recoverable from the log. Yield to keep the
            // publish loop cooperative.
            tokio::task::yield_now().await;
            return Ok(event);
        }
        // The writer task appends the event as the owner, outside any
        // request-write scope: accepted owner-local state for stage C.
        intent_core::request_scope::accepted_owner_local("event_writer");
        let (tx, rx) = oneshot::channel();
        let req = (ev.clone(), tx);
        writer_tx
            .send(req)
            .await
            .map_err(|_| Error::Internal("event writer task closed".to_string()))?;
        drop(writer_tx);
        rx.await
            .map_err(|_| Error::Internal("event writer task dropped response".to_string()))?
    }

    /// The principal-stamped copy of a non-agent-actored `ev` when the
    /// current request is a bound wire principal's — `{ type: user, id:
    /// principalId, name }`; `None` only when there is no bound principal.
    /// The type and id come from the caller binding alone: when the
    /// principal row cannot be read the name falls back to the id, so an
    /// unavailable read path never lets the supplied actor stand in for
    /// the person who acted.
    async fn attribute_to_caller(&self, ev: &NewEvent) -> Option<NewEvent> {
        if ev.actor.actor_type == ActorType::Agent {
            return None;
        }
        let principal_id = crate::principal_ops::attributed_caller_id()?;
        let name = self
            .attribution_name(&principal_id)
            .await
            .unwrap_or_else(|| principal_id.0.clone());
        let mut stamped = ev.clone();
        stamped.actor = EventActor {
            actor_type: ActorType::User,
            id: Some(principal_id.0),
            name: Some(name),
            ..Default::default()
        };
        Some(stamped)
    }

    /// The attribution name of `principal_id`, reused for
    /// [`ATTRIBUTION_NAME_TTL`] after each load from the store.
    async fn attribution_name(&self, principal_id: &PrincipalId) -> Option<String> {
        {
            let cache = self.attribution_names.lock().ok()?;
            if let Some((loaded_at, name)) = cache.get(principal_id) {
                if loaded_at.elapsed() < ATTRIBUTION_NAME_TTL {
                    return Some(name.clone());
                }
            }
        }
        let principal = self.store.get_principal(principal_id).await.ok()?;
        let name = crate::principal_ops::principal_attribution_name(&principal);
        if let Ok(mut cache) = self.attribution_names.lock() {
            cache.retain(|_, (loaded_at, _)| loaded_at.elapsed() < ATTRIBUTION_NAME_TTL);
            cache.insert(principal_id.clone(), (Instant::now(), name.clone()));
        }
        Some(name)
    }

    /// Mint an event id (`UUIDv7`) + timestamp and broadcast to live subscribers
    /// WITHOUT persisting. Used for high-volume ephemeral events (e.g.
    /// `chat:stream:delta`) that do not need durable storage. The wire shape
    /// matches persisted events exactly (same id/timestamp minting as
    /// `Store::insert_event`), so subscribers see identical structure.
    ///
    /// **Ordering guarantee**: Events broadcast from a single publisher (e.g., one
    /// agent session) are delivered to subscribers in publish order, whether they
    /// are transient or persisted. This holds because the writer broadcasts a
    /// persisted event before it resolves the publisher's oneshot, so
    /// `publish().await` returns only once the event is already on the channel
    /// (see `flush_prepared`). Cross-publisher ordering is not guaranteed; if
    /// publisher A calls `publish_transient(ev1)` and publisher B calls
    /// `publish(ev2).await` concurrently, A's transient event may broadcast before
    /// B's persisted event commits, even if B's call started first.
    #[must_use]
    pub fn publish_transient(&self, ev: &NewEvent) -> Event {
        if ev.workspace_id.is_home_record() {
            return self.tap_home_record(ev);
        }
        let event = Arc::new(unpublished(ev));
        // Broadcast on the same channel so transient/persisted events interleave
        // correctly for subscribers (ordering preserved from a single publisher).
        self.tx.publish(Arc::new(BroadcastEvent::Public(
            Arc::clone(&event),
            None,
            EnvelopeOrigin::Local,
        )));
        Arc::unwrap_or_clone(event)
    }

    /// Subscribe with `filter`. The returned [`Subscription`] yields batches of
    /// matched events; when `filter.batch_window` is `None` each matched event
    /// is delivered immediately as a single-element batch.
    #[must_use]
    pub fn subscribe(&self, filter: SubscriptionFilter) -> Subscription {
        let (rx, observed, fence, controls) = self.tx.receiver();
        let (out_tx, out_rx) = mpsc::channel(SUBSCRIBER_QUEUE_CAPACITY);
        let handle = intent_core::spawn_daemon(delivery_task(
            rx, filter, out_tx, observed, controls, None, None,
        ));
        Subscription {
            rx: out_rx,
            handle,
            fence,
            monitor_recipient: None,
        }
    }
    /// Subscribe on the existing queue with an original native monitor recipient.
    /// Every private event still needs fresh original account/workspace admission.
    #[must_use]
    pub fn subscribe_monitor(
        &self,
        filter: SubscriptionFilter,
        owner: Arc<dyn intent_core::repository_request::RepositoryMonitorEventRecipient>,
        subscription_id: String,
    ) -> Subscription {
        let (out, rx) = mpsc::channel(SUBSCRIBER_QUEUE_CAPACITY);
        let (raw, observed, fence, controls) = self.tx.receiver();
        let recipient = Recipient {
            owner: owner.clone(),
            subscription_id,
        };
        let handle = intent_core::spawn_daemon(delivery_task(
            raw,
            filter,
            out,
            observed,
            controls,
            Some(recipient),
            None,
        ));
        Subscription {
            rx,
            handle,
            fence,
            monitor_recipient: Some(owner),
        }
    }

    /// Opt an original qualified chat recipient into payload-free history
    /// invalidations. The notification grants no read or output authority:
    /// consumers must re-read under this same recipient and retain its fences.
    #[must_use]
    pub fn subscribe_history(
        &self,
        filter: SubscriptionFilter,
        agent_id: String,
        owner: Arc<dyn intent_core::repository_request::RepositoryMonitorHistoryRecipient>,
    ) -> Subscription {
        let (out, rx) = mpsc::channel(SUBSCRIBER_QUEUE_CAPACITY);
        let (raw, observed, fence, controls) = self.tx.receiver();
        let handle = intent_core::spawn_daemon(delivery_task(
            raw,
            filter,
            out,
            observed,
            controls,
            None,
            Some((agent_id, owner)),
        ));
        Subscription {
            rx,
            handle,
            fence,
            monitor_recipient: None,
        }
    }

    /// Called only after the original qualified message commit. Generic event
    /// subscriptions never receive this notification, even as a public marker.
    pub(crate) fn notify_monitor_history(&self, agent_id: &str) {
        self.tx.publish(Arc::new(BroadcastEvent::HistoryChanged(
            agent_id.to_owned(),
        )));
    }

    pub(crate) fn publish_monitor(
        &self,
        event: Event,
        binding: Option<intent_core::review_monitor::ReviewMonitorBinding>,
        source: Arc<dyn intent_core::repository_request::RepositoryMonitorEventSource>,
    ) -> Result<()> {
        let fence = source.clone();
        let mut envelope = Some(BroadcastEvent::Monitor(Box::new(MonitorEvent {
            event,
            binding,
            source,
        })));
        fence.with_current(&mut || {
            if let Some(envelope) = envelope.take() {
                self.tx.publish(Arc::new(envelope));
            }
            Ok(())
        })
    }
}

/// The caller attribution [`EventBus::publish`] stamps on events, resolved
/// once before a write transaction ([`EventBus::append_stamp`]) and applied
/// inside it without waiting.
#[derive(Debug, Clone)]
pub struct AppendStamp {
    /// The bound wire principal's actor; `None` when the caller has none.
    principal: Option<EventActor>,
}

impl AppendStamp {
    /// `ev` with this caller's attribution, as `publish` would persist it:
    /// an agent's event keeps its actor.
    #[must_use]
    pub fn stamped(&self, mut ev: NewEvent) -> NewEvent {
        if let Some(actor) = &self.principal {
            if ev.actor.actor_type != ActorType::Agent {
                ev.actor = actor.clone();
            }
        }
        ev
    }

    /// The events of `events` a transaction may append, stamped; the ones
    /// `publish` routes specially ([`EventBus::routes_specially`]) are left
    /// out, for the caller to publish after the commit.
    #[must_use]
    pub fn appendable(&self, events: Vec<NewEvent>) -> Vec<NewEvent> {
        events
            .into_iter()
            .filter(|ev| !publish_routes_specially(ev))
            .map(|ev| self.stamped(ev))
            .collect()
    }
}

/// Note and task events: [`EventBus::publish`] also updates the task
/// projection for them.
const TASK_PROJECTION_EVENT_TYPES: &[&str] = &[
    intent_core::events::NOTE_CREATED,
    intent_core::events::NOTE_UPDATED,
    intent_core::events::NOTE_DELETED,
    intent_core::events::TASK_CREATED,
    intent_core::events::TASK_STATUS_CHANGED,
];

/// Whether [`EventBus::publish`] does more for `ev` than persist and
/// broadcast it, so it cannot be appended in a domain transaction
/// ([`EventBus::prepare_append`]): a home record's event (never stored), a
/// transient `file:*` event (never stored), an `agent:tool:call` (persisted
/// truncated), note and task events (task projection) and
/// `workspace:deleted` (clears the task-event baselines). A new special
/// route in `publish` belongs here too.
fn publish_routes_specially(ev: &NewEvent) -> bool {
    ev.workspace_id.is_home_record()
        || is_transient_file_event(ev)
        || TASK_PROJECTION_EVENT_TYPES.contains(&ev.event_type.as_str())
        || ev.event_type == intent_core::events::WORKSPACE_DELETED
        || ev.event_type == intent_core::events::AGENT_TOOL_CALL
}

/// The after-commit hand-off: events a domain write appended in its own
/// transaction go on the fabric in seq order, with no second insert. The
/// store calls it after COMMIT while the writer still holds the tenant's
/// slot, so this process's hand-offs keep seq order; it only places
/// envelopes on the ring and never waits.
impl intent_store::CommittedEvents for EventBus {
    fn committed(&self, events: &[(Event, intent_store::EventLink)]) {
        for (event, link) in events {
            self.tx.publish(Arc::new(BroadcastEvent::Public(
                Arc::new(event.clone()),
                Some(*link),
                EnvelopeOrigin::Local,
            )));
        }
    }
}

impl Drop for EventBus {
    fn drop(&mut self) {
        // Dropping writer_tx signals the writer task to shut down after draining.
        // (The channel closes when all Senders drop; the task sees Err on recv.)
    }
}

/// One item yielded by [`Subscription::recv_delivery`]: a batch of matched
/// events, or an in-band lag marker sitting exactly at the gap position in the
/// delivery order — everything queued before it was received before the drop,
/// everything after it was published after. The marker is conservative: the
/// filter is applied AFTER the broadcast receive, so the dropped events MAY or
/// may not have matched this subscription's filter.
#[derive(Debug)]
pub enum Delivery {
    /// A batch of matched events (single-element when `batch_window` is `None`),
    /// shared via `Arc<Event>` so multi-subscriber fanout copies pointers only.
    Batch(Vec<Arc<Event>>),
    /// The subscriber fell behind and the broadcast ring dropped `n` events
    /// before delivery (slow consumer). Persisted events remain in the log;
    /// transient events are lost. Consumers that need convergence (the chat
    /// forwarder) recover with a bounded re-read; [`Subscription::recv`]
    /// consumers see no marker (skipped transparently).
    Lagged(u64),
    /// Private ordered control receipt, emitted after all preceding raw items.
    Fence(oneshot::Sender<()>),
    /// Already-authorized private native frame; never flatten into public events.
    Monitor(PrivateEventDelivery),
    /// Private history changed; re-read with the original qualified recipient.
    /// Contains no private row, metadata, or authority.
    HistoryChanged,
}

/// Internal envelope carried on a [`Subscription`]'s bounded queue: the
/// public [`Delivery`] plus, for `Delivery::Batch`, the highest stored
/// [`intent_store::EventSeq`] among the events in that batch (`None` when all
/// events in the batch were transient).
#[derive(Debug)]
pub(super) struct QueuedDelivery {
    pub(super) delivery: Delivery,
    pub(super) max_seq: Option<intent_store::EventSeq>,
}

impl QueuedDelivery {
    pub(super) const fn other(delivery: Delivery) -> Self {
        Self {
            delivery,
            max_seq: None,
        }
    }
}

/// A live subscription. Yields filtered (and optionally batched) events via
/// [`Subscription::recv`]; dropping it aborts the backing delivery task.
pub struct Subscription {
    rx: mpsc::Receiver<QueuedDelivery>,
    fence: FenceHandle,
    handle: JoinHandle<()>,
    monitor_recipient:
        Option<Arc<dyn intent_core::repository_request::RepositoryMonitorEventRecipient>>,
}

impl Subscription {
    /// Obtain the private control handle for this receiver.
    #[must_use]
    pub fn fence_handle(&self) -> FenceHandle {
        self.fence.clone()
    }

    /// Await the next batch of matched events. Returns `None` once the bus is
    /// dropped and all buffered batches have been drained. Lag markers are
    /// skipped transparently — consumers that must react to upstream loss
    /// (the chat forwarder) use [`Subscription::recv_delivery`] instead.
    pub async fn recv(&mut self) -> Option<Vec<Event>> {
        self.recv_batch_with_seq()
            .await
            .map(|(batch, _)| batch.into_iter().map(Arc::unwrap_or_clone).collect())
    }

    /// Zero-clone variant of [`Subscription::recv`] yielding shared `Arc<Event>`
    /// handles directly from [`Delivery::Batch`].
    pub async fn recv_shared(&mut self) -> Option<Vec<Arc<Event>>> {
        self.recv_batch_with_seq().await.map(|(batch, _)| batch)
    }

    /// Await the next batch of matched events together with the highest stored
    /// [`intent_store::EventSeq`] in that batch (`None` when all events in the
    /// batch were transient).
    pub(crate) async fn recv_batch_with_seq(
        &mut self,
    ) -> Option<(Vec<Arc<Event>>, Option<intent_store::EventSeq>)> {
        loop {
            let item = self.rx.recv().await?;
            match item.delivery {
                Delivery::Batch(batch) => return Some((batch, item.max_seq)),
                Delivery::Lagged(_)
                | Delivery::Fence(_)
                | Delivery::Monitor(_)
                | Delivery::HistoryChanged => {}
            }
        }
    }

    /// [`Self::recv_batch_with_seq`] that also reports a lag: `Err(n)` when
    /// the ring dropped `n` envelopes (durable ones included) at this point.
    pub(crate) async fn recv_batch_or_lag(
        &mut self,
    ) -> Option<std::result::Result<(Vec<Arc<Event>>, Option<intent_store::EventSeq>), u64>> {
        loop {
            let item = self.rx.recv().await?;
            match item.delivery {
                Delivery::Batch(batch) => return Some(Ok((batch, item.max_seq))),
                Delivery::Lagged(n) => return Some(Err(n)),
                Delivery::Fence(_) | Delivery::Monitor(_) | Delivery::HistoryChanged => {}
            }
        }
    }

    /// Await the next [`Delivery`] — a batch OR an in-band lag marker.
    /// Returns `None` once the bus is dropped and the queue is drained.
    pub async fn recv_delivery(&mut self) -> Option<Delivery> {
        self.rx.recv().await.map(|item| item.delivery)
    }

    /// Non-blocking [`Subscription::recv_delivery`]: the next queued delivery,
    /// or `None` when the queue is currently empty (or closed and drained).
    pub fn try_recv_delivery(&mut self) -> Option<Delivery> {
        self.rx.try_recv().ok().map(|item| item.delivery)
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if let Some(recipient) = &self.monitor_recipient {
            recipient.retire();
        }
        self.handle.abort();
    }
}

/// Writer task: drains events from the inbound channel, batch-persists them in
/// a single transaction (up to `WRITER_BATCH_SIZE` per batch), then broadcasts
/// each stored event in order and only afterwards resolves its oneshot (the
/// order single-publisher delivery depends on — see [`flush_prepared`]). Stops
/// when the channel closes (all `EventBus` handles dropped).
///
/// **Latency/batching**: after awaiting the first event, the task greedily
/// drains whatever is already queued (`try_recv`) and flushes immediately — a
/// lone publish commits without any artificial batch-window wait, while
/// sustained bursts still coalesce because events that queue during the
/// previous flush's `SQLite` commit drain into the next batch.
///
/// **Shutdown invariant**: The task receives `None` from `rx.recv()` only after
/// all `EventBus` clones (and their `writer_tx` senders) have been dropped. This
/// guarantees no `publish()` call can be awaiting a response when the task exits,
/// because `publish()` requires a live `writer_tx` to send the request. Every
/// iteration flushes `pending` before looping, and `recv()` keeps returning
/// buffered events after the channel closes (before yielding `None`), so no
/// event is dropped at shutdown.
async fn writer_task(
    store: Store,
    rx: mpsc::Receiver<WriterRequest>,
    broadcast_tx: Arc<dyn EventFabric>,
) {
    let fence_store = store.clone();
    writer_loop(
        move |events: Arc<[NewEvent]>| {
            let store = store.clone();
            async move { store.insert_events_linked(&events).await }
        },
        rx,
        broadcast_tx,
        move |e: &Error| fence_store.refused_by_own_fence(e),
    )
    .await;
}

/// Receive/drain/flush core of [`writer_task`], generic over the batch insert
/// so tests can drive it under a paused clock with a no-I/O insert (the same
/// shape as [`flush_prepared`]). The loop contains no timer wait: an idle
/// publish flushes as soon as it is received. The prepared batch is shared as
/// an `Arc<[NewEvent]>` so each retry attempt's future owns its input.
pub(crate) async fn writer_loop<F, Fut, B>(
    insert: F,
    mut rx: mpsc::Receiver<WriterRequest>,
    broadcast_tx: B,
    own_refusal: impl Fn(&Error) -> bool,
) where
    B: EventFabric,
    F: Fn(Arc<[NewEvent]>) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<(Event, intent_store::EventLink)>>>,
{
    let mut pending: Vec<WriterRequest> = Vec::with_capacity(WRITER_BATCH_SIZE);

    loop {
        // Idle: block until the next publish arrives (or the channel closes).
        match rx.recv().await {
            Some(req) => pending.push(req),
            // Channel closed (all EventBus dropped): nothing pending (every
            // iteration flushes before looping), so just stop.
            None => return,
        }
        // Greedily drain events that are already queued, up to the batch size;
        // any leftovers stay in the channel for the next iteration.
        while pending.len() < WRITER_BATCH_SIZE {
            match rx.try_recv() {
                Ok(req) => pending.push(req),
                Err(_) => break,
            }
        }
        flush_batch(&insert, &mut pending, &broadcast_tx, &own_refusal).await;
    }
}

/// Helper: batch-insert pending events, then broadcast each in order and resolve
/// its oneshot (broadcast first — see [`flush_prepared`]).
/// Oversized `agent:tool:call` payloads are bounded in the persisted copy only
/// ([`TOOL_CALL_PERSIST_CAP_BYTES`]); the broadcast (and the publisher's
/// returned event) keeps the original full payload so live consumers (§7.1
/// tool-block synthesis) are unaffected.
async fn flush_batch<F, Fut, B>(
    insert: &F,
    pending: &mut Vec<WriterRequest>,
    broadcast_tx: &B,
    own_refusal: &impl Fn(&Error) -> bool,
) where
    B: EventFabric + ?Sized,
    F: Fn(Arc<[NewEvent]>) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<(Event, intent_store::EventLink)>>>,
{
    let events: Arc<[NewEvent]> = pending
        .iter()
        .map(|(ev, _)| truncate_tool_call_for_persist(ev).unwrap_or_else(|| ev.clone()))
        .collect();
    flush_prepared(
        || insert(Arc::clone(&events)),
        pending,
        broadcast_tx,
        own_refusal,
    )
    .await;
}

/// Insert-retry + broadcast/resolve core of [`flush_batch`], generic over the
/// insert operation so tests can inject failures (monorepo#2673).
///
/// On success each stored event is broadcast BEFORE its publisher's oneshot
/// resolves, so `publish().await` returns only once the event is already on
/// the channel and the publisher's next (possibly transient) event cannot
/// overtake it (intent-hq/intent#7296).
///
/// Transient insert failures ([`is_transient_insert_error`]) retry with a
/// capped exponential backoff ([`INSERT_RETRY_BACKOFF`] doubling up to
/// [`INSERT_RETRY_BACKOFF_CAP`]) for as long as the first attempt is less
/// than [`INSERT_RETRY_DEADLINE`] ago; permanent failures fail immediately.
/// On final failure the batch is dropped for live subscribers too
/// (append-then-broadcast: no durable append → no broadcast), so the drop is
/// logged at error level with the event count and types before the
/// publishers' oneshots resolve with the error.
///
/// Worst-case stall: each attempt can itself block for the write pool's
/// acquire timeout (10s) or `SQLite`'s `busy_timeout` (5s) on
/// `BEGIN IMMEDIATE`, so a wedged database stalls the writer (and, through
/// the oneshots and the bounded writer channel, its publishers) for the
/// deadline plus at most one further attempt before the drop. That stall is
/// the deliberate trade (intent-hq/intent#5337): the previous 3-attempt
/// budget (~30s) was shorter than an ordinary bulk `workspace.delete`'s pool
/// saturation and lost events; a dedicated bus connection was rejected
/// because it only moves the same wait onto `SQLite`'s 5s `busy_timeout`
/// (still exhausted by a 30s+ saturation) while reintroducing the in-process
/// writer-vs-writer busy contention the single-connection write pool exists
/// to eliminate.
///
/// Retrying a batch insert cannot duplicate events: event ids are minted
/// INSIDE `insert_events` per call, and its rollback guard unwinds failed
/// attempts, so each retry is a fresh, self-contained transaction. If id
/// minting is ever hoisted out of `insert_events` (e.g. into the bus), a
/// retry after an ambiguous commit failure could double-insert — revisit
/// this retry loop then.
pub(crate) async fn flush_prepared<F, Fut, B>(
    mut insert: F,
    pending: &mut Vec<WriterRequest>,
    broadcast_tx: &B,
    own_refusal: impl Fn(&Error) -> bool,
) where
    B: EventFabric + ?Sized,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Vec<(Event, intent_store::EventLink)>>>,
{
    // Held until the batch is published (or dropped): see
    // `EventFabric::commit_ticket`.
    let _ticket = broadcast_tx.commit_ticket();
    let started = tokio::time::Instant::now();
    let mut attempt = 1u32;
    let result = loop {
        match insert().await {
            Ok(stored) => break Ok(stored),
            Err(e)
                if started.elapsed() < INSERT_RETRY_DEADLINE && is_transient_insert_error(&e) =>
            {
                tracing::warn!(
                    attempt,
                    elapsed = ?started.elapsed(),
                    events = pending.len(),
                    error = %e,
                    "transient event batch insert failure; retrying"
                );
                let backoff = INSERT_RETRY_BACKOFF
                    .saturating_mul(1u32 << (attempt - 1).min(16))
                    .min(INSERT_RETRY_BACKOFF_CAP);
                tokio::time::sleep(backoff).await;
                attempt += 1;
            }
            Err(e) => break Err(e),
        }
    };

    match result {
        Ok(stored) => {
            for (i, (orig, tx)) in pending.drain(..).enumerate() {
                let (mut evt, link) = stored[i].clone();
                // Restore the original payload (identical when not truncated).
                evt.data = orig.data;
                // Broadcast in insertion order (append-then-broadcast
                // semantics) BEFORE resolving the publisher's oneshot. A
                // woken publisher can resume at once on another worker
                // thread; resolving first let its NEXT event — a transient
                // `chat:stream:delta`, which skips this writer — reach the
                // broadcast ahead of this one, breaking the single-publisher
                // ordering `publish_transient` documents (an agent's closing
                // text overtook a parallel `tool_result`,
                // intent-hq/intent#7296).
                let shared = Arc::new(evt);
                broadcast_tx.publish(Arc::new(BroadcastEvent::Public(
                    Arc::clone(&shared),
                    Some(link),
                    EnvelopeOrigin::Local,
                )));
                if !tx.is_closed() {
                    let _ = tx.send(Ok(Arc::unwrap_or_clone(shared)));
                }
            }
        }
        Err(e) => {
            // The batch is lost both durably and live: publishers get the
            // error, but subscribers (FE UI, agent subscriptions, hooks) see
            // nothing at all — log loudly so drops are visible (monorepo#2673).
            let mut event_types: Vec<&str> = pending
                .iter()
                .map(|(ev, _)| ev.event_type.as_str())
                .collect();
            event_types.sort_unstable();
            event_types.dedup();
            let fenced = own_refusal(&e);
            if fenced {
                // This process's own fence refused the batch after it
                // fired (a clean stop, or a lost lease the fence already
                // logged at WARN): the expected end of the tenant here.
                tracing::debug!(
                    events = pending.len(),
                    event_types = ?event_types,
                    error = %e,
                    "event batch refused by this process's fired tenant fence; dropped"
                );
            } else {
                tracing::error!(
                    events = pending.len(),
                    event_types = ?event_types,
                    error = %e,
                    "event batch insert failed; dropping batch (not persisted, not broadcast)"
                );
            }
            // On batch failure, resolve all oneshots with the same error
            // message, keeping `NotOwner` so publishers can tell a fence
            // refusal apart.
            let refusal = match &e {
                Error::NotOwner(reason) if fenced => Some(reason.clone()),
                _ => None,
            };
            let err_msg = format!("batch insert failed: {e}");
            for (_, tx) in pending.drain(..) {
                let _ = tx.send(Err(refusal.as_ref().map_or_else(
                    || Error::Internal(err_msg.clone()),
                    |reason| Error::NotOwner(reason.clone()),
                )));
            }
        }
    }
}

/// Whether a batch-insert error is transient — worth retrying because it
/// reflects momentary contention, not a defect in the batch itself: the
/// single-connection write pool's acquire timed out (`insert_events` maps
/// this to "acquire connection failed: pool timed out …"), or `SQLite`
/// reported the database busy/locked (a cross-process writer holding the
/// lock past `busy_timeout`). Everything else (constraint violations,
/// payload serialization failures, I/O errors, and an acquire on a *closed*
/// pool — daemon shutdown, which no amount of waiting recovers from) is
/// permanent and fails the batch immediately. String matching is the only
/// classification available: `insert_events` flattens every failure into
/// `Error::Internal(String)`.
pub(crate) fn is_transient_insert_error(e: &Error) -> bool {
    let msg = e.to_string();
    if msg.contains("closed pool") {
        return false;
    }
    msg.contains("acquire connection failed")
        || msg.contains("pool timed out")
        || msg.contains("database is locked")
        || msg.contains("database table is locked")
}

/// Per-subscriber throttle state for the broadcast-lag WARN: at most one WARN
/// per [`LAG_WARN_INTERVAL`], with skipped counts accumulated across
/// suppressed reports so no drop goes uncounted in the next WARN.
#[derive(Default)]
pub(crate) struct LagWarnThrottle {
    skipped: u64,
    last_warn: Option<Instant>,
}

impl LagWarnThrottle {
    /// Record `n` skipped events at `now`. Returns the accumulated skipped
    /// total (resetting it) when a WARN is due — on the first lag, then at
    /// most once per [`LAG_WARN_INTERVAL`] — or `None` while throttled.
    pub(crate) fn record(&mut self, n: u64, now: Instant) -> Option<u64> {
        self.skipped = self.skipped.saturating_add(n);
        match self.last_warn {
            Some(prev) if now.duration_since(prev) < LAG_WARN_INTERVAL => None,
            _ => {
                self.last_warn = Some(now);
                Some(std::mem::take(&mut self.skipped))
            }
        }
    }
}

/// Per-subscriber delivery loop: filter, then coalesce within `batch_window`.
async fn delivery_task(
    mut rx: broadcast::Receiver<Arc<BroadcastEvent>>,
    filter: SubscriptionFilter,
    out: mpsc::Sender<QueuedDelivery>,
    mut observed: u128,
    mut controls: mpsc::Receiver<FenceRequest>,
    recipient: Option<Recipient>,
    history: Option<(
        String,
        Arc<dyn intent_core::repository_request::RepositoryMonitorHistoryRecipient>,
    )>,
) {
    let mut pending: Option<FenceRequest> = None;
    let mut controls_open = true;
    let batch_window = filter.batch_window;
    let mut buffer: Vec<Arc<Event>> = Vec::new();
    let mut buffer_max_seq: Option<intent_store::EventSeq> = None;
    let mut lag_warn = LagWarnThrottle::default();
    // A pending flush deadline, armed on the first matched event of a batch.
    let mut deadline: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    loop {
        if pending.as_ref().is_some_and(|f| f.boundary <= observed) {
            if !fence::flush_fence(
                pending.take().expect("pending fence"),
                &mut buffer,
                &mut buffer_max_seq,
                &out,
            )
            .await
            {
                return;
            }
            // A cancelled private receipt leaves ordinary batching untouched.
            // Clear the timer only when the fence actually drained the batch.
            if buffer.is_empty() {
                deadline = None;
            }
        }
        tokio::select! {
            control = controls.recv(), if pending.is_none() && controls_open => {
                match control {
                    Some(request) => pending = Some(request),
                    None => controls_open = false,
                }
            }
            recv = rx.recv() => match recv {
                Ok(ev) => {
                    observed += 1;
                    let (ev, seq) = match ev.as_ref() {
                        BroadcastEvent::Public(ev, seq, origin) => {
                            // The origin process already ran this consumer's work.
                            if filter.local_origin_only && !origin.is_local() { continue; }
                            (ev, seq.map(|link| link.seq))
                        }
                        // A networked fabric lost envelopes from another
                        // process here: the same in-band marker as ring lag,
                        // after the batch received before the loss. A
                        // consumer of local events only lost nothing.
                        BroadcastEvent::Lost(_) if filter.local_origin_only => continue,
                        BroadcastEvent::Lost(n) => {
                            if !buffer.is_empty() {
                                deadline = None;
                                if out.send(QueuedDelivery {
                                    delivery: Delivery::Batch(std::mem::take(&mut buffer)),
                                    max_seq: buffer_max_seq.take(),
                                }).await.is_err() { return; }
                            }
                            if out.send(QueuedDelivery::other(Delivery::Lagged(*n))).await.is_err() { return; }
                            continue;
                        }
                        BroadcastEvent::HistoryChanged(agent_id) => {
                            let Some((original_agent, _owner)) = &history else { continue };
                            if agent_id != original_agent { continue; }
                            if !buffer.is_empty() {
                                deadline = None;
                                if out.send(QueuedDelivery {
                                    delivery: Delivery::Batch(std::mem::take(&mut buffer)),
                                    max_seq: buffer_max_seq.take(),
                                }).await.is_err() { return; }
                            }
                            if out.send(QueuedDelivery::other(Delivery::HistoryChanged)).await.is_err() { return; }
                            continue;
                        }
                        BroadcastEvent::Monitor(ev) => {
                            let Some(recipient) = &recipient else { continue };
                            if !event_matches(&filter, &ev.event) { continue; }
                            // Preserve barriers across public batches without a
                            // second queue or a plain-event private fallback.
                            if !buffer.is_empty() {
                                deadline = None;
                                if out.send(QueuedDelivery {
                                    delivery: Delivery::Batch(std::mem::take(&mut buffer)),
                                    max_seq: buffer_max_seq.take(),
                                }).await.is_err() { return; }
                            }
                            if let Ok(output) = recipient.project(ev).await {
                                if out.send(QueuedDelivery::other(Delivery::Monitor(output))).await.is_err() { return; }
                            }
                            continue;
                        }
                    };
                    if !event_matches(&filter, ev) {
                        continue;
                    }
                    match batch_window {
                        None => {
                            if out.send(QueuedDelivery {
                                delivery: Delivery::Batch(vec![Arc::clone(ev)]),
                                max_seq: seq,
                            }).await.is_err() {
                                return;
                            }
                        }
                        Some(window) => {
                            buffer.push(Arc::clone(ev));
                            if let Some(s) = seq {
                                buffer_max_seq = Some(buffer_max_seq.map_or(s, |cur| cur.max(s)));
                            }
                            if deadline.is_none() {
                                deadline = Some(Box::pin(tokio::time::sleep(window)));
                            }
                        }
                    }
                }
                // Slow consumer: skip dropped events (persisted events remain in
                // the log; transient events are lost, matching their semantics),
                // but surface the loss twice over — a throttled WARN with the
                // skipped count and the subscription's filter scope, so silent
                // event loss (e.g. a stalled chat transcript) is diagnosable
                // from the log, AND an in-band [`Delivery::Lagged`] marker at
                // the gap position so consumers that need convergence (the
                // chat forwarder) can run a bounded recovery. Any buffered
                // batch flushes FIRST: its events were received before the
                // drop, so the marker stays at the true gap position.
                // Constant-cost invariant: `n` comes from the ring's cursor
                // jump (the dropped events are never touched) and the WARN
                // logs only that count plus the already-in-memory filter
                // summary — no store reads, no per-dropped-event work.
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    observed += u128::from(n);
                    if let Some(skipped) = lag_warn.record(n, Instant::now()) {
                        tracing::warn!(
                            skipped,
                            event_types = ?filter.event_types,
                            workspace = %filter.workspace_id.as_deref().unwrap_or("all"),
                            "event bus subscriber lagged; broadcast dropped events before delivery"
                        );
                    }
                    if !buffer.is_empty() {
                        deadline = None;
                        if out
                            .send(QueuedDelivery {
                                delivery: Delivery::Batch(std::mem::take(&mut buffer)),
                                max_seq: buffer_max_seq.take(),
                            })
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    if out.send(QueuedDelivery::other(Delivery::Lagged(n))).await.is_err() {
                        return;
                    }
                }
                // Bus dropped: flush any buffered batch, then stop.
                Err(broadcast::error::RecvError::Closed) => {
                    if !buffer.is_empty() {
                        let _ = out.send(QueuedDelivery {
                            delivery: Delivery::Batch(std::mem::take(&mut buffer)),
                            max_seq: buffer_max_seq.take(),
                        }).await;
                    }
                    return;
                }
            },
            // Batch window elapsed → flush the coalesced events.
            () = async { deadline.as_mut().unwrap().await }, if deadline.is_some() => {
                deadline = None;
                if !buffer.is_empty()
                    && out
                        .send(QueuedDelivery {
                            delivery: Delivery::Batch(std::mem::take(&mut buffer)),
                            max_seq: buffer_max_seq.take(),
                        })
                        .await
                        .is_err()
                {
                    return;
                }
            }
        }
    }
}

/// Whether `ev` is a `file:*` event that must be broadcast-only.
///
/// Hybrid `file:*` persistence: agent-attributed file changes stay durable
/// because `event.agentActivity` and `event.workspaceSummary` read them back out
/// of the log. Everything else (the watcher's system-attributed changes, user
/// edits) is broadcast to live subscribers and dropped — high-volume rows with
/// no reader.
pub(crate) fn is_transient_file_event(ev: &NewEvent) -> bool {
    ev.event_type.starts_with(intent_core::events::FILE_PREFIX)
        && ev.actor.actor_type != ActorType::Agent
}

/// Returns a persistence copy of `ev` with its `data` bounded to
/// [`TOOL_CALL_PERSIST_CAP_BYTES`], or `None` when the event is not an
/// `agent:tool:call` or its payload already fits (persist the original as-is).
///
/// Oversized payloads have each free-form field (`output`, `input`,
/// `registeredAttachments`) replaced with a marker object:
/// `{ "truncated": true, "originalBytes": N, "preview": "…" }` where `preview`
/// is the first [`TOOL_CALL_FIELD_PREVIEW_BYTES`] bytes of the field's
/// serialized JSON. If the payload is still over the cap afterwards (e.g. an
/// unexpectedly huge scalar field), everything except identity fields is
/// dropped and a top-level `"truncated": true` is set.
fn truncate_tool_call_for_persist(ev: &NewEvent) -> Option<NewEvent> {
    if ev.event_type != intent_core::events::AGENT_TOOL_CALL {
        return None;
    }
    if json_byte_len(&ev.data) <= TOOL_CALL_PERSIST_CAP_BYTES {
        return None;
    }
    let mut data = ev.data.clone();
    if let Some(obj) = data.as_object_mut() {
        for field in ["output", "input", "registeredAttachments"] {
            if let Some(v) = obj.get(field) {
                let serialized = v.to_string();
                if serialized.len() > TOOL_CALL_FIELD_PREVIEW_BYTES {
                    obj.insert(
                        field.to_string(),
                        json!({
                            "truncated": true,
                            "originalBytes": serialized.len(),
                            "preview": utf8_prefix(&serialized, TOOL_CALL_FIELD_PREVIEW_BYTES),
                        }),
                    );
                }
            }
        }
    }
    // Defensive fallback: some other field is unexpectedly huge. Keep only
    // identity fields (plus `filesModified`, the one field `event.agentActivity`
    // reads back from these rows) so the row stays bounded.
    if json_byte_len(&data) > TOOL_CALL_PERSIST_CAP_BYTES {
        if let Some(obj) = data.as_object_mut() {
            let keep = [
                "toolCallId",
                "toolName",
                "title",
                "status",
                "agentId",
                "toolKind",
                "filesModified",
            ];
            obj.retain(|k, _| keep.contains(&k.as_str()));
            obj.insert("truncated".to_string(), Value::Bool(true));
        }
    }
    Some(NewEvent {
        workspace_id: ev.workspace_id.clone(),
        timestamp: ev.timestamp.clone(),
        event_type: ev.event_type.clone(),
        actor: ev.actor.clone(),
        session_id: ev.session_id.clone(),
        correlation_id: ev.correlation_id.clone(),
        parent_event_id: ev.parent_event_id.clone(),
        metadata: ev.metadata.clone(),
        data,
    })
}

/// Byte length of a value's serialized JSON (what `insert_events` writes).
fn json_byte_len(v: &Value) -> usize {
    serde_json::to_string(v).map_or(usize::MAX, |s| s.len())
}

/// The longest prefix of `s` that is at most `max_bytes` bytes and ends on a
/// UTF-8 character boundary.
fn utf8_prefix(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// `ev` as an [`Event`] with a new id, not stored or broadcast.
fn unpublished(ev: &NewEvent) -> Event {
    Event {
        id: Uuid::now_v7().to_string(),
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
