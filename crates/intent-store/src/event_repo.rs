//! Event repository: append-only insert + read-only queries (§9.2 / §10).
//!
//! The log is append-only: this module exposes [`Store::insert_event`] and a
//! set of query methods, but deliberately **no** update or delete path. Ids are
//! minted as `UUIDv7` so they sort by creation time. `actor` and `data` are stored
//! as JSON (`actor` / `data_json` columns), round-tripping the full TS/iOS wire
//! shape; filters over them use `SQLite`'s `json_extract`.

use intent_core::{ActorType, Error, Event, EventActor, Result, WorkspaceId};
use sqlx::sqlite::SqliteRow;
use sqlx::{QueryBuilder, Row, Sqlite};
use uuid::Uuid;

use crate::{enum_to_db, Store};

pub(crate) const EVENT_COLUMNS: &str =
    "id, workspace_id, timestamp, event_type, actor, session_id, \
    correlation_id, parent_event_id, metadata_json, data_json";

/// Max rows removed per retention DELETE statement. Each chunk is its own
/// implicit transaction, so the single-connection write pool is released
/// between chunks and concurrent writers stay responsive (the old
/// single-statement full-table-scan sweep held the pool 2–3.5s on a 1.2GB DB).
pub(crate) const RETENTION_DELETE_CHUNK: i64 = 1000;

/// Event-type prefixes the ephemeral retention sweep removes
/// ([`Store::delete_ephemeral_events_before`]):
/// - agent:stream:* — streaming chunks
/// - file:* — file watcher events (finding F4: 87% of event table)
/// - host:exec:* — streaming command output
pub(crate) const EPHEMERAL_TYPE_PREFIXES: &[&str] = &[
    intent_core::events::AGENT_STREAM_PREFIX,
    "file:",
    "host:exec:",
    "search:",
];

/// Exact event types the ephemeral retention sweep removes.
///
/// `terminal:data` (live PTY output), `script:output` (script PTY output
/// chunks, monorepo#620; exact type, not a `script:` prefix, so
/// `script:state` survives), `workspace:tokenUsage-changed`
/// (intent-hq/intent#12094), and `host:exec:stdout`/`stderr` chunks are now
/// published transient (broadcast-only, never persisted) at the emit site;
/// they stay listed so rows persisted by older daemon versions still age out.
///
/// The rest are high-churn state-notification families (spec P3: 20k+ rows
/// each on the dev seat, never previously swept). Every consumer takes these
/// from the live `events.subscribe` bus and rehydrates current state from its
/// authoritative table (`workspace`, `draft`, `agent_session`,
/// `event_subscription`, `settings` rows) — nothing reads them back from the persisted log by type,
/// so a 72h window loses no history that matters. Exact types only: their
/// lifecycle siblings (`workspace:created/deleted/archived`, `agent:created/
/// deleted/completed/failed`, `agent:queue:processing`, ...) remain audit
/// history and are never swept.
pub(crate) const EPHEMERAL_EVENT_TYPES: &[&str] = &[
    intent_core::events::TERMINAL_DATA,
    intent_core::events::SCRIPT_OUTPUT,
    intent_core::events::WORKSPACE_UPDATED,
    intent_core::events::DRAFT_CHANGED,
    intent_core::events::AGENT_STATUS_CHANGED,
    intent_core::events::AGENT_IDLE,
    intent_core::events::AGENT_SUBSCRIPTIONS_CHANGED,
    intent_core::events::SETTINGS_CHANGED,
    intent_core::events::WORKSPACE_TOKEN_USAGE_CHANGED,
    // queue-egress: allow — retention sweep deletes rows by type; no entry leaves the daemon
    intent_core::events::AGENT_QUEUE_UPDATED,
];

/// Input to [`Store::insert_event`]: an event without its id. The repository
/// mints a `UUIDv7` `id` and returns the persisted [`Event`].
#[derive(Debug, Clone)]
pub struct NewEvent {
    pub workspace_id: WorkspaceId,
    pub timestamp: String,
    pub event_type: String,
    pub actor: EventActor,
    pub session_id: Option<String>,
    pub correlation_id: Option<String>,
    pub parent_event_id: Option<String>,
    pub metadata: Option<serde_json::Value>,
    pub data: serde_json::Value,
}

/// A durable event's position in its tenant's event log: never 0, with
/// gaps allowed. On Postgres it strictly increases in commit order. On
/// `SQLite` it increases only while the newest row is not deleted (see
/// below); a consumer must handle reuse before relying on it as a cursor.
///
/// - Postgres: the row's `row_seq`, taken from the tenant's row counter
///   under the tenant writer lock, so seq order is commit order across every
///   writer of the tenant (the counter is shared by all of the tenant's
///   tables, hence the gaps).
/// - `SQLite`: the row's `rowid`; the single write connection serializes
///   writers. `SQLite` reuses a deleted maximum `rowid`, even within one
///   process: retention deletes by timestamp, so it can remove the newest
///   row, and the next insert then takes that row's seq again. A consumer
///   whose cursor equals the reused seq skips that event. A full `VACUUM`
///   may also renumber rows. So a `SQLite` seq is safe as a cursor only
///   while no delete can remove the newest row between reads; a durable
///   cursor needs an `AUTOINCREMENT` seq first.
///
/// The seq stays inside the daemon: it is not part of [`Event`] or the wire.
pub type EventSeq = u64;

/// A committed event's place in the tenant's event log: its seq, and the
/// seq of the tenant's event before it (`prev`).
///
/// On Postgres a trigger records `prev` in the insert transaction, under
/// the tenant writer lock, on every insert path (`event.prev_seq`, monorepo
/// `docs/ARCHITECTURE.md`). Event seqs are not contiguous (other tables
/// take numbers from the same tenant counter), so `prev` is how a receiver
/// that last saw seq `prev` knows it missed nothing: `prev` is 0 for the
/// tenant's first event, and every event with a seq up to `prev` committed
/// no later than this one (in an earlier transaction, or in the same one
/// for a batch or a transaction's appends). `SQLite` keeps no chain: `prev`
/// is `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventLink {
    /// The event's seq.
    pub seq: EventSeq,
    /// The seq of the tenant's previous event; `None` where the backend
    /// keeps no chain.
    pub prev: Option<EventSeq>,
}

impl EventLink {
    /// A link with no chain (`SQLite`).
    #[must_use]
    pub fn unchained(seq: EventSeq) -> Self {
        Self { seq, prev: None }
    }
}

/// Takes the events a domain write appended in its own transaction, once
/// that transaction committed: the after-commit half of the event append
/// (monorepo `docs/ARCHITECTURE.md`, "Owner work vs request writes",
/// Decisions). The event bus implements it to put the events on its fabric
/// without a second insert.
///
/// The store calls [`Self::committed`] once per committed transaction that
/// appended events, with all of them in seq order, after COMMIT returned
/// and before this process's next writer of the tenant can commit: on
/// Postgres the transaction still holds the tenant's writer slot, on
/// `SQLite` the write connection. So within one process hand-offs follow
/// seq order. A transaction that rolls back or fails to commit hands off
/// nothing.
///
/// Events the bus's batching writer inserts ([`Store::insert_events`]) are
/// not handed off here; it broadcasts them itself after its own commit, so
/// it orders its events against a hand-off only by commit, not on the
/// fabric.
///
/// It runs while the slot is held, so it must not wait and must not write
/// to the store.
pub trait CommittedEvents: Send + Sync {
    /// The committed transaction's appended events, in seq order, each
    /// with its [`EventLink`].
    fn committed(&self, events: &[(Event, EventLink)]);
}

/// A [`CommittedEvents`] that hands off nothing: the appended events are
/// durable only (a caller with no event bus).
#[derive(Debug, Clone, Copy, Default)]
pub struct NoHandOff;

impl CommittedEvents for NoHandOff {
    fn committed(&self, _events: &[(Event, EventLink)]) {}
}

/// The events a store write appends in its own transaction, built from the
/// write's outcome: the `*_with_events` twin of a write takes one, so the
/// events commit with the row they announce or not at all (monorepo
/// `docs/ARCHITECTURE.md`, gate family "Write, then publish in order").
/// Then the event log's seq order is the rows' commit order across every
/// process of the tenant.
///
/// [`Self::new`]'s `build` runs inside the transaction once the write has
/// its outcome: it must not wait or touch the store, and an error rolls the
/// write back. An empty list appends nothing. Once committed, the appended
/// events go to `after_commit`, in seq order, after the store has updated
/// its own process-local state for the write (so a subscriber that reads
/// the row on the event sees it).
pub struct TxEvents<'a, T: ?Sized> {
    build: &'a (dyn Fn(&T) -> Result<Vec<NewEvent>> + Send + Sync),
    after_commit: std::sync::Arc<dyn CommittedEvents>,
}

impl<'a, T: ?Sized> TxEvents<'a, T> {
    /// `build` maps the write's outcome to the events to append;
    /// `after_commit` takes them once committed.
    #[must_use]
    pub fn new(
        build: &'a (dyn Fn(&T) -> Result<Vec<NewEvent>> + Send + Sync),
        after_commit: std::sync::Arc<dyn CommittedEvents>,
    ) -> Self {
        Self {
            build,
            after_commit,
        }
    }

    /// The events to append for `outcome`.
    pub(crate) fn build(&self, outcome: &T) -> Result<Vec<NewEvent>> {
        (self.build)(outcome)
    }

    /// The hand-off for committed events, run after `local` (the store's
    /// process-local update for the write).
    pub(crate) fn after<L>(&self, local: L) -> std::sync::Arc<dyn CommittedEvents>
    where
        L: Fn() + Send + Sync + 'static,
    {
        std::sync::Arc::new(LocalThen {
            local,
            next: std::sync::Arc::clone(&self.after_commit),
        })
    }
}

impl<T: ?Sized> std::fmt::Debug for TxEvents<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxEvents").finish_non_exhaustive()
    }
}

/// A hand-off that first updates the store's process-local state for the
/// write (a cache the event's readers consult), then hands the events on.
struct LocalThen<L> {
    local: L,
    next: std::sync::Arc<dyn CommittedEvents>,
}

impl<L: Fn() + Send + Sync> CommittedEvents for LocalThen<L> {
    fn committed(&self, events: &[(Event, EventLink)]) {
        (self.local)();
        self.next.committed(events);
    }
}

/// A `SQLite` write transaction (`BEGIN IMMEDIATE` on the sole write
/// connection) that can append events, the `SQLite` twin of the Postgres
/// `WriteTx` append. Finish it with [`Self::finish`]: it commits or rolls
/// back, and only a commit hands the appended events off.
///
/// Cancellation: the caller's future may be dropped at any await.
/// - Before `finish` (during `BEGIN` or the body), the guard owns the
///   connection from the moment it is taken: dropped unfinished, it
///   detaches and closes it instead of returning it to the pool with a
///   transaction open. Closing rolls the transaction back, and the pool
///   opens a fresh write connection on demand.
/// - In `finish`, COMMIT (or ROLLBACK) and the hand-off run in their own
///   task, which owns the connection: once the commit is under way, a
///   cancelled caller cannot make it durable without handing it off.
pub(crate) struct SqliteEventTx {
    conn: Option<sqlx::pool::PoolConnection<Sqlite>>,
    appended: Vec<(Event, EventLink)>,
    #[cfg(test)]
    pauses: TxPauses,
}

/// Test pause points of a [`SqliteEventTx`], for the cancellation tests.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct TxPauses {
    /// Held once `BEGIN` succeeded, before `begin` returns.
    pub(crate) after_begin: Option<std::sync::Arc<intentd_test_support::PausePoint>>,
    /// Held in the commit task once COMMIT succeeded, before the hand-off.
    pub(crate) after_commit: Option<std::sync::Arc<intentd_test_support::PausePoint>>,
}

impl SqliteEventTx {
    /// Take the write connection and open the transaction.
    pub(crate) async fn begin(store: &crate::SqliteStore) -> Result<Self> {
        Self::begin_on(store.write_pool()).await
    }

    /// [`Self::begin`] on the store's write pool `pool`, for a write that
    /// holds only the pool (inside a busy retry).
    pub(crate) async fn begin_on(pool: &crate::StorePool) -> Result<Self> {
        let conn = pool
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("acquire connection failed: {e}")))?;
        let mut tx = Self {
            conn: Some(conn),
            appended: Vec::new(),
            #[cfg(test)]
            pauses: TxPauses::default(),
        };
        if let Err(e) = sqlx::query("BEGIN IMMEDIATE").execute(tx.conn()).await {
            let message = format!("begin IMMEDIATE failed: {e}");
            if crate::is_busy_message(&message) {
                // A busy BEGIN opened no transaction: hand the connection
                // back to the pool, not to the drop guard, which would close
                // the sole write connection on every busy retry. Any other
                // failure leaves the guard to close it.
                drop(tx.conn.take());
            }
            return Err(Error::Internal(message));
        }
        Ok(tx)
    }

    /// [`Self::begin`] with test pause points.
    #[cfg(test)]
    pub(crate) async fn begin_paused(store: &crate::SqliteStore, pauses: TxPauses) -> Result<Self> {
        let mut tx = Self::begin(store).await?;
        if let Some(pause) = &pauses.after_begin {
            pause.pause().await;
        }
        tx.pauses = pauses;
        Ok(tx)
    }

    /// The transaction's connection, for the domain statements.
    pub(crate) fn conn(&mut self) -> &mut sqlx::SqliteConnection {
        self.conn.as_mut().expect("an unfinished SqliteEventTx")
    }

    /// Insert `ev` in this transaction and return its seq. It is handed off
    /// only if the transaction commits.
    pub(crate) async fn append_event(&mut self, ev: &NewEvent) -> Result<EventSeq> {
        let (event, seq) = insert_event_with(self.conn(), ev).await?;
        self.appended.push((event, EventLink::unchained(seq)));
        Ok(seq)
    }

    /// Commit when `body` is `Ok` and hand the appended events to
    /// `after_commit` while the write connection is still held; roll back
    /// otherwise. Both run in their own task (see the type's docs). Returns
    /// the body's value and the appended events.
    pub(crate) async fn finish<T>(
        mut self,
        body: Result<T>,
        after_commit: std::sync::Arc<dyn CommittedEvents>,
    ) -> Result<(T, Vec<(Event, EventLink)>)> {
        let conn = self.conn.take().expect("an unfinished SqliteEventTx");
        let appended = std::mem::take(&mut self.appended);
        let value = match body {
            Ok(value) => value,
            Err(e) => {
                intent_core::spawn_daemon(crate::rollback_or_poison(conn))
                    .await
                    .map_err(|join| Error::Internal(format!("rollback task failed: {join}")))?;
                return Err(e);
            }
        };
        #[cfg(test)]
        let pause = self.pauses.after_commit.take();
        let completion = intent_core::spawn_daemon(async move {
            let ((), conn) =
                crate::commit_with_rollback_guard_holding(conn, Ok(()), "commit failed").await?;
            #[cfg(test)]
            if let Some(pause) = pause {
                pause.pause().await;
            }
            if !appended.is_empty() {
                after_commit.committed(&appended);
            }
            drop(conn);
            Ok::<_, Error>(appended)
        });
        let appended = completion
            .await
            .map_err(|join| Error::Internal(format!("commit task failed: {join}")))??;
        Ok((value, appended))
    }
}

impl SqliteEventTx {
    /// Finish a write whose events, if any, `events` builds from its
    /// outcome: on `Ok`, append them and commit; then run `local` (the
    /// store's process-local update for the write) and hand the events off,
    /// in that order and while the write connection is still held. With no
    /// events (none given, or none built) `local` runs after the commit.
    /// An `Err` body, or an error building or appending, rolls back: nothing
    /// is handed off and `local` does not run.
    pub(crate) async fn commit_with_events<T, L>(
        mut self,
        body: Result<T>,
        events: Option<&TxEvents<'_, T>>,
        local: L,
    ) -> Result<T>
    where
        L: Fn() + Send + Sync + 'static,
    {
        let body = match (body, events) {
            (Ok(outcome), Some(events)) => match self.append_built(&outcome, events).await {
                Ok(()) => Ok(outcome),
                Err(e) => Err(e),
            },
            (body, _) => body,
        };
        let local = std::sync::Arc::new(local);
        let hand_off = match events {
            Some(events) if !self.appended.is_empty() => {
                let local = std::sync::Arc::clone(&local);
                events.after(move || local())
            }
            _ => std::sync::Arc::new(NoHandOff),
        };
        let (outcome, appended) = self.finish(body, hand_off).await?;
        if appended.is_empty() {
            local();
        }
        Ok(outcome)
    }

    async fn append_built<T>(&mut self, outcome: &T, events: &TxEvents<'_, T>) -> Result<()> {
        for event in events.build(outcome)? {
            self.append_event(&event).await?;
        }
        Ok(())
    }
}

impl Drop for SqliteEventTx {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            tracing::warn!("SqliteEventTx dropped unfinished; closing its write connection");
            drop(conn.detach());
        }
    }
}

/// Insert one event through `executor`, minting its id; returns the
/// persisted event and its seq (the row's `rowid`).
async fn insert_event_with<'c, E>(executor: E, ev: &NewEvent) -> Result<(Event, EventSeq)>
where
    E: sqlx::Executor<'c, Database = Sqlite>,
{
    let id = Uuid::now_v7().to_string();
    let actor_json = serde_json::to_string(&ev.actor)
        .map_err(|e| Error::Internal(format!("encode actor failed: {e}")))?;
    let data_json = serde_json::to_string(&ev.data)
        .map_err(|e| Error::Internal(format!("encode data_json failed: {e}")))?;
    let metadata_json = ev
        .metadata
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|e| Error::Internal(format!("encode metadata_json failed: {e}")))?;
    let sql =
        format!("INSERT INTO event ({EVENT_COLUMNS}) VALUES (?,?,?,?,?,?,?,?,?,?) RETURNING rowid");
    let rowid: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(&id)
        .bind(&ev.workspace_id.0)
        .bind(&ev.timestamp)
        .bind(&ev.event_type)
        .bind(&actor_json)
        .bind(&ev.session_id)
        .bind(&ev.correlation_id)
        .bind(&ev.parent_event_id)
        .bind(&metadata_json)
        .bind(&data_json)
        .fetch_one(executor)
        .await
        .map_err(|e| Error::Internal(format!("insert event failed: {e}")))?;
    Ok((persisted_event(ev, id), seq_from_db(rowid)?))
}

/// Filter for [`Store::query_events`]. All set fields are AND-combined; unset
/// fields are ignored. Results are ordered newest-first (`timestamp` DESC).
#[derive(Debug, Clone, Default)]
pub struct EventQuery {
    /// Human discussions are not agent context. Filter legacy durable rows in
    /// SQL before limits/offsets, without hiding unrelated agent history.
    pub exclude_discussion_events: bool,
    /// Guests may read only their own device events, including legacy/durable
    /// rows. Applied in SQL before limits and paging, not after fetching.
    pub client_principal_id: Option<intent_core::PrincipalId>,
    /// Permission rows require this guest's current explicit workspace ownership.
    /// SQL checks the durable grant before pagination, aggregation or search.
    pub guest_permission_principal_id: Option<intent_core::PrincipalId>,
    pub workspace_id: Option<WorkspaceId>,
    pub event_types: Vec<String>,
    /// Prefix match over `event_type` (e.g. `"note:"` for the note category),
    /// compiled to a case-sensitive half-open range scan
    /// (`event_type >= '<prefix>' AND event_type < '<upper>'`) served by the
    /// BINARY-collated `idx_event_type_time` index — same pattern as the
    /// retention path's [`Store::delete_type_prefix_before`].
    pub event_type_prefix: Option<String>,
    pub actor_type: Option<ActorType>,
    pub actor_id: Option<String>,
    pub session_id: Option<String>,
    pub correlation_id: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub path_prefix: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

/// Lightweight event projection returned by [`Store::query_event_search_chunk`].
/// Avoids decoding `actor`, `metadata_json`, or re-serializing `data_json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventSearchRow {
    pub id: String,
    pub workspace_id: WorkspaceId,
    pub timestamp: String,
    pub event_type: String,
    pub data_json: String,
}

/// Keyset cursor for [`Store::query_event_search_chunk`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventSearchCursor {
    pub timestamp: String,
    pub id: String,
}

/// One bounded page returned by [`Store::query_event_search_chunk`].
#[derive(Debug, Clone)]
pub struct EventSearchPage {
    pub rows: Vec<EventSearchRow>,
    pub next_cursor: Option<EventSearchCursor>,
}

impl Store {
    /// Append an event to the log, minting a `UUIDv7` id, and return it.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn insert_event(&self, ev: &NewEvent) -> Result<Event> {
        dispatch!(self, backend => backend.insert_event(ev).await)
    }

    /// Batch-insert multiple events in a single transaction, preserving order.
    /// Each event gets a freshly minted `UUIDv7` id. Returns the persisted events
    /// in insertion order. Empty input returns an empty vec.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn insert_events(&self, events: &[NewEvent]) -> Result<Vec<Event>> {
        dispatch!(self, backend => backend.insert_events(events).await)
    }

    /// [`Store::insert_event`], also returning the event's [`EventSeq`].
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn insert_event_seq(&self, ev: &NewEvent) -> Result<(Event, EventSeq)> {
        dispatch!(self, backend => backend.insert_event_seq(ev).await)
    }

    /// [`Store::insert_events`], also returning each event's [`EventSeq`]
    /// (in insertion order, so the seqs strictly increase along the vec).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn insert_events_seq(&self, events: &[NewEvent]) -> Result<Vec<(Event, EventSeq)>> {
        Ok(self
            .insert_events_linked(events)
            .await?
            .into_iter()
            .map(|(ev, link)| (ev, link.seq))
            .collect())
    }

    /// [`Store::insert_events`], also returning each event's [`EventLink`]
    /// (in insertion order: each event's `prev` is the seq before it, on a
    /// backend that keeps the chain).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn insert_events_linked(
        &self,
        events: &[NewEvent],
    ) -> Result<Vec<(Event, EventLink)>> {
        dispatch!(self, backend => backend.insert_events_linked(events).await)
    }

    /// Wait until every writer of this store's tenant in this process that
    /// held the Postgres writer slot when this was called has released it.
    /// A write that appends events hands them off ([`CommittedEvents`])
    /// before it releases the slot, so after this returns every event this
    /// process committed earlier has been handed off. Returns at once on
    /// `SQLite`, whose events are not handed off.
    ///
    /// # Errors
    /// When the slot is not free within the writer wait budget.
    #[cfg_attr(
        not(feature = "postgres"),
        expect(
            clippy::unused_async,
            reason = "only the Postgres backend waits; callers await either way"
        )
    )]
    pub async fn local_writers_settled(&self) -> Result<()> {
        match &self.backend {
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(store) => {
                crate::postgres::boxed_call(|| store.local_writers_settled()).await
            }
            crate::Backend::Sqlite(_) => Ok(()),
        }
    }

    /// Up to `limit` events with a seq strictly greater than `after`, in seq
    /// (commit) order, each with its seq: the backfill read for a consumer
    /// that last saw `after`. `after = 0` reads from the start of the log; a
    /// negative `limit` means no limit. Rows the retention sweeps removed are
    /// simply absent (seqs have gaps).
    ///
    /// Unlike [`Store::query_events`] this applies no caller-bound
    /// visibility filter: it is a daemon-internal cursor read, and the caller
    /// filters before anything reaches a client.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the query fails.
    pub async fn events_after(
        &self,
        after: EventSeq,
        limit: i64,
    ) -> Result<Vec<(Event, EventSeq)>> {
        dispatch!(self, backend => backend.events_after(after, limit).await)
    }

    /// The highest seq in the event log (0 when it is empty): the watermark
    /// a consumer resumes [`Store::events_after`] from.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the query fails.
    pub async fn max_event_seq(&self) -> Result<EventSeq> {
        dispatch!(self, backend => backend.max_event_seq().await)
    }

    /// Run a filtered event query (newest-first). See [`EventQuery`].
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn query_events(&self, q: &EventQuery) -> Result<Vec<Event>> {
        dispatch!(self, backend => backend.query_events(q).await)
    }

    /// Scan one bounded keyset chunk of the event log for `search.events`,
    /// applying [`EventQuery`] visibility filters, optional unscoped
    /// workspace-membership visibility, and an optional ASCII case-insensitive
    /// substring prefilter in SQL.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn query_event_search_chunk(
        &self,
        q: &EventQuery,
        visible_workspaces: Option<&[WorkspaceId]>,
        ascii_substring: Option<&str>,
        cursor: Option<&EventSearchCursor>,
        scan_limit: i64,
    ) -> Result<EventSearchPage> {
        dispatch!(
            self,
            backend => backend
                .query_event_search_chunk(
                    q,
                    visible_workspaces,
                    ascii_substring,
                    cursor,
                    scan_limit,
                )
                .await
        )
    }

    /// Retention/compaction sweep (§10.2 / finding F4): delete high-volume
    /// ephemeral event families (`agent:stream:*`, `file:*`, `terminal:data`,
    /// `host:exec:*`, `script:output`, plus the high-churn state-notification
    /// families listed in the body — including `workspace:updated` and
    /// `workspace:tokenUsage-changed`) whose `timestamp` is strictly older
    /// than `cutoff` (an RFC-3339 string), and return the number of rows
    /// removed. Lifecycle/audit events (`workspace:created`/`deleted`/
    /// `archived`, `agent:created`/`deleted`/`completed`/`failed`, note/task/
    /// comment/git families, ...) are preserved regardless of age
    /// (`agent:tool:call` has its own TTL via
    /// [`Store::delete_tool_call_events_before`]). This is deliberately scoped
    /// to high-volume families that can be safely trimmed so the log stays the
    /// source of truth for everything else. Each family is deleted separately
    /// in index-driven chunks (see
    /// [`Store::delete_events_by_type_range_before`]) so no single write
    /// transaction holds the pool for long. Idempotent — a re-run with the same
    /// cutoff removes nothing more.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if a chunked delete fails.
    pub async fn delete_ephemeral_events_before(&self, cutoff: &str) -> Result<u64> {
        dispatch!(self, backend => backend.delete_ephemeral_events_before(cutoff).await)
    }

    /// Retention sweep for `agent:tool:call` events (87% of live data on the
    /// dev seat): delete rows whose `timestamp` is strictly older than `cutoff`
    /// and return the number removed. Kept separate from
    /// [`Store::delete_ephemeral_events_before`] because tool calls carry a
    /// longer TTL (24h) than the ephemeral stream families. No consumer reads
    /// persisted `agent:tool:call` rows beyond bounded recent windows —
    /// conversation replay uses `agent_message`, and live streaming synthesizes
    /// tool blocks from the in-memory bus.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if a chunked delete fails.
    pub async fn delete_tool_call_events_before(&self, cutoff: &str) -> Result<u64> {
        dispatch!(self, backend => backend.delete_tool_call_events_before(cutoff).await)
    }

    /// Most-recent events for a workspace regardless of type (newest first).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the query fails.
    pub async fn events_by_workspace(
        &self,
        workspace_id: &WorkspaceId,
        limit: i64,
    ) -> Result<Vec<Event>> {
        dispatch!(self, backend => backend.events_by_workspace(workspace_id, limit).await)
    }

    /// Most-recent events of a single `event_type` for a workspace.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the query fails.
    pub async fn events_by_type(
        &self,
        workspace_id: &WorkspaceId,
        event_type: &str,
        limit: i64,
    ) -> Result<Vec<Event>> {
        dispatch!(self, backend => backend.events_by_type(workspace_id, event_type, limit).await)
    }
}

impl crate::SqliteStore {
    pub async fn insert_event(&self, ev: &NewEvent) -> Result<Event> {
        Ok(self.insert_event_seq(ev).await?.0)
    }

    pub async fn insert_event_seq(&self, ev: &NewEvent) -> Result<(Event, EventSeq)> {
        insert_event_with(self.write_pool(), ev).await
    }

    pub async fn insert_events(&self, events: &[NewEvent]) -> Result<Vec<Event>> {
        Ok(self
            .insert_events_seq(events)
            .await?
            .into_iter()
            .map(|(ev, _)| ev)
            .collect())
    }

    /// `SQLite` keeps no event chain: every link's `prev` is `None`.
    pub async fn insert_events_linked(
        &self,
        events: &[NewEvent],
    ) -> Result<Vec<(Event, EventLink)>> {
        Ok(self
            .insert_events_seq(events)
            .await?
            .into_iter()
            .map(|(ev, seq)| (ev, EventLink::unchained(seq)))
            .collect())
    }

    pub async fn insert_events_seq(&self, events: &[NewEvent]) -> Result<Vec<(Event, EventSeq)>> {
        if events.is_empty() {
            return Ok(Vec::new());
        }

        // Prepare all event data: mint ids and encode JSON upfront (fail fast).
        let mut prepared: Vec<(String, String, String, Option<String>)> = Vec::new();
        for ev in events {
            let id = Uuid::now_v7().to_string();
            let actor_json = serde_json::to_string(&ev.actor)
                .map_err(|e| Error::Internal(format!("encode actor failed: {e}")))?;
            let data_json = serde_json::to_string(&ev.data)
                .map_err(|e| Error::Internal(format!("encode data_json failed: {e}")))?;
            let metadata_json = ev
                .metadata
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| Error::Internal(format!("encode metadata_json failed: {e}")))?;
            prepared.push((id, actor_json, data_json, metadata_json));
        }

        // Build multi-row INSERT within a single BEGIN IMMEDIATE transaction.
        // IMMEDIATE mode acquires the exclusive write lock upfront (avoiding the
        // DEFERRED-mode lock upgrade race). With max_connections=1 on the write
        // pool, concurrent insert_events calls serialize at pool.acquire() instead
        // of hitting SQLITE_BUSY during transaction upgrade.
        // NOTE: this exact wording ("acquire connection failed: …", with sqlx's
        // "pool timed out" inside) is matched by `is_transient_insert_error` in
        // intent-services' events/bus.rs to classify the failure as retryable
        // (and sqlx's "closed pool" inside as permanent) — keep them in sync if
        // the message changes.
        let mut conn = self
            .write_pool()
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("acquire connection failed: {e}")))?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("begin IMMEDIATE failed: {e}")))?;

        // Execute multi-row insert; rollback explicitly on error.
        let result = async {
            let mut qb: QueryBuilder<Sqlite> =
                QueryBuilder::new(format!("INSERT INTO event ({EVENT_COLUMNS}) "));
            qb.push_values(events.iter().zip(&prepared), |mut b, (ev, prep)| {
                b.push_bind(&prep.0) // id
                    .push_bind(&ev.workspace_id.0)
                    .push_bind(&ev.timestamp)
                    .push_bind(&ev.event_type)
                    .push_bind(&prep.1) // actor_json
                    .push_bind(&ev.session_id)
                    .push_bind(&ev.correlation_id)
                    .push_bind(&ev.parent_event_id)
                    .push_bind(&prep.3) // metadata_json
                    .push_bind(&prep.2); // data_json
            });

            qb.push(" RETURNING id, rowid");
            qb.build()
                .persistent(false)
                .fetch_all(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("insert events failed: {e}")))
        }
        .await;

        // COMMIT on success (with rollback, and detach+close on double
        // failure, if the COMMIT itself fails — monorepo#670) or roll back
        // the failed body (monorepo#680), so the sole write-pool connection
        // is never returned holding an open transaction.
        let rows = crate::commit_with_rollback_guard(conn, result, "commit failed").await?;

        // RETURNING row order is unspecified: pair seqs back up by id.
        let mut seqs = std::collections::HashMap::with_capacity(rows.len());
        for row in &rows {
            seqs.insert(
                col::<String>(row, "id")?,
                seq_from_db(col::<i64>(row, "rowid")?)?,
            );
        }
        events
            .iter()
            .zip(prepared)
            .map(|(ev, prep)| {
                let seq = seqs.get(&prep.0).copied().ok_or_else(|| {
                    Error::Internal(format!("insert events: no rowid returned for {}", prep.0))
                })?;
                Ok((persisted_event(ev, prep.0), seq))
            })
            .collect()
    }

    pub async fn events_after(
        &self,
        after: EventSeq,
        limit: i64,
    ) -> Result<Vec<(Event, EventSeq)>> {
        let sql = format!(
            "SELECT rowid, {EVENT_COLUMNS} FROM event WHERE rowid > ? ORDER BY rowid LIMIT ?"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(seq_to_db(after))
            .bind(limit)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("events after seq failed: {e}")))?;
        rows.iter()
            .map(|row| Ok((map_event_row(row)?, seq_from_db(col::<i64>(row, "rowid")?)?)))
            .collect()
    }

    pub async fn max_event_seq(&self) -> Result<EventSeq> {
        let max: Option<i64> = sqlx::query_scalar("SELECT max(rowid) FROM event")
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("max event seq failed: {e}")))?;
        max.map_or(Ok(0), seq_from_db)
    }

    pub async fn query_events(&self, q: &EventQuery) -> Result<Vec<Event>> {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new(format!("SELECT {EVENT_COLUMNS} FROM event WHERE 1=1"));
        push_event_query_filters(&mut qb, q, true)?;
        qb.push(" ORDER BY timestamp DESC, id DESC");
        if let Some(limit) = q.limit {
            qb.push(" LIMIT ").push_bind(limit);
            if let Some(offset) = q.offset {
                qb.push(" OFFSET ").push_bind(offset);
            }
        }
        let rows = qb
            .build()
            .persistent(false)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("query events failed: {e}")))?;
        rows.iter().map(map_event_row).collect()
    }

    pub async fn query_event_search_chunk(
        &self,
        q: &EventQuery,
        visible_workspaces: Option<&[WorkspaceId]>,
        ascii_substring: Option<&str>,
        cursor: Option<&EventSearchCursor>,
        scan_limit: i64,
    ) -> Result<EventSearchPage> {
        if scan_limit <= 0 {
            return Ok(EventSearchPage {
                rows: Vec::new(),
                next_cursor: None,
            });
        }
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "WITH chunk AS MATERIALIZED (\
             SELECT id, workspace_id, timestamp, event_type, actor, \
                    session_id, correlation_id, metadata_json, data_json \
             FROM event WHERE ",
        );
        if let Some(ws) = &q.workspace_id {
            qb.push("workspace_id = ").push_bind(ws.0.clone());
        } else {
            qb.push("1=1");
        }
        if let Some(cur) = cursor {
            qb.push(" AND (timestamp, id) < (")
                .push_bind(cur.timestamp.clone())
                .push(", ")
                .push_bind(cur.id.clone())
                .push(")");
        }
        qb.push(" ORDER BY timestamp DESC, id DESC LIMIT ")
            .push_bind(scan_limit)
            .push(
                ") SELECT 1 AS is_match, id, workspace_id, timestamp, event_type, data_json, \
                         0 AS scanned_count \
                  FROM chunk AS event WHERE 1=1",
            );
        push_event_query_filters(&mut qb, q, false)?;
        if q.workspace_id.is_none() {
            if let Some(visible) = visible_workspaces {
                qb.push(" AND (");
                if !visible.is_empty() {
                    qb.push("workspace_id IN (");
                    let mut sep = qb.separated(", ");
                    for ws in visible {
                        sep.push_bind(ws.0.clone());
                    }
                    qb.push(") OR ");
                }
                qb.push("(workspace_id = '' AND event_type IN (");
                let mut sep = qb.separated(", ");
                for kind in intent_core::events::CLIENT_EVENT_TYPES {
                    sep.push_bind(*kind);
                }
                sep.push_bind(intent_core::events::HOST_MEMBERS_CHANGED);
                sep.push_bind(intent_core::events::HOST_EXECUTION_CONTEXT_CHANGED);
                qb.push(")))");
            }
        }
        if let Some(needle) = ascii_substring {
            let pat = format!("%{}%", escape_like(needle));
            qb.push(" AND ((event_type || ' ' || data_json) LIKE ")
                .push_bind(pat)
                .push(
                    " ESCAPE '\\' \
                     OR LENGTH(CAST(event_type AS BLOB)) != LENGTH(event_type) \
                     OR LENGTH(CAST(data_json AS BLOB)) != LENGTH(data_json))",
                );
        }
        qb.push(
            " UNION ALL \
             SELECT 0 AS is_match, id, '' AS workspace_id, timestamp, \
                    '' AS event_type, '' AS data_json, \
                    (SELECT COUNT(*) FROM chunk) AS scanned_count \
             FROM (SELECT id, timestamp FROM chunk ORDER BY timestamp ASC, id ASC LIMIT 1) \
             ORDER BY is_match DESC, timestamp DESC, id DESC",
        );
        let raw_rows = qb
            .build()
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("query event search chunk failed: {e}")))?;
        let mut rows = Vec::with_capacity(raw_rows.len().saturating_sub(1));
        let mut next_cursor = None;
        for row in &raw_rows {
            let is_match: i64 = col(row, "is_match")?;
            if is_match == 1 {
                rows.push(EventSearchRow {
                    id: col(row, "id")?,
                    workspace_id: WorkspaceId(col(row, "workspace_id")?),
                    timestamp: col(row, "timestamp")?,
                    event_type: col(row, "event_type")?,
                    data_json: col(row, "data_json")?,
                });
            } else {
                let scanned_count: i64 = col(row, "scanned_count")?;
                if scanned_count >= scan_limit {
                    next_cursor = Some(EventSearchCursor {
                        timestamp: col(row, "timestamp")?,
                        id: col(row, "id")?,
                    });
                }
            }
        }
        Ok(EventSearchPage { rows, next_cursor })
    }

    pub async fn delete_ephemeral_events_before(&self, cutoff: &str) -> Result<u64> {
        let mut removed = 0;
        for prefix in EPHEMERAL_TYPE_PREFIXES {
            removed += self.delete_type_prefix_before(prefix, cutoff).await?;
        }
        for event_type in EPHEMERAL_EVENT_TYPES {
            removed += self.delete_exact_type_before(event_type, cutoff).await?;
        }
        Ok(removed)
    }

    pub async fn delete_tool_call_events_before(&self, cutoff: &str) -> Result<u64> {
        self.delete_exact_type_before(intent_core::events::AGENT_TOOL_CALL, cutoff)
            .await
    }

    /// Chunked delete of one exact `event_type` older than `cutoff`, driven by
    /// `idx_event_type_time` (equality on `event_type`, range on `timestamp`).
    async fn delete_exact_type_before(&self, event_type: &str, cutoff: &str) -> Result<u64> {
        self.delete_events_by_type_range_before(event_type, None, cutoff)
            .await
    }

    /// Chunked delete of an `event_type` prefix family older than `cutoff`.
    /// Uses a half-open range (`event_type >= prefix AND event_type < upper`)
    /// instead of `LIKE` so the BINARY-collated `idx_event_type_time` index
    /// serves the predicate (`SQLite`'s default case-insensitive LIKE cannot use
    /// a BINARY index).
    async fn delete_type_prefix_before(&self, prefix: &str, cutoff: &str) -> Result<u64> {
        let upper = prefix_upper_bound(prefix).expect("ascii retention prefix");
        self.delete_events_by_type_range_before(prefix, Some(&upper), cutoff)
            .await
    }

    /// Core retention delete: remove events matching an `event_type` bound
    /// (`= lower` when `upper` is `None`, else `>= lower AND < upper`) with
    /// `timestamp < cutoff`, in chunks of [`RETENTION_DELETE_CHUNK`] rows.
    /// Each chunk is a single small statement (implicitly transactional) whose
    /// inner SELECT is an `idx_event_type_time` range scan and whose outer
    /// DELETE resolves rowids directly, so the write pool is held only for
    /// milliseconds at a time instead of one long full-table-scan transaction.
    /// Loops until a chunk deletes fewer rows than the limit.
    async fn delete_events_by_type_range_before(
        &self,
        lower: &str,
        upper: Option<&str>,
        cutoff: &str,
    ) -> Result<u64> {
        let mut removed: u64 = 0;
        loop {
            let result = match upper {
                Some(upper) => {
                    sqlx::query(
                        "DELETE FROM event WHERE rowid IN (
                            SELECT rowid FROM event
                            WHERE event_type >= ? AND event_type < ? AND timestamp < ?
                            LIMIT ?
                        )",
                    )
                    .bind(lower)
                    .bind(upper)
                    .bind(cutoff)
                    .bind(RETENTION_DELETE_CHUNK)
                    .execute(self.write_pool())
                    .await
                }
                None => {
                    sqlx::query(
                        "DELETE FROM event WHERE rowid IN (
                            SELECT rowid FROM event
                            WHERE event_type = ? AND timestamp < ?
                            LIMIT ?
                        )",
                    )
                    .bind(lower)
                    .bind(cutoff)
                    .bind(RETENTION_DELETE_CHUNK)
                    .execute(self.write_pool())
                    .await
                }
            }
            .map_err(|e| Error::Internal(format!("event retention sweep failed: {e}")))?;
            let affected = result.rows_affected();
            removed += affected;
            if affected < RETENTION_DELETE_CHUNK as u64 {
                return Ok(removed);
            }
        }
    }

    /// Legacy alias for `delete_ephemeral_events_before`. Preserved for
    /// backward compatibility during the transition; new callers should use
    /// `delete_ephemeral_events_before` directly.
    #[cfg(test)]
    pub(crate) async fn delete_stream_events_before(&self, cutoff: &str) -> Result<u64> {
        self.delete_ephemeral_events_before(cutoff).await
    }

    pub async fn events_by_workspace(
        &self,
        workspace_id: &WorkspaceId,
        limit: i64,
    ) -> Result<Vec<Event>> {
        self.query_events(&EventQuery {
            workspace_id: Some(workspace_id.clone()),
            limit: Some(limit),
            ..Default::default()
        })
        .await
    }

    pub async fn events_by_type(
        &self,
        workspace_id: &WorkspaceId,
        event_type: &str,
        limit: i64,
    ) -> Result<Vec<Event>> {
        self.query_events(&EventQuery {
            workspace_id: Some(workspace_id.clone()),
            event_types: vec![event_type.to_string()],
            limit: Some(limit),
            ..Default::default()
        })
        .await
    }
}

fn push_event_query_filters(
    qb: &mut QueryBuilder<Sqlite>,
    q: &EventQuery,
    include_workspace: bool,
) -> Result<()> {
    // Desktop event visibility is connection/principal bound, including
    // administrator reads and durable search. Unbound/agent reads get none.
    qb.push(" AND (event_type NOT LIKE 'desktop:%'");
    if let Some(intent_core::Caller::Wire { principal_id, .. }) = intent_core::current_caller() {
        qb.push(" OR (json_extract(metadata_json,'$.desktopPrincipalId') = ")
            .push_bind(principal_id.0)
            .push(" AND (json_extract(metadata_json,'$.desktopConnectionEpoch') IS NULL");
        if let Some(connection) = intent_core::desktop::current_connection() {
            qb.push(" OR json_extract(metadata_json,'$.desktopConnectionEpoch') = ")
                .push_bind(connection.connection_epoch);
        }
        qb.push(")))");
    } else {
        qb.push(")");
    }
    if q.exclude_discussion_events {
        qb.push(" AND event_type NOT GLOB 'discussion:*'");
    }
    if let Some(principal) = &q.client_principal_id {
        qb.push(" AND (event_type NOT IN (");
        let mut sep = qb.separated(", ");
        for kind in intent_core::events::CLIENT_EVENT_TYPES {
            sep.push_bind(*kind);
        }
        qb.push(") OR json_extract(data_json, '$.principalId') = ")
            .push_bind(principal.as_str().to_owned())
            .push(")");
    }
    if let Some(principal) = &q.guest_permission_principal_id {
        qb.push(" AND (event_type NOT IN (")
            .push_bind(intent_core::events::AGENT_PERMISSION_REQUEST)
            .push(", ")
            .push_bind(intent_core::events::AGENT_PERMISSION_RESOLVED)
            .push(") OR EXISTS (SELECT 1 FROM workspace_member m WHERE m.workspace_id = event.workspace_id AND m.principal_id = ")
            .push_bind(principal.as_str().to_owned())
            .push(" AND m.role = 'owner'))");
    }
    if include_workspace {
        if let Some(ws) = &q.workspace_id {
            qb.push(" AND workspace_id = ").push_bind(ws.0.clone());
        }
    }
    match q.event_types.as_slice() {
        [] => {}
        [one] => {
            qb.push(" AND event_type = ").push_bind(one.clone());
        }
        many => {
            qb.push(" AND event_type IN (");
            let mut sep = qb.separated(", ");
            for t in many {
                sep.push_bind(t.clone());
            }
            qb.push(")");
        }
    }
    if let Some(prefix) = &q.event_type_prefix {
        // Half-open range instead of LIKE: default LIKE is ASCII
        // case-insensitive (subscribe's `event_type_matches` is
        // case-sensitive `starts_with`) and cannot be served by the
        // BINARY-collated `idx_event_type_time` index (see
        // `delete_type_prefix_before`).
        match prefix_upper_bound(prefix) {
            Some(upper) => {
                qb.push(" AND event_type >= ")
                    .push_bind(prefix.clone())
                    .push(" AND event_type < ")
                    .push_bind(upper);
            }
            None => {
                // No computable upper bound (non-ASCII or 0x7F-terminated
                // prefix — unreachable via `event.query`, whose prefixes
                // always end in `:`): fall back to a case-sensitive
                // substr comparison, correct but not index-served.
                qb.push(" AND substr(event_type, 1, ")
                    .push_bind(i64::try_from(prefix.chars().count()).unwrap_or(i64::MAX))
                    .push(") = ")
                    .push_bind(prefix.clone());
            }
        }
    }
    if let Some(at) = &q.actor_type {
        qb.push(" AND json_extract(actor, '$.type') = ")
            .push_bind(enum_to_db(at)?);
    }
    if let Some(aid) = &q.actor_id {
        qb.push(" AND json_extract(actor, '$.id') = ")
            .push_bind(aid.clone());
    }
    if let Some(s) = &q.session_id {
        qb.push(" AND session_id = ").push_bind(s.clone());
    }
    if let Some(c) = &q.correlation_id {
        qb.push(" AND correlation_id = ").push_bind(c.clone());
    }
    if let Some(since) = &q.since {
        qb.push(" AND timestamp >= ").push_bind(since.clone());
    }
    if let Some(until) = &q.until {
        qb.push(" AND timestamp <= ").push_bind(until.clone());
    }
    if let Some(prefix) = &q.path_prefix {
        let pat = format!("{}%", escape_like(prefix));
        qb.push(" AND (json_extract(data_json, '$.path') LIKE ")
            .push_bind(pat.clone())
            .push(" ESCAPE '\\' OR json_extract(data_json, '$.relativePath') LIKE ")
            .push_bind(pat)
            .push(" ESCAPE '\\')");
    }
    Ok(())
}

/// The [`Event`] an insert of `ev` under `id` persisted.
pub(crate) fn persisted_event(ev: &NewEvent, id: String) -> Event {
    Event {
        id,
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

/// A stored seq (`rowid` / `row_seq`, always positive) as an [`EventSeq`].
pub(crate) fn seq_from_db(raw: i64) -> Result<EventSeq> {
    match EventSeq::try_from(raw) {
        Ok(seq) if seq > 0 => Ok(seq),
        _ => Err(Error::Internal(format!("event seq out of range: {raw}"))),
    }
}

/// An [`EventSeq`] cursor as a bind value; past `i64::MAX` nothing follows it.
pub(crate) fn seq_to_db(seq: EventSeq) -> i64 {
    i64::try_from(seq).unwrap_or(i64::MAX)
}

/// Smallest string strictly greater than every string starting with `prefix`,
/// for half-open `[prefix, upper)` index ranges over `event_type`. Increments
/// the final byte. Returns `None` when no valid bound exists — empty or
/// non-ASCII prefixes, or a final byte of 0x7F (incrementing would leave
/// ASCII) — so callers with arbitrary input can fall back safely.
pub(crate) fn prefix_upper_bound(prefix: &str) -> Option<String> {
    if prefix.is_empty() || !prefix.is_ascii() {
        return None;
    }
    let mut bytes = prefix.as_bytes().to_vec();
    let last = bytes.last_mut().expect("non-empty prefix");
    if *last >= 0x7F {
        return None;
    }
    *last += 1;
    Some(String::from_utf8(bytes).expect("ascii prefix"))
}

/// Escape LIKE wildcards so a prefix is matched literally (paired with
/// `ESCAPE '\'` in the query).
pub(crate) fn escape_like(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn col<'r, T>(row: &'r SqliteRow, name: &str) -> Result<T>
where
    T: sqlx::Decode<'r, sqlx::Sqlite> + sqlx::Type<sqlx::Sqlite>,
{
    row.try_get::<T, _>(name)
        .map_err(|e| Error::Internal(format!("column {name}: {e}")))
}

fn map_event_row(row: &SqliteRow) -> Result<Event> {
    let actor: EventActor = serde_json::from_str(&col::<String>(row, "actor")?)
        .map_err(|e| Error::Internal(format!("decode actor failed: {e}")))?;
    let data: serde_json::Value = serde_json::from_str(&col::<String>(row, "data_json")?)
        .map_err(|e| Error::Internal(format!("decode data_json failed: {e}")))?;
    let metadata: Option<serde_json::Value> = col::<Option<String>>(row, "metadata_json")?
        .map(|s| serde_json::from_str(&s))
        .transpose()
        .map_err(|e| Error::Internal(format!("decode metadata_json failed: {e}")))?;
    Ok(Event {
        id: col(row, "id")?,
        workspace_id: WorkspaceId(col(row, "workspace_id")?),
        timestamp: col(row, "timestamp")?,
        event_type: col(row, "event_type")?,
        actor,
        session_id: col(row, "session_id")?,
        correlation_id: col(row, "correlation_id")?,
        parent_event_id: col(row, "parent_event_id")?,
        metadata,
        data,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::ActorType;
    use serde_json::json;
    use std::path::PathBuf;

    struct TempDb {
        path: PathBuf,
    }

    impl TempDb {
        fn new() -> Self {
            let path = std::env::temp_dir()
                .join(format!("intentd-event-repo-{}.db", uuid::Uuid::new_v4()));
            Self { path }
        }
    }

    impl Drop for TempDb {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(PathBuf::from(format!(
                    "{}{}",
                    self.path.display(),
                    suffix
                )));
            }
        }
    }

    fn new_event(event_type: &str, data: serde_json::Value) -> NewEvent {
        NewEvent {
            workspace_id: WorkspaceId::from("ws-test"),
            timestamp: "2026-01-01T00:00:00Z".to_string(),
            event_type: event_type.to_string(),
            actor: EventActor {
                actor_type: ActorType::Agent,
                id: Some("agent-1".to_string()),
                ..Default::default()
            },
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data,
        }
    }

    #[tokio::test]
    async fn sqlite_event_seq_increases_and_pages_by_cursor() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        assert_eq!(store.max_event_seq().await.expect("max"), 0);

        let (first, first_seq) = store
            .insert_event_seq(&new_event("test:a", json!({})))
            .await
            .expect("insert one");
        let batch = store
            .insert_events_seq(&[
                new_event("test:b", json!({})),
                new_event("test:c", json!({})),
            ])
            .await
            .expect("insert batch");

        assert!(first_seq > 0);
        assert!(batch[0].1 > first_seq && batch[1].1 > batch[0].1);
        assert_eq!(store.max_event_seq().await.expect("max"), batch[1].1);

        let page = store.events_after(0, 2).await.expect("page 1");
        assert_eq!(
            page.iter().map(|(e, _)| e.id.as_str()).collect::<Vec<_>>(),
            [first.id.as_str(), batch[0].0.id.as_str()]
        );
        let rest = store.events_after(page[1].1, -1).await.expect("page 2");
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].0.id, batch[1].0.id);
        assert!(store
            .events_after(batch[1].1, -1)
            .await
            .expect("past max")
            .is_empty());
    }

    #[tokio::test]
    async fn insert_events_preserves_order_and_mints_ids() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");

        let events = vec![
            new_event("test:first", json!({"seq": 1})),
            new_event("test:second", json!({"seq": 2})),
            new_event("test:third", json!({"seq": 3})),
        ];

        let inserted = store.insert_events(&events).await.expect("insert_events");
        assert_eq!(inserted.len(), 3, "should return 3 events");

        // Each event should have a unique minted id (UUIDv7).
        for evt in &inserted {
            assert!(!evt.id.is_empty(), "id should be minted");
            assert!(Uuid::parse_str(&evt.id).is_ok(), "id should be valid UUID");
        }

        // All ids should be unique.
        let ids: Vec<&str> = inserted.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(
            ids.len(),
            ids.iter().collect::<std::collections::HashSet<_>>().len(),
            "all ids should be unique"
        );

        // Events should match input order.
        assert_eq!(inserted[0].event_type, "test:first");
        assert_eq!(inserted[1].event_type, "test:second");
        assert_eq!(inserted[2].event_type, "test:third");

        // Verify data round-trips correctly.
        assert_eq!(inserted[0].data["seq"], 1);
        assert_eq!(inserted[1].data["seq"], 2);
        assert_eq!(inserted[2].data["seq"], 3);

        // Verify all events are persisted in the store.
        let queried = store
            .query_events(&EventQuery {
                workspace_id: Some(WorkspaceId::from("ws-test")),
                ..Default::default()
            })
            .await
            .expect("query");
        assert_eq!(queried.len(), 3, "all 3 events should be in store");
    }

    /// monorepo#1538: `event_type_prefix` compiles to a case-sensitive
    /// half-open range scan over `event_type` (not LIKE), so it matches
    /// subscribe's `starts_with` semantics exactly: `NOTE:updated` is NOT
    /// matched by prefix `note:`, and `%`/`_` are plain literal bytes
    /// (`no_e:` must not match `note:`, `no%e:` must not match all).
    #[tokio::test]
    async fn query_events_event_type_prefix_matches_category() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        for t in [
            "note:updated",
            "note:deleted",
            "NOTE:updated",
            "workspace:updated",
            "no_e:x",
            "no%e:y",
            "émoji:added",
        ] {
            store
                .insert_event(&new_event(t, json!({})))
                .await
                .expect("insert");
        }

        let types_for = |prefix: &str| {
            let store = store.clone();
            let prefix = prefix.to_string();
            async move {
                let mut types: Vec<String> = store
                    .query_events(&EventQuery {
                        workspace_id: Some(WorkspaceId::from("ws-test")),
                        event_type_prefix: Some(prefix),
                        ..Default::default()
                    })
                    .await
                    .expect("query")
                    .into_iter()
                    .map(|e| e.event_type)
                    .collect();
                types.sort();
                types
            }
        };

        // `note:` matches only the note-category events — case-sensitively:
        // the stored `NOTE:updated` must NOT match (LIKE would have matched
        // it; subscribe's `starts_with` does not).
        assert_eq!(
            types_for("note:").await,
            vec!["note:deleted", "note:updated"]
        );
        // The uppercase prefix matches only the uppercase event.
        assert_eq!(types_for("NOTE:").await, vec!["NOTE:updated"]);
        // `_` in the prefix is a literal byte, not a single-char wildcard.
        assert_eq!(types_for("no_e:").await, vec!["no_e:x"]);
        // `%` in the prefix is a literal byte, not a multi-char wildcard.
        assert_eq!(types_for("no%e:").await, vec!["no%e:y"]);
        // Non-ASCII prefix (no computable upper bound) takes the substr
        // fallback and still matches correctly.
        assert_eq!(types_for("émoji:").await, vec!["émoji:added"]);
    }

    #[tokio::test]
    async fn insert_events_empty_input_returns_empty() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");

        let inserted = store.insert_events(&[]).await.expect("insert_events");
        assert_eq!(inserted.len(), 0, "empty input should return empty vec");
    }

    #[tokio::test]
    async fn insert_events_is_transactional() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");

        // Create 10 events in one batch.
        let events: Vec<_> = (0..10)
            .map(|i| new_event("test:batch", json!({"batch_id": i})))
            .collect();

        let inserted = store.insert_events(&events).await.expect("insert_events");
        assert_eq!(inserted.len(), 10, "should insert all 10 events");

        // All 10 should be atomically visible.
        let queried = store
            .query_events(&EventQuery {
                workspace_id: Some(WorkspaceId::from("ws-test")),
                event_types: vec!["test:batch".to_string()],
                ..Default::default()
            })
            .await
            .expect("query");
        assert_eq!(queried.len(), 10, "all 10 events should be visible");
    }

    #[tokio::test]
    async fn event_composite_index_serves_ws_type_order_without_temp_btree_and_drops_idx_event_type(
    ) {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let events: Vec<NewEvent> = (0..500)
            .map(|i| NewEvent {
                workspace_id: WorkspaceId::from(format!("ws-{}", i % 10)),
                timestamp: format!("2026-01-01T00:{:02}:{:02}Z", (i / 60) % 60, i % 60),
                event_type: match i % 10 {
                    0 => "file:changed".to_string(),
                    n => format!("note:kind_{n}"),
                },
                actor: EventActor {
                    actor_type: ActorType::Agent,
                    id: Some("a-1".to_string()),
                    ..Default::default()
                },
                session_id: None,
                correlation_id: None,
                parent_event_id: None,
                metadata: None,
                data: json!({"i": i}),
            })
            .collect();
        store.insert_events(&events).await.expect("seed events");
        sqlx::query("ANALYZE")
            .execute(store.write_pool())
            .await
            .expect("analyze");

        let dropped: Option<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_event_type'",
        )
        .fetch_optional(store.read_pool())
        .await
        .expect("check sqlite_master");
        assert!(
            dropped.is_none(),
            "redundant idx_event_type must be dropped"
        );

        let ws_type_plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(
            "EXPLAIN QUERY PLAN SELECT id, data_json FROM event \
             WHERE workspace_id = ? AND event_type = ? \
             ORDER BY timestamp DESC, id DESC LIMIT 50",
        )
        .bind("ws-0")
        .bind("file:changed")
        .fetch_all(store.read_pool())
        .await
        .expect("explain ws+type");
        let ws_type_details: Vec<&str> = ws_type_plan.iter().map(|r| r.3.as_str()).collect();
        assert!(
            ws_type_details
                .iter()
                .any(|d| d.contains("idx_event_ws_type_time_id")),
            "ws+type query must use idx_event_ws_type_time_id: {ws_type_details:?}"
        );
        assert!(
            !ws_type_details.iter().any(|d| d.contains("TEMP B-TREE")),
            "ws+type query must not need a sort temp B-tree: {ws_type_details:?}"
        );

        let type_only_plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(
            "EXPLAIN QUERY PLAN SELECT id, data_json FROM event WHERE event_type = ?",
        )
        .bind("file:changed")
        .fetch_all(store.read_pool())
        .await
        .expect("explain type-only");
        let type_only_details: Vec<&str> = type_only_plan.iter().map(|r| r.3.as_str()).collect();
        assert!(
            type_only_details
                .iter()
                .any(|d| d.contains("idx_event_type_time")),
            "event_type-only query must use idx_event_type_time after dropping idx_event_type: {type_only_details:?}"
        );

        let unscoped_time_plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(
            "EXPLAIN QUERY PLAN SELECT id, data_json FROM event \
             WHERE (timestamp, id) < (?, ?) \
             ORDER BY timestamp DESC, id DESC LIMIT 50",
        )
        .bind("2026-01-01T00:05:00Z")
        .bind("zzz")
        .fetch_all(store.read_pool())
        .await
        .expect("explain unscoped time+id");
        let unscoped_details: Vec<&str> = unscoped_time_plan.iter().map(|r| r.3.as_str()).collect();
        assert!(
            unscoped_details
                .iter()
                .any(|d| d.contains("idx_event_time_id")),
            "unscoped keyset query must use idx_event_time_id: {unscoped_details:?}"
        );
        assert!(
            !unscoped_details.iter().any(|d| d.contains("TEMP B-TREE")),
            "unscoped keyset query must not need a sort temp B-tree: {unscoped_details:?}"
        );
    }

    #[tokio::test]
    async fn query_event_search_chunk_paginates_duplicate_timestamps_and_filters_safely() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws1 = WorkspaceId::from("ws-1");
        let ws2 = WorkspaceId::from("ws-2");
        let mut seeded = Vec::new();
        for (idx, (ws, ts, kind, val)) in [
            (&ws1, "2026-01-01T00:00:01Z", "file:changed", "alpha_1"),
            (&ws1, "2026-01-01T00:00:02Z", "file:changed", "ALPHA_2"),
            (&ws1, "2026-01-01T00:00:02Z", "file:changed", "100%_match"),
            (&ws1, "2026-01-01T00:00:02Z", "file:changed", "alpha_4"),
            (
                &ws1,
                "2026-01-01T00:00:03Z",
                "discussion:msg",
                "alpha_hidden",
            ),
            (&ws2, "2026-01-01T00:00:04Z", "file:changed", "alpha_ws2"),
            (&ws1, "2026-01-01T00:00:05Z", "file:changed", "café_hit"),
            (
                &ws1,
                "2026-01-01T00:00:06Z",
                "file:changed",
                "\u{212A}elvin",
            ),
            (
                &ws1,
                "2026-01-01T00:00:07Z",
                "file:changed",
                "\u{0130}stanbul",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            seeded.push(NewEvent {
                workspace_id: ws.clone(),
                timestamp: ts.to_string(),
                event_type: kind.to_string(),
                actor: EventActor {
                    actor_type: ActorType::System,
                    id: Some(format!("sys-{idx}")),
                    ..Default::default()
                },
                session_id: None,
                correlation_id: None,
                parent_event_id: None,
                metadata: None,
                data: json!({"v": val}),
            });
        }
        store.insert_events(&seeded).await.expect("seed");

        // Workspace-scoped chunking with chunk size 2 across duplicate timestamps.
        // Non-ASCII rows are conservatively retained as prefilter candidates for
        // the Rust Unicode matcher while pure-ASCII non-matches are filtered out.
        let q = EventQuery {
            workspace_id: Some(ws1.clone()),
            exclude_discussion_events: true,
            ..Default::default()
        };
        let mut cursor = None;
        let mut hits = Vec::new();
        loop {
            let page = store
                .query_event_search_chunk(&q, None, Some("alpha"), cursor.as_ref(), 2)
                .await
                .expect("chunk");
            hits.extend(page.rows);
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        let vals: Vec<&str> = hits.iter().map(|r| r.data_json.as_str()).collect();
        assert_eq!(
            vals,
            vec![
                r#"{"v":"İstanbul"}"#,
                "{\"v\":\"\u{212A}elvin\"}",
                r#"{"v":"café_hit"}"#,
                r#"{"v":"alpha_4"}"#,
                r#"{"v":"ALPHA_2"}"#,
                r#"{"v":"alpha_1"}"#,
            ],
            "discussion events excluded, duplicate-timestamp ties preserved in DESC order, non-ASCII retained"
        );

        // LIKE metacharacters (`%`, `_`) must be matched literally (pure-ASCII
        // non-matches are excluded while non-ASCII candidates stay conservative).
        let page = store
            .query_event_search_chunk(&q, None, Some("100%_m"), None, 50)
            .await
            .expect("like metachar");
        let metachar_vals: Vec<&str> = page.rows.iter().map(|r| r.data_json.as_str()).collect();
        assert!(metachar_vals.contains(&r#"{"v":"100%_match"}"#));
        assert!(!metachar_vals.contains(&r#"{"v":"alpha_1"}"#));
        assert!(!metachar_vals.contains(&r#"{"v":"ALPHA_2"}"#));

        // Unscoped query respects visible_workspaces.
        let unscoped = EventQuery {
            exclude_discussion_events: true,
            ..Default::default()
        };
        let mut cursor = None;
        let mut visible_hits = Vec::new();
        loop {
            let page = store
                .query_event_search_chunk(
                    &unscoped,
                    Some(std::slice::from_ref(&ws2)),
                    Some("alpha"),
                    cursor.as_ref(),
                    2,
                )
                .await
                .expect("unscoped chunk");
            visible_hits.extend(page.rows);
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        assert_eq!(visible_hits.len(), 1);
        assert_eq!(visible_hits[0].workspace_id, ws2);
    }

    #[tokio::test]
    async fn query_event_search_chunk_orders_out_of_order_timestamps_desc() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws1 = WorkspaceId::from("ws-1");
        let ws2 = WorkspaceId::from("ws-2");

        // Insert a newer timestamp first, then an older timestamp later so
        // insertion order (rowid) diverges from timestamp order.
        let newer = store
            .insert_event(&NewEvent {
                workspace_id: ws1.clone(),
                timestamp: "2026-06-01T12:00:00Z".into(),
                event_type: "file:changed".into(),
                actor: EventActor {
                    actor_type: ActorType::System,
                    ..Default::default()
                },
                session_id: None,
                correlation_id: None,
                parent_event_id: None,
                metadata: None,
                data: json!({"v": "needle_newer"}),
            })
            .await
            .expect("insert newer");
        let older_ws2 = store
            .insert_event(&NewEvent {
                workspace_id: ws2.clone(),
                timestamp: "2026-05-01T12:00:00Z".into(),
                event_type: "file:changed".into(),
                actor: EventActor {
                    actor_type: ActorType::System,
                    ..Default::default()
                },
                session_id: None,
                correlation_id: None,
                parent_event_id: None,
                metadata: None,
                data: json!({"v": "needle_older_ws2"}),
            })
            .await
            .expect("insert older ws2");
        let older_ws1 = store
            .insert_event(&NewEvent {
                workspace_id: ws1.clone(),
                timestamp: "2026-04-01T12:00:00Z".into(),
                event_type: "file:changed".into(),
                actor: EventActor {
                    actor_type: ActorType::System,
                    ..Default::default()
                },
                session_id: None,
                correlation_id: None,
                parent_event_id: None,
                metadata: None,
                data: json!({"v": "needle_older_ws1"}),
            })
            .await
            .expect("insert older ws1");

        // Unscoped chunking with scan_limit = 1 must yield newest timestamp first.
        let mut cursor = None;
        let mut unscoped_ids = Vec::new();
        loop {
            let page = store
                .query_event_search_chunk(
                    &EventQuery::default(),
                    None,
                    Some("needle_"),
                    cursor.as_ref(),
                    1,
                )
                .await
                .expect("unscoped");
            unscoped_ids.extend(page.rows.into_iter().map(|r| r.id));
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        assert_eq!(
            unscoped_ids,
            vec![newer.id.clone(), older_ws2.id, older_ws1.id.clone()]
        );

        // Workspace-scoped chunking with scan_limit = 1 must also yield newest first.
        let scoped = EventQuery {
            workspace_id: Some(ws1),
            ..Default::default()
        };
        let mut cursor = None;
        let mut scoped_ids = Vec::new();
        loop {
            let page = store
                .query_event_search_chunk(&scoped, None, Some("needle_"), cursor.as_ref(), 1)
                .await
                .expect("scoped");
            scoped_ids.extend(page.rows.into_iter().map(|r| r.id));
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        assert_eq!(scoped_ids, vec![newer.id, older_ws1.id]);
    }
}
