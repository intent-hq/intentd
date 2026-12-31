//! Multi-tenant Postgres backend (cargo feature `postgres`).
//!
//! A [`Store`](crate::Store) opened with [`Store::open_postgres`](crate::Store::open_postgres)
//! serves exactly one tenant: every statement binds that tenant's id, so
//! callers never pass one. Tenants share one database (PlanetScale Neki in
//! production, sharded by `tenant_id`); the schema lives in one file,
//! `postgres/migrations/0001_schema.sql`, and `postgres_tenant_schema_lint`
//! keeps every table, key and trigger tenant-scoped.
//!
//! **While nobody runs Postgres, change that file in place**: no new
//! numbered migration files and no data migrations. A schema built from an
//! earlier version of the file fails the gate ([`check_schema`]) and
//! [`migrate`]; recreate it, then run `migrate`.
//!
//! Release builds never enable this feature. Methods not ported yet go
//! through `pending_postgres!` and panic ([`unported_panic`]).
//!
//! # Pool contract
//!
//! Every tenant's store shares one [`PgPool`] (the pool's owner, not a
//! store, closes it). [`connect_with`] sizes it with [`PoolSettings`]:
//!
//! - **Acquire timeout** bounds every checkout, including opening a new
//!   connection. A checkout that times out is [`Error::StoreBusy`]: nothing
//!   ran, so the caller may retry.
//! - **Connect timeout** bounds the first connection [`connect_with`] opens.
//!   (libpq's `connect_timeout` URL parameter is not read by sqlx.)
//! - **Writers park at most one connection per tenant.** A store's writers
//!   take its tenant writer slot (an in-process semaphore of one permit)
//!   *before* they check out a connection, and hold it until the
//!   transaction ends. So a tenant with a burst of writers, or a writer stuck
//!   behind another process's lock, holds one connection, not the pool, and
//!   other tenants keep theirs. Size the pool for the tenants that write at
//!   once plus read headroom; past that, checkouts wait up to the acquire
//!   timeout. The slot is per tenant, shared by every store for it in this
//!   process (`tenant_registry`).
//! - **Single-shard mode** ([`PoolSettings::single_shard`], for Neki sharded
//!   by `tenant_id`) is a startup option of every connection, so a
//!   transaction that reaches a second shard fails instead of running
//!   across shards.
//! - **Writer waits are bounded** by [`WriterLimits`]: see
//!   [`PgStore::begin_write`] for the lock timeout and retry policy, and the
//!   statement and idle-in-transaction timeouts a writer transaction runs
//!   under. They are `SET LOCAL`, never session settings, so they also hold
//!   behind a transaction-mode pooler such as Neki's.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use intent_core::{Error, Result, SchemaMismatch};

use crate::event_repo::{CommittedEvents, EventLink, EventSeq, NewEvent};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, Postgres};
use sqlx::Transaction;

pub use sqlx::postgres::PgPool;

pub(crate) use agents::PreparedPgMonitorMessage;
pub use desktop_connections::{
    DesktopConnectionRow, DesktopConnectionUpsert, DESKTOP_CONNECTION_RENEW_INTERVAL,
    DESKTOP_CONNECTION_TTL,
};
pub use lease::{
    LeaseHeld, OpenClaim, OwnedOpen, TenantClaim, TenantLease, TenantLeaseKeeper,
    LEASE_FENCE_MARGIN, LEASE_TTL,
};
pub use leases::{
    acquire_server_maintenance_lease, release_server_maintenance_lease,
    renew_server_maintenance_lease, ServerMaintenanceLease,
};
pub use neki_topology::{neki_topology_gap, NekiTopologyGap};
pub(crate) use notes::PgNoteWriteTx;
pub use object_pointers::{
    NoteAssetRecord, ObjectQuotaOutcome, ScriptOutputSnapshotRecord, SnapshotPointerMove,
    TenantObjectStore,
};
pub use provider_profiles::TenantProviderProfilesStore;
pub use secrets::{SecretKeyring, TenantSecretStore, SECRET_KEY_LEN};
pub use server_process::{
    deregister_server_process, incompatible_server_processes, live_lease_holder_process,
    live_placement_processes, live_server_process, live_server_processes,
    live_tenant_holder_process, other_nats_healthy_process_exists, ping_pool,
    register_server_process, register_server_process_advertising, renew_server_process,
    renew_server_process_with_health, set_server_process_nats_healthy,
    set_server_process_placement, PlacementLoad, PlacementProcess, ServerProcessAdvert,
    ServerProcessCandidate, ServerProcessInfo, ServerProcessKeeper, ServerProcessRegistration,
    PROCESS_HEARTBEAT_INTERVAL, PROCESS_HEARTBEAT_TTL, ROUTER_PROTOCOL_VERSION,
};
pub use specialists::TenantSpecialistsStore;
pub use tenant_config::{ConfigWrite, StoredConfig, TenantConfigStore};
pub use tenant_tls_cert::{
    ensure_tenant_tls_cert, get_tenant_tls_cert, get_tenant_tls_cert_fingerprint, tenant_exists,
    TenantTlsCert,
};
pub use workspaces::workspace_home_node_id;

mod agent_counts;
mod agent_messages;
mod agents;
mod apps;
mod attachments;
mod browser_sender;
mod browser_tabs;
mod clients;
mod comments;
mod completion_watches;
mod context_usage;
mod delete_grace;
mod desktop;
mod desktop_connections;
mod discussions;
mod dismissal_notice;
mod events;
mod forge_budget;
#[cfg(test)]
mod future_size_tests;
mod guest_connections;
mod homes;
mod hook_jobs;
mod hooks;
mod idempotency;
mod invite_nonces;
mod jobs;
mod keyed_jobs;
mod lease;
mod leases;
mod lifecycle_leases;
mod mcp_events;
mod mcp_oauth;
mod neki_topology;
mod nodes;
mod note_search;
mod notes;
mod object_pointers;
pub(crate) mod pr_monitors;
mod presence_focus;
mod principals;
mod provider_profiles;
mod provision;
mod purge;
mod quotas;
mod read_seam;
mod repositories;
mod script_monitors;
mod scripts;
mod secrets;
mod server_process;
pub use provision::{provision_tenant, PROVISIONER_GRANTS};
mod repo_store;
pub use repo_store::{
    CommitPushOutcome, CreateRepoWithStateOutcome, EnsureRepository, EnsureRepositoryOutcome,
    InsertPackOutcome, NewRepositoryPack, PlacedTenant, RefConflict, RefExpectation, RefUpdate,
    RefUpdateOutcome, RepoLease, RepositoryPackRecord, RepositoryQuotaUsage, RepositoryRecord,
    RepositoryRefRecord, RepositoryState, RepositoryStore, REPOSITORY_SERVICE_GRANTS,
};
mod tenant_placement;
pub use tenant_placement::{
    add_tenant_placement, clear_holder_hint, record_holder_hints, set_tenant_placement_status,
    suspend_tenant_placement, tenant_placement, tenant_placement_kind, tenant_placements,
    PlacementKind, PlacementStatus, TenantPlacement,
};
mod settings;
mod specialists;
mod storage;
mod system_notice;
mod task_projection;
mod tenant_config;
mod tenant_registry;
mod tenant_tls_cert;
mod timeline_meta;
mod usage_metrics;
mod workspaces;

/// Test seams for the bounded workspace and agent deletes.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub use purge::probe as delete_probe;

/// Test seam that pauses a multi-statement read between its statements.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub use read_seam::probe as read_probe;

/// Postgres schema migrations, separate from the `SQLite` ones: one schema
/// file (version 1), edited in place while nobody runs Postgres (see the
/// module docs).
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./postgres/migrations");

/// The checksum (SHA-384) of `0001_compat.sql`, the first of the numbered
/// Postgres migrations (versions 1 to 16) that were folded into
/// `0001_schema.sql`.
const FOLDED_COMPAT_CHECKSUM: [u8; 48] = [
    0xd7, 0x85, 0x8b, 0xa9, 0xe8, 0xb4, 0x15, 0x88, 0x41, 0x76, 0x55, 0xe3, 0x46, 0xf4, 0xc2, 0x56,
    0x5b, 0x81, 0x2c, 0x94, 0x1e, 0xdf, 0x23, 0x68, 0x11, 0x4b, 0xb6, 0x76, 0x55, 0xef, 0x70, 0x0f,
    0xb8, 0x5f, 0x8a, 0x20, 0xb8, 0x01, 0x42, 0x1a, 0x57, 0x8d, 0xe1, 0x9c, 0x69, 0x96, 0xba, 0x1f,
];

/// Whether a ledger row `(version, checksum, description)` is the first of
/// the folded numbered migrations: a schema built from that history, which
/// only recreating repairs.
fn folded_history_row(version: i64, checksum: &[u8], description: &str) -> bool {
    version == 1 && (checksum == FOLDED_COMPAT_CHECKSUM || description == "compat")
}

/// The tenant a Postgres store serves: 1-128 characters of ASCII letters,
/// digits, `-`, `_`, `.` and `:`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TenantId(Arc<str>);

impl TenantId {
    /// # Errors
    /// `Error::InvalidParams` when `id` is empty, longer than 128 characters,
    /// or uses another character.
    pub fn new(id: &str) -> Result<Self> {
        let valid = (1..=128).contains(&id.len())
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'));
        if !valid {
            return Err(Error::InvalidParams(format!("invalid tenant id: {id:?}")));
        }
        Ok(Self(id.into()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// How a Postgres store runs its transactions.
#[derive(Debug, Clone, Copy)]
pub struct PostgresOptions {
    /// Set `intent.tenant_id` in every transaction, for the row-level
    /// security guard the store tests install. Production stores leave it
    /// off: their isolation is the tenant filter in every statement.
    pub rls_guard: bool,
    /// How long writers wait for the tenant writer lock, and the limits a
    /// writer transaction runs under.
    pub writer: WriterLimits,
    /// How long a drain's claim on an agent queue row lasts (database
    /// clock) before other processes count the entry as queued again: the
    /// claimer is presumed dead. A claim is held from the pop to the end of
    /// the delivery (the user row write), so this bounds how long a crash
    /// delays the entry on a tenant no process reopens unleased. A slower
    /// delivery than this can be delivered twice. See
    /// [`DEFAULT_AGENT_QUEUE_CLAIM_TTL`].
    pub agent_queue_claim_ttl: Duration,
}

/// The default [`PostgresOptions::agent_queue_claim_ttl`]: five minutes.
pub const DEFAULT_AGENT_QUEUE_CLAIM_TTL: Duration = Duration::from_secs(300);

impl Default for PostgresOptions {
    fn default() -> Self {
        Self {
            rls_guard: false,
            writer: WriterLimits::default(),
            agent_queue_claim_ttl: DEFAULT_AGENT_QUEUE_CLAIM_TTL,
        }
    }
}

/// Bounds on a writer: its wait for the tenant writer lock and the
/// transaction it then holds. See [`PgStore::begin_write`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriterLimits {
    /// The total time a writer waits for its tenant's writer slot, a pool
    /// connection and the lock before it fails with [`Error::StoreBusy`].
    pub wait_budget: Duration,
    /// `lock_timeout` for one attempt at the writer lock (between attempts
    /// the writer gives its connection back to the pool), and for any other
    /// lock a writer transaction waits on once it holds the writer lock.
    pub lock_attempt: Duration,
    /// `statement_timeout` for each statement of a writer transaction, so a
    /// runaway statement cannot hold the tenant lock indefinitely.
    pub statement_timeout: Duration,
    /// `idle_in_transaction_session_timeout` for a writer transaction: the
    /// server ends one whose client stopped talking while it holds the lock.
    pub idle_in_transaction_timeout: Duration,
}

impl Default for WriterLimits {
    fn default() -> Self {
        Self {
            wait_budget: Duration::from_secs(15),
            lock_attempt: Duration::from_secs(2),
            statement_timeout: Duration::from_secs(60),
            idle_in_transaction_timeout: Duration::from_secs(60),
        }
    }
}

/// The pause before lock attempt `attempt + 1`, after `attempt` attempts
/// timed out: 25 ms doubling to at most 400 ms.
fn retry_backoff(attempt: u32) -> Duration {
    Duration::from_millis(25 << attempt.saturating_sub(1).min(4))
}

/// The `lock_timeout` for the next lock attempt, after `attempts` attempts
/// that timed out and `waited` since the writer started waiting, and the
/// pause before it; `None` once the budget is spent.
fn next_lock_attempt(
    limits: &WriterLimits,
    waited: Duration,
    attempts: u32,
) -> Option<(Duration, Duration)> {
    let pause = if attempts == 0 {
        Duration::ZERO
    } else {
        retry_backoff(attempts)
    };
    let timeout = lock_timeout_left(limits, waited + pause)?;
    Some((pause, timeout))
}

/// `lock_attempt`, cut to what the budget has left after `waited`; `None`
/// below 1 ms (`lock_timeout = 0` means "wait for ever": never send it).
fn lock_timeout_left(limits: &WriterLimits, waited: Duration) -> Option<Duration> {
    let left = limits.wait_budget.checked_sub(waited)?;
    let timeout = limits.lock_attempt.min(left);
    (timeout >= Duration::from_millis(1)).then_some(timeout)
}

/// Pool sizing and timeouts for [`connect_with`]; see the module docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolSettings {
    pub max_connections: u32,
    /// The longest a checkout waits for a free or new connection.
    pub acquire_timeout: Duration,
    /// The longest [`connect_with`] waits for its first connection.
    pub connect_timeout: Duration,
    /// Open every connection in `PlanetScale` Neki's single-shard mode
    /// (`__neki.tx_mode = 'single'`, a startup option; see
    /// [`single_shard_options`]), so Neki rejects a statement that would
    /// take a transaction to a second shard instead of running it across
    /// shards (Neki's default, `multi`). Turn it on for a Neki database
    /// sharded by `tenant_id`: a store's transactions touch one tenant, so
    /// one shard. [`migrate`] switches its own connection back to `multi`.
    pub single_shard: bool,
}

impl PoolSettings {
    #[must_use]
    pub fn new(max_connections: u32) -> Self {
        Self {
            max_connections,
            acquire_timeout: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(10),
            single_shard: false,
        }
    }
}

/// Connect options for a `postgres://` URL. libpq's `sslrootcert=system`
/// ("verify against the system trust store", which `PlanetScale` URLs carry)
/// is dropped, because sqlx would read it as a file path; the bundled webpki
/// roots verify the server instead. libpq also makes that option imply
/// `sslmode=verify-full` and refuses weaker modes, and so does this: sqlx's
/// own default (`prefer`) checks no certificate.
///
/// # Errors
/// `Error::InvalidParams` when the URL does not parse, or pairs
/// `sslrootcert=system` with a mode weaker than `verify-full`.
pub fn connect_options(url: &str) -> Result<PgConnectOptions> {
    with_bundled_root_cert(url)?
        .parse::<PgConnectOptions>()
        .map_err(|e| Error::InvalidParams(format!("invalid postgres url: {e}")))
}

/// `options` with Neki's single-shard mode as a startup option, so every
/// connection starts in it and no transaction can leave it: Neki refuses to
/// change `__neki.tx_mode` inside a transaction. Vanilla Postgres accepts
/// the setting and ignores it. For pools built without [`connect_with`].
#[must_use]
pub fn single_shard_options(options: PgConnectOptions) -> PgConnectOptions {
    options.options([("__neki.tx_mode", "single")])
}

fn with_bundled_root_cert(url: &str) -> Result<String> {
    let Some((base, query)) = url.split_once('?') else {
        return Ok(url.to_owned());
    };
    let params: Vec<&str> = query.split('&').collect();
    if !params.contains(&"sslrootcert=system") {
        return Ok(url.to_owned());
    }
    let mut kept: Vec<&str> = params
        .into_iter()
        .filter(|kv| *kv != "sslrootcert=system")
        .collect();
    let mode = kept.iter().find_map(|kv| {
        kv.strip_prefix("sslmode=")
            .or_else(|| kv.strip_prefix("ssl-mode="))
    });
    match mode {
        None => kept.push("sslmode=verify-full"),
        Some(mode) if mode.eq_ignore_ascii_case("verify-full") => {}
        Some(mode) => {
            return Err(Error::InvalidParams(format!(
                "sslrootcert=system needs sslmode=verify-full, not {mode}"
            )));
        }
    }
    Ok(format!("{base}?{}", kept.join("&")))
}

/// Connect a pool with [`PoolSettings::new`]. The caller runs [`migrate`]
/// once per database.
///
/// # Errors
/// As [`connect_with`].
pub async fn connect(url: &str, max_connections: u32) -> Result<PgPool> {
    connect_with(url, PoolSettings::new(max_connections)).await
}

/// Connect a pool under the [pool contract](self#pool-contract).
///
/// # Errors
/// `Error::InvalidParams` for a bad URL; `Error::Internal` when the first
/// connection fails or takes longer than `settings.connect_timeout`.
pub async fn connect_with(url: &str, settings: PoolSettings) -> Result<PgPool> {
    let mut options = connect_options(url)?;
    if settings.single_shard {
        options = single_shard_options(options);
    }
    let connecting = pool_options(settings).connect_with(options);
    match tokio::time::timeout(settings.connect_timeout, connecting).await {
        Ok(pool) => pool.map_err(|e| Error::Internal(format!("postgres connect failed: {e}"))),
        Err(_) => Err(Error::Internal(format!(
            "postgres connect failed: no connection after {} ms",
            settings.connect_timeout.as_millis()
        ))),
    }
}

fn pool_options(settings: PoolSettings) -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(settings.max_connections)
        .acquire_timeout(settings.acquire_timeout)
}

/// Apply the Postgres schema migrations that are not applied yet.
///
/// Statement by statement, each in its own transaction: `PlanetScale` Neki
/// cannot plan a statement against a relation created earlier in the same
/// transaction (Neki error 817), and both sqlx's migrator and a
/// multi-statement simple query wrap a whole file in one. After each
/// statement commits, its progress is recorded in `intent_schema_migrations`
/// (in a separate transaction: Neki also rejects DML after DDL in one), so a
/// file that fails part-way resumes at the failed statement once it is
/// fixed, as long as the statements before it are unchanged. A crash between
/// a statement and its progress record replays that one statement, so every
/// statement must be safe to run twice (`IF [NOT] EXISTS`, `CREATE OR
/// REPLACE`); a unit test enforces it.
///
/// A session advisory lock keeps concurrent callers from migrating at once.
/// The lock's connection is detached from the pool and closed at the end,
/// so a cancelled or failed run releases the lock with its session.
///
/// # The migrate job
///
/// Serving daemons never call this: [`Store::open_postgres`](crate::Store::open_postgres)
/// only checks the schema ([`check_schema`]) and refuses a mismatch. One
/// migrate job runs it before a rollout, on its own connection in Neki's
/// cross-shard `multi` mode (a single-shard pool's startup mode is undone).
///
/// On `PlanetScale` Neki, native DDL runs on every shard but is **not
/// atomic across shards**: a failed statement can leave some shards changed
/// and others not. Re-running `migrate` is the repair, which is why every
/// statement must be safe to run again. Other routers may also not see the
/// DDL yet, so after the migrations (applied now or by an earlier run) the
/// job asks this router for its applied versions (`__neki.ddl_versions()`)
/// and waits until every router has them (`__neki.wait_for_ddl`, at most
/// [`NEKI_DDL_WAIT`]). Vanilla Postgres has neither function, so there is
/// nothing to wait for.
///
/// # New tables and the Neki data topology
///
/// On Neki, a migration is marked complete only once the data topology keeps
/// every tenant table of the schema in one shard group ([`neki_topology_gap`]
/// is `None`). A migration that adds a tenant table to a sharded schema
/// therefore stops after its last statement, with the new table created and
/// empty, and fails naming the tables to bind; the ledger shows it part-way,
/// so the schema gate refuses every open and nothing writes the table yet.
/// The rollout order is:
///
/// 1. run the migrate job; it stops on the gap (or bind the tables first,
///    if the topology accepts names of tables that do not exist yet);
/// 2. bind the named tables to [`NekiTopologyGap::shard_group`] with
///    `__neki.set_data_topology` (role `neki_operator`) and wait for
///    `__neki.wait_for_data_topology`;
/// 3. re-run the migrate job: it runs no statement again, finds no gap and
///    marks the migration complete;
/// 4. roll out the daemons.
///
/// Binding before the first write matters: rows written while the table was
/// unbound stay on the default group's shard. A schema with no bound tenant
/// table is not sharded and passes (a one-shard branch, a fresh test schema).
/// The migrate job's role must be able to call `__neki.get_data_topology()`
/// (reading needs no `neki_operator`); if it cannot, every Neki run fails,
/// including one with nothing to apply.
///
/// # Transient connection failures
///
/// A run whose connection breaks, or whose Neki router loses its connection
/// to a shard's Postgres (the router reports `write unix
/// @->/var/run/postgresql/.s.PGSQL.5432: write: broken pipe`), is retried on
/// a fresh connection, up to [`MIGRATE_ATTEMPTS`] runs in all. A retry is a
/// re-run: it resumes from the ledger, replaying at most the statement that
/// failed, which every statement is safe to do (see above). Other failures
/// are not retried. [`MigrateReport::transient_errors`] lists what was
/// retried.
///
/// # Errors
/// `Error::Internal` when a statement fails, an applied migration changed,
/// the schema has a migration this build does not know, the schema was
/// migrated by the earlier sqlx migrator, the Neki data topology does not
/// bind a tenant table (bind it and re-run), the connection kept failing for
/// [`MIGRATE_ATTEMPTS`] runs, or the Neki routers did not see the DDL within
/// [`NEKI_DDL_WAIT`] (the migrations are applied; re-run).
pub async fn migrate(pool: &PgPool) -> Result<MigrateReport> {
    migrate_with(pool, MigrateFaults::default()).await
}

/// What a [`migrate`] run did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrateReport {
    /// Versions this run completed, ascending; empty when the schema was
    /// already current. After a retry it can miss a version whose
    /// completion committed while the reply was lost: the ledger is the
    /// record.
    pub applied: Vec<i64>,
    /// The router versions the run waited for on Neki; `None` on vanilla
    /// Postgres.
    pub neki_ddl: Option<NekiDdlVersions>,
    /// The transient connection failures the run retried, oldest first.
    pub transient_errors: Vec<String>,
}

/// How many times [`migrate`] runs at most when its connection fails
/// transiently: the first run and two retries.
pub const MIGRATE_ATTEMPTS: u32 = 3;

/// The pause before retry `retry` (1-based) of a transient failure.
fn migrate_retry_pause(retry: u32) -> Duration {
    Duration::from_secs(1 << retry.saturating_sub(1).min(4))
}

/// A Neki router's applied schema and cluster catalog versions
/// (`__neki.ddl_versions()`), the arguments of `__neki.wait_for_ddl`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NekiDdlVersions {
    pub schema_version: i64,
    pub cluster_version: i64,
}

/// The longest [`migrate`] waits for every Neki router to see its DDL.
pub const NEKI_DDL_WAIT: Duration = Duration::from_secs(120);

/// [`migrate`], running each statement a second time before recording its
/// progress: what a crash between the two replays. For the store tests.
///
/// # Errors
/// As [`migrate`].
#[doc(hidden)]
pub async fn migrate_replaying_each_statement(pool: &PgPool) -> Result<MigrateReport> {
    let faults = MigrateFaults {
        replay: true,
        ..MigrateFaults::default()
    };
    migrate_with(pool, faults).await
}

/// [`migrate`], whose first run loses its connection (the server ends the
/// session) just before statement `statement` (1-based) of migration
/// `version`: a transient failure it must retry. For the store tests.
///
/// # Errors
/// As [`migrate`].
#[doc(hidden)]
pub async fn migrate_losing_the_connection_at(
    pool: &PgPool,
    version: i64,
    statement: usize,
) -> Result<MigrateReport> {
    let faults = MigrateFaults {
        drop_connection_at: Some((version, statement)),
        ..MigrateFaults::default()
    };
    migrate_with(pool, faults).await
}

/// Faults the store tests inject into [`migrate`].
#[derive(Debug, Clone, Copy, Default)]
struct MigrateFaults {
    /// Run each statement twice.
    replay: bool,
    /// First run only: end the session before this `(version, statement)`.
    drop_connection_at: Option<(i64, usize)>,
}

/// Why a migrate run failed, and whether a fresh run may get past it.
struct MigrateFailure {
    error: Error,
    transient: bool,
}

impl From<Error> for MigrateFailure {
    fn from(error: Error) -> Self {
        Self {
            error,
            transient: false,
        }
    }
}

impl MigrateFailure {
    /// `e` as `describe` words it; transient when its connection failed.
    fn sql(e: sqlx::Error, describe: impl FnOnce(sqlx::Error) -> Error) -> Self {
        let transient = transient_connection_error(&e);
        Self {
            error: describe(e),
            transient,
        }
    }
}

fn sql_failure(e: sqlx::Error) -> MigrateFailure {
    MigrateFailure::sql(e, db)
}

type Step<T> = std::result::Result<T, MigrateFailure>;

/// Whether `e` means the connection broke rather than the statement failed:
/// the session ended or the socket failed (`Io`), Postgres reported a
/// connection exception (class 08) or a shutdown (57P01-57P03), or the Neki
/// router lost its own connection to a shard's Postgres. The router reports
/// that as an error response with the socket error as its message (`write
/// unix @->/var/run/postgresql/.s.PGSQL.5432: write: broken pipe`), and the
/// client session survives it.
fn transient_connection_error(e: &sqlx::Error) -> bool {
    match e {
        sqlx::Error::Io(_) => true,
        sqlx::Error::Database(e) => transient_database_error(e.code().as_deref(), e.message()),
        _ => false,
    }
}

fn transient_database_error(code: Option<&str>, message: &str) -> bool {
    // 08P01 protocol_violation is a bug, not a lost connection.
    let code_says = code.is_some_and(|code| {
        (code.starts_with("08") && code != "08P01") || matches!(code, "57P01" | "57P02" | "57P03")
    });
    let message = message.to_ascii_lowercase();
    code_says
        || ["broken pipe", "connection reset by peer"]
            .iter()
            .any(|socket_error| message.contains(socket_error))
}

async fn migrate_with(pool: &PgPool, faults: MigrateFaults) -> Result<MigrateReport> {
    let mut applied = Vec::new();
    let mut transient_errors = Vec::new();
    let mut attempt = 1;
    loop {
        let faults = if attempt == 1 {
            faults
        } else {
            MigrateFaults {
                drop_connection_at: None,
                ..faults
            }
        };
        match migrate_once(pool, faults, &mut applied).await {
            Ok(neki_ddl) => {
                return Ok(MigrateReport {
                    applied,
                    neki_ddl,
                    transient_errors,
                })
            }
            Err(failure) if failure.transient && attempt < MIGRATE_ATTEMPTS => {
                tracing::warn!(
                    attempt,
                    error = %failure.error,
                    "postgres migrate lost its connection; resuming on a fresh one"
                );
                transient_errors.push(failure.error.to_string());
                tokio::time::sleep(migrate_retry_pause(attempt)).await;
                attempt += 1;
            }
            Err(MigrateFailure {
                error: Error::Internal(message),
                transient: true,
            }) => {
                return Err(Error::Internal(format!(
                    "{message} (the connection failed in each of {MIGRATE_ATTEMPTS} runs; \
                     re-run the migrate job)"
                )))
            }
            Err(failure) => return Err(failure.error),
        }
    }
}

/// One migrate run on its own connection, detached from the pool and closed
/// at the end, so the session's advisory lock goes with it. Appends the
/// versions it completes to `applied`.
async fn migrate_once(
    pool: &PgPool,
    faults: MigrateFaults,
    applied: &mut Vec<i64>,
) -> Step<Option<NekiDdlVersions>> {
    let mut conn = pool.acquire().await.map_err(sql_failure)?.detach();
    let outcome = migrate_on(&mut conn, faults, applied).await;
    let closed = sqlx::Connection::close(conn).await;
    let neki_ddl = outcome?;
    closed.map_err(sql_failure)?;
    Ok(neki_ddl)
}

async fn migrate_on(
    conn: &mut sqlx::PgConnection,
    faults: MigrateFaults,
    applied: &mut Vec<i64>,
) -> Step<Option<NekiDdlVersions>> {
    // Schema changes span every shard: undo a single-shard pool's startup
    // mode on this connection.
    sqlx::query(MULTI_SHARD_SQL)
        .execute(&mut *conn)
        .await
        .map_err(sql_failure)?;
    sqlx::query("SELECT pg_advisory_lock(hashtextextended('intent-schema-migrations', 0))")
        .execute(&mut *conn)
        .await
        .map_err(sql_failure)?;
    migrate_locked(conn, faults, applied).await?;
    wait_for_neki_ddl(conn).await
}

/// On Neki, waits until every router has the DDL this connection's router
/// applied; `None` on vanilla Postgres, which has no `__neki` functions.
async fn wait_for_neki_ddl(conn: &mut sqlx::PgConnection) -> Step<Option<NekiDdlVersions>> {
    let versions: std::result::Result<(i64, i64), sqlx::Error> =
        sqlx::query_as("SELECT schema_version, cluster_version FROM __neki.ddl_versions()")
            .fetch_one(&mut *conn)
            .await;
    let (schema_version, cluster_version) = match versions {
        Ok(versions) => versions,
        // invalid_schema_name: no `__neki` schema, so not Neki. Anything
        // else, including undefined_function (42883: `__neki` exists but the
        // function is missing or changed), is an error: skipping the wait on
        // Neki would let lagging routers serve the old schema.
        Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("3F000") => {
            return Ok(None);
        }
        Err(e) => {
            return Err(MigrateFailure::sql(e, |e| {
                Error::Internal(format!("neki ddl_versions failed: {e}"))
            }))
        }
    };
    sqlx::query("SELECT __neki.wait_for_ddl($1, $2, make_interval(secs => $3))")
        .bind(schema_version)
        .bind(cluster_version)
        .bind(NEKI_DDL_WAIT.as_secs_f64())
        .execute(&mut *conn)
        .await
        .map_err(|e| {
            MigrateFailure::sql(e, |e| {
                Error::Internal(format!(
                    "postgres migrations are applied, but not every Neki router saw the DDL \
                     (schema version {schema_version}, cluster version {cluster_version}) within \
                     {} s; re-run the migrate job: {e}",
                    NEKI_DDL_WAIT.as_secs()
                ))
            })
        })?;
    Ok(Some(NekiDdlVersions {
        schema_version,
        cluster_version,
    }))
}

/// On Neki, fails while the data topology does not keep the schema's tenant
/// tables together (see [`migrate`]); `migration` is the one about to be
/// marked complete, `None` for a run that completed none.
async fn refuse_topology_gap(
    conn: &mut sqlx::PgConnection,
    migration: Option<&sqlx::migrate::Migration>,
) -> Step<()> {
    let gap = neki_topology::topology_gap(conn).await.map_err(|e| {
        MigrateFailure::sql(e, |e| {
            Error::Internal(format!("reading the Neki data topology failed: {e}"))
        })
    })?;
    let Some(gap) = gap else {
        return Ok(());
    };
    let group = &gap.shard_group;
    let message = match migration {
        Some(m) => format!(
            "postgres migration {} ({}) ran every statement but is not marked complete: {gap}. \
             Bind those tables to shard group {group} (__neki.set_data_topology, role \
             neki_operator) before anything writes them, then re-run migrate; until then the \
             schema gate refuses every open",
            m.version, m.description
        ),
        None => format!(
            "postgres migrations are applied, but {gap}. Bind those tables to shard group \
             {group} (__neki.set_data_topology, role neki_operator) and re-run migrate; rows \
             written to them so far are on the default shard group"
        ),
    };
    Err(Error::Internal(message).into())
}

/// The schema gate every serving daemon passes before it writes: the
/// schema's migration ledger must record exactly this build's migrations,
/// each complete and unchanged. It only reads; an unmigrated schema (no
/// ledger table) is a mismatch, not something to create.
///
/// A binary older than the schema (the ledger has a migration it does not
/// know) is refused too: migrations are not checked to be
/// backward-compatible, so a newer schema may have dropped or changed what
/// the older binary uses. Roll out the new binary after the migrate job.
///
/// [`Store::open_postgres`](crate::Store::open_postgres) runs this on every
/// open, so the gate cannot be skipped; it costs one short read-only
/// transaction per open. A consequence for rollouts: once the migrate job
/// has run, a still-running older daemon keeps serving the tenants it has
/// open but refuses to open any other tenant until it is replaced, and a
/// newer daemon refuses every tenant until the migrate job has run. Keep
/// that window short: migrate, then replace the daemons at once.
///
/// The serving role needs `SELECT` on `intent_schema_migrations` (and
/// `to_regclass` needs `USAGE` on its schema).
///
/// # Errors
/// `Error::SchemaMismatch` on any difference; `Error::StoreBusy` when no
/// pool connection comes free; `Error::Internal` when the ledger cannot be
/// read.
pub async fn check_schema(pool: &PgPool) -> Result<()> {
    // One snapshot: a migrate job committing between the two reads must not
    // make the ledger look half-present.
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .await
        .map_err(|e| match e {
            sqlx::Error::PoolTimedOut => Error::StoreBusy(format!(
                "no postgres connection came free within {} ms",
                pool.options().get_acquire_timeout().as_millis()
            )),
            e => db(e),
        })?;
    let (has_ledger, legacy_sqlx): (bool, bool) = sqlx::query_as(
        "SELECT to_regclass('intent_schema_migrations') IS NOT NULL, \
                to_regclass('_sqlx_migrations') IS NOT NULL",
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(db)?;
    let rows: Vec<(i64, Vec<u8>, bool, String)> = if has_ledger {
        sqlx::query_as(
            "SELECT version, checksum, complete, description \
             FROM intent_schema_migrations ORDER BY version",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?
    } else {
        Vec::new()
    };
    tx.commit().await.map_err(db)?;
    let folded_history = rows.iter().any(|(version, checksum, _, description)| {
        folded_history_row(*version, checksum, description)
    });
    let ledger: Vec<(i64, Vec<u8>, bool)> = rows
        .into_iter()
        .map(|(version, checksum, complete, _)| (version, checksum, complete))
        .collect();
    let embedded: Vec<(i64, &[u8])> = MIGRATOR
        .iter()
        .map(|m| (m.version, m.checksum.as_ref()))
        .collect();
    match schema_mismatch(&ledger, &embedded) {
        None => Ok(()),
        Some(mut mismatch) => {
            // As `migrate` decides: a legacy schema only without ledger rows.
            mismatch.legacy_sqlx = legacy_sqlx && ledger.is_empty();
            mismatch.folded_history = folded_history;
            Err(Error::SchemaMismatch(Box::new(mismatch)))
        }
    }
}

/// The ledger rows `(version, checksum, complete)` against the embedded
/// migrations `(version, checksum)`; `None` when they match exactly.
fn schema_mismatch(
    ledger: &[(i64, Vec<u8>, bool)],
    embedded: &[(i64, &[u8])],
) -> Option<SchemaMismatch> {
    let mut applied: Vec<i64> = ledger
        .iter()
        .filter(|(_, _, complete)| *complete)
        .map(|(v, ..)| *v)
        .collect();
    applied.sort_unstable();
    let mut expected: Vec<i64> = embedded.iter().map(|(v, _)| *v).collect();
    expected.sort_unstable();
    let changed: Vec<i64> = ledger
        .iter()
        .filter(|(version, checksum, complete)| {
            *complete
                && embedded
                    .iter()
                    .any(|(v, sum)| v == version && *sum != checksum.as_slice())
        })
        .map(|(v, ..)| *v)
        .collect();
    let mut part_way: Vec<i64> = ledger
        .iter()
        .filter(|(_, _, complete)| !*complete)
        .map(|(v, ..)| *v)
        .collect();
    part_way.sort_unstable();
    if applied == expected && changed.is_empty() && part_way.is_empty() {
        return None;
    }
    Some(SchemaMismatch {
        applied,
        expected,
        changed,
        part_way,
        legacy_sqlx: false,
        folded_history: false,
    })
}

/// `(version, checksum, applied_statements, applied_prefix, complete,
/// description)`.
type LedgerRow = (i64, Vec<u8>, i32, Vec<u8>, bool, String);

/// Applies what the ledger lacks; appends the versions it completes to
/// `completed`.
async fn migrate_locked(
    conn: &mut sqlx::PgConnection,
    faults: MigrateFaults,
    completed: &mut Vec<i64>,
) -> Step<()> {
    // The applied-migration ledger belongs to the schema, not to a tenant.
    sqlx::raw_sql(
        "CREATE TABLE IF NOT EXISTS intent_schema_migrations \
         (version bigint PRIMARY KEY, description text NOT NULL, checksum bytea NOT NULL, \
          applied_statements integer NOT NULL, applied_prefix bytea NOT NULL, \
          complete boolean NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())",
    )
    .execute(&mut *conn)
    .await
    .map_err(sql_failure)?;
    let applied: Vec<LedgerRow> = sqlx::query_as(
        "SELECT version, checksum, applied_statements, applied_prefix, complete, description \
         FROM intent_schema_migrations ORDER BY version",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(sql_failure)?;
    if applied.is_empty() {
        let (legacy,): (bool,) =
            sqlx::query_as("SELECT to_regclass('_sqlx_migrations') IS NOT NULL")
                .fetch_one(&mut *conn)
                .await
                .map_err(sql_failure)?;
        if legacy {
            return Err(Error::Internal(
                "postgres schema was migrated by the earlier sqlx migrator \
                 (_sqlx_migrations) and has no intent_schema_migrations record; \
                 recreate the schema"
                    .into(),
            )
            .into());
        }
    }
    if applied.iter().any(|(version, checksum, .., description)| {
        folded_history_row(*version, checksum, description)
    }) {
        return Err(Error::Internal(
            "postgres schema was built from the numbered Postgres migrations (0001_compat to \
             0016_agent_session_goal), which are now one schema file (0001_schema); recreate the \
             schema, then run migrate"
                .into(),
        )
        .into());
    }
    if let Some((version, ..)) = applied
        .iter()
        .find(|(v, ..)| !MIGRATOR.iter().any(|m| m.version == *v))
    {
        return Err(Error::Internal(format!(
            "postgres migration {version} is applied but unknown to this build"
        ))
        .into());
    }
    // Only Neki has a data topology to check (`__neki.get_data_topology()`).
    let (neki,): (bool,) = sqlx::query_as("SELECT to_regnamespace('__neki') IS NOT NULL")
        .fetch_one(&mut *conn)
        .await
        .map_err(sql_failure)?;
    let mut completed_any = false;
    for migration in MIGRATOR.iter() {
        let version = migration.version;
        let stmts = statements(migration.sql.as_str());
        let start = match applied.iter().find(|row| row.0 == version) {
            Some((_, checksum, _, _, true, _)) => {
                if checksum.as_slice() != migration.checksum.as_ref() {
                    // While nobody runs Postgres the file is edited in place.
                    return Err(Error::Internal(format!(
                        "postgres migration {version} changed after it was applied; restore \
                         it, or recreate the schema and run migrate"
                    ))
                    .into());
                }
                continue;
            }
            Some((_, _, done, prefix, false, _)) => {
                let done = usize::try_from(*done).unwrap_or(usize::MAX);
                if done > stmts.len() || prefix_hash(&stmts[..done]) != *prefix {
                    return Err(Error::Internal(format!(
                        "postgres migration {version} stopped after {done} statements, and \
                         those statements changed since; restore them or repair the schema"
                    ))
                    .into());
                }
                done
            }
            None => {
                sqlx::query(
                    "INSERT INTO intent_schema_migrations \
                     (version, description, checksum, applied_statements, applied_prefix, complete) \
                     VALUES ($1, $2, $3, 0, $4, false)",
                )
                .bind(version)
                .bind(migration.description.as_ref())
                .bind(migration.checksum.as_ref())
                .bind(prefix_hash(&[]))
                .execute(&mut *conn)
                .await
                .map_err(sql_failure)?;
                0
            }
        };
        for (i, statement) in stmts.iter().enumerate().skip(start) {
            let done = i32::try_from(i + 1).map_err(db)?;
            if faults.drop_connection_at == Some((version, i + 1)) {
                // The server ends this session, as a lost router would.
                let _ = sqlx::query("SELECT pg_terminate_backend(pg_backend_pid())")
                    .execute(&mut *conn)
                    .await;
            }
            for _ in 0..=usize::from(faults.replay) {
                sqlx::raw_sql(sqlx::AssertSqlSafe((*statement).to_owned()))
                    .execute(&mut *conn)
                    .await
                    .map_err(|e| {
                        MigrateFailure::sql(e, |e| {
                            Error::Internal(format!(
                                "postgres migration {version} ({}) statement {} failed: {e}",
                                migration.description,
                                i + 1
                            ))
                        })
                    })?;
            }
            sqlx::query(
                "UPDATE intent_schema_migrations \
                 SET applied_statements = $2, applied_prefix = $3 WHERE version = $1",
            )
            .bind(version)
            .bind(done)
            .bind(prefix_hash(&stmts[..=i]))
            .execute(&mut *conn)
            .await
            .map_err(sql_failure)?;
        }
        if neki {
            refuse_topology_gap(conn, Some(migration)).await?;
        }
        sqlx::query(
            "UPDATE intent_schema_migrations \
             SET complete = true, checksum = $2, description = $3, applied_at = now() \
             WHERE version = $1",
        )
        .bind(version)
        .bind(migration.checksum.as_ref())
        .bind(migration.description.as_ref())
        .execute(&mut *conn)
        .await
        .map_err(sql_failure)?;
        completed.push(version);
        completed_any = true;
    }
    if neki && !completed_any {
        // A schema migrated before this check (or a topology changed since)
        // still fails the job, though the gate already lets daemons in.
        refuse_topology_gap(conn, None).await?;
    }
    Ok(())
}

/// Identifies the statements a part-way migration already applied.
fn prefix_hash(stmts: &[&str]) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    for s in stmts {
        hash.update((s.len() as u64).to_le_bytes());
        hash.update(s.as_bytes());
    }
    hash.finalize().to_vec()
}

/// The statements of a migration file, split at each `;` outside quotes,
/// `$tag$` bodies and comments. Chunks with only whitespace and comments
/// are dropped.
fn statements(sql: &str) -> Vec<&str> {
    let b = sql.as_bytes();
    let mut out = Vec::new();
    let (mut start, mut i, mut meaningful) = (0, 0, false);
    while i < b.len() {
        match b[i] {
            b'-' if b.get(i + 1) == Some(&b'-') => {
                i = sql[i..].find('\n').map_or(b.len(), |n| i + n);
                continue;
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                let mut depth = 0usize;
                while i < b.len() {
                    if b[i..].starts_with(b"/*") {
                        depth += 1;
                        i += 2;
                    } else if b[i..].starts_with(b"*/") {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                continue;
            }
            quote @ (b'\'' | b'"') => {
                meaningful = true;
                i += 1;
                while i < b.len() {
                    if b[i] == quote {
                        if b.get(i + 1) == Some(&quote) {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            }
            b'$' => {
                if let Some(tag) = dollar_tag(&sql[i..]) {
                    meaningful = true;
                    let body = i + tag.len();
                    i = sql[body..]
                        .find(tag)
                        .map_or(b.len(), |n| body + n + tag.len());
                    continue;
                }
            }
            b';' => {
                if meaningful {
                    out.push(sql[start..=i].trim());
                }
                start = i + 1;
                meaningful = false;
            }
            c if !c.is_ascii_whitespace() => meaningful = true,
            _ => {}
        }
        i += 1;
    }
    if meaningful {
        out.push(sql[start..].trim());
    }
    out
}

/// The opening `$$` or `$tag$` at the start of `s`, if any (`$1` is not one).
fn dollar_tag(s: &str) -> Option<&str> {
    let end = s[1..].find('$')?;
    let tag = &s[1..=end];
    let valid = tag.is_empty()
        || (tag.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && tag.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'));
    valid.then(|| &s[..end + 2])
}

/// A transaction holding the tenant's writer lock; only
/// [`PgStore::begin_write`] makes one. Helpers that write inside a caller's
/// transaction take `&mut WriteTx`, so they cannot run without the lock.
/// It also holds the store's writer slot until it ends.
///
/// [`Self::append_event`] inserts an event in the transaction; such a
/// transaction ends with [`Self::commit_handing_off`], which gives the
/// events to a [`CommittedEvents`] after COMMIT and before the slot is
/// released.
pub(crate) struct WriteTx {
    tx: Transaction<'static, Postgres>,
    _slot: tokio::sync::OwnedSemaphorePermit,
    /// The tenant's `tenant_writer` row as the lock returned it.
    writer: WriterRow,
    /// The tenant the lock was taken for, which appended events belong to.
    tenant: TenantId,
    /// Events appended in this transaction, in seq order.
    appended: Vec<(intent_core::Event, EventLink)>,
}

impl WriteTx {
    /// The tenant's fence as this transaction locked it.
    pub(crate) fn writer(&self) -> &WriterRow {
        &self.writer
    }

    /// Commit a transaction that appended no event. One that did must end
    /// with [`Self::commit_handing_off`], or its events are never handed
    /// off.
    pub(crate) async fn commit(self) -> std::result::Result<(), sqlx::Error> {
        debug_assert!(
            self.appended.is_empty(),
            "a WriteTx that appended events must commit with commit_handing_off"
        );
        self.tx.commit().await
    }

    /// Insert `ev` in this transaction (the same insert as
    /// `PgStore::insert_event_seq`) and return its seq. The event is handed
    /// off by [`Self::commit_handing_off`] only if the transaction commits.
    pub(crate) async fn append_event(&mut self, ev: &NewEvent) -> Result<EventSeq> {
        let tenant = self.tenant.clone();
        let (event, link) = events::insert_event_on(self, tenant.as_str(), ev).await?;
        self.appended.push((event, link));
        Ok(link.seq)
    }

    /// Commit, then hand the appended events to `after_commit` in seq order
    /// while this transaction still holds the writer slot, so the next
    /// writer of this process commits (and hands off) after them. Returns
    /// the appended events. Nothing is handed off when the commit fails.
    ///
    /// COMMIT and the hand-off run in their own task, which owns the
    /// transaction and the slot: a caller cancelled while COMMIT is in
    /// flight cannot leave the events durable but never handed off.
    /// The task carries the caller's request-write scope: it finishes the
    /// caller's own transaction, which already chose its fence.
    pub(crate) async fn commit_handing_off(
        self,
        after_commit: Arc<dyn CommittedEvents>,
    ) -> Result<Vec<(intent_core::Event, EventLink)>> {
        let Self {
            tx,
            _slot: slot,
            appended,
            ..
        } = self;
        intent_core::spawn_daemon_carrying_scope(async move {
            tx.commit().await.map_err(db)?;
            if !appended.is_empty() {
                after_commit.committed(&appended);
            }
            drop(slot);
            Ok(appended)
        })
        .await
        .map_err(|join| Error::Internal(format!("commit task failed: {join}")))?
    }

    /// Commit a write whose events, if any, `events` builds from its
    /// `outcome`: append them, commit, then run `local` (the store's
    /// process-local update for the write) and hand the events off, in that
    /// order and while the writer slot is still held. With no events (none
    /// given, or none built) this is [`Self::commit`] followed by `local`.
    /// An error building or appending drops the transaction (rollback):
    /// nothing is handed off and `local` does not run.
    pub(crate) async fn commit_with_events<T, L>(
        mut self,
        outcome: &T,
        events: Option<&crate::event_repo::TxEvents<'_, T>>,
        local: L,
    ) -> Result<()>
    where
        T: ?Sized,
        L: Fn() + Send + Sync + 'static,
    {
        if let Some(events) = events {
            for event in events.build(outcome)? {
                self.append_event(&event).await?;
            }
            if !self.appended.is_empty() {
                self.commit_handing_off(events.after(local)).await?;
                return Ok(());
            }
        }
        self.commit().await.map_err(db)?;
        local();
        Ok(())
    }

    /// Commit, keeping the writer slot: the caller finishes what must happen
    /// before the next writer of this process runs (a claim records itself),
    /// then drops the permit.
    pub(crate) async fn commit_holding_slot(
        self,
    ) -> std::result::Result<tokio::sync::OwnedSemaphorePermit, sqlx::Error> {
        debug_assert!(
            self.appended.is_empty(),
            "a WriteTx that appended events must commit with commit_handing_off"
        );
        let Self {
            tx, _slot: slot, ..
        } = self;
        tx.commit().await?;
        Ok(slot)
    }

    pub(crate) async fn rollback(self) -> std::result::Result<(), sqlx::Error> {
        self.tx.rollback().await
    }
}

impl std::ops::Deref for WriteTx {
    type Target = sqlx::PgConnection;
    fn deref(&self) -> &sqlx::PgConnection {
        &self.tx
    }
}

impl std::ops::DerefMut for WriteTx {
    fn deref_mut(&mut self) -> &mut sqlx::PgConnection {
        &mut self.tx
    }
}

/// The tenant's writer slot, shared by every store for the tenant in this
/// process (`tenant_registry`): one permit, taken before a writer checks out a
/// connection (see the [pool contract](self#pool-contract)).
#[derive(Clone)]
pub(crate) struct WriterSlot {
    permit: Arc<tokio::sync::Semaphore>,
    /// Writers waiting for the slot or the lock, for tests to observe.
    waiting: Arc<AtomicUsize>,
}

impl Default for WriterSlot {
    fn default() -> Self {
        Self {
            permit: Arc::new(tokio::sync::Semaphore::new(1)),
            waiting: Arc::default(),
        }
    }
}

impl WriterSlot {
    /// Whether both handles are the same slot.
    #[cfg(feature = "test-support")]
    pub(crate) fn same_as(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.permit, &other.permit) && Arc::ptr_eq(&self.waiting, &other.waiting)
    }
}

/// Counts one writer in [`WriterSlot::waiting`] while it lives.
struct Waiting(Arc<AtomicUsize>);

impl Waiting {
    fn new(count: &Arc<AtomicUsize>) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count.clone())
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Sets `lock_timeout` ($1), `statement_timeout` ($2) and
/// `idle_in_transaction_session_timeout` ($3) for the transaction, before
/// the writer asks for the lock.
const WRITER_LIMITS_SQL: &str = "SELECT set_config('lock_timeout', $1, true), \
     set_config('statement_timeout', $2, true), \
     set_config('idle_in_transaction_session_timeout', $3, true)";

/// The tenant writer lock ($1 tenant): a row lock on the tenant's
/// `tenant_writer` row. It names `tenant_id`, so Neki routes it to the
/// tenant's shard (an advisory lock reads no table and carries no shard key).
/// No row: the tenant has not written since the table was added.
///
/// The tenant's fence (the tenant lease, see [`WriterRow`]) is read by the
/// next statement, [`WRITER_RESET_SQL`], not here: a join or subquery in
/// this statement would read the lease as of this statement's snapshot,
/// taken before a wait for the lock, so a writer that queued behind a claim
/// would see the old claim. At READ COMMITTED the next statement takes a
/// new snapshot, after the lock was granted, and so sees every claim that
/// committed before (a claim holds this lock until it commits).
///
/// It sets `intent.writer_tenant` to the tenant for the rest of the
/// transaction, in the same statement and so on the same shard as the lock.
/// The `row_seq` trigger (`0001_schema.sql`) refuses an insert unless it names
/// the row's tenant, so a row numbered from the tenant counter is always
/// numbered under the lock.
#[doc(hidden)]
pub const WRITER_LOCK_SQL: &str = "SELECT \
     set_config('intent.writer_tenant', tenant_id, true) AS writer_tenant \
     FROM tenant_writer WHERE tenant_id = $1 FOR UPDATE";

/// A tenant's fence as a writer read it once it held the writer lock: the
/// tenant lease (the `lease` row of scope `tenant`, see `lease.rs`).
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq, Default, sqlx::FromRow)]
pub struct WriterRow {
    /// The claim holding the tenant lease; `None` when released or never
    /// claimed.
    pub lease_id: Option<String>,
    /// The instance that holds it (`None` when released or never claimed).
    pub owner_instance: Option<String>,
    /// The tenant's epoch: the tenant lease token, which every claim bumps;
    /// 0 when no process ever claimed the tenant.
    pub epoch: i64,
    /// The writer transaction's isolation level (`read committed`).
    pub isolation: String,
    /// The tenant state on the locked `tenant_writer` row: writes run only
    /// while it is open (see `tenant_state`).
    #[sqlx(try_from = "String")]
    pub state: crate::TenantState,
}

/// Seeds the tenant's `tenant_writer` row ($1). On a conflict with a
/// concurrent seed it waits for that transaction, under `lock_timeout`.
const WRITER_SEED_SQL: &str =
    "INSERT INTO tenant_writer (tenant_id) VALUES ($1) ON CONFLICT (tenant_id) DO NOTHING";

/// Resets `lock_timeout` ($1) once the writer holds the lock, and reads the
/// tenant ($2)'s fence, the tenant lease, in the same statement: it is the
/// first statement after the lock was granted, so its snapshot sees every
/// claim committed before (see [`WRITER_LOCK_SQL`]). One row; the lease
/// columns are NULL (epoch 0) when the tenant was never claimed.
///
/// It also reports the transaction's isolation level: the fence holds only
/// at READ COMMITTED (a REPEATABLE READ snapshot is taken before the lock
/// wait and would show the old lease), so [`PgStore::begin_write`] refuses
/// any other level.
///
/// And it reads the tenant state from the `tenant_writer` row the lock
/// holds (no other transaction can move it until this one ends), so the
/// state check adds no statement to a write.
#[doc(hidden)]
pub const WRITER_RESET_SQL: &str = "SELECT set_config('lock_timeout', $1, true) AS reset, \
     current_setting('transaction_isolation') AS isolation, \
     l.lease_id, l.holder AS owner_instance, COALESCE(l.token, 0) AS epoch, \
     tw.state \
     FROM tenant_writer AS tw \
     LEFT JOIN lease AS l ON l.tenant_id = $2 AND l.scope = 'tenant' AND l.lease_key = '' \
     WHERE tw.tenant_id = $2";

/// Neki's default, cross-shard mode, for [`migrate`]'s connection (a
/// session setting: Neki refuses it inside a transaction); see
/// [`PoolSettings::single_shard`].
const MULTI_SHARD_SQL: &str = "SET __neki.tx_mode = 'multi'";

/// Takes `tenant`'s writer lock in the transaction on `conn`: sets the
/// writer limits (`lock_timeout` = `attempt` for this attempt), seeds the
/// tenant's lock row if it has none, locks it, then resets `lock_timeout`
/// to `limits.lock_attempt` for the rest of the transaction, reading the
/// tenant's fence (the tenant lease) in that statement. A wait past
/// `attempt` fails with SQLSTATE 55P03. Returns the fence; the caller checks
/// it ([`PgStore::begin_write`] does).
///
/// # Errors
/// The failed statement's error.
#[doc(hidden)]
pub async fn lock_tenant_writer(
    conn: &mut sqlx::PgConnection,
    tenant: &str,
    attempt: Duration,
    limits: &WriterLimits,
) -> std::result::Result<WriterRow, sqlx::Error> {
    sqlx::query(WRITER_LIMITS_SQL)
        .bind(millis(attempt))
        .bind(millis(limits.statement_timeout))
        .bind(millis(limits.idle_in_transaction_timeout))
        .execute(&mut *conn)
        .await?;
    let locked = sqlx::query(WRITER_LOCK_SQL)
        .bind(tenant)
        .fetch_optional(&mut *conn)
        .await?;
    if locked.is_none() {
        sqlx::query(WRITER_SEED_SQL)
            .bind(tenant)
            .execute(&mut *conn)
            .await?;
        sqlx::query(WRITER_LOCK_SQL)
            .bind(tenant)
            .fetch_one(&mut *conn)
            .await?;
    }
    sqlx::query_as::<_, WriterRow>(WRITER_RESET_SQL)
        .bind(millis(limits.lock_attempt))
        .bind(tenant)
        .fetch_one(&mut *conn)
        .await
}

fn is_lock_timeout(e: &sqlx::Error) -> bool {
    // 55P03 lock_not_available: `lock_timeout` expired.
    let sqlx::Error::Database(d) = e else {
        return false;
    };
    d.code().as_deref() == Some("55P03")
}

fn writer_busy(tenant: &str, waited: Duration) -> Error {
    Error::StoreBusy(format!(
        "tenant {tenant}'s writer lock stayed held for {} ms; nothing was written",
        waited.as_millis()
    ))
}

/// Whether [`PgStore::begin_write_as`] checks the tenant's fence (its
/// lease) and its state (`tenant_state`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fence {
    /// Every write: the locked row must name this process's claim, and the
    /// tenant must be open.
    Check,
    /// A claim or a tenant state move, which change the fence or the state
    /// under the same lock: neither check (`lease.rs`).
    Skip,
    /// A store lease write (`leases.rs`): it takes the writer lock for its
    /// ordering but not the owner check, because a lease is fenced by its
    /// own token and must not depend on the tenant owner or epoch. It never
    /// touches the tenant fence. The tenant must be open.
    LeaseOnly,
    /// A store lease release (`leases.rs`): as [`Self::LeaseOnly`], but
    /// also while the tenant is closing or closed. A release only gives the
    /// work up; refusing it would leave the key held until its TTL.
    LeaseRelease,
    /// A request write ([`WriteRole::Request`]): the writer lock, the
    /// tenant state and the scoped lease guards as [`Self::Check`], but no
    /// owner comparison in a process that never claimed the tenant, so an
    /// owner takeover does not refuse it. In a process that holds a claim
    /// it compares the owner as [`Self::Check`] does (a mismatch fires the
    /// claim's fence): that process's in-memory gates are not converted
    /// yet, so its request writes stop as soon as it lost the tenant.
    Request,
}

impl Fence {
    /// Whether a write under this fence needs the tenant open.
    fn needs_open(self) -> bool {
        matches!(self, Self::Check | Self::LeaseOnly | Self::Request)
    }

    /// Whether a write under this fence refuses once this process's claim
    /// fenced itself, and guards the leases of the work it runs under
    /// (`lease_write_guard`).
    fn serves_work(self) -> bool {
        matches!(self, Self::Check | Self::Request)
    }

    /// The write, for an error.
    fn describe(self) -> &'static str {
        match self {
            Self::Check => "an owner write",
            Self::Skip => "a tenant claim or state move",
            Self::LeaseOnly => "a store lease write",
            Self::LeaseRelease => "a store lease release",
            Self::Request => "a request write",
        }
    }
}

/// What a store handle may write, in orchestrator mode. A property of one
/// handle, not of the tenant's shared state (`tenant_registry`): one
/// process can hold an owner handle for its loops and a request handle for
/// its RPCs. See `docs/ARCHITECTURE.md` (monorepo), "Owner work vs request
/// writes (orchestrator mode)".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteRole {
    /// The handle of a process that claimed the tenant
    /// ([`Store::open_postgres_owned`](crate::Store::open_postgres_owned)):
    /// it writes only while the tenant lease names that claim.
    Owner,
    /// A handle for request writes
    /// ([`Store::open_postgres_request`](crate::Store::open_postgres_request),
    /// [`Store::request_writer`](crate::Store::request_writer)): it takes
    /// the writer lock but, in a process that never claimed the tenant,
    /// skips the owner comparison (see [`Fence::Request`]). Owner-only
    /// writes refuse it with `Error::NotOwner`: store lease rows, tenant
    /// claims, state moves and tenant lease renewal and release, and the
    /// machine link ownership rows (`execution_node`, `node_lease`; through
    /// `begin_owner_write`).
    Request,
    /// A handle that never claimed the tenant
    /// ([`Store::open_postgres`](crate::Store::open_postgres)), for admin
    /// and repair tools: it writes only while no process ever claimed the
    /// tenant.
    Unclaimed,
}

impl WriteRole {
    /// The fence [`PgStore::begin_write`] takes for this role.
    fn fence(self) -> Fence {
        match self {
            Self::Owner | Self::Unclaimed => Fence::Check,
            Self::Request => Fence::Request,
        }
    }
}

#[derive(Clone)]
pub(crate) struct PgStore {
    pool: PgPool,
    tenant: TenantId,
    options: PostgresOptions,
    /// What this handle may write; per handle, never shared (see
    /// [`WriteRole`]).
    role: WriteRole,
    /// Per-note content-write locks; see `note_write_lock`. Process-local,
    /// shared by every open of this tenant (`tenant_registry`).
    note_write_lanes: Arc<crate::note_write_lock::NoteWriteLanes>,
    task_event_baselines: Arc<crate::TaskEventBaselines>,
    task_events_enabled: Arc<std::sync::atomic::AtomicBool>,
    /// Process-local, like `SQLite`'s; see `browser_tab_repo`.
    browser_tab_displayed: crate::browser_tab_repo::DisplayedOverlay,
    /// Process-local teardown gates; see `desktop_repo`.
    desktop_writes: crate::desktop_repo::DesktopWrites,
    /// See the [pool contract](self#pool-contract).
    writer_slot: WriterSlot,
    /// This process's claim on the tenant, checked by every write; see
    /// [`Self::begin_write`] and `lease`.
    claim: lease::ClaimSlot,
    /// Process-local: the queue version this process last saw per agent;
    /// see `agents::QueueVersions`.
    queue_versions: agents::QueueVersions,
    /// Process-local: names this process in delivery claims; see
    /// `completion_watches`.
    process_token: completion_watches::ProcessToken,
    /// Keeps the gates above registered for the next open of this tenant;
    /// see `tenant_registry`.
    tenant_state: Arc<tenant_registry::TenantState>,
}

impl PgStore {
    pub(crate) fn tenant(&self) -> &str {
        self.tenant.as_str()
    }

    /// Every operation runs in one transaction bound to this store's tenant.
    /// A checkout past the pool's acquire timeout is [`Error::StoreBusy`].
    ///
    /// Plain `begin()` runs at READ COMMITTED: each statement sees the
    /// commits made before it started. Use it for writes (through
    /// [`Self::begin_write`]) and for reads of one statement; a read of more
    /// than one statement takes [`Self::begin_read_snapshot`].
    pub(crate) async fn begin(&self) -> Result<Transaction<'static, Postgres>> {
        let tx = self
            .pool
            .begin()
            .await
            .map_err(|e| self.checkout_error(e))?;
        self.bind_tenant(tx).await
    }

    /// A read-only transaction whose statements all see one snapshot
    /// (`REPEATABLE READ`, taken at its first statement), bound to this
    /// store's tenant. `SQLite` reads that run more than one statement on one
    /// read connection see one WAL snapshot; this is the Postgres match, so
    /// a check and the data it guards, or keys and the rows they page, come
    /// from the same commit. A read-only snapshot never fails to serialize.
    pub(crate) async fn begin_read_snapshot(&self) -> Result<Transaction<'static, Postgres>> {
        let tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .await
            .map_err(|e| self.checkout_error(e))?;
        self.bind_tenant(tx).await
    }

    fn checkout_error(&self, e: sqlx::Error) -> Error {
        match e {
            sqlx::Error::PoolTimedOut => Error::StoreBusy(format!(
                "no postgres connection came free within {} ms",
                self.pool.options().get_acquire_timeout().as_millis()
            )),
            e => db(e),
        }
    }

    async fn bind_tenant(
        &self,
        mut tx: Transaction<'static, Postgres>,
    ) -> Result<Transaction<'static, Postgres>> {
        if self.options.rls_guard {
            sqlx::query("SELECT set_config('intent.tenant_id', $1, true)")
                .bind(self.tenant())
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
        Ok(tx)
    }

    /// A write transaction that holds this tenant's writer lock until it
    /// ends. `SQLite` runs one writer at a time (`BEGIN IMMEDIATE` on a
    /// single-connection pool) and store code relies on that for its
    /// read-then-write sequences; this keeps that guarantee per tenant while
    /// other tenants write in parallel. Use it for any method that reads and
    /// then writes, or writes more than one statement.
    ///
    /// Waiting is bounded by [`WriterLimits`] (`options.writer`):
    ///
    /// 1. The writer takes its tenant's writer slot first, holding no
    ///    connection while it waits (see the
    ///    [pool contract](self#pool-contract)).
    /// 2. It then checks out a connection (a checkout waits at most what the
    ///    budget has left, even when the pool's acquire timeout is longer)
    ///    and asks for the tenant's row lock (`tenant_writer`, see
    ///    [`lock_tenant_writer`]) with `lock_timeout = lock_attempt`,
    ///    less if the budget has less left. Another process or store handle
    ///    may hold it.
    /// 3. **Retry policy:** an attempt that times out rolls back, returning
    ///    the connection, pauses 25 ms doubling to at most 400 ms, and tries
    ///    again, as long as `wait_budget` has time left. Nothing has run in
    ///    the transaction yet, so a retry is always safe.
    /// 4. Once the budget is spent (on the slot, a checkout or the lock, or
    ///    by the time the lock is granted), it rolls back and fails with
    ///    [`Error::StoreBusy`]. This store call wrote nothing, so
    ///    it may be retried later.
    ///
    /// The transaction then runs with `SET LOCAL statement_timeout` and
    /// `idle_in_transaction_session_timeout`. Once the lock is granted,
    /// `lock_timeout` is reset to the fixed `lock_attempt` (not the attempt's
    /// budget-cut value) for any other lock the transaction waits on; those
    /// failures stay `Internal`.
    ///
    /// **Fence.** With the lock held, the writer reads the tenant lease and
    /// compares its lease id and token with this process's claim on the
    /// tenant (`lease`).
    /// A store whose process claimed the tenant writes only while the row
    /// still names that claim; a store that never claimed writes only while
    /// no process ever claimed the tenant. Otherwise the transaction rolls
    /// back and the call fails with [`Error::NotOwner`], having written
    /// nothing. The lease is read after the lock is granted, at READ
    /// COMMITTED, so a writer that waited behind a takeover sees it.
    ///
    /// **State.** In the same statement it reads the tenant state
    /// (`tenant_state`); unless the tenant is open the transaction rolls
    /// back and the call fails with [`Error::TenantClosed`], whoever holds
    /// the lease. A state move takes the same row lock, so a write already
    /// holding it commits first and every later one sees the move.
    ///
    /// **Role.** The fence above is that of an owner or unclaimed handle. A
    /// request handle ([`WriteRole::Request`]) takes [`Fence::Request`]
    /// instead: the same lock, state check and lease guards, with the owner
    /// comparison only in a process that holds a claim.
    ///
    /// **Request-write scope.** Inside the router's request-write scope
    /// (`intent_core::request_scope`) an owner handle writes as a request
    /// handle ([`Self::write_role`]).
    pub(crate) async fn begin_write(&self) -> Result<WriteTx> {
        self.begin_write_as(self.write_role().fence()).await
    }

    /// [`Self::begin_write`] for owner-only work (the machine link
    /// ownership rows in `nodes.rs`): refuses a request handle, or any
    /// handle inside a request-write scope, with [`Error::NotOwner`] before
    /// it takes the slot, then runs the owner fence ([`Fence::Check`]). An
    /// unclaimed handle keeps its rule there: it writes only while no
    /// process ever claimed the tenant.
    pub(crate) async fn begin_owner_write(&self) -> Result<WriteTx> {
        self.refuse_request_role(Fence::Check.describe())?;
        self.begin_write_as(Fence::Check).await
    }

    /// This handle's role for the current task: an owner handle inside a
    /// request-write scope writes as [`WriteRole::Request`]. An unclaimed
    /// handle keeps its own (stricter) fence there; owner-only work still
    /// refuses it ([`Self::refuse_request_role`]).
    fn write_role(&self) -> WriteRole {
        if self.role == WriteRole::Owner && intent_core::request_scope::is_set() {
            WriteRole::Request
        } else {
            self.role
        }
    }

    /// Refuse owner-only work (`what`) on a request handle, or on any handle
    /// inside a request-write scope (recorded in the scope's log).
    pub(crate) fn refuse_request_role(&self, what: &str) -> Result<()> {
        let scoped = intent_core::request_scope::is_set();
        if self.role == WriteRole::Request || scoped {
            intent_core::request_scope::record_owner_write(what);
            let by = if scoped {
                "this write runs for a request (request-write scope)"
            } else {
                "this store handle writes for requests"
            };
            return Err(Error::NotOwner(format!(
                "tenant {}: {what} is owner-only, and {by}; nothing was written",
                self.tenant()
            )));
        }
        Ok(())
    }

    /// [`Self::begin_write`] under `fence`. Only the handle's role for the
    /// task ([`Self::write_role`]) maps to [`Fence::Request`] (and a request
    /// role takes no other fence: the others are owner-only work, also
    /// refused inside a request-write scope); a claim or a state move skips
    /// the owner check, because they are how the fence and the state change.
    /// Every call counts as a write opened in the scope's log.
    pub(crate) async fn begin_write_as(&self, fence: Fence) -> Result<WriteTx> {
        intent_core::request_scope::record_write_opened();
        match (self.write_role(), fence) {
            (WriteRole::Request, Fence::Request) => {}
            (WriteRole::Request, fence) => self.refuse_request_role(fence.describe())?,
            (role, Fence::Request) => {
                return Err(Error::Internal(format!(
                    "tenant {}: a {role:?} store handle took the request fence; nothing was \
                     written",
                    self.tenant()
                )));
            }
            (_, Fence::Check) => {}
            // Claims, state moves and lease writes on an unclaimed handle:
            // owner-only work, refused inside a request-write scope.
            (_, fence) => self.refuse_request_role(fence.describe())?,
        }
        // A fenced claim writes nothing: refuse before taking the slot. A
        // writer that passes here and the fence fires while it waits is
        // refused by the check under the lock below.
        if fence.serves_work() {
            self.claim.refuse_if_fenced(self.tenant())?;
        }
        let limits = self.options.writer;
        let started = Instant::now();
        let _waiting = Waiting::new(&self.writer_slot.waiting);
        let slot = tokio::time::timeout(
            limits.wait_budget,
            self.writer_slot.permit.clone().acquire_owned(),
        )
        .await
        .map_err(|_| writer_busy(self.tenant(), started.elapsed()))?
        .map_err(db)?;
        let mut attempts = 0;
        loop {
            let Some((pause, lock_timeout)) =
                next_lock_attempt(&limits, started.elapsed(), attempts)
            else {
                return Err(writer_busy(self.tenant(), started.elapsed()));
            };
            if !pause.is_zero() {
                tokio::time::sleep(pause).await;
            }
            let left = limits.wait_budget.saturating_sub(started.elapsed());
            let mut tx = tokio::time::timeout(left, self.begin())
                .await
                .map_err(|_| writer_busy(self.tenant(), started.elapsed()))??;
            // The checkout may have used part of this attempt's share.
            let Some(lock_timeout) =
                lock_timeout_left(&limits, started.elapsed()).map(|t| t.min(lock_timeout))
            else {
                let _ = tx.rollback().await;
                return Err(writer_busy(self.tenant(), started.elapsed()));
            };
            let locked = lock_tenant_writer(&mut tx, self.tenant(), lock_timeout, &limits).await;
            match locked {
                // The deadline is checked last too: a writer never starts
                // writing after its budget, however the wait was split.
                Ok(_) if started.elapsed() > limits.wait_budget => {
                    let _ = tx.rollback().await;
                    return Err(writer_busy(self.tenant(), started.elapsed()));
                }
                Ok(writer) if writer.isolation != "read committed" => {
                    let _ = tx.rollback().await;
                    return Err(Error::Internal(format!(
                        "tenant {}: a writer runs at {} isolation; the tenant fence needs READ \
                         COMMITTED (check default_transaction_isolation); nothing was written",
                        self.tenant(),
                        writer.isolation
                    )));
                }
                Ok(writer) => {
                    let owner = match fence {
                        Fence::Check => self.claim.check(self.tenant(), &writer),
                        Fence::Request => self.claim.check_if_claimed(self.tenant(), &writer),
                        // Claims, state moves and lease writes: no owner check.
                        _ => Ok(()),
                    };
                    if let Err(e) = owner {
                        let _ = tx.rollback().await;
                        return Err(e);
                    }
                    // After the owner check, so a takeover still fires this
                    // process's fence.
                    if fence.needs_open() && writer.state != crate::TenantState::Open {
                        let _ = tx.rollback().await;
                        return Err(lease::closed_error(self.tenant(), writer.state));
                    }
                    let mut tx = WriteTx {
                        tx,
                        _slot: slot,
                        writer,
                        tenant: self.tenant.clone(),
                        appended: Vec::new(),
                    };
                    // Work under a lease writes only while it holds it
                    // (`lease_write_guard`); lease writes and claims do not.
                    if fence.serves_work() {
                        if let Err(e) = self.guard_scoped_leases(&mut tx).await {
                            let _ = tx.rollback().await;
                            return Err(e);
                        }
                    }
                    return Ok(tx);
                }
                Err(e) if is_lock_timeout(&e) => {
                    let _ = tx.rollback().await;
                    attempts += 1;
                }
                Err(e) => return Err(db(e)),
            }
        }
    }

    /// Nothing to release: tenants share the pool, and closing it would end
    /// every other tenant's store. The pool's owner closes it at shutdown.
    #[expect(clippy::unused_async, reason = "same signature as Store::close")]
    pub async fn close(&self) {}
}

impl crate::Store {
    /// Open the store for one tenant on a migrated database, creating the
    /// tenant's seed rows on first use (`intent_provision_tenant`).
    ///
    /// It never migrates. It first passes the schema gate
    /// ([`check_schema`](crate::postgres::check_schema)): unless the
    /// schema has exactly this build's migrations, it fails with
    /// `Error::SchemaMismatch` having written nothing. The migrate job
    /// ([`migrate`](crate::postgres::migrate)) runs before the daemons.
    ///
    /// Every open of one tenant in this process shares its process-local
    /// gates (`tenant_registry`), including the writer slot (see the
    /// [pool contract](crate::postgres#pool-contract)): any number of opens
    /// for one tenant park at most one connection in the writer lock.
    ///
    /// Postgres exists only in orchestrator mode: `_orchestrator` is the
    /// proof, minted by the intentd binary once it resolved that mode (see
    /// [`OrchestratorOnly`](crate::OrchestratorOnly)).
    ///
    /// # Errors
    /// `Error::SchemaMismatch` when the schema does not match this build;
    /// `Error::Internal` when provisioning fails; `Error::StoreBusy` when the
    /// tenant's writer lock stays held past the writer wait budget.
    pub async fn open_postgres(
        pool: PgPool,
        tenant: TenantId,
        options: PostgresOptions,
        _orchestrator: crate::OrchestratorOnly,
    ) -> Result<Self> {
        // Every open of this tenant in this process shares one set of gates.
        let key = tenant_registry::tenant_key(&pool, &tenant);
        Self::open_postgres_keyed(pool, tenant, options, key, WriteRole::Unclaimed).await
    }

    /// [`Self::open_postgres`] for request writes ([`WriteRole::Request`]):
    /// for a process that serves a tenant's client requests without owning
    /// it. Its writes take the tenant writer lock and read the tenant state
    /// but skip the owner comparison, so they go on across an owner
    /// takeover; owner-only writes (lease rows, tenant claims and state
    /// moves) refuse it with `Error::NotOwner`. It provisions the tenant's
    /// seed rows like [`Self::open_postgres`], but runs no owner sweep.
    ///
    /// No caller serves requests through it yet: a request handle is safe
    /// for an RPC only once every in-process gate that RPC touches has a
    /// database guard (see [`WriteRole`]).
    ///
    /// # Errors
    /// As [`Self::open_postgres`], without the `NotOwner` of an unclaimed
    /// open.
    pub async fn open_postgres_request(
        pool: PgPool,
        tenant: TenantId,
        options: PostgresOptions,
        _orchestrator: crate::OrchestratorOnly,
    ) -> Result<Self> {
        let key = tenant_registry::tenant_key(&pool, &tenant);
        Self::open_postgres_keyed(pool, tenant, options, key, WriteRole::Request).await
    }

    /// Test-only: [`Self::open_postgres_request`] as if from another
    /// process named `process` (see [`Self::open_postgres_as_process`]).
    ///
    /// # Errors
    /// As [`Self::open_postgres_request`].
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn open_postgres_request_as_process(
        pool: PgPool,
        tenant: TenantId,
        options: PostgresOptions,
        process: &str,
        _orchestrator: crate::OrchestratorOnly,
    ) -> Result<Self> {
        let key = format!(
            "{}@process:{process}",
            tenant_registry::tenant_key(&pool, &tenant)
        );
        Self::open_postgres_keyed(pool, tenant, options, key, WriteRole::Request).await
    }

    /// Test-only: [`Self::open_postgres`] as if from another process named
    /// `process`: the store gets its own process-local gates (writer slot,
    /// note lanes and the rest), shared only with opens for the same
    /// `process`, so only the database orders its writes against other
    /// opens of the tenant, as between two daemons.
    ///
    /// # Errors
    /// As [`Self::open_postgres`].
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn open_postgres_as_process(
        pool: PgPool,
        tenant: TenantId,
        options: PostgresOptions,
        process: &str,
        _orchestrator: crate::OrchestratorOnly,
    ) -> Result<Self> {
        let key = format!(
            "{}@process:{process}",
            tenant_registry::tenant_key(&pool, &tenant)
        );
        Self::open_postgres_keyed(pool, tenant, options, key, WriteRole::Unclaimed).await
    }

    async fn open_postgres_keyed(
        pool: PgPool,
        tenant: TenantId,
        options: PostgresOptions,
        key: String,
        role: WriteRole,
    ) -> Result<Self> {
        let store = PgStore::for_key(pool, tenant, options, key, role);
        // The schema gate comes first: a daemon whose schema does not match
        // its build refuses before it writes anything (no seed rows, and no
        // later startup step such as a lease).
        check_schema(&store.pool).await?;
        // A closed tenant opens for reads: its writes, these two included,
        // are refused until it is open again (`tenant_state`).
        let open = |r: Result<()>| match r {
            Err(Error::TenantClosed(_)) => Ok(()),
            r => r,
        };
        open(store.provision().await)?;
        // Unleased opens only (one process per tenant by design); see
        // `clear_foreign_claims_once`. The leased open does not call it, and
        // neither does a request open: it is owner work.
        if role == WriteRole::Unclaimed {
            open(store.clear_foreign_claims_once().await)?;
        }
        open(store.allocate_queue_order_tag_once().await)?;
        Ok(Self {
            backend: crate::Backend::Postgres(Box::new(store)),
        })
    }
}

/// A store of `tenant` on `pool` for a tenant state move without an open
/// (no schema gate, no provisioning): it shares this process's gates for
/// the tenant, its claim included.
pub(crate) fn state_mover(pool: PgPool, tenant: TenantId) -> PgStore {
    let key = tenant_registry::tenant_key(&pool, &tenant);
    PgStore::for_key(
        pool,
        tenant,
        PostgresOptions::default(),
        key,
        WriteRole::Unclaimed,
    )
}

impl PgStore {
    /// A store with `role` sharing the process-local gates registered under
    /// `key`.
    fn for_key(
        pool: PgPool,
        tenant: TenantId,
        options: PostgresOptions,
        key: String,
        role: WriteRole,
    ) -> Self {
        let shared = tenant_registry::tenant_state(key);
        PgStore {
            pool,
            tenant,
            options,
            role,
            note_write_lanes: Arc::clone(&shared.note_write_lanes),
            task_event_baselines: Arc::clone(&shared.task_event_baselines),
            task_events_enabled: Arc::clone(&shared.task_events_enabled),
            browser_tab_displayed: shared.browser_tab_displayed.clone(),
            desktop_writes: shared.desktop_writes.clone(),
            writer_slot: shared.writer_slot.clone(),
            claim: shared.claim.clone(),
            queue_versions: shared.queue_versions.clone(),
            process_token: shared.process_token.clone(),
            tenant_state: shared,
        }
    }

    /// Creates the tenant's seed rows on first use. They are writes, so this
    /// runs under the writer lock and its fence like every other write (the
    /// lint sees the call as one): an unclaimed open of a tenant another
    /// process owns fails `NotOwner` here.
    async fn provision(&self) -> Result<()> {
        let mut tx = self.begin_write().await?;
        sqlx::query("SELECT intent_provision_tenant($1)")
            .bind(self.tenant())
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)
    }
}

impl PgStore {
    /// This handle with `role`, sharing every process-local gate (the
    /// claim included).
    pub(crate) fn with_role(&self, role: WriteRole) -> Self {
        Self {
            role,
            ..self.clone()
        }
    }

    /// Test-only: take an owner write ([`Self::begin_owner_write`]) and
    /// roll it back.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) async fn probe_owner_write(&self) -> Result<()> {
        let tx: WriteTx = self.begin_owner_write().await?;
        tx.rollback().await.map_err(db)
    }

    /// See [`crate::Store::local_writers_settled`].
    pub(crate) async fn local_writers_settled(&self) -> Result<()> {
        let started = Instant::now();
        let permit = tokio::time::timeout(
            self.options.writer.wait_budget,
            self.writer_slot.permit.clone().acquire_owned(),
        )
        .await
        .map_err(|_| writer_busy(self.tenant(), started.elapsed()))?
        .map_err(db)?;
        drop(permit);
        Ok(())
    }
}

impl crate::Store {
    /// The write role of this Postgres store handle ([`WriteRole`]);
    /// `None` on `SQLite`, where one daemon owns the database.
    #[must_use]
    pub fn postgres_write_role(&self) -> Option<WriteRole> {
        match &self.backend {
            crate::Backend::Postgres(store) => Some(store.role),
            crate::Backend::Sqlite(_) => None,
        }
    }

    /// Writers of this Postgres store's tenant, through any of its stores in
    /// this process, waiting for the writer slot or the tenant writer lock;
    /// 0 on `SQLite`. For tests that need a writer to be queued before they
    /// go on.
    #[doc(hidden)]
    #[must_use]
    pub fn postgres_writers_waiting(&self) -> usize {
        match &self.backend {
            crate::Backend::Postgres(store) => store.writer_slot.waiting.load(Ordering::SeqCst),
            crate::Backend::Sqlite(_) => 0,
        }
    }
}

/// A duration as a Postgres time setting, in milliseconds (at least 1:
/// 0 would turn the timeout off).
fn millis(d: Duration) -> String {
    d.as_millis().max(1).to_string()
}

pub(crate) fn db(e: impl std::fmt::Display) -> Error {
    Error::Internal(format!("postgres: {e}"))
}

/// What a not-yet-ported `Store` method does on Postgres.
#[track_caller]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "no Store method is pending today; kept for the next unported one"
    )
)]
pub(crate) fn unported_panic(method: &'static str) -> ! {
    panic!("{method} is not yet supported on the Postgres store")
}

/// Build the Postgres future `make` returns in its own never-inlined frame
/// and box it, so the `Store` future that awaits it holds a pointer. Held
/// inline, Postgres futures grew every `Store` future, and the debug poll
/// frames that await them, by up to hundreds of KiB across `intent-services`
/// (test stack overflows only in builds with this feature). `dispatch!` uses
/// it; a hand-written Postgres arm that awaits must too. Guarded by
/// `future_size_tests`.
#[inline(never)]
pub(crate) fn boxed_call<F: std::future::Future>(
    make: impl FnOnce() -> F,
) -> std::pin::Pin<Box<F>> {
    Box::pin(make())
}

/// Run a synchronous `dispatch!` call. The closure keeps an awaited call
/// that bypasses [`boxed_call`] from compiling.
#[inline]
pub(crate) fn sync_call<T>(call: impl FnOnce() -> T) -> T {
    call()
}

/// The error a SQLite-only `Store` method returns on Postgres.
pub(crate) fn sqlite_only(method: &'static str) -> Error {
    Error::Internal(format!(
        "{method} is SQLite-only and has no Postgres equivalent"
    ))
}

/// For the SQLite-only methods that do not return `Result`.
#[track_caller]
pub(crate) fn sqlite_only_panic(method: &'static str) -> ! {
    panic!("{method} is SQLite-only and has no Postgres equivalent")
}

impl PgStore {
    /// The embedded migrations against the schema's completed ledger rows;
    /// a part-way migration is not applied yet.
    pub async fn migration_status(&self) -> Result<crate::MigrationStatus> {
        let expected: Vec<i64> = MIGRATOR.iter().map(|m| m.version).collect();
        let mut tx = self.begin().await?;
        let applied: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM intent_schema_migrations WHERE complete ORDER BY version",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| Error::Internal(format!("query migrations failed: {e}")))?;
        tx.commit().await.map_err(db)?;
        Ok(crate::MigrationStatus { expected, applied })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        folded_history_row, migrate_retry_pause, next_lock_attempt, retry_backoff, schema_mismatch,
        statements, transient_connection_error, transient_database_error, with_bundled_root_cert,
        WriterLimits, FOLDED_COMPAT_CHECKSUM, MIGRATE_ATTEMPTS, MIGRATOR,
    };
    use std::time::Duration;

    /// The Neki router's own socket error, from the failing sharded runs
    /// (in the numbered migrations since folded into one file, and before the
    /// first statement): an error
    /// response, not a broken client connection.
    #[test]
    fn a_neki_router_broken_pipe_is_transient() {
        let router = "write unix @->/var/run/postgresql/.s.PGSQL.5432: write: broken pipe";
        assert!(transient_database_error(None, router));
        assert!(transient_database_error(Some("XX000"), router));
        assert!(transient_database_error(
            Some("XX000"),
            "read tcp 10.0.0.1:5432: read: Connection reset by peer"
        ));
    }

    #[test]
    fn connection_exceptions_and_shutdowns_are_transient() {
        for code in ["08000", "08003", "08006", "57P01", "57P02", "57P03"] {
            assert!(transient_database_error(Some(code), "x"), "{code}");
        }
        assert!(!transient_database_error(
            Some("08P01"),
            "invalid message format"
        ));
        let io = sqlx::Error::Io(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
        assert!(transient_connection_error(&io));
    }

    /// A statement's own failure must surface at once: a retry would only
    /// repeat it, and NK313 or a lock timeout is not a lost connection.
    #[test]
    fn statement_failures_are_not_transient() {
        for (code, message) in [
            ("42601", "syntax error at or near \"TABLE\""),
            ("42P07", "relation \"note\" already exists"),
            ("55P03", "canceling statement due to lock timeout"),
            ("57014", "canceling statement due to statement timeout"),
            (
                "NK313",
                "__neki.tx_mode = 'single' forbids a transaction from touching more than one shard",
            ),
        ] {
            assert!(!transient_database_error(Some(code), message), "{code}");
        }
        assert!(!transient_connection_error(&sqlx::Error::PoolTimedOut));
        assert!(!transient_connection_error(&sqlx::Error::RowNotFound));
    }

    #[test]
    fn migrate_retries_are_bounded_and_back_off() {
        assert_eq!(MIGRATE_ATTEMPTS, 3);
        assert_eq!(migrate_retry_pause(1), Duration::from_secs(1));
        assert_eq!(migrate_retry_pause(2), Duration::from_secs(2));
        assert_eq!(migrate_retry_pause(40), Duration::from_secs(16));
    }

    const MS: fn(u64) -> Duration = Duration::from_millis;

    #[test]
    fn the_schema_gate_passes_only_an_exact_complete_unchanged_ledger() {
        let embedded: [(i64, &[u8]); 2] = [(1, b"a"), (2, b"b")];
        let row = |v: i64, sum: &[u8], complete: bool| (v, sum.to_vec(), complete);
        assert_eq!(
            schema_mismatch(&[row(1, b"a", true), row(2, b"b", true)], &embedded),
            None
        );
        let missing = schema_mismatch(&[row(1, b"a", true)], &embedded).unwrap();
        assert_eq!((missing.applied, missing.expected), (vec![1], vec![1, 2]));
        let empty = schema_mismatch(&[], &embedded).unwrap();
        assert!(empty.applied.is_empty());
        let part_way =
            schema_mismatch(&[row(1, b"a", true), row(2, b"b", false)], &embedded).unwrap();
        assert_eq!((part_way.applied, part_way.part_way), (vec![1], vec![2]));
        let changed =
            schema_mismatch(&[row(1, b"x", true), row(2, b"b", true)], &embedded).unwrap();
        assert_eq!((changed.applied, changed.changed), (vec![1, 2], vec![1]));
        let newer = schema_mismatch(
            &[row(1, b"a", true), row(2, b"b", true), row(3, b"c", true)],
            &embedded,
        )
        .unwrap();
        assert_eq!(newer.applied, vec![1, 2, 3]);
        // An unknown part-way version is still a newer schema.
        let newer_part_way = schema_mismatch(
            &[row(1, b"a", true), row(2, b"b", true), row(3, b"c", false)],
            &embedded,
        )
        .unwrap();
        assert_eq!(newer_part_way.unknown(), vec![3]);
    }

    #[test]
    fn lock_retries_back_off_from_25_ms_doubling_to_400_ms() {
        let pauses: Vec<u128> = (1..=7).map(|n| retry_backoff(n).as_millis()).collect();
        assert_eq!(pauses, [25, 50, 100, 200, 400, 400, 400]);
    }

    #[test]
    fn lock_attempts_stop_when_the_wait_budget_is_spent() {
        let limits = WriterLimits {
            wait_budget: MS(1000),
            lock_attempt: MS(300),
            ..WriterLimits::default()
        };
        // The first attempt starts at once with the full attempt timeout.
        assert_eq!(next_lock_attempt(&limits, MS(0), 0), Some((MS(0), MS(300))));
        // A retry pauses first, then gets what the budget has left.
        assert_eq!(
            next_lock_attempt(&limits, MS(310), 1),
            Some((MS(25), MS(300)))
        );
        assert_eq!(
            next_lock_attempt(&limits, MS(900), 2),
            Some((MS(50), MS(50)))
        );
        // Never `lock_timeout = 0`, which would wait for ever.
        assert_eq!(next_lock_attempt(&limits, MS(975), 1), None);
        assert_eq!(next_lock_attempt(&limits, MS(1200), 3), None);
        let none = WriterLimits {
            wait_budget: MS(0),
            ..limits
        };
        assert_eq!(next_lock_attempt(&none, MS(0), 0), None);
    }

    #[test]
    fn writer_settings_are_whole_milliseconds_and_never_zero() {
        assert_eq!(super::millis(Duration::from_secs(2)), "2000");
        assert_eq!(super::millis(Duration::from_micros(10)), "1");
    }

    #[test]
    fn migration_files_split_into_statements_outside_function_bodies() {
        let sql = "-- header\nCREATE TABLE a (x int);\n\nCREATE FUNCTION f() RETURNS int\nLANGUAGE plpgsql AS $$\nBEGIN\n    RETURN 1;\nEND\n$$;\n-- trailing comment\n";
        let parts = statements(sql);
        assert_eq!(parts.len(), 2, "{parts:?}");
        assert!(parts[0].ends_with("CREATE TABLE a (x int);"));
        assert!(parts[1].starts_with("CREATE FUNCTION f()") && parts[1].contains("RETURN 1;"));
    }

    #[test]
    fn the_splitter_ignores_semicolons_in_comments_quotes_and_tagged_bodies() {
        let sql = "CREATE TABLE a (\n  -- one; two;\n  x int\n); -- done; really\n\
                   SELECT 'a;b''c;' AS \"x;y\";\n\
                   /* block; /* nested; */ still; */ SELECT 1;\n\
                   CREATE FUNCTION g() RETURNS text LANGUAGE plpgsql AS $body$\n\
                   BEGIN RETURN $$q;$$; END\n$body$;\n\
                   SELECT $1::int;";
        let parts = statements(sql);
        assert_eq!(parts.len(), 5, "{parts:#?}");
        assert!(parts[0].starts_with("CREATE TABLE a") && parts[0].ends_with(");"));
        assert!(parts[1].starts_with("-- done; really") && parts[1].ends_with("\"x;y\";"));
        assert!(parts[2].ends_with("SELECT 1;"));
        assert!(parts[3].contains("RETURN $$q;$$; END") && parts[3].ends_with("$body$;"));
        assert_eq!(parts[4], "SELECT $1::int;");
    }

    /// One schema file, edited in place while nobody runs Postgres: a second
    /// numbered file would bring back the upgrade path this replaced.
    #[test]
    fn the_postgres_schema_is_one_file() {
        let migrations: Vec<(i64, &str)> = MIGRATOR
            .iter()
            .map(|m| (m.version, m.description.as_ref()))
            .collect();
        assert_eq!(
            migrations,
            vec![(1, "schema")],
            "change postgres/migrations/0001_schema.sql in place instead of adding a file"
        );
    }

    /// A ledger from the numbered migrations is recognised by its first row,
    /// and today's file is not mistaken for it.
    #[test]
    fn folded_history_is_the_old_first_migration() {
        assert!(folded_history_row(1, &FOLDED_COMPAT_CHECKSUM, "compat"));
        assert!(folded_history_row(1, &FOLDED_COMPAT_CHECKSUM, "renamed"));
        assert!(folded_history_row(1, b"\x00", "compat"));
        assert!(!folded_history_row(2, &FOLDED_COMPAT_CHECKSUM, "compat"));
        let current = MIGRATOR.iter().next().expect("one migration");
        assert!(!folded_history_row(
            current.version,
            current.checksum.as_ref(),
            current.description.as_ref()
        ));
    }

    #[test]
    fn every_migration_statement_ends_with_its_semicolon() {
        for m in MIGRATOR.iter() {
            for s in statements(m.sql.as_str()) {
                assert!(s.ends_with(';'), "migration {}: {s}", m.version);
            }
        }
    }

    /// Whether `statement` is a no-op when run again right after it applied.
    fn rerunnable(statement: &str) -> bool {
        const PREFIXES: &[&str] = &[
            "CREATE TABLE IF NOT EXISTS ",
            "CREATE INDEX IF NOT EXISTS ",
            "CREATE UNIQUE INDEX IF NOT EXISTS ",
            "CREATE OR REPLACE FUNCTION ",
            "CREATE OR REPLACE TRIGGER ",
            "CREATE EXTENSION IF NOT EXISTS ",
            "REVOKE ALL ON FUNCTION ",
        ];
        let code: String = statement
            .lines()
            .filter(|l| !l.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join(" ")
            .to_uppercase();
        let code = code.split_whitespace().collect::<Vec<_>>().join(" ");
        if PREFIXES.iter().any(|p| code.starts_with(p)) {
            return true;
        }
        if code.starts_with("DROP ") {
            return code.split(' ').nth(2) == Some("IF") || code.contains(" IF EXISTS ");
        }
        let Some(rest) = code.strip_prefix("ALTER TABLE ") else {
            return false;
        };
        let Some((_, action)) = rest.split_once(' ') else {
            return false;
        };
        if action.starts_with("ADD COLUMN IF NOT EXISTS ")
            || action.starts_with("DROP COLUMN IF EXISTS ")
        {
            return true;
        }
        // Re-adding a constraint: drop the same name first, in one statement.
        action
            .strip_prefix("DROP CONSTRAINT IF EXISTS ")
            .and_then(|a| a.split_once(", ADD CONSTRAINT "))
            .is_some_and(|(dropped, added)| added.starts_with(&format!("{dropped} ")))
    }

    /// `migrate` records progress after each statement commits, so a crash
    /// in between replays that one statement: it must be safe to run twice.
    #[test]
    fn every_migration_statement_is_safe_to_run_twice() {
        let bad: Vec<String> = MIGRATOR
            .iter()
            .flat_map(|m| {
                statements(m.sql.as_str())
                    .into_iter()
                    .filter(|s| !rerunnable(s))
                    .map(move |s| {
                        format!(
                            "migration {}: {}",
                            m.version,
                            s.lines().next().unwrap_or("")
                        )
                    })
            })
            .collect();
        assert!(
            bad.is_empty(),
            "use IF [NOT] EXISTS, CREATE OR REPLACE, or DROP CONSTRAINT IF EXISTS c, ADD CONSTRAINT c:\n{}",
            bad.join("\n")
        );
    }

    #[test]
    fn the_rerunnable_rule_rejects_one_shot_statements() {
        for one_shot in [
            "CREATE TABLE t (x int);",
            "CREATE INDEX i ON t (x);",
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;",
            "CREATE TRIGGER g AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();",
            "ALTER TABLE t ADD CONSTRAINT c FOREIGN KEY (x) REFERENCES u (x);",
            "ALTER TABLE t DROP CONSTRAINT IF EXISTS c, ADD CONSTRAINT d FOREIGN KEY (x) REFERENCES u (x);",
            "ALTER TABLE t ADD COLUMN y int;",
            "DROP INDEX i;",
            "TRUNCATE t;",
        ] {
            assert!(!rerunnable(one_shot), "{one_shot}");
        }
        for safe in [
            "-- why\nCREATE TABLE IF NOT EXISTS t (x int);",
            "ALTER TABLE t DROP CONSTRAINT IF EXISTS c, ADD CONSTRAINT c FOREIGN KEY (x) REFERENCES u (x);",
            "DROP INDEX IF EXISTS i;",
        ] {
            assert!(rerunnable(safe), "{safe}");
        }
    }

    #[test]
    fn system_root_cert_is_dropped_and_verify_full_enforced() {
        let ok = |url: &str| with_bundled_root_cert(url).expect(url);
        assert_eq!(
            ok("postgresql://u:p@h:5432/db?sslmode=verify-full&sslrootcert=system"),
            "postgresql://u:p@h:5432/db?sslmode=verify-full"
        );
        assert_eq!(
            ok("postgresql://h/db?sslrootcert=system"),
            "postgresql://h/db?sslmode=verify-full"
        );
        assert_eq!(
            ok("postgresql://h/db?sslrootcert=/etc/ca.pem&sslmode=require"),
            "postgresql://h/db?sslrootcert=/etc/ca.pem&sslmode=require"
        );
        assert_eq!(ok("postgresql://h/db"), "postgresql://h/db");
        for weak in ["require", "prefer", "disable", "verify-ca"] {
            let url = format!("postgresql://h/db?sslrootcert=system&sslmode={weak}");
            assert!(with_bundled_root_cert(&url).is_err(), "{weak} accepted");
        }
    }
}
