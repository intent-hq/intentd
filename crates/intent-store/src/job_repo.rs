//! Jobs: background work kept as rows of the `job` table, one per
//! (`kind`, `key`), so any process of a tenant can run it and its schedule
//! survives restarts and failover.
//!
//! A runner takes a due job in four steps:
//! 1. [`Store::due_jobs`] lists the scheduled rows of the runner's kinds
//!    whose due time passed.
//! 2. [`Store::acquire_job_lease`] takes the job's lease, an ordinary lease
//!    of scope `job.<kind>` and key `key`, unless the tenant already holds
//!    `tenant_cap` live job leases. The count runs in the acquire's own
//!    transaction, under the tenant writer lock on Postgres and under the
//!    lease map's lock on `SQLite`, so the cap holds across processes.
//! 3. [`Store::start_job`] re-checks under the lease that the row is still
//!    due (another runner may have just finished it), counts the attempt
//!    and moves the due time to the retry time: a run that never finishes
//!    (a crash, a lost lease) is due again then, as its next attempt.
//! 4. [`Store::finish_job`] records the result and the next due time, never
//!    later than a wake, a pull or a resource's ensure asked for since the
//!    start (`wake_due_at`, see `keyed_job_repo`), so none is lost to a run
//!    in flight.
//!
//! Keyed kinds (one row per resource, written in the resource's own write)
//! are in `keyed_job_repo`.
//!
//! The job row has no lease columns: the `lease` row is the lease
//! (`lease_repo`). Every job write guards it (`guard_lease`), so a runner
//! whose lease lapsed writes nothing (`Error::LeaseLost`). `start_job`
//! records the run's lease (`last_token`, `last_lease_id`), and
//! `finish_job` records one result for that run only: it matches both
//! (`SQLite` tokens start over in each process, lease ids never repeat) and
//! a run not yet finished. Delivery is at least once:
//! a run repeats after a crash or a lost lease, so the work must be safe to
//! repeat.
//!
//! Job writes are owner work: on Postgres they take the owner fence and
//! refuse a request handle (`Error::NotOwner`). Reads work on every handle.
//!
//! Due times come from one clock per backend: the database clock
//! (`clock_timestamp()`) on Postgres, this process's wall clock on `SQLite`
//! (one process per database file), stored there as Unix milliseconds.
//!
//! Policy stays with the runner: the store takes the retry delay and the
//! next due time as arguments ([`job_retry_delay`] is the default backoff,
//! without jitter).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use intent_core::{Error, Result};
use sqlx::Row;

use crate::lease_repo::{ttl_millis, Lease};
use crate::Store;

/// The scope prefix of a job lease: the lease of job (`kind`, `key`) is
/// (`job.<kind>`, `key`). [`Store::acquire_lease`] refuses these scopes,
/// so every job lease counts against the tenant cap.
pub const JOB_LEASE_SCOPE_PREFIX: &str = "job.";

/// The longest `last_error` a job row keeps, in bytes.
pub const JOB_ERROR_MAX_BYTES: usize = 2048;

/// The longest delay the store takes (first delay, period, retry and next
/// delay), so a due time never leaves either backend's range.
pub const JOB_DELAY_MAX: Duration = Duration::from_secs(10 * 365 * 24 * 3600);

/// The default first retry delay of [`job_retry_delay`].
pub const DEFAULT_RETRY_BASE: Duration = Duration::from_secs(30);

/// A job to keep scheduled ([`Store::ensure_job`]).
///
/// A (`kind`, `key`) keeps its shape for good: once seeded as one-shot
/// (`period: None`) or periodic, seeding it with the other shape fails
/// with `InvalidParams`, and nothing deletes a periodic row. A job whose
/// shape changes between releases takes a new kind (or key), and a runner
/// logs a failed seed instead of stopping on it.
#[derive(Debug, Clone, Copy)]
pub struct JobSeed<'a> {
    /// What the work is, for example `store.event-retention`.
    pub kind: &'a str,
    /// Which unit of `kind`; `""` for one-per-tenant work.
    pub key: &'a str,
    /// The default time from one run's success to the next; `None` for a
    /// one-shot job, whose row goes on success.
    pub period: Option<Duration>,
    /// The time from creating the row to its first run.
    pub first_delay: Duration,
    /// Input for the run (JSON), kept from the first seed.
    pub payload: Option<&'a str>,
}

/// A scheduled job whose due time passed ([`Store::due_jobs`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueJob {
    pub kind: String,
    pub key: String,
    /// Runs started since the last success (unfinished or failed).
    pub attempt: u32,
}

/// A run [`Store::start_job`] started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRun {
    pub kind: String,
    pub key: String,
    /// This run's attempt: 1 after a success, higher after failed or
    /// unfinished runs.
    pub attempt: u32,
    pub period: Option<Duration>,
    pub payload: Option<String>,
}

/// What a run recorded ([`Store::finish_job`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobResult {
    /// Success: the attempt count and the error reset. A periodic job is
    /// due again after `next` (its period when `None`); a one-shot job's
    /// row is deleted. Either is due no later than a wake, pull or ensure
    /// since the start asked (a one-shot row then stays, due then).
    Done { next: Option<Duration> },
    /// Failure: the attempt count stays, `error` is kept (truncated to
    /// [`JOB_ERROR_MAX_BYTES`]), and the job is due again after
    /// `retry_after`.
    Failed {
        error: String,
        retry_after: Duration,
    },
    /// A one-shot job that gave up: it stays as `dead`, never due, for
    /// diagnostics, a wake during the run notwithstanding. A periodic job
    /// never goes dead (`InvalidParams`).
    Dead { error: String },
    /// The job's resource is gone: the row is deleted, periodic or not. A
    /// row a wake, pull or ensure wrote since the start (the resource may
    /// be back under the same key) stays instead, due as asked, and its next
    /// run re-reads the resource. For keyed jobs (the runner refuses it for
    /// a job it seeds).
    Remove,
}

/// Whether a job row is scheduled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    Scheduled,
    Dead,
}

impl JobState {
    pub(crate) fn parse_db(s: &str) -> Result<Self> {
        match s {
            "scheduled" => Ok(Self::Scheduled),
            "dead" => Ok(Self::Dead),
            other => Err(Error::Internal(format!("unknown job state {other:?}"))),
        }
    }
}

/// One job row, for diagnostics and tests ([`Store::job_status`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobStatus {
    pub state: JobState,
    pub period: Option<Duration>,
    /// Time until the job is due; zero once due.
    pub due_in: Duration,
    pub attempt: u32,
    pub last_error: Option<String>,
    /// The lease token of the run that last started the job.
    pub last_token: Option<u64>,
    /// Whether a run ever started.
    pub started: bool,
    /// Whether the last started run recorded a result.
    pub finished: bool,
    /// Time since the last started run recorded its result; `None` while a
    /// run is in flight or before the first run finished.
    pub since_finished: Option<Duration>,
}

/// The default retry delay before attempt `attempt + 1`: 30 s, doubling
/// with each attempt, at most `cap` (a runner passes the job's period, or
/// an hour for a one-shot job). Runners add jitter.
#[must_use]
pub fn job_retry_delay(attempt: u32, cap: Duration) -> Duration {
    job_retry_delay_from(DEFAULT_RETRY_BASE, attempt, cap)
}

/// The retry delay before attempt `attempt + 1`, starting from `base` and
/// doubling with each attempt, at most `cap`. Runners add jitter.
#[must_use]
pub fn job_retry_delay_from(base: Duration, attempt: u32, cap: Duration) -> Duration {
    let doublings = attempt.saturating_sub(1).min(20);
    base.saturating_mul(1 << doublings).min(cap)
}

/// The job (`kind`, `key`) a job lease names.
pub(crate) fn leased_job(lease: &Lease) -> Result<(&str, &str)> {
    lease
        .scope()
        .strip_prefix(JOB_LEASE_SCOPE_PREFIX)
        .filter(|kind| !kind.is_empty())
        .map(|kind| (kind, lease.key()))
        .ok_or_else(|| {
            Error::InvalidParams(format!(
                "lease {}/{} is not a job lease",
                lease.scope(),
                lease.key()
            ))
        })
}

/// A duration in whole milliseconds, saturating.
pub(crate) fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

/// Milliseconds as a duration; negative as zero.
pub(crate) fn from_millis(ms: i64) -> Duration {
    Duration::from_millis(u64::try_from(ms).unwrap_or(0))
}

pub(crate) fn attempt_of(n: i64) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

pub(crate) fn token_of(t: Option<i64>) -> Option<u64> {
    t.map(|t| u64::try_from(t).unwrap_or_default())
}

/// `error` cut to at most [`JOB_ERROR_MAX_BYTES`] on a char boundary.
pub(crate) fn truncate_error(error: &str) -> &str {
    if error.len() <= JOB_ERROR_MAX_BYTES {
        return error;
    }
    let mut end = JOB_ERROR_MAX_BYTES;
    while !error.is_char_boundary(end) {
        end -= 1;
    }
    &error[..end]
}

/// A finish that matched no unfinished run started under its lease.
pub(crate) fn not_started(lease: &Lease) -> Error {
    Error::InvalidParams(format!(
        "job {}/{} has no unfinished run started under lease token {} (it finished, \
         went dead, or was started by another lease), or is periodic and cannot go dead",
        lease.scope(),
        lease.key(),
        lease.token()
    ))
}

/// A finish whose row is gone: a keyed job's resource deleted it during
/// the run.
pub(crate) fn row_gone(lease: &Lease) -> Error {
    Error::NotFound(format!(
        "job {}/{} has no row (its resource deleted it during the run)",
        lease.scope(),
        lease.key()
    ))
}

/// `delay` (`what`), refused past [`JOB_DELAY_MAX`].
fn bounded(delay: Duration, what: &str) -> Result<()> {
    if delay > JOB_DELAY_MAX {
        return Err(Error::InvalidParams(format!(
            "a job {what} of {delay:?} is over the {JOB_DELAY_MAX:?} limit"
        )));
    }
    Ok(())
}

fn validate_result(result: &JobResult) -> Result<()> {
    match result {
        JobResult::Done { next: Some(next) } => bounded(*next, "next delay"),
        JobResult::Failed { retry_after, .. } => bounded(*retry_after, "retry delay"),
        JobResult::Done { next: None } | JobResult::Dead { .. } | JobResult::Remove => Ok(()),
    }
}

/// The error for a seed whose existing row has the other shape (one-shot
/// against periodic).
pub(crate) fn shape_changed(seed: &JobSeed<'_>) -> Error {
    Error::InvalidParams(format!(
        "job {}/{} exists as {}; a job keeps its one-shot or periodic shape",
        seed.kind,
        seed.key,
        if seed.period.is_some() {
            "a one-shot job"
        } else {
            "a periodic job"
        }
    ))
}

fn validate_seed(seed: &JobSeed<'_>) -> Result<()> {
    bounded(seed.first_delay, "first delay")?;
    if seed.kind.is_empty() {
        return Err(Error::InvalidParams("a job needs a non-empty kind".into()));
    }
    if seed.period == Some(Duration::ZERO) {
        return Err(Error::InvalidParams(
            "a periodic job needs a period of at least 1 ms".into(),
        ));
    }
    if let Some(period) = seed.period {
        ttl_millis(period)?;
        bounded(period, "period")?;
    }
    Ok(())
}

impl Store {
    /// Keeps the job `seed`: creates its row, due after `first_delay`, or
    /// else updates only its period, so the due time, the attempt count and
    /// the state of an existing row survive a restart (a dead one-shot job
    /// stays dead).
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty kind, a zero period, a delay over
    /// [`JOB_DELAY_MAX`], or an existing row of the other shape (one-shot
    /// against periodic);
    /// `Error::NotOwner` on a request handle or once this process lost the
    /// tenant; `Error::TenantClosed`; `Error::Internal` if the write fails.
    pub async fn ensure_job(&self, seed: &JobSeed<'_>) -> Result<()> {
        validate_seed(seed)?;
        dispatch!(self, backend => backend.ensure_job(seed).await)
    }

    /// Schedules the dead one-shot job of `seed`'s (`kind`, `key`) again:
    /// its state goes back to scheduled, its attempt count to 0, and it is
    /// due after `seed.first_delay`; its last error stays until the next
    /// run records one. Any other row (scheduled, periodic) and a missing
    /// row are left alone. Returns whether a dead row was revived. A runner
    /// calls it before [`Store::ensure_job`] for a job that should get
    /// fresh attempts on every start (`JobSpec::revive_dead`).
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty kind or a delay over
    /// [`JOB_DELAY_MAX`]; `Error::NotOwner` on a request handle or once
    /// this process lost the tenant; `Error::TenantClosed`;
    /// `Error::Internal` if the write fails.
    pub async fn revive_dead_job(&self, seed: &JobSeed<'_>) -> Result<bool> {
        validate_seed(seed)?;
        dispatch!(self, backend => backend.revive_dead_job(seed).await)
    }

    /// Up to `limit` scheduled jobs of `kinds` whose due time passed, the
    /// oldest due first. A read. A runner passes the kinds it has handlers
    /// for, so due rows nobody here runs (a retired kind, a newer release's
    /// kind) never fill the list ahead of its own jobs.
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the read fails.
    pub async fn due_jobs(&self, kinds: &[&str], limit: u32) -> Result<Vec<DueJob>> {
        if kinds.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        dispatch!(self, backend => backend.due_jobs(kinds, limit).await)
    }

    /// The time until the earliest scheduled job of `kinds` is due (zero
    /// when one is due), by the store's clock; `None` without one. A read.
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the read fails.
    pub async fn next_job_due_in(&self, kinds: &[&str]) -> Result<Option<Duration>> {
        if kinds.is_empty() {
            return Ok(None);
        }
        dispatch!(self, backend => backend.next_job_due_in(kinds).await)
    }

    /// The time until the tenant's earliest job lease (any kind, any
    /// process) lapses, by the clock the leases expire by: the database
    /// clock on Postgres, this process's clock on `SQLite`. A lease that
    /// lapsed at or after `lapsed_since` (this process's clock) and was not
    /// released counts as zero (it lapsed just now); `None` without either.
    /// A read.
    ///
    /// A runner that could not take a due job (another runner holds its
    /// lease, or the tenant cap is full) sleeps until then rather than its
    /// longest poll: any job lease that lapses may free that job or a place
    /// under the cap, so a dead runner's job is taken soon after its lease
    /// lapses. A live holder renews before then, so the runner finds it
    /// held and sleeps again. The runner passes the start of its pass, so
    /// a blocking lease that lapsed during the pass wakes it at once,
    /// whatever other leases are live. On Postgres the time since
    /// `lapsed_since` is measured once the read holds its connection and
    /// taken back from the database clock, so waiting for the connection
    /// does not move the cutoff.
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the read fails.
    pub async fn next_job_lease_expiry_in(
        &self,
        lapsed_since: tokio::time::Instant,
    ) -> Result<Option<Duration>> {
        dispatch!(self, backend => backend.next_job_lease_expiry_in(lapsed_since).await)
    }

    /// Acquires the lease of job (`kind`, `key`) for `ttl`, as
    /// [`Store::acquire_lease`] of scope `job.<kind>`. `None` while another
    /// lease holds the key, or while the tenant holds `tenant_cap` live job
    /// leases (any kind, any process).
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty kind, a zero cap or a TTL under
    /// 1 ms; as [`Store::acquire_lease`] otherwise.
    pub async fn acquire_job_lease(
        &self,
        kind: &str,
        key: &str,
        ttl: Duration,
        tenant_cap: u32,
    ) -> Result<Option<Lease>> {
        if kind.is_empty() {
            return Err(Error::InvalidParams("a job needs a non-empty kind".into()));
        }
        if tenant_cap == 0 {
            return Err(Error::InvalidParams(
                "the tenant job cap must be at least 1".into(),
            ));
        }
        ttl_millis(ttl)?;
        let scope = format!("{JOB_LEASE_SCOPE_PREFIX}{kind}");
        let lease = Lease::new(&scope, key, ttl, tokio::time::Instant::now());
        let token =
            dispatch!(self, backend => backend.job_lease_acquire(&lease, tenant_cap).await)?;
        Ok(token.map(|token| lease.acquired(token)))
    }

    /// Starts a run of the job `lease` names, guarded by the lease: `None`
    /// when the job is no longer due (or has no row). Otherwise counts the
    /// attempt, records the lease token, and makes the job due again after
    /// `retry_after`, the retry time should this run never finish.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for a lease that is not a job lease;
    /// `Error::LeaseLost` when the lease is no longer held (nothing was
    /// written); as [`Store::ensure_job`] otherwise.
    pub async fn start_job(&self, lease: &Lease, retry_after: Duration) -> Result<Option<JobRun>> {
        leased_job(lease)?;
        bounded(retry_after, "retry delay")?;
        dispatch!(self, backend => backend.start_job(lease, retry_after).await)
    }

    /// Records the result of the run `lease` started; see [`JobResult`].
    ///
    /// # Errors
    ///
    /// `Error::LeaseLost` when the lease is no longer held (nothing was
    /// written); `Error::InvalidParams` when this lease started no run of
    /// the job, or for `Dead` on a periodic job; as [`Store::ensure_job`]
    /// otherwise.
    pub async fn finish_job(&self, lease: &Lease, result: JobResult) -> Result<()> {
        leased_job(lease)?;
        validate_result(&result)?;
        dispatch!(self, backend => backend.finish_job(lease, &result).await)
    }

    /// The row of job (`kind`, `key`), if any. A read, for diagnostics and
    /// tests.
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the read fails.
    pub async fn job_status(&self, kind: &str, key: &str) -> Result<Option<JobStatus>> {
        dispatch!(self, backend => backend.job_status(kind, key).await)
    }

    /// The stored payload of job (`kind`, `key`), or `None` when the row does
    /// not exist or carries no payload.
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the read fails.
    pub async fn job_payload(&self, kind: &str, key: &str) -> Result<Option<String>> {
        dispatch!(self, backend => backend.job_payload(kind, key).await)
    }
}

/// This process's wall clock in Unix milliseconds (`SQLite` due times).
pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, millis)
}

/// `kinds` as a JSON array, for `SQLite`'s `json_each`.
pub(crate) fn kinds_json(kinds: &[&str]) -> String {
    serde_json::to_string(kinds).unwrap_or_else(|_| "[]".to_owned())
}

fn internal(what: &str) -> impl Fn(sqlx::Error) -> Error + '_ {
    move |e| Error::Internal(format!("{what} failed: {e}"))
}

impl crate::SqliteStore {
    pub async fn ensure_job(&self, seed: &JobSeed<'_>) -> Result<()> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let now = now_ms();
            let written = sqlx::query(
                "INSERT INTO job (kind, job_key, period_ms, due_at, payload, created_at) \
                 VALUES (?, ?, ?, ?, ?, ?) \
                 ON CONFLICT (kind, job_key) DO UPDATE SET period_ms = excluded.period_ms \
                 WHERE (job.period_ms IS NULL) = (excluded.period_ms IS NULL)",
            )
            .bind(seed.kind)
            .bind(seed.key)
            .bind(seed.period.map(millis))
            .bind(now.saturating_add(millis(seed.first_delay)))
            .bind(seed.payload)
            .bind(now)
            .execute(&pool)
            .await
            .map_err(internal("ensure job"))?
            .rows_affected();
            if written == 0 {
                return Err(shape_changed(seed));
            }
            Ok(())
        })
        .await
    }

    pub async fn revive_dead_job(&self, seed: &JobSeed<'_>) -> Result<bool> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let revived = sqlx::query(
                "UPDATE job SET state = 'scheduled', attempt = 0, due_at = ? \
                 WHERE kind = ? AND job_key = ? AND state = 'dead' AND period_ms IS NULL",
            )
            .bind(now_ms().saturating_add(millis(seed.first_delay)))
            .bind(seed.kind)
            .bind(seed.key)
            .execute(&pool)
            .await
            .map_err(internal("revive job"))?
            .rows_affected();
            Ok(revived > 0)
        })
        .await
    }

    pub async fn due_jobs(&self, kinds: &[&str], limit: u32) -> Result<Vec<DueJob>> {
        let rows = sqlx::query(
            "SELECT kind, job_key, attempt FROM job \
             WHERE state = 'scheduled' AND due_at <= ? \
             AND kind IN (SELECT value FROM json_each(?)) \
             ORDER BY due_at, kind, job_key LIMIT ?",
        )
        .bind(now_ms())
        .bind(kinds_json(kinds))
        .bind(i64::from(limit))
        .fetch_all(self.read_pool())
        .await
        .map_err(internal("list due jobs"))?;
        Ok(rows
            .into_iter()
            .map(|r| DueJob {
                kind: r.get("kind"),
                key: r.get("job_key"),
                attempt: attempt_of(r.get("attempt")),
            })
            .collect())
    }

    pub async fn next_job_due_in(&self, kinds: &[&str]) -> Result<Option<Duration>> {
        let due: Option<i64> = sqlx::query_scalar(
            "SELECT MIN(due_at) FROM job WHERE state = 'scheduled' \
             AND kind IN (SELECT value FROM json_each(?))",
        )
        .bind(kinds_json(kinds))
        .fetch_one(self.read_pool())
        .await
        .map_err(internal("read next job due time"))?;
        Ok(due.map(|due| from_millis(due.saturating_sub(now_ms()))))
    }

    #[expect(clippy::unused_async, reason = "mirrors the Postgres read")]
    pub async fn next_job_lease_expiry_in(
        &self,
        lapsed_since: tokio::time::Instant,
    ) -> Result<Option<Duration>> {
        Ok(self.leases.next_job_expiry_in(lapsed_since))
    }

    #[expect(clippy::unused_async, reason = "mirrors the Postgres lease")]
    pub async fn job_lease_acquire(&self, lease: &Lease, tenant_cap: u32) -> Result<Option<u64>> {
        Ok(self
            .leases
            .acquire_capped(lease, JOB_LEASE_SCOPE_PREFIX, tenant_cap))
    }

    pub async fn start_job(&self, lease: &Lease, retry_after: Duration) -> Result<Option<JobRun>> {
        let (kind, key) = leased_job(lease)?;
        let pool = self.write_pool().clone();
        let token = i64::try_from(lease.token()).unwrap_or(i64::MAX);
        crate::with_write_txn_retry(|| async {
            let mut tx = pool.begin().await.map_err(internal("start job begin"))?;
            self.guard_lease(lease)?;
            let now = now_ms();
            let row = sqlx::query(
                "UPDATE job SET attempt = attempt + 1, last_started_at = ?, last_token = ?, \
                 last_lease_id = ?, last_finished_at = NULL, wake_due_at = NULL, due_at = ? \
                 WHERE kind = ? AND job_key = ? AND state = 'scheduled' AND due_at <= ? \
                 RETURNING period_ms, attempt, payload",
            )
            .bind(now)
            .bind(token)
            .bind(lease.lease_id())
            .bind(now.saturating_add(millis(retry_after)))
            .bind(kind)
            .bind(key)
            .bind(now)
            .fetch_optional(&mut *tx)
            .await
            .map_err(internal("start job"))?;
            tx.commit().await.map_err(internal("start job commit"))?;
            Ok(row.map(|r| JobRun {
                kind: kind.to_owned(),
                key: key.to_owned(),
                attempt: attempt_of(r.get("attempt")),
                period: r.get::<Option<i64>, _>("period_ms").map(from_millis),
                payload: r.get("payload"),
            }))
        })
        .await
    }

    pub async fn finish_job(&self, lease: &Lease, result: &JobResult) -> Result<()> {
        let (kind, key) = leased_job(lease)?;
        let pool = self.write_pool().clone();
        let token = i64::try_from(lease.token()).unwrap_or(i64::MAX);
        crate::with_write_txn_retry(|| async {
            let mut tx = pool.begin().await.map_err(internal("finish job begin"))?;
            self.guard_lease(lease)?;
            let now = now_ms();
            let matched = match result {
                JobResult::Done { next } => {
                    let next_ms = next.map(millis);
                    let periodic = sqlx::query(
                        "UPDATE job SET due_at = CASE WHEN COALESCE(?, period_ms) IS NULL THEN wake_due_at \
                         ELSE MIN(? + COALESCE(?, period_ms), \
                         COALESCE(wake_due_at, ? + COALESCE(?, period_ms))) END, attempt = 0, \
                         last_error = NULL, last_finished_at = ? \
                         WHERE kind = ? AND job_key = ? AND last_token = ? AND last_lease_id = ? \
                         AND last_finished_at IS NULL AND state = 'scheduled' \
                         AND (period_ms IS NOT NULL OR ? IS NOT NULL OR wake_due_at IS NOT NULL)",
                    )
                    .bind(next_ms)
                    .bind(now)
                    .bind(next_ms)
                    .bind(now)
                    .bind(next_ms)
                    .bind(now)
                    .bind(kind)
                    .bind(key)
                    .bind(token)
                    .bind(lease.lease_id())
                    .bind(next_ms)
                    .execute(&mut *tx)
                    .await
                    .map_err(internal("finish job"))?
                    .rows_affected();
                    if periodic > 0 {
                        periodic
                    } else {
                        sqlx::query(
                            "DELETE FROM job WHERE kind = ? AND job_key = ? AND \
                             last_token = ? AND last_lease_id = ? \
                         AND last_finished_at IS NULL AND state = 'scheduled' AND period_ms IS NULL \
                         AND wake_due_at IS NULL",
                        )
                        .bind(kind)
                        .bind(key)
                        .bind(token)
                        .bind(lease.lease_id())
                        .execute(&mut *tx)
                        .await
                        .map_err(internal("finish one-shot job"))?
                        .rows_affected()
                    }
                }
                JobResult::Failed { error, retry_after } => sqlx::query(
                    "UPDATE job SET due_at = MIN(?, COALESCE(wake_due_at, ?)), \
                     last_error = ?, last_finished_at = ? \
                     WHERE kind = ? AND job_key = ? AND last_token = ? AND last_lease_id = ? \
                         AND last_finished_at IS NULL AND state = 'scheduled'",
                )
                .bind(now.saturating_add(millis(*retry_after)))
                .bind(now.saturating_add(millis(*retry_after)))
                .bind(truncate_error(error))
                .bind(now)
                .bind(kind)
                .bind(key)
                .bind(token)
                .bind(lease.lease_id())
                .execute(&mut *tx)
                .await
                .map_err(internal("record job failure"))?
                .rows_affected(),
                JobResult::Dead { error } => sqlx::query(
                    "UPDATE job SET state = 'dead', last_error = ?, last_finished_at = ? \
                     WHERE kind = ? AND job_key = ? AND last_token = ? AND last_lease_id = ? \
                         AND last_finished_at IS NULL AND state = 'scheduled' AND period_ms IS NULL",
                )
                .bind(truncate_error(error))
                .bind(now)
                .bind(kind)
                .bind(key)
                .bind(token)
                .bind(lease.lease_id())
                .execute(&mut *tx)
                .await
                .map_err(internal("record dead job"))?
                .rows_affected(),
                JobResult::Remove => {
                    let removed = sqlx::query(
                        "DELETE FROM job WHERE kind = ? AND job_key = ? AND last_token = ? \
                         AND last_lease_id = ? AND last_finished_at IS NULL \
                         AND state = 'scheduled' AND wake_due_at IS NULL",
                    )
                    .bind(kind)
                    .bind(key)
                    .bind(token)
                    .bind(lease.lease_id())
                    .execute(&mut *tx)
                    .await
                    .map_err(internal("remove job"))?
                    .rows_affected();
                    if removed > 0 {
                        removed
                    } else {
                        sqlx::query(
                            "UPDATE job SET due_at = wake_due_at, attempt = 0, last_error = NULL, \
                             last_finished_at = ? \
                             WHERE kind = ? AND job_key = ? AND last_token = ? \
                             AND last_lease_id = ? AND last_finished_at IS NULL \
                             AND state = 'scheduled' AND wake_due_at IS NOT NULL",
                        )
                        .bind(now)
                        .bind(kind)
                        .bind(key)
                        .bind(token)
                        .bind(lease.lease_id())
                        .execute(&mut *tx)
                        .await
                        .map_err(internal("keep a rewritten job"))?
                        .rows_affected()
                    }
                }
            };
            if matched == 0 {
                let rows: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM job WHERE kind = ? AND job_key = ?")
                        .bind(kind)
                        .bind(key)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(internal("read job row"))?;
                if rows == 0 {
                    return Err(row_gone(lease));
                }
                return Err(not_started(lease));
            }
            tx.commit().await.map_err(internal("finish job commit"))
        })
        .await
    }

    pub async fn job_payload(&self, kind: &str, key: &str) -> Result<Option<String>> {
        let payload: Option<Option<String>> =
            sqlx::query_scalar("SELECT payload FROM job WHERE kind = ? AND job_key = ?")
                .bind(kind)
                .bind(key)
                .fetch_optional(self.read_pool())
                .await
                .map_err(internal("read job payload"))?;
        Ok(payload.flatten())
    }

    pub async fn job_status(&self, kind: &str, key: &str) -> Result<Option<JobStatus>> {
        let row = sqlx::query(
            "SELECT state, period_ms, due_at, attempt, last_error, last_token, \
             last_started_at IS NOT NULL AS started, \
             (last_started_at IS NOT NULL AND last_finished_at IS NOT NULL) AS finished, \
             last_finished_at \
             FROM job WHERE kind = ? AND job_key = ?",
        )
        .bind(kind)
        .bind(key)
        .fetch_optional(self.read_pool())
        .await
        .map_err(internal("read job"))?;
        let now = now_ms();
        row.map(|r| {
            Ok(JobStatus {
                state: JobState::parse_db(r.get("state"))?,
                period: r.get::<Option<i64>, _>("period_ms").map(from_millis),
                due_in: from_millis(r.get::<i64, _>("due_at").saturating_sub(now)),
                attempt: attempt_of(r.get("attempt")),
                last_error: r.get("last_error"),
                last_token: token_of(r.get("last_token")),
                started: r.get("started"),
                finished: r.get::<Option<bool>, _>("finished").unwrap_or(false),
                since_finished: r
                    .get::<Option<i64>, _>("last_finished_at")
                    .map(|at| from_millis(now.saturating_sub(at))),
            })
        })
        .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `SQLite` lease tokens live in the process and start over at 1 after
    /// a restart, while `last_token` is stored: a new process's lease with
    /// the same token must not finish the dead process's run.
    #[tokio::test]
    async fn a_restarted_process_does_not_finish_the_dead_process_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.db");
        let hour = Duration::from_secs(3600);
        let seed = JobSeed {
            kind: "test.once",
            key: "",
            period: None,
            first_delay: Duration::ZERO,
            payload: None,
        };
        {
            let store = Store::open(&path).await.unwrap();
            store.ensure_job(&seed).await.unwrap();
            let lease = store
                .acquire_job_lease("test.once", "", hour, 2)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(lease.token(), 1);
            store.start_job(&lease, hour).await.unwrap().unwrap();
            // The process dies here: no finish, no release.
        }
        let store = Store::open(&path).await.unwrap();
        let lease = store
            .acquire_job_lease("test.once", "", hour, 2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.token(), 1, "in-process tokens start over");
        assert!(
            store.start_job(&lease, hour).await.unwrap().is_none(),
            "not due before the retry time"
        );
        assert!(matches!(
            store
                .finish_job(&lease, JobResult::Done { next: None })
                .await,
            Err(Error::InvalidParams(_))
        ));
        let status = store.job_status("test.once", "").await.unwrap();
        assert_eq!(
            status.map(|s| (s.attempt, s.finished)),
            Some((1, false)),
            "the dead process's run stays unfinished and the row stays"
        );
    }
}
