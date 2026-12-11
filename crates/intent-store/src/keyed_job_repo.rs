//! Keyed jobs: a job kind with one `job` row per resource (a workspace, a
//! monitored PR, a hook), and the parts of the job table that serve many
//! rows per kind. `job_repo` states the rules every job row follows.
//!
//! - **Rows follow their resource.** The resource's own write creates,
//!   moves and deletes the row in the same transaction
//!   ([`ensure_keyed_job_tx`], [`delete_keyed_job_tx`]), so the two cannot
//!   drift. An ensure never moves a row later. A run whose resource is gone
//!   records [`JobResult::Remove`](crate::JobResult::Remove).
//! - **Reconcile.** [`Store::reconcile_keyed_jobs`] repairs rows that
//!   drifted anyway (an upgrade, a crash, a missed path): each
//!   [`KeyedKind`] inserts the missing rows of its active resources and
//!   deletes the rows of gone ones, with two statements per backend kept
//!   next to its resource's repo and listed in [`KEYED_KINDS`].
//! - **Wakes are writes.** [`Store::wake_job`] makes a row due now,
//!   [`Store::pull_job_due`] within a bound, and a resource's ensure at its
//!   due time; each also lowers `wake_due_at`, the latest due time asked
//!   for since the run started. `start_job` clears it, and every finish
//!   keeps the row due no later than it: a run in flight never loses a
//!   wake, a pull or a resource write, a one-shot row stays for it, and a
//!   `Remove` keeps a row written during the run (the resource may be back
//!   under the same key) for its next run to re-read.
//! - **Fair due page.** [`Store::due_jobs_fair`] reads at most `per_kind`
//!   due rows of each kind, so a kind with a long overdue backlog cannot
//!   hide the others.
//! - **Class caps.** [`Store::acquire_class_job_lease`] counts only the
//!   live leases of a job class's kinds ([`JobCap`]), so one class's runs
//!   never take another's places.

use std::collections::HashSet;
use std::time::Duration;

use intent_core::{Error, Result};
use sqlx::Row;

use crate::job_repo::{attempt_of, millis, DueJob, JOB_DELAY_MAX, JOB_LEASE_SCOPE_PREFIX};
use crate::lease_repo::{ttl_millis, Lease};
use crate::Store;

/// A job class's cap for [`Store::acquire_class_job_lease`]: at most `cap`
/// live job leases of `kinds` across every process of the tenant. The
/// acquired kind must be one of `kinds`.
#[derive(Debug, Clone, Copy)]
pub struct JobCap<'a> {
    pub kinds: &'a [&'a str],
    pub cap: u32,
}

/// One backend's reconcile statements of a [`KeyedKind`]. Each runs in the
/// reconcile's owner write, on `SQLite` with `?1` bound to the store's
/// clock (Unix milliseconds), on Postgres with `$1` bound to the tenant
/// (times from `clock_timestamp()`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyedKindSql {
    /// Inserts the missing row of each active resource, due at a time
    /// computed from the resource; `ON CONFLICT DO NOTHING`, so an existing
    /// row keeps its schedule.
    pub insert_missing: &'static str,
    /// Deletes each row of the kind whose resource is gone or not active.
    pub delete_orphans: &'static str,
}

/// A keyed job kind's reconcile ([`Store::reconcile_keyed_jobs`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyedKind {
    pub kind: &'static str,
    pub sqlite: KeyedKindSql,
    pub postgres: KeyedKindSql,
}

/// Every keyed kind the `jobs.reconcile-keyed` job reconciles. A kind is
/// added with its first keyed handler.
pub const KEYED_KINDS: &[KeyedKind] = &[
    crate::hook_job_repo::HOOK_KEYED_KIND,
    crate::pr_monitor_job_repo::PR_MONITOR_KEYED_KIND,
    crate::pr_refresh_job_repo::PR_REFRESH_KEYED_KIND,
    crate::completion_watch_repo::COMPLETION_CHILD_KEYED_KIND,
    crate::completion_watch_repo::COMPLETION_GROUP_KEYED_KIND,
    crate::agent_repo::AGENT_RESUME_KEYED_KIND,
];

/// What a reconcile changed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KeyedReconcile {
    pub inserted: u64,
    pub deleted: u64,
}

fn job_scope(kind: &str) -> String {
    format!("{JOB_LEASE_SCOPE_PREFIX}{kind}")
}

fn validate_key(kind: &str) -> Result<()> {
    if kind.is_empty() {
        return Err(Error::InvalidParams("a job needs a non-empty kind".into()));
    }
    Ok(())
}

/// Checks a keyed row's first delay and period, as `ensure_job` does.
pub(crate) fn validate_keyed(kind: &str, due_in: Duration, period: Option<Duration>) -> Result<()> {
    validate_key(kind)?;
    if due_in > JOB_DELAY_MAX {
        return Err(Error::InvalidParams(format!(
            "a job due in {due_in:?} is over the {JOB_DELAY_MAX:?} limit"
        )));
    }
    if let Some(period) = period {
        if period.is_zero() {
            return Err(Error::InvalidParams(
                "a periodic job needs a period of at least 1 ms".into(),
            ));
        }
        ttl_millis(period)?;
        if period > JOB_DELAY_MAX {
            return Err(Error::InvalidParams(format!(
                "a job period of {period:?} is over the {JOB_DELAY_MAX:?} limit"
            )));
        }
    }
    Ok(())
}

fn internal(what: &str) -> impl Fn(sqlx::Error) -> Error + '_ {
    move |e| Error::Internal(format!("{what} failed: {e}"))
}

/// The id of one job lease acquire, chosen before it starts
/// ([`Store::acquire_class_job_lease_as`]): a caller cut short while the
/// acquire commits still knows the id, and frees whatever that acquire
/// left with [`Store::release_job_lease_by_id`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobLeaseId(String);

impl JobLeaseId {
    /// A fresh id, unique to one acquire.
    #[must_use]
    pub fn new() -> Self {
        Self(uuid::Uuid::new_v4().to_string())
    }
}

impl Default for JobLeaseId {
    fn default() -> Self {
        Self::new()
    }
}

impl Store {
    /// Acquires the lease of job (`kind`, `key`) for `ttl`, as
    /// [`Store::acquire_job_lease`], but under its class's cap: `None` while
    /// another lease holds the key, or while the tenant holds `class.cap`
    /// live leases of `class.kinds` (any process). Other classes' leases do
    /// not count.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty kind, a kind not in
    /// `class.kinds`, a zero cap or a TTL under 1 ms; as
    /// [`Store::acquire_lease`] otherwise.
    pub async fn acquire_class_job_lease(
        &self,
        kind: &str,
        key: &str,
        ttl: Duration,
        class: JobCap<'_>,
    ) -> Result<Option<Lease>> {
        self.acquire_class_job_lease_as(kind, key, ttl, class, &JobLeaseId::new())
            .await
    }

    /// [`Store::acquire_class_job_lease`] under the lease id `id` (one
    /// acquire per id).
    ///
    /// # Errors
    ///
    /// As [`Store::acquire_class_job_lease`].
    pub async fn acquire_class_job_lease_as(
        &self,
        kind: &str,
        key: &str,
        ttl: Duration,
        class: JobCap<'_>,
        id: &JobLeaseId,
    ) -> Result<Option<Lease>> {
        validate_key(kind)?;
        if !class.kinds.contains(&kind) {
            return Err(Error::InvalidParams(format!(
                "job kind {kind:?} is not one of its class's kinds"
            )));
        }
        if class.cap == 0 {
            return Err(Error::InvalidParams(
                "a job class cap must be at least 1".into(),
            ));
        }
        ttl_millis(ttl)?;
        let lease = Lease::with_id(
            &job_scope(kind),
            key,
            id.0.clone(),
            ttl,
            tokio::time::Instant::now(),
        );
        let scopes: Vec<String> = class.kinds.iter().map(|kind| job_scope(kind)).collect();
        let token = dispatch!(self, backend => backend.class_job_lease_acquire(&lease, &scopes, class.cap).await)?;
        Ok(token.map(|token| lease.acquired(token)))
    }

    /// Frees job (`kind`, `key`) while the acquire `id` holds it, so a
    /// caller cut short between that acquire's commit and its keeper leaves
    /// no lease to lapse. A no-op when that acquire committed nothing, or
    /// its lease was released, lapsed and was taken again (a new id).
    ///
    /// # Errors
    ///
    /// As [`Store::release_lease`].
    pub async fn release_job_lease_by_id(
        &self,
        kind: &str,
        key: &str,
        id: &JobLeaseId,
    ) -> Result<()> {
        validate_key(kind)?;
        let scope = job_scope(kind);
        dispatch!(self, backend => backend.lease_release_by_id(&scope, key, &id.0).await)
    }

    /// "Run this job now": makes the scheduled row (`kind`, `key`) due now
    /// (never later), and so does the finish of a run in flight. `false` when there is no
    /// scheduled row. An owner write; the caller also wakes its own runner
    /// (`Services::wake_job`).
    ///
    /// # Errors
    ///
    /// `Error::NotOwner` on a request handle or once this process lost the
    /// tenant; `Error::TenantClosed`; `Error::Internal` if the write fails.
    pub async fn wake_job(&self, kind: &str, key: &str) -> Result<bool> {
        validate_key(kind)?;
        dispatch!(self, backend => backend.wake_job(kind, key).await)
    }

    /// Makes the scheduled row (`kind`, `key`) due within `within` (never
    /// later than it was); the finish of a run in flight keeps that bound.
    /// `false` when there is no scheduled row.
    ///
    /// # Errors
    ///
    /// As [`Store::wake_job`]; `Error::InvalidParams` for `within` over
    /// [`JOB_DELAY_MAX`].
    pub async fn pull_job_due(&self, kind: &str, key: &str, within: Duration) -> Result<bool> {
        validate_keyed(kind, within, None)?;
        dispatch!(self, backend => backend.pull_job_due(kind, key, within).await)
    }

    /// The due scheduled jobs of `kinds`, at most `per_kind` of each kind,
    /// oldest first within a kind, in turns: every kind's oldest due row,
    /// then every kind's second, and so on (each turn ordered by due time).
    /// A read.
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the read fails.
    pub async fn due_jobs_fair(&self, kinds: &[&str], per_kind: u32) -> Result<Vec<DueJob>> {
        if kinds.is_empty() || per_kind == 0 {
            return Ok(Vec::new());
        }
        dispatch!(self, backend => backend.due_jobs_fair(kinds, per_kind).await)
    }

    /// Repairs the rows of keyed kind `kind`: inserts the missing rows of
    /// its active resources and deletes the rows of gone or inactive ones,
    /// in one owner write.
    ///
    /// # Errors
    ///
    /// As [`Store::wake_job`].
    pub async fn reconcile_keyed_jobs(&self, kind: &KeyedKind) -> Result<KeyedReconcile> {
        dispatch!(self, backend => backend.reconcile_keyed_jobs(kind).await)
    }

    /// Ensures keyed row (`kind`, `key`) in an owner write of its own, as a
    /// resource write does with [`ensure_keyed_job_tx`]: created due in
    /// `due_in`, or moved earlier to it (never later, also past the finish of
    /// a run in flight), taking `period` and replacing `payload` on conflict.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty kind, a zero period or a delay
    /// over [`JOB_DELAY_MAX`]; as [`Store::wake_job`] otherwise.
    pub async fn ensure_keyed_job(
        &self,
        kind: &str,
        key: &str,
        due_in: Duration,
        period: Option<Duration>,
        payload: Option<&str>,
    ) -> Result<()> {
        validate_keyed(kind, due_in, period)?;
        dispatch!(self, backend => backend.ensure_keyed_job(kind, key, due_in, period, payload).await)
    }

    /// Ensures one-shot keyed row (`kind`, `key`) due now and adds `member`
    /// to its JSON string-array payload (preserving insertion order, without
    /// duplicates). On conflict, lowers `due_at` and `wake_due_at` to now so
    /// a member added during a run is not lost. An owner write.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty kind; as [`Store::wake_job`]
    /// otherwise.
    pub async fn ensure_keyed_job_add_member(
        &self,
        kind: &str,
        key: &str,
        member: &str,
    ) -> Result<()> {
        validate_key(kind)?;
        dispatch!(self, backend => backend.ensure_keyed_job_add_member(kind, key, member).await)
    }

    /// Removes `members` from the JSON string-array payload of a currently
    /// running (`last_started_at IS NOT NULL AND last_finished_at IS NULL`)
    /// scheduled keyed job row (`kind`, `key`) only when no newer wake/ensure
    /// arrived during the run (`wake_due_at IS NULL`), preserving remaining
    /// members in insertion order. Skipping removal when `wake_due_at IS NOT
    /// NULL` ensures a member re-added during its own run is never dropped
    /// (the next run re-checks every remaining member idempotently). Returns
    /// `true` when the row was updated. An owner write (guarded by active
    /// lease write guards on Postgres).
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty kind; as [`Store::wake_job`]
    /// otherwise.
    pub async fn remove_keyed_job_members(
        &self,
        kind: &str,
        key: &str,
        members: &[&str],
    ) -> Result<bool> {
        validate_key(kind)?;
        if members.is_empty() {
            return Ok(false);
        }
        dispatch!(self, backend => backend.remove_keyed_job_members(kind, key, members).await)
    }

    /// Ensures one-shot `completion.child` row for `child_id` due in `due_in`
    /// with live event `event_json`. If an existing scheduled row has
    /// `origin: "recovery"`, keeps its recovery origin and `watchIds` while
    /// attaching `event` (a live event never downgrades a recovery row).
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` if `due_in` exceeds [`JOB_DELAY_MAX`]; as
    /// [`Store::wake_job`] otherwise.
    pub async fn ensure_completion_child_live_job(
        &self,
        child_id: &str,
        due_in: Duration,
        event_json: &str,
    ) -> Result<()> {
        validate_keyed(
            crate::completion_watch_repo::COMPLETION_CHILD_JOB_KIND,
            due_in,
            None,
        )?;
        dispatch!(
            self,
            backend => backend.ensure_completion_child_live_job(child_id, due_in, event_json).await
        )
    }

    /// Ensures one-shot `completion.child` row for `child_id` due in `due_in`
    /// with `{"origin":"pending_redelivery"}` when inserting or reviving a dead
    /// row. Preserves any existing scheduled row's payload (`recovery`, `live`,
    /// or `pending_redelivery` with `deferAttempt`) while lowering `due_at` and
    /// `wake_due_at`.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` if `due_in` exceeds [`JOB_DELAY_MAX`]; as
    /// [`Store::wake_job`] otherwise.
    pub async fn ensure_completion_child_pending_job(
        &self,
        child_id: &str,
        due_in: Duration,
    ) -> Result<()> {
        validate_keyed(
            crate::completion_watch_repo::COMPLETION_CHILD_JOB_KIND,
            due_in,
            None,
        )?;
        dispatch!(
            self,
            backend => backend.ensure_completion_child_pending_job(child_id, due_in).await
        )
    }

    /// Ensures one-shot `completion.group` row for `group_id` due in `due_in`.
    /// When `recovery` is `true`, stamps `{"origin":"recovery"}`; a live ensure
    /// (`recovery = false`) never downgrades an existing scheduled recovery row.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` if `due_in` exceeds [`JOB_DELAY_MAX`]; as
    /// [`Store::wake_job`] otherwise.
    pub async fn ensure_completion_group_job(
        &self,
        group_id: &str,
        due_in: Duration,
        recovery: bool,
    ) -> Result<()> {
        validate_keyed(
            crate::completion_watch_repo::COMPLETION_GROUP_JOB_KIND,
            due_in,
            None,
        )?;
        dispatch!(
            self,
            backend => backend.ensure_completion_group_job(group_id, due_in, recovery).await
        )
    }

    /// Replaces the payload of a currently running (`last_started_at IS NOT NULL
    /// AND last_finished_at IS NULL`) scheduled `completion.child` job row when
    /// its current payload still has `origin = "pending_redelivery"`. Unlike
    /// [`Store::set_job_payload_if_unwoken`], this succeeds even when a
    /// wake-only update (`wake_job`, `pull_job_due`, or
    /// `ensure_completion_child_pending_job`) set `wake_due_at`, and returns
    /// `false` only if a superseding `live` or `recovery` event already
    /// replaced the payload (or the row is not running/scheduled).
    ///
    /// # Errors
    ///
    /// As [`Store::wake_job`].
    pub async fn set_completion_child_retry_payload(
        &self,
        child_id: &str,
        payload: &str,
    ) -> Result<bool> {
        dispatch!(
            self,
            backend => backend.set_completion_child_retry_payload(child_id, payload).await
        )
    }

    /// Replaces the payload of a currently running (`last_finished_at IS NULL`)
    /// scheduled job row only when no newer wake/ensure arrived during the run
    /// (`wake_due_at IS NULL`). Returns `true` when the row was updated.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty kind; as [`Store::wake_job`]
    /// otherwise.
    pub async fn set_job_payload_if_unwoken(
        &self,
        kind: &str,
        key: &str,
        payload: &str,
    ) -> Result<bool> {
        validate_key(kind)?;
        dispatch!(
            self,
            backend => backend.set_job_payload_if_unwoken(kind, key, payload).await
        )
    }

    /// The subset of `keys` that currently have a `scheduled` job row of
    /// `kind`. A read (works on every handle, including replicas).
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty kind; `Error::Internal` if the
    /// read fails.
    pub async fn job_rows_exist(&self, kind: &str, keys: &[&str]) -> Result<HashSet<String>> {
        validate_key(kind)?;
        if keys.is_empty() {
            return Ok(HashSet::new());
        }
        dispatch!(self, backend => backend.job_rows_exist(kind, keys).await)
    }

    /// Deletes keyed row (`kind`, `key`) in a write of its own, as a
    /// resource write does with [`delete_keyed_job_tx`].
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty kind; as [`Store::wake_job`]
    /// otherwise.
    pub async fn delete_keyed_job(&self, kind: &str, key: &str) -> Result<bool> {
        validate_key(kind)?;
        dispatch!(self, backend => backend.delete_keyed_job(kind, key).await)
    }

    /// Deletes every job row of `kind` for this tenant. Used at startup when
    /// a one-shot startup kind (such as `agent.resume`) is disabled so
    /// leftover rows from an earlier run neither hide candidates nor run.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty kind; as [`Store::wake_job`]
    /// otherwise.
    pub async fn delete_keyed_jobs_by_kind(&self, kind: &str) -> Result<u64> {
        validate_key(kind)?;
        dispatch!(self, backend => backend.delete_keyed_jobs_by_kind(kind).await)
    }

    /// Whether any `scheduled` `completion.child` or `completion.group` row
    /// with `origin = "recovery"` is still present in the job table. A read
    /// (works on every handle, including across processes after takeover).
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the read fails.
    pub async fn has_pending_completion_recovery_jobs(&self) -> Result<bool> {
        dispatch!(self, backend => backend.has_pending_completion_recovery_jobs().await)
    }

    /// Moves job (`kind`, `key`) `by` into the past: its due time, any
    /// pending wake time, and its last run's start and finish, as if the run
    /// had ended that much earlier. `false` when there is no row. For tests of
    /// cadences.
    ///
    /// # Errors
    ///
    /// As [`Store::wake_job`].
    #[cfg(any(test, feature = "test-support"))]
    pub async fn age_job(&self, kind: &str, key: &str, by: Duration) -> Result<bool> {
        dispatch!(self, backend => backend.age_job(kind, key, by).await)
    }

    /// Moves every job row in this store (for this tenant on Postgres) `by`
    /// into the past: `due_at`, `wake_due_at`, `last_started_at`, and
    /// `last_finished_at`. Returns the number of rows shifted. Prefer
    /// [`crate::JobTestClock::advance`] when Tokio's test clock is also in
    /// play so the two clocks cannot drift apart.
    ///
    /// # Errors
    ///
    /// As [`Store::wake_job`].
    #[cfg(any(test, feature = "test-support"))]
    pub async fn age_all_jobs(&self, by: Duration) -> Result<u64> {
        if by.is_zero() {
            return Ok(0);
        }
        dispatch!(self, backend => backend.age_all_jobs(by).await)
    }

    /// Ensures job `earlier` (`(kind, key)`) has a strictly earlier `due_at`
    /// than `later` (at least 1 s earlier), shifting `earlier`'s `due_at`,
    /// `wake_due_at`, `last_started_at`, and `last_finished_at` backward by
    /// the needed delta if it is not already earlier. Due-job selection
    /// (`ORDER BY due_at, ...`) then runs `earlier` first regardless of
    /// insertion timing or `job_key` sort order.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` when `earlier == later`; `Error::NotFound` when
    /// either job row does not exist; as [`Store::wake_job`] otherwise.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn make_job_due_before(
        &self,
        earlier: (&str, &str),
        later: (&str, &str),
    ) -> Result<()> {
        if earlier == later {
            return Err(Error::InvalidParams(
                "cannot order a job before itself".into(),
            ));
        }
        dispatch!(self, backend => backend.make_job_due_before(earlier, later).await)
    }

    /// Orders `jobs` so each entry is strictly due before the next one
    /// (`jobs[0]` runs first, then `jobs[1]`, and so on).
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` when `jobs` contains a duplicate `(kind, key)`;
    /// `Error::NotFound` when any job row does not exist; as
    /// [`Store::wake_job`] otherwise.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn make_jobs_due_in_order(&self, jobs: &[(&str, &str)]) -> Result<()> {
        let mut seen = HashSet::with_capacity(jobs.len());
        for &job in jobs {
            if !seen.insert(job) {
                return Err(Error::InvalidParams(format!(
                    "duplicate job ({}, {}) in due order",
                    job.0, job.1
                )));
            }
        }
        for pair in jobs.windows(2).rev() {
            self.make_job_due_before(pair[0], pair[1]).await?;
        }
        Ok(())
    }
}

/// Ensures keyed row (`kind`, `key`) inside the caller's write `conn`
/// (`SQLite`): created due `due_in` from now, or moved earlier to it (never
/// later, also past the finish of a run in flight); the period follows
/// `period` and `payload` replaces any prior payload on conflict. The caller
/// validates with [`validate_keyed`].
///
/// # Errors
///
/// `Error::Internal` if the write fails.
pub(crate) async fn ensure_keyed_job_tx(
    conn: &mut sqlx::SqliteConnection,
    kind: &str,
    key: &str,
    due_in: Duration,
    period: Option<Duration>,
    payload: Option<&str>,
) -> Result<()> {
    let now = crate::job_repo::now_ms();
    sqlx::query(
        "INSERT INTO job (kind, job_key, period_ms, due_at, payload, created_at) \
         VALUES (?, ?, ?, ?, ?, ?) \
         ON CONFLICT (kind, job_key) DO UPDATE SET \
         state = 'scheduled', \
         attempt = CASE WHEN job.state = 'dead' THEN 0 ELSE job.attempt END, \
         last_error = CASE WHEN job.state = 'dead' THEN NULL ELSE job.last_error END, \
         due_at = CASE WHEN job.state = 'dead' THEN excluded.due_at ELSE MIN(job.due_at, excluded.due_at) END, \
         wake_due_at = MIN(COALESCE(job.wake_due_at, excluded.due_at), excluded.due_at), \
         period_ms = excluded.period_ms, \
         payload = excluded.payload",
    )
    .bind(kind)
    .bind(key)
    .bind(period.map(millis))
    .bind(now.saturating_add(millis(due_in)))
    .bind(payload)
    .bind(now)
    .execute(&mut *conn)
    .await
    .map_err(internal("ensure keyed job"))?;
    Ok(())
}

/// Deletes keyed row (`kind`, `key`) inside the caller's write `conn`
/// (`SQLite`); `true` when it existed.
///
/// # Errors
///
/// `Error::Internal` if the write fails.
pub(crate) async fn delete_keyed_job_tx(
    conn: &mut sqlx::SqliteConnection,
    kind: &str,
    key: &str,
) -> Result<bool> {
    let deleted = sqlx::query("DELETE FROM job WHERE kind = ? AND job_key = ?")
        .bind(kind)
        .bind(key)
        .execute(&mut *conn)
        .await
        .map_err(internal("delete keyed job"))?
        .rows_affected();
    Ok(deleted > 0)
}

impl crate::SqliteStore {
    #[cfg_attr(
        not(any(test, feature = "test-support")),
        expect(clippy::unused_async, reason = "mirrors the Postgres lease")
    )]
    pub async fn class_job_lease_acquire(
        &self,
        lease: &Lease,
        scopes: &[String],
        cap: u32,
    ) -> Result<Option<u64>> {
        let token =
            self.leases
                .acquire_capped_by(lease, |scope| scopes.iter().any(|s| s == scope), cap);
        #[cfg(any(test, feature = "test-support"))]
        if token.is_some() {
            crate::cancel_point::mark("store.class_job_lease_acquire.after").await;
        }
        Ok(token)
    }

    pub async fn wake_job(&self, kind: &str, key: &str) -> Result<bool> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let now = crate::job_repo::now_ms();
            let woken = sqlx::query(
                "UPDATE job SET due_at = MIN(due_at, ?), \
                 wake_due_at = MIN(COALESCE(wake_due_at, ?), ?) \
                 WHERE kind = ? AND job_key = ? AND state = 'scheduled'",
            )
            .bind(now)
            .bind(now)
            .bind(now)
            .bind(kind)
            .bind(key)
            .execute(&pool)
            .await
            .map_err(internal("wake job"))?
            .rows_affected();
            Ok(woken > 0)
        })
        .await
    }

    pub async fn pull_job_due(&self, kind: &str, key: &str, within: Duration) -> Result<bool> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let due = crate::job_repo::now_ms().saturating_add(millis(within));
            let pulled = sqlx::query(
                "UPDATE job SET due_at = MIN(due_at, ?), \
                 wake_due_at = MIN(COALESCE(wake_due_at, ?), ?) \
                 WHERE kind = ? AND job_key = ? AND state = 'scheduled'",
            )
            .bind(due)
            .bind(due)
            .bind(due)
            .bind(kind)
            .bind(key)
            .execute(&pool)
            .await
            .map_err(internal("pull job due"))?
            .rows_affected();
            Ok(pulled > 0)
        })
        .await
    }

    pub async fn due_jobs_fair(&self, kinds: &[&str], per_kind: u32) -> Result<Vec<DueJob>> {
        let rows = sqlx::query(
            "SELECT kind, job_key, attempt FROM ( \
               SELECT kind, job_key, attempt, due_at, \
               ROW_NUMBER() OVER (PARTITION BY kind ORDER BY due_at, job_key) AS turn \
               FROM job WHERE state = 'scheduled' AND due_at <= ? \
               AND kind IN (SELECT value FROM json_each(?))) \
             WHERE turn <= ? ORDER BY turn, due_at, kind, job_key",
        )
        .bind(crate::job_repo::now_ms())
        .bind(crate::job_repo::kinds_json(kinds))
        .bind(i64::from(per_kind))
        .fetch_all(self.read_pool())
        .await
        .map_err(internal("list due jobs per kind"))?;
        Ok(rows
            .into_iter()
            .map(|r| DueJob {
                kind: r.get("kind"),
                key: r.get("job_key"),
                attempt: attempt_of(r.get("attempt")),
            })
            .collect())
    }

    pub async fn reconcile_keyed_jobs(&self, kind: &KeyedKind) -> Result<KeyedReconcile> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let mut tx = pool.begin().await.map_err(internal("reconcile begin"))?;
            let now = crate::job_repo::now_ms();
            let inserted = if kind.sqlite.insert_missing.is_empty() {
                0
            } else {
                sqlx::query(kind.sqlite.insert_missing)
                    .bind(now)
                    .execute(&mut *tx)
                    .await
                    .map_err(internal("reconcile: insert missing keyed jobs"))?
                    .rows_affected()
            };
            let deleted = sqlx::query(kind.sqlite.delete_orphans)
                .execute(&mut *tx)
                .await
                .map_err(internal("reconcile: delete orphan keyed jobs"))?
                .rows_affected();
            tx.commit().await.map_err(internal("reconcile commit"))?;
            Ok(KeyedReconcile { inserted, deleted })
        })
        .await
    }

    pub async fn ensure_keyed_job(
        &self,
        kind: &str,
        key: &str,
        due_in: Duration,
        period: Option<Duration>,
        payload: Option<&str>,
    ) -> Result<()> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let mut tx = pool
                .begin()
                .await
                .map_err(internal("ensure keyed job begin"))?;
            ensure_keyed_job_tx(&mut tx, kind, key, due_in, period, payload).await?;
            tx.commit()
                .await
                .map_err(internal("ensure keyed job commit"))
        })
        .await
    }

    pub async fn ensure_keyed_job_add_member(
        &self,
        kind: &str,
        key: &str,
        member: &str,
    ) -> Result<()> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let now = crate::job_repo::now_ms();
            sqlx::query(
                "INSERT INTO job (kind, job_key, period_ms, due_at, payload, created_at) \
                 VALUES (?1, ?2, NULL, ?3, json_array(?4), ?3) \
                 ON CONFLICT (kind, job_key) DO UPDATE SET \
                 state = 'scheduled', \
                 attempt = CASE WHEN job.state = 'dead' THEN 0 ELSE job.attempt END, \
                 last_error = CASE WHEN job.state = 'dead' THEN NULL ELSE job.last_error END, \
                 due_at = CASE WHEN job.state = 'dead' THEN excluded.due_at ELSE MIN(job.due_at, excluded.due_at) END, \
                 wake_due_at = MIN(COALESCE(job.wake_due_at, excluded.due_at), excluded.due_at), \
                 payload = CASE \
                   WHEN job.payload IS NULL OR NOT json_valid(job.payload) OR json_type(job.payload) != 'array' THEN json_array(?4) \
                   WHEN EXISTS (SELECT 1 FROM json_each(job.payload) WHERE type = 'text' AND value = ?4) THEN job.payload \
                   ELSE json_insert(job.payload, '$[#]', ?4) \
                 END",
            )
            .bind(kind)
            .bind(key)
            .bind(now)
            .bind(member)
            .execute(&pool)
            .await
            .map_err(internal("ensure keyed job add member"))?;
            Ok(())
        })
        .await
    }

    pub async fn remove_keyed_job_members(
        &self,
        kind: &str,
        key: &str,
        members: &[&str],
    ) -> Result<bool> {
        let pool = self.write_pool().clone();
        let members_json = crate::job_repo::kinds_json(members);
        crate::with_write_txn_retry(|| async {
            let updated = sqlx::query(
                "UPDATE job SET payload = COALESCE( \
                   (SELECT json_group_array(value ORDER BY CAST(key AS INTEGER)) \
                    FROM json_each(job.payload) \
                    WHERE type != 'text' OR value NOT IN (SELECT value FROM json_each(?3))), \
                   '[]' \
                 ) \
                 WHERE kind = ?1 AND job_key = ?2 \
                 AND state = 'scheduled' \
                 AND last_started_at IS NOT NULL AND last_finished_at IS NULL \
                 AND wake_due_at IS NULL \
                 AND job.payload IS NOT NULL AND json_valid(job.payload) \
                 AND json_type(job.payload) = 'array'",
            )
            .bind(kind)
            .bind(key)
            .bind(&members_json)
            .execute(&pool)
            .await
            .map_err(internal("remove keyed job members"))?
            .rows_affected();
            Ok(updated > 0)
        })
        .await
    }

    pub async fn ensure_completion_child_live_job(
        &self,
        child_id: &str,
        due_in: Duration,
        event_json: &str,
    ) -> Result<()> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let now = crate::job_repo::now_ms();
            let due_at = now.saturating_add(millis(due_in));
            sqlx::query(
                "INSERT INTO job (kind, job_key, period_ms, due_at, payload, created_at) \
                 VALUES (?1, ?2, NULL, ?3, json_object('origin', 'live', 'event', json(?4)), ?5) \
                 ON CONFLICT (kind, job_key) DO UPDATE SET \
                 state = 'scheduled', \
                 attempt = CASE WHEN job.state = 'dead' THEN 0 ELSE job.attempt END, \
                 last_error = CASE WHEN job.state = 'dead' THEN NULL ELSE job.last_error END, \
                 due_at = CASE WHEN job.state = 'dead' THEN excluded.due_at ELSE MIN(job.due_at, excluded.due_at) END, \
                 wake_due_at = MIN(COALESCE(job.wake_due_at, excluded.due_at), excluded.due_at), \
                 period_ms = NULL, \
                 payload = CASE \
                   WHEN job.state != 'dead' \
                     AND job.payload IS NOT NULL \
                     AND json_valid(job.payload) \
                     AND json_extract(job.payload, '$.origin') = 'recovery' \
                   THEN json_set(job.payload, '$.event', json(?4), '$.deferAttempt', 0) \
                   ELSE excluded.payload \
                 END",
            )
            .bind(crate::completion_watch_repo::COMPLETION_CHILD_JOB_KIND)
            .bind(child_id)
            .bind(due_at)
            .bind(event_json)
            .bind(now)
            .execute(&pool)
            .await
            .map_err(internal("ensure completion.child live job"))?;
            Ok(())
        })
        .await
    }

    pub async fn ensure_completion_child_pending_job(
        &self,
        child_id: &str,
        due_in: Duration,
    ) -> Result<()> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let now = crate::job_repo::now_ms();
            let due_at = now.saturating_add(millis(due_in));
            sqlx::query(
                "INSERT INTO job (kind, job_key, period_ms, due_at, payload, created_at) \
                 VALUES (?1, ?2, NULL, ?3, '{\"origin\":\"pending_redelivery\"}', ?4) \
                 ON CONFLICT (kind, job_key) DO UPDATE SET \
                 state = 'scheduled', \
                 attempt = CASE WHEN job.state = 'dead' THEN 0 ELSE job.attempt END, \
                 last_error = CASE WHEN job.state = 'dead' THEN NULL ELSE job.last_error END, \
                 due_at = CASE WHEN job.state = 'dead' THEN excluded.due_at ELSE MIN(job.due_at, excluded.due_at) END, \
                 wake_due_at = MIN(COALESCE(job.wake_due_at, excluded.due_at), excluded.due_at), \
                 period_ms = NULL, \
                 payload = CASE \
                   WHEN job.state = 'dead' OR job.payload IS NULL THEN excluded.payload \
                   ELSE job.payload \
                 END",
            )
            .bind(crate::completion_watch_repo::COMPLETION_CHILD_JOB_KIND)
            .bind(child_id)
            .bind(due_at)
            .bind(now)
            .execute(&pool)
            .await
            .map_err(internal("ensure completion.child pending job"))?;
            Ok(())
        })
        .await
    }

    pub async fn ensure_completion_group_job(
        &self,
        group_id: &str,
        due_in: Duration,
        recovery: bool,
    ) -> Result<()> {
        let pool = self.write_pool().clone();
        let payload = recovery.then_some(r#"{"origin":"recovery"}"#);
        crate::with_write_txn_retry(|| async {
            let now = crate::job_repo::now_ms();
            let due_at = now.saturating_add(millis(due_in));
            sqlx::query(
                "INSERT INTO job (kind, job_key, period_ms, due_at, payload, created_at) \
                 VALUES (?1, ?2, NULL, ?3, ?4, ?5) \
                 ON CONFLICT (kind, job_key) DO UPDATE SET \
                 state = 'scheduled', \
                 attempt = CASE WHEN job.state = 'dead' THEN 0 ELSE job.attempt END, \
                 last_error = CASE WHEN job.state = 'dead' THEN NULL ELSE job.last_error END, \
                 due_at = CASE WHEN job.state = 'dead' THEN excluded.due_at ELSE MIN(job.due_at, excluded.due_at) END, \
                 wake_due_at = MIN(COALESCE(job.wake_due_at, excluded.due_at), excluded.due_at), \
                 period_ms = NULL, \
                 payload = CASE \
                   WHEN job.state != 'dead' \
                     AND job.payload IS NOT NULL \
                     AND json_valid(job.payload) \
                     AND json_extract(job.payload, '$.origin') = 'recovery' \
                   THEN job.payload \
                   ELSE excluded.payload \
                 END",
            )
            .bind(crate::completion_watch_repo::COMPLETION_GROUP_JOB_KIND)
            .bind(group_id)
            .bind(due_at)
            .bind(payload)
            .bind(now)
            .execute(&pool)
            .await
            .map_err(internal("ensure completion.group job"))?;
            Ok(())
        })
        .await
    }

    pub async fn set_completion_child_retry_payload(
        &self,
        child_id: &str,
        payload: &str,
    ) -> Result<bool> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let updated = sqlx::query(
                "UPDATE job SET payload = ?1 \
                 WHERE kind = ?2 AND job_key = ?3 AND state = 'scheduled' \
                 AND last_started_at IS NOT NULL AND last_finished_at IS NULL \
                 AND payload IS NOT NULL AND json_valid(payload) \
                 AND json_extract(payload, '$.origin') = 'pending_redelivery'",
            )
            .bind(payload)
            .bind(crate::completion_watch_repo::COMPLETION_CHILD_JOB_KIND)
            .bind(child_id)
            .execute(&pool)
            .await
            .map_err(internal("set completion.child retry payload"))?
            .rows_affected();
            Ok(updated > 0)
        })
        .await
    }

    pub async fn set_job_payload_if_unwoken(
        &self,
        kind: &str,
        key: &str,
        payload: &str,
    ) -> Result<bool> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let updated = sqlx::query(
                "UPDATE job SET payload = ?1 \
                 WHERE kind = ?2 AND job_key = ?3 AND state = 'scheduled' \
                 AND last_started_at IS NOT NULL AND last_finished_at IS NULL \
                 AND wake_due_at IS NULL",
            )
            .bind(payload)
            .bind(kind)
            .bind(key)
            .execute(&pool)
            .await
            .map_err(internal("set job payload if unwoken"))?
            .rows_affected();
            Ok(updated > 0)
        })
        .await
    }

    pub async fn job_rows_exist(&self, kind: &str, keys: &[&str]) -> Result<HashSet<String>> {
        let rows = sqlx::query(
            "SELECT job_key FROM job \
             WHERE kind = ?1 AND state = 'scheduled' \
             AND job_key IN (SELECT value FROM json_each(?2))",
        )
        .bind(kind)
        .bind(crate::job_repo::kinds_json(keys))
        .fetch_all(self.read_pool())
        .await
        .map_err(internal("check job rows exist"))?;
        Ok(rows
            .into_iter()
            .map(|r| r.get::<String, _>("job_key"))
            .collect())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn age_job(&self, kind: &str, key: &str, by: Duration) -> Result<bool> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let by = millis(by);
            let aged = sqlx::query(
                "UPDATE job SET due_at = due_at - ?1, \
                 wake_due_at = wake_due_at - ?1, \
                 last_started_at = last_started_at - ?1, \
                 last_finished_at = last_finished_at - ?1 \
                 WHERE kind = ?2 AND job_key = ?3",
            )
            .bind(by)
            .bind(kind)
            .bind(key)
            .execute(&pool)
            .await
            .map_err(internal("age job"))?
            .rows_affected();
            Ok(aged > 0)
        })
        .await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn age_all_jobs(&self, by: Duration) -> Result<u64> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let by = millis(by);
            let aged = sqlx::query(
                "UPDATE job SET due_at = due_at - ?1, \
                 wake_due_at = wake_due_at - ?1, \
                 last_started_at = last_started_at - ?1, \
                 last_finished_at = last_finished_at - ?1",
            )
            .bind(by)
            .execute(&pool)
            .await
            .map_err(internal("age all jobs"))?
            .rows_affected();
            Ok(aged)
        })
        .await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn make_job_due_before(
        &self,
        earlier: (&str, &str),
        later: (&str, &str),
    ) -> Result<()> {
        const ORDER_GAP_MS: i64 = 1_000;
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let mut tx = pool
                .begin()
                .await
                .map_err(internal("order job due before begin"))?;
            let earlier_due: Option<i64> =
                sqlx::query_scalar("SELECT due_at FROM job WHERE kind = ?1 AND job_key = ?2")
                    .bind(earlier.0)
                    .bind(earlier.1)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(internal("read earlier job due_at"))?;
            let Some(earlier_due) = earlier_due else {
                return Err(Error::NotFound(format!(
                    "job ({}, {}) not found",
                    earlier.0, earlier.1
                )));
            };
            let later_due: Option<i64> =
                sqlx::query_scalar("SELECT due_at FROM job WHERE kind = ?1 AND job_key = ?2")
                    .bind(later.0)
                    .bind(later.1)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(internal("read later job due_at"))?;
            let Some(later_due) = later_due else {
                return Err(Error::NotFound(format!(
                    "job ({}, {}) not found",
                    later.0, later.1
                )));
            };
            let target = later_due.saturating_sub(ORDER_GAP_MS);
            if earlier_due > target {
                let delta = earlier_due.saturating_sub(target);
                sqlx::query(
                    "UPDATE job SET due_at = due_at - ?1, \
                     wake_due_at = wake_due_at - ?1, \
                     last_started_at = last_started_at - ?1, \
                     last_finished_at = last_finished_at - ?1 \
                     WHERE kind = ?2 AND job_key = ?3",
                )
                .bind(delta)
                .bind(earlier.0)
                .bind(earlier.1)
                .execute(&mut *tx)
                .await
                .map_err(internal("order job due before"))?;
            }
            tx.commit()
                .await
                .map_err(internal("order job due before commit"))?;
            Ok(())
        })
        .await
    }

    pub async fn delete_keyed_job(&self, kind: &str, key: &str) -> Result<bool> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let mut tx = pool
                .begin()
                .await
                .map_err(internal("delete keyed job begin"))?;
            let deleted = delete_keyed_job_tx(&mut tx, kind, key).await?;
            tx.commit()
                .await
                .map_err(internal("delete keyed job commit"))?;
            Ok(deleted)
        })
        .await
    }

    pub async fn delete_keyed_jobs_by_kind(&self, kind: &str) -> Result<u64> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let deleted = sqlx::query("DELETE FROM job WHERE kind = ?1")
                .bind(kind)
                .execute(&pool)
                .await
                .map_err(internal("delete keyed jobs by kind"))?
                .rows_affected();
            Ok(deleted)
        })
        .await
    }

    pub async fn has_pending_completion_recovery_jobs(&self) -> Result<bool> {
        let found: i64 = sqlx::query_scalar(
            "SELECT EXISTS( \
               SELECT 1 FROM job \
               WHERE state = 'scheduled' \
                 AND kind IN (?1, ?2) \
                 AND CASE \
                   WHEN payload IS NOT NULL AND json_valid(payload) \
                     THEN json_extract(payload, '$.origin') = 'recovery' \
                   ELSE 0 \
                 END \
             )",
        )
        .bind(crate::completion_watch_repo::COMPLETION_CHILD_JOB_KIND)
        .bind(crate::completion_watch_repo::COMPLETION_GROUP_JOB_KIND)
        .fetch_one(self.read_pool())
        .await
        .map_err(internal("has pending completion recovery jobs"))?;
        Ok(found != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every keyed kind's Postgres statements are scoped to the bound
    /// tenant (`$1`), as the Postgres tenant lint requires of the statements
    /// it can read (it cannot follow these through the `KeyedKind` table).
    #[test]
    fn every_keyed_kind_is_tenant_scoped() {
        for kind in KEYED_KINDS {
            if !kind.postgres.insert_missing.is_empty() {
                assert!(
                    kind.postgres.insert_missing.contains("tenant_id = $1"),
                    "{}: {} is not scoped to the tenant",
                    kind.kind,
                    kind.postgres.insert_missing
                );
                assert!(kind.postgres.insert_missing.contains("ON CONFLICT"));
            }
            if !kind.sqlite.insert_missing.is_empty() {
                assert!(kind.sqlite.insert_missing.contains("ON CONFLICT"));
            }
            assert!(
                kind.postgres.delete_orphans.contains("tenant_id = $1"),
                "{}: {} is not scoped to the tenant",
                kind.kind,
                kind.postgres.delete_orphans
            );
        }
    }
}
