//! Jobs (Postgres). Mirrors `job_repo.rs`, which states the rules.
//!
//! Due times are set and compared by the database clock
//! (`clock_timestamp()`) alone, so the processes' clocks never meet. Job
//! writes take the owner fence (`begin_owner_write`: a request handle is
//! refused) and guard the job lease in the same transaction
//! (`guard_lease`). The job lease itself is acquired in `leases.rs`
//! (`job_lease_acquire`), the only file that takes the lease fence.

use std::time::Duration;

use intent_core::Result;
use sqlx::Row;

use super::{db, PgStore, WriteTx};
use crate::job_repo::{
    attempt_of, from_millis, leased_job, millis, not_started, row_gone, shape_changed, token_of,
    truncate_error, DueJob, JobResult, JobRun, JobSeed, JobState, JobStatus,
};
use crate::lease_repo::Lease;

/// Creates job ($2 kind, $3 key) of tenant $1, period $4 ms (NULL:
/// one-shot), due $5 ms from now, with payload $6; an existing row keeps
/// its due time and attempt and takes the period, unless it has the other
/// shape (one-shot against periodic): then nothing is written.
const ENSURE_SQL: &str = "INSERT INTO job \
     (tenant_id, kind, job_key, period_ms, due_at, payload, created_at) \
     VALUES ($1, $2, $3, $4, clock_timestamp() + $5::bigint * interval '1 millisecond', $6, \
     clock_timestamp()) \
     ON CONFLICT (tenant_id, kind, job_key) DO UPDATE SET period_ms = excluded.period_ms \
     WHERE (job.period_ms IS NULL) = (excluded.period_ms IS NULL)";

/// Schedules the dead one-shot job ($2 kind, $3 key) of tenant $1 again,
/// attempt 0, due $4 ms from now.
const REVIVE_SQL: &str = "UPDATE job SET state = 'scheduled', attempt = 0, \
     due_at = clock_timestamp() + $4::bigint * interval '1 millisecond' \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND state = 'dead' \
     AND period_ms IS NULL";

/// Up to $2 scheduled jobs of tenant $1 of kinds $3 that are due, oldest due
/// first.
const DUE_SQL: &str = "SELECT kind, job_key, attempt FROM job \
     WHERE tenant_id = $1 AND state = 'scheduled' AND due_at <= clock_timestamp() \
     AND kind = ANY($3) \
     ORDER BY due_at, kind, job_key LIMIT $2";

/// Milliseconds until tenant $1's earliest scheduled job of kinds $2 is due (at least
/// 0); no row without one. (`GREATEST` skips NULLs, so the empty `MIN` is
/// filtered out first rather than passed through it.)
const NEXT_DUE_SQL: &str = "SELECT GREATEST(0, CEIL(EXTRACT(EPOCH FROM \
     (next_due - clock_timestamp())) * 1000))::bigint \
     FROM (SELECT MIN(due_at) AS next_due FROM job \
       WHERE tenant_id = $1 AND state = 'scheduled' AND kind = ANY($2)) AS earliest \
     WHERE next_due IS NOT NULL";

/// Milliseconds until tenant $1's earliest job lease (scope `job.…`, as
/// `LIVE_JOB_LEASES_SQL` counts them) expires, by the database clock: 0
/// for one that expired within the last $2 ms and was not released (a
/// release clears `lease_id`); no row without either. Filtered as
/// [`NEXT_DUE_SQL`] is.
const NEXT_LEASE_EXPIRY_SQL: &str = "SELECT GREATEST(0, CEIL(EXTRACT(EPOCH FROM \
     (next_expiry - clock_timestamp())) * 1000))::bigint \
     FROM (SELECT MIN(expires_at) AS next_expiry FROM lease \
       WHERE tenant_id = $1 AND left(scope, 4) = 'job.' AND lease_id IS NOT NULL \
       AND expires_at > clock_timestamp() - $2::bigint * interval '1 millisecond') AS earliest \
     WHERE next_expiry IS NOT NULL";

/// Starts job ($2 kind, $3 key) of tenant $1 while it is due: counts the
/// attempt, records lease token $4 and lease id $6, clears the last finish
/// (this run has none yet), and makes it due again $5 ms from now.
const START_SQL: &str = "UPDATE job SET attempt = attempt + 1, \
     last_started_at = clock_timestamp(), last_token = $4, last_lease_id = $6, \
     last_finished_at = NULL, wake_due_at = NULL, \
     due_at = clock_timestamp() + $5::bigint * interval '1 millisecond' \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND state = 'scheduled' \
     AND due_at <= clock_timestamp() \
     RETURNING period_ms, attempt, payload";

/// The run that lease ($4 token, $5 id) started, not yet finished: every
/// finish statement matches it, so a run records one result and a lease
/// that started no run (or another process's lease with the same token)
/// records none.
///
/// A periodic job's success, or a one-shot job rescheduled via `next` (`$6`)
/// or woken during the run (`wake_due_at`): due $6 ms from now (its period
/// when NULL), never later than `wake_due_at` (`LEAST` skips a NULL). A
/// one-shot job with `$6 IS NULL` matches only with `wake_due_at` set, and
/// stays due then.
const DONE_SQL: &str = "UPDATE job SET \
     due_at = CASE WHEN COALESCE($6::bigint, period_ms) IS NULL THEN wake_due_at \
       ELSE LEAST(clock_timestamp() + COALESCE($6::bigint, period_ms) * interval '1 millisecond', \
       wake_due_at) END, \
     attempt = 0, last_error = NULL, last_finished_at = clock_timestamp() \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND last_token = $4 \
     AND last_lease_id = $5 AND last_finished_at IS NULL AND state = 'scheduled' \
     AND (period_ms IS NOT NULL OR $6::bigint IS NOT NULL OR wake_due_at IS NOT NULL)";

/// A one-shot job's success: its row goes (unless `DONE_SQL` kept it).
const DONE_ONCE_SQL: &str = "DELETE FROM job \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND last_token = $4 \
     AND last_lease_id = $5 AND last_finished_at IS NULL AND state = 'scheduled' \
     AND period_ms IS NULL AND wake_due_at IS NULL";

/// A failure: error $6, due again $7 ms from now (at once after a wake
/// during the run).
const FAILED_SQL: &str = "UPDATE job SET last_error = $6, last_finished_at = clock_timestamp(), \
     due_at = LEAST(clock_timestamp() + $7::bigint * interval '1 millisecond', wake_due_at) \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND last_token = $4 \
     AND last_lease_id = $5 AND last_finished_at IS NULL AND state = 'scheduled'";

/// A one-shot job gives up with error $6.
const DEAD_SQL: &str = "UPDATE job SET state = 'dead', last_error = $6, \
     last_finished_at = clock_timestamp() \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND last_token = $4 \
     AND last_lease_id = $5 AND last_finished_at IS NULL AND state = 'scheduled' \
     AND period_ms IS NULL";

/// The run's resource is gone: its row goes, periodic or not, unless a
/// wake, pull or ensure wrote it since the start.
const REMOVE_SQL: &str = "DELETE FROM job \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND last_token = $4 \
     AND last_lease_id = $5 AND last_finished_at IS NULL AND state = 'scheduled' \
     AND wake_due_at IS NULL";

/// A `Remove` of a row written since the start: it stays, due as asked.
const REMOVE_KEPT_SQL: &str = "UPDATE job SET due_at = wake_due_at, attempt = 0, \
     last_error = NULL, last_finished_at = clock_timestamp() \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND last_token = $4 \
     AND last_lease_id = $5 AND last_finished_at IS NULL AND state = 'scheduled' \
     AND wake_due_at IS NOT NULL";

/// Whether job ($2 kind, $3 key) of tenant $1 has a row.
const EXISTS_SQL: &str =
    "SELECT EXISTS (SELECT 1 FROM job WHERE tenant_id = $1 AND kind = $2 AND job_key = $3)";

/// Job ($2 kind, $3 key) of tenant $1, with the milliseconds until due.
const STATUS_SQL: &str = "SELECT state, period_ms, attempt, last_error, last_token, \
     GREATEST(0, CEIL(EXTRACT(EPOCH FROM (due_at - clock_timestamp())) * 1000))::bigint \
       AS due_in_ms, \
     last_started_at IS NOT NULL AS started, \
     (last_started_at IS NOT NULL AND last_finished_at IS NOT NULL) AS finished, \
     CASE WHEN last_finished_at IS NULL THEN NULL ELSE \
       GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - last_finished_at)) * 1000))::bigint \
     END AS since_finished_ms \
     FROM job WHERE tenant_id = $1 AND kind = $2 AND job_key = $3";

fn internal(what: &'static str) -> impl Fn(sqlx::Error) -> intent_core::Error {
    move |e| intent_core::Error::Internal(format!("{what} failed: {e}"))
}

impl PgStore {
    pub async fn ensure_job(&self, seed: &JobSeed<'_>) -> Result<()> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let written = sqlx::query(ENSURE_SQL)
            .bind(self.tenant())
            .bind(seed.kind)
            .bind(seed.key)
            .bind(seed.period.map(millis))
            .bind(millis(seed.first_delay))
            .bind(seed.payload)
            .execute(&mut *tx)
            .await
            .map_err(internal("ensure job"))?
            .rows_affected();
        if written == 0 {
            let _ = tx.rollback().await;
            return Err(shape_changed(seed));
        }
        tx.commit().await.map_err(db)
    }

    pub async fn revive_dead_job(&self, seed: &JobSeed<'_>) -> Result<bool> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let revived = sqlx::query(REVIVE_SQL)
            .bind(self.tenant())
            .bind(seed.kind)
            .bind(seed.key)
            .bind(millis(seed.first_delay))
            .execute(&mut *tx)
            .await
            .map_err(internal("revive job"))?
            .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(revived > 0)
    }

    pub async fn due_jobs(&self, kinds: &[&str], limit: u32) -> Result<Vec<DueJob>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(DUE_SQL)
            .bind(self.tenant())
            .bind(i64::from(limit))
            .bind(kinds)
            .fetch_all(&mut *tx)
            .await
            .map_err(internal("list due jobs"))?;
        tx.commit().await.map_err(db)?;
        Ok(rows
            .into_iter()
            .map(|r| DueJob {
                kind: r.get("kind"),
                key: r.get("job_key"),
                attempt: attempt_of(i64::from(r.get::<i32, _>("attempt"))),
            })
            .collect())
    }

    pub async fn next_job_due_in(&self, kinds: &[&str]) -> Result<Option<Duration>> {
        let mut tx = self.begin().await?;
        let ms = sqlx::query_scalar::<_, i64>(NEXT_DUE_SQL)
            .bind(self.tenant())
            .bind(kinds)
            .fetch_optional(&mut *tx)
            .await
            .map_err(internal("read next job due time"))?;
        tx.commit().await.map_err(db)?;
        Ok(ms.map(from_millis))
    }

    pub async fn next_job_lease_expiry_in(
        &self,
        lapsed_since: tokio::time::Instant,
    ) -> Result<Option<Duration>> {
        let mut tx = self.begin().await?;
        // Measured once the connection is held, so the wait for it does not
        // move the cutoff (the statement's own round trip still does).
        let lapsed_within = lapsed_since.elapsed().min(crate::JOB_DELAY_MAX);
        let ms = sqlx::query_scalar::<_, i64>(NEXT_LEASE_EXPIRY_SQL)
            .bind(self.tenant())
            .bind(millis(lapsed_within))
            .fetch_optional(&mut *tx)
            .await
            .map_err(internal("read next job lease expiry"))?;
        tx.commit().await.map_err(db)?;
        Ok(ms.map(from_millis))
    }

    pub async fn start_job(&self, lease: &Lease, retry_after: Duration) -> Result<Option<JobRun>> {
        let (kind, key) = leased_job(lease)?;
        let mut tx: WriteTx = self.begin_owner_write().await?;
        self.guard_lease(&mut tx, lease).await?;
        let row = sqlx::query(START_SQL)
            .bind(self.tenant())
            .bind(kind)
            .bind(key)
            .bind(lease.db_token())
            .bind(millis(retry_after))
            .bind(lease.lease_id())
            .fetch_optional(&mut *tx)
            .await
            .map_err(internal("start job"))?;
        tx.commit().await.map_err(db)?;
        Ok(row.map(|r| JobRun {
            kind: kind.to_owned(),
            key: key.to_owned(),
            attempt: attempt_of(i64::from(r.get::<i32, _>("attempt"))),
            period: r.get::<Option<i64>, _>("period_ms").map(from_millis),
            payload: r.get("payload"),
        }))
    }

    pub async fn finish_job(&self, lease: &Lease, result: &JobResult) -> Result<()> {
        let (kind, key) = leased_job(lease)?;
        let mut tx: WriteTx = self.begin_owner_write().await?;
        self.guard_lease(&mut tx, lease).await?;
        let base = |sql| {
            sqlx::query(sql)
                .bind(self.tenant())
                .bind(kind)
                .bind(key)
                .bind(lease.db_token())
                .bind(lease.lease_id())
        };
        let matched = match result {
            JobResult::Done { next } => {
                let periodic = base(DONE_SQL)
                    .bind(next.map(millis))
                    .execute(&mut *tx)
                    .await
                    .map_err(internal("finish job"))?
                    .rows_affected();
                if periodic > 0 {
                    periodic
                } else {
                    base(DONE_ONCE_SQL)
                        .execute(&mut *tx)
                        .await
                        .map_err(internal("finish one-shot job"))?
                        .rows_affected()
                }
            }
            JobResult::Failed { error, retry_after } => base(FAILED_SQL)
                .bind(truncate_error(error))
                .bind(millis(*retry_after))
                .execute(&mut *tx)
                .await
                .map_err(internal("record job failure"))?
                .rows_affected(),
            JobResult::Dead { error } => base(DEAD_SQL)
                .bind(truncate_error(error))
                .execute(&mut *tx)
                .await
                .map_err(internal("record dead job"))?
                .rows_affected(),
            JobResult::Remove => {
                let removed = base(REMOVE_SQL)
                    .execute(&mut *tx)
                    .await
                    .map_err(internal("remove job"))?
                    .rows_affected();
                if removed > 0 {
                    removed
                } else {
                    base(REMOVE_KEPT_SQL)
                        .execute(&mut *tx)
                        .await
                        .map_err(internal("keep a rewritten job"))?
                        .rows_affected()
                }
            }
        };
        if matched == 0 {
            let exists = sqlx::query_scalar::<_, bool>(EXISTS_SQL)
                .bind(self.tenant())
                .bind(kind)
                .bind(key)
                .fetch_one(&mut *tx)
                .await
                .map_err(internal("read job row"))?;
            let _ = tx.rollback().await;
            if !exists {
                return Err(row_gone(lease));
            }
            return Err(not_started(lease));
        }
        tx.commit().await.map_err(db)
    }

    pub async fn job_payload(&self, kind: &str, key: &str) -> Result<Option<String>> {
        let mut tx = self.begin().await?;
        let payload: Option<Option<String>> = sqlx::query_scalar(
            "SELECT payload FROM job WHERE tenant_id = $1 AND kind = $2 AND job_key = $3",
        )
        .bind(self.tenant())
        .bind(kind)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(internal("read job payload"))?;
        tx.commit().await.map_err(db)?;
        Ok(payload.flatten())
    }

    pub async fn job_status(&self, kind: &str, key: &str) -> Result<Option<JobStatus>> {
        let mut tx = self.begin().await?;
        let row = sqlx::query(STATUS_SQL)
            .bind(self.tenant())
            .bind(kind)
            .bind(key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(internal("read job"))?;
        tx.commit().await.map_err(db)?;
        row.map(|r| {
            Ok(JobStatus {
                state: JobState::parse_db(r.get("state"))?,
                period: r.get::<Option<i64>, _>("period_ms").map(from_millis),
                due_in: from_millis(r.get("due_in_ms")),
                attempt: attempt_of(i64::from(r.get::<i32, _>("attempt"))),
                last_error: r.get("last_error"),
                last_token: token_of(r.get("last_token")),
                started: r.get("started"),
                finished: r.get::<Option<bool>, _>("finished").unwrap_or(false),
                since_finished: r
                    .get::<Option<i64>, _>("since_finished_ms")
                    .map(from_millis),
            })
        })
        .transpose()
    }
}
