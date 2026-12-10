//! Keyed jobs (Postgres). Mirrors `keyed_job_repo.rs`, which states the
//! rules. Due times come from the database clock alone; every write of its
//! own takes the owner fence (`begin_owner_write`), so a request handle is
//! refused. The `_tx` helpers write in the caller's transaction and take its
//! fence: a hook write (`hook_jobs.rs`, `begin_write`) keeps its job row in
//! the same transaction, and every such caller is owner work.

use std::collections::HashSet;
use std::time::Duration;

use intent_core::Result;
use sqlx::Row;

use super::{db, PgStore, WriteTx};
use crate::job_repo::{attempt_of, millis, DueJob};
use crate::keyed_job_repo::{KeyedKind, KeyedReconcile};

/// Makes scheduled job ($2 kind, $3 key) of tenant $1 due now (never later),
/// also past a run in flight (`wake_due_at`; `LEAST` skips a NULL).
const WAKE_SQL: &str = "UPDATE job SET due_at = LEAST(due_at, clock_timestamp()), \
     wake_due_at = LEAST(wake_due_at, clock_timestamp()) \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND state = 'scheduled'";

/// Makes scheduled job ($2 kind, $3 key) of tenant $1 due within $4 ms
/// (never later), also past a run in flight.
const PULL_SQL: &str = "UPDATE job SET \
     due_at = LEAST(due_at, clock_timestamp() + $4::bigint * interval '1 millisecond'), \
     wake_due_at = LEAST(wake_due_at, clock_timestamp() + $4::bigint * interval '1 millisecond') \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND state = 'scheduled'";

/// Tenant $1's due scheduled jobs of kinds $2, at most $3 per kind, in
/// turns (every kind's oldest, then every kind's second, ...).
const DUE_FAIR_SQL: &str = "SELECT kind, job_key, attempt FROM ( \
       SELECT kind, job_key, attempt, due_at, \
       ROW_NUMBER() OVER (PARTITION BY kind ORDER BY due_at, job_key) AS turn \
       FROM job WHERE tenant_id = $1 AND state = 'scheduled' \
       AND due_at <= clock_timestamp() AND kind = ANY($2)) AS due \
     WHERE turn <= $3 ORDER BY turn, due_at, kind, job_key";

/// Creates keyed job ($2 kind, $3 key) of tenant $1 due $5 ms from now with
/// period $4 ms and payload $6, or moves an existing row earlier (never later),
/// sets its period and replaces its payload.
const ENSURE_KEYED_SQL: &str = "INSERT INTO job \
     (tenant_id, kind, job_key, period_ms, due_at, payload, created_at) \
     VALUES ($1, $2, $3, $4, clock_timestamp() + $5::bigint * interval '1 millisecond', \
     $6, clock_timestamp()) \
     ON CONFLICT (tenant_id, kind, job_key) DO UPDATE SET \
     state = 'scheduled', \
     attempt = CASE WHEN job.state = 'dead' THEN 0 ELSE job.attempt END, \
     last_error = CASE WHEN job.state = 'dead' THEN NULL ELSE job.last_error END, \
     due_at = CASE WHEN job.state = 'dead' THEN excluded.due_at ELSE LEAST(job.due_at, excluded.due_at) END, \
     wake_due_at = LEAST(job.wake_due_at, excluded.due_at), period_ms = excluded.period_ms, \
     payload = excluded.payload";

/// Creates one-shot keyed job ($2 kind, $3 key) of tenant $1 due now with
/// payload `[$4]`, or lowers its due time to now and unions `$4` into its
/// JSON array payload.
const ENSURE_KEYED_ADD_MEMBER_SQL: &str = "INSERT INTO job \
     (tenant_id, kind, job_key, period_ms, due_at, payload, created_at) \
     VALUES ($1, $2, $3, NULL, clock_timestamp(), jsonb_build_array($4::text)::text, \
     clock_timestamp()) \
     ON CONFLICT (tenant_id, kind, job_key) DO UPDATE SET \
     state = 'scheduled', \
     attempt = CASE WHEN job.state = 'dead' THEN 0 ELSE job.attempt END, \
     last_error = CASE WHEN job.state = 'dead' THEN NULL ELSE job.last_error END, \
     due_at = CASE WHEN job.state = 'dead' THEN excluded.due_at ELSE LEAST(job.due_at, excluded.due_at) END, \
     wake_due_at = LEAST(job.wake_due_at, excluded.due_at), \
     payload = CASE \
       WHEN job.payload IS NULL OR NOT pg_input_is_valid(job.payload, 'jsonb') \
         OR jsonb_typeof(job.payload::jsonb) <> 'array' \
         THEN jsonb_build_array($4::text)::text \
       WHEN EXISTS (SELECT 1 FROM jsonb_array_elements(job.payload::jsonb) AS e WHERE e = to_jsonb($4::text)) \
         THEN job.payload \
       ELSE (job.payload::jsonb || jsonb_build_array($4::text))::text \
     END";

/// Removes `$4` from the JSON string-array payload of currently running
/// scheduled keyed job ($2 kind, $3 key) of tenant $1 when no wake/ensure
/// arrived during the run (`wake_due_at IS NULL`), preserving remaining
/// members in insertion order.
const REMOVE_KEYED_MEMBERS_SQL: &str = "UPDATE job SET payload = COALESCE( \
     (SELECT jsonb_agg(e ORDER BY ord) \
      FROM jsonb_array_elements(job.payload::jsonb) WITH ORDINALITY AS t(e, ord) \
      WHERE NOT (jsonb_typeof(e) = 'string' AND (e #>> '{}') = ANY($4::text[]))), \
     '[]'::jsonb \
   )::text \
   WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 \
   AND state = 'scheduled' \
   AND last_started_at IS NOT NULL AND last_finished_at IS NULL \
   AND wake_due_at IS NULL \
   AND CASE \
     WHEN job.payload IS NOT NULL AND pg_input_is_valid(job.payload, 'jsonb') \
     THEN jsonb_typeof(job.payload::jsonb) = 'array' \
     ELSE false \
   END";

/// Ensures one-shot `completion.child` row ($2 kind, $3 key) of tenant $1 due
/// $4 ms from now with live event $5, preserving an existing scheduled
/// `origin: "recovery"` row while attaching `event`.
const ENSURE_COMPLETION_CHILD_LIVE_SQL: &str = "INSERT INTO job \
     (tenant_id, kind, job_key, period_ms, due_at, payload, created_at) \
     VALUES ($1, $2, $3, NULL, clock_timestamp() + $4::bigint * interval '1 millisecond', \
     jsonb_build_object('origin', 'live', 'event', $5::jsonb)::text, clock_timestamp()) \
     ON CONFLICT (tenant_id, kind, job_key) DO UPDATE SET \
     state = 'scheduled', \
     attempt = CASE WHEN job.state = 'dead' THEN 0 ELSE job.attempt END, \
     last_error = CASE WHEN job.state = 'dead' THEN NULL ELSE job.last_error END, \
     due_at = CASE WHEN job.state = 'dead' THEN excluded.due_at ELSE LEAST(job.due_at, excluded.due_at) END, \
     wake_due_at = LEAST(job.wake_due_at, excluded.due_at), \
     period_ms = NULL, \
     payload = CASE \
       WHEN job.state <> 'dead' \
         AND job.payload IS NOT NULL \
         AND pg_input_is_valid(job.payload, 'jsonb') \
         AND job.payload::jsonb ->> 'origin' = 'recovery' \
       THEN (job.payload::jsonb || jsonb_build_object('event', $5::jsonb, 'deferAttempt', 0))::text \
       ELSE excluded.payload \
     END";

/// Ensures one-shot `completion.child` row ($2 kind, $3 key) of tenant $1 due
/// $4 ms from now with `{"origin":"pending_redelivery"}` on insert or when
/// reviving a dead row, preserving any existing scheduled payload.
const ENSURE_COMPLETION_CHILD_PENDING_SQL: &str = "INSERT INTO job \
     (tenant_id, kind, job_key, period_ms, due_at, payload, created_at) \
     VALUES ($1, $2, $3, NULL, clock_timestamp() + $4::bigint * interval '1 millisecond', \
     '{\"origin\":\"pending_redelivery\"}', clock_timestamp()) \
     ON CONFLICT (tenant_id, kind, job_key) DO UPDATE SET \
     state = 'scheduled', \
     attempt = CASE WHEN job.state = 'dead' THEN 0 ELSE job.attempt END, \
     last_error = CASE WHEN job.state = 'dead' THEN NULL ELSE job.last_error END, \
     due_at = CASE WHEN job.state = 'dead' THEN excluded.due_at ELSE LEAST(job.due_at, excluded.due_at) END, \
     wake_due_at = LEAST(job.wake_due_at, excluded.due_at), \
     period_ms = NULL, \
     payload = CASE \
       WHEN job.state = 'dead' OR job.payload IS NULL THEN excluded.payload \
       ELSE job.payload \
     END";

/// Ensures one-shot `completion.group` row ($2 kind, $3 key) of tenant $1 due
/// $4 ms from now with optional payload $5, preserving an existing scheduled
/// `origin: "recovery"` payload.
const ENSURE_COMPLETION_GROUP_SQL: &str = "INSERT INTO job \
     (tenant_id, kind, job_key, period_ms, due_at, payload, created_at) \
     VALUES ($1, $2, $3, NULL, clock_timestamp() + $4::bigint * interval '1 millisecond', \
     $5, clock_timestamp()) \
     ON CONFLICT (tenant_id, kind, job_key) DO UPDATE SET \
     state = 'scheduled', \
     attempt = CASE WHEN job.state = 'dead' THEN 0 ELSE job.attempt END, \
     last_error = CASE WHEN job.state = 'dead' THEN NULL ELSE job.last_error END, \
     due_at = CASE WHEN job.state = 'dead' THEN excluded.due_at ELSE LEAST(job.due_at, excluded.due_at) END, \
     wake_due_at = LEAST(job.wake_due_at, excluded.due_at), \
     period_ms = NULL, \
     payload = CASE \
       WHEN job.state <> 'dead' \
         AND job.payload IS NOT NULL \
         AND pg_input_is_valid(job.payload, 'jsonb') \
         AND job.payload::jsonb ->> 'origin' = 'recovery' \
       THEN job.payload \
       ELSE excluded.payload \
     END";

/// Updates payload $4 of running scheduled `completion.child` job ($2 kind,
/// $3 key) of tenant $1 while its payload still has `origin = "pending_redelivery"`,
/// succeeding across wake-only updates (`wake_due_at IS NOT NULL`) and returning
/// 0 rows only when a superseding `live`/`recovery` payload already took over.
const SET_COMPLETION_CHILD_RETRY_PAYLOAD_SQL: &str = "UPDATE job SET payload = $4 \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND state = 'scheduled' \
     AND last_started_at IS NOT NULL AND last_finished_at IS NULL \
     AND payload IS NOT NULL AND pg_input_is_valid(payload, 'jsonb') \
     AND payload::jsonb ->> 'origin' = 'pending_redelivery'";

/// Updates payload $4 of running scheduled job ($2 kind, $3 key) of tenant $1
/// only when no wake/ensure arrived during the run (`wake_due_at IS NULL`).
const SET_PAYLOAD_IF_UNWOKEN_SQL: &str = "UPDATE job SET payload = $4 \
     WHERE tenant_id = $1 AND kind = $2 AND job_key = $3 AND state = 'scheduled' \
     AND last_started_at IS NOT NULL AND last_finished_at IS NULL AND wake_due_at IS NULL";

/// Keys in $3 that have a `scheduled` job row of kind $2 for tenant $1.
const JOB_ROWS_EXIST_SQL: &str = "SELECT job_key FROM job \
     WHERE tenant_id = $1 AND kind = $2 AND state = 'scheduled' AND job_key = ANY($3)";

/// Deletes keyed job ($2 kind, $3 key) of tenant $1.
const DELETE_KEYED_SQL: &str =
    "DELETE FROM job WHERE tenant_id = $1 AND kind = $2 AND job_key = $3";

fn internal(what: &'static str) -> impl Fn(sqlx::Error) -> intent_core::Error {
    move |e| intent_core::Error::Internal(format!("{what} failed: {e}"))
}

/// Ensures keyed row (`kind`, `key`) of `tenant` inside the caller's write
/// `tx`: see `keyed_job_repo::ensure_keyed_job_tx`.
pub(crate) async fn ensure_keyed_job_tx(
    tx: &mut WriteTx,
    tenant: &str,
    kind: &str,
    key: &str,
    due_in: Duration,
    period: Option<Duration>,
    payload: Option<&str>,
) -> Result<()> {
    sqlx::query(ENSURE_KEYED_SQL)
        .bind(tenant)
        .bind(kind)
        .bind(key)
        .bind(period.map(millis))
        .bind(millis(due_in))
        .bind(payload)
        .execute(&mut **tx)
        .await
        .map_err(internal("ensure keyed job"))?;
    Ok(())
}

/// Deletes keyed row (`kind`, `key`) of `tenant` inside the caller's write
/// `tx`; `true` when it existed.
pub(crate) async fn delete_keyed_job_tx(
    tx: &mut WriteTx,
    tenant: &str,
    kind: &str,
    key: &str,
) -> Result<bool> {
    let deleted = sqlx::query(DELETE_KEYED_SQL)
        .bind(tenant)
        .bind(kind)
        .bind(key)
        .execute(&mut **tx)
        .await
        .map_err(internal("delete keyed job"))?
        .rows_affected();
    Ok(deleted > 0)
}

impl PgStore {
    pub async fn wake_job(&self, kind: &str, key: &str) -> Result<bool> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let woken = sqlx::query(WAKE_SQL)
            .bind(self.tenant())
            .bind(kind)
            .bind(key)
            .execute(&mut *tx)
            .await
            .map_err(internal("wake job"))?
            .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(woken > 0)
    }

    pub async fn pull_job_due(&self, kind: &str, key: &str, within: Duration) -> Result<bool> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let pulled = sqlx::query(PULL_SQL)
            .bind(self.tenant())
            .bind(kind)
            .bind(key)
            .bind(millis(within))
            .execute(&mut *tx)
            .await
            .map_err(internal("pull job due"))?
            .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(pulled > 0)
    }

    pub async fn due_jobs_fair(&self, kinds: &[&str], per_kind: u32) -> Result<Vec<DueJob>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(DUE_FAIR_SQL)
            .bind(self.tenant())
            .bind(kinds)
            .bind(i64::from(per_kind))
            .fetch_all(&mut *tx)
            .await
            .map_err(internal("list due jobs per kind"))?;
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

    pub async fn reconcile_keyed_jobs(&self, kind: &KeyedKind) -> Result<KeyedReconcile> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let inserted = if kind.postgres.insert_missing.is_empty() {
            0
        } else {
            sqlx::query(kind.postgres.insert_missing)
                .bind(self.tenant())
                .execute(&mut *tx)
                .await
                .map_err(internal("reconcile: insert missing keyed jobs"))?
                .rows_affected()
        };
        let deleted = sqlx::query(kind.postgres.delete_orphans)
            .bind(self.tenant())
            .execute(&mut *tx)
            .await
            .map_err(internal("reconcile: delete orphan keyed jobs"))?
            .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(KeyedReconcile { inserted, deleted })
    }

    pub async fn ensure_keyed_job(
        &self,
        kind: &str,
        key: &str,
        due_in: Duration,
        period: Option<Duration>,
        payload: Option<&str>,
    ) -> Result<()> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        ensure_keyed_job_tx(&mut tx, self.tenant(), kind, key, due_in, period, payload).await?;
        tx.commit().await.map_err(db)
    }

    pub async fn ensure_keyed_job_add_member(
        &self,
        kind: &str,
        key: &str,
        member: &str,
    ) -> Result<()> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        sqlx::query(ENSURE_KEYED_ADD_MEMBER_SQL)
            .bind(self.tenant())
            .bind(kind)
            .bind(key)
            .bind(member)
            .execute(&mut *tx)
            .await
            .map_err(internal("ensure keyed job add member"))?;
        tx.commit().await.map_err(db)
    }

    pub async fn remove_keyed_job_members(
        &self,
        kind: &str,
        key: &str,
        members: &[&str],
    ) -> Result<bool> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let updated = sqlx::query(REMOVE_KEYED_MEMBERS_SQL)
            .bind(self.tenant())
            .bind(kind)
            .bind(key)
            .bind(members)
            .execute(&mut *tx)
            .await
            .map_err(internal("remove keyed job members"))?
            .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(updated > 0)
    }

    pub async fn ensure_completion_child_live_job(
        &self,
        child_id: &str,
        due_in: Duration,
        event_json: &str,
    ) -> Result<()> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        sqlx::query(ENSURE_COMPLETION_CHILD_LIVE_SQL)
            .bind(self.tenant())
            .bind(crate::completion_watch_repo::COMPLETION_CHILD_JOB_KIND)
            .bind(child_id)
            .bind(millis(due_in))
            .bind(event_json)
            .execute(&mut *tx)
            .await
            .map_err(internal("ensure completion.child live job"))?;
        tx.commit().await.map_err(db)
    }

    pub async fn ensure_completion_child_pending_job(
        &self,
        child_id: &str,
        due_in: Duration,
    ) -> Result<()> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        sqlx::query(ENSURE_COMPLETION_CHILD_PENDING_SQL)
            .bind(self.tenant())
            .bind(crate::completion_watch_repo::COMPLETION_CHILD_JOB_KIND)
            .bind(child_id)
            .bind(millis(due_in))
            .execute(&mut *tx)
            .await
            .map_err(internal("ensure completion.child pending job"))?;
        tx.commit().await.map_err(db)
    }

    pub async fn ensure_completion_group_job(
        &self,
        group_id: &str,
        due_in: Duration,
        recovery: bool,
    ) -> Result<()> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let payload = recovery.then_some(r#"{"origin":"recovery"}"#);
        sqlx::query(ENSURE_COMPLETION_GROUP_SQL)
            .bind(self.tenant())
            .bind(crate::completion_watch_repo::COMPLETION_GROUP_JOB_KIND)
            .bind(group_id)
            .bind(millis(due_in))
            .bind(payload)
            .execute(&mut *tx)
            .await
            .map_err(internal("ensure completion.group job"))?;
        tx.commit().await.map_err(db)
    }

    pub async fn set_completion_child_retry_payload(
        &self,
        child_id: &str,
        payload: &str,
    ) -> Result<bool> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let updated = sqlx::query(SET_COMPLETION_CHILD_RETRY_PAYLOAD_SQL)
            .bind(self.tenant())
            .bind(crate::completion_watch_repo::COMPLETION_CHILD_JOB_KIND)
            .bind(child_id)
            .bind(payload)
            .execute(&mut *tx)
            .await
            .map_err(internal("set completion.child retry payload"))?
            .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(updated > 0)
    }

    pub async fn set_job_payload_if_unwoken(
        &self,
        kind: &str,
        key: &str,
        payload: &str,
    ) -> Result<bool> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let updated = sqlx::query(SET_PAYLOAD_IF_UNWOKEN_SQL)
            .bind(self.tenant())
            .bind(kind)
            .bind(key)
            .bind(payload)
            .execute(&mut *tx)
            .await
            .map_err(internal("set job payload if unwoken"))?
            .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(updated > 0)
    }

    pub async fn job_rows_exist(&self, kind: &str, keys: &[&str]) -> Result<HashSet<String>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(JOB_ROWS_EXIST_SQL)
            .bind(self.tenant())
            .bind(kind)
            .bind(keys)
            .fetch_all(&mut *tx)
            .await
            .map_err(internal("check job rows exist"))?;
        tx.commit().await.map_err(db)?;
        Ok(rows
            .into_iter()
            .map(|r| r.get::<String, _>("job_key"))
            .collect())
    }

    pub async fn delete_keyed_job(&self, kind: &str, key: &str) -> Result<bool> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let deleted = delete_keyed_job_tx(&mut tx, self.tenant(), kind, key).await?;
        tx.commit().await.map_err(db)?;
        Ok(deleted)
    }

    pub async fn delete_keyed_jobs_by_kind(&self, kind: &str) -> Result<u64> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let deleted = sqlx::query("DELETE FROM job WHERE tenant_id = $1 AND kind = $2")
            .bind(self.tenant())
            .bind(kind)
            .execute(&mut *tx)
            .await
            .map_err(internal("delete keyed jobs by kind"))?
            .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(deleted)
    }

    pub async fn has_pending_completion_recovery_jobs(&self) -> Result<bool> {
        let mut tx = self.begin().await?;
        let found: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
               SELECT 1 FROM job \
               WHERE tenant_id = $1 AND state = 'scheduled' \
                 AND kind IN ($2, $3) \
                 AND CASE \
                   WHEN payload IS NOT NULL AND pg_input_is_valid(payload, 'jsonb') \
                     THEN payload::jsonb->>'origin' = 'recovery' \
                   ELSE false \
                 END \
             )",
        )
        .bind(self.tenant())
        .bind(crate::completion_watch_repo::COMPLETION_CHILD_JOB_KIND)
        .bind(crate::completion_watch_repo::COMPLETION_GROUP_JOB_KIND)
        .fetch_one(&mut *tx)
        .await
        .map_err(internal("has pending completion recovery jobs"))?;
        tx.commit().await.map_err(db)?;
        Ok(found)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn age_job(&self, kind: &str, key: &str, by: Duration) -> Result<bool> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let by_ms = i64::try_from(by.as_millis()).unwrap_or(i64::MAX);
        let aged = sqlx::query(
            "UPDATE job SET due_at = due_at - $4 * interval '1 millisecond', \
             wake_due_at = wake_due_at - $4 * interval '1 millisecond', \
             last_started_at = last_started_at - $4 * interval '1 millisecond', \
             last_finished_at = last_finished_at - $4 * interval '1 millisecond' \
             WHERE tenant_id = $1 AND kind = $2 AND job_key = $3",
        )
        .bind(self.tenant())
        .bind(kind)
        .bind(key)
        .bind(by_ms)
        .execute(&mut *tx)
        .await
        .map_err(internal("age job"))?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(aged > 0)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn age_all_jobs(&self, by: Duration) -> Result<u64> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let by_ms = i64::try_from(by.as_millis()).unwrap_or(i64::MAX);
        let aged = sqlx::query(
            "UPDATE job SET due_at = due_at - $2 * interval '1 millisecond', \
             wake_due_at = wake_due_at - $2 * interval '1 millisecond', \
             last_started_at = last_started_at - $2 * interval '1 millisecond', \
             last_finished_at = last_finished_at - $2 * interval '1 millisecond' \
             WHERE tenant_id = $1",
        )
        .bind(self.tenant())
        .bind(by_ms)
        .execute(&mut *tx)
        .await
        .map_err(internal("age all jobs"))?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(aged)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn make_job_due_before(
        &self,
        earlier: (&str, &str),
        later: (&str, &str),
    ) -> Result<()> {
        const ORDER_GAP_US: i64 = 1_000_000;
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let earlier_us: Option<i64> = sqlx::query_scalar(
            "SELECT (EXTRACT(EPOCH FROM due_at) * 1000000)::bigint \
             FROM job WHERE tenant_id = $1 AND kind = $2 AND job_key = $3",
        )
        .bind(self.tenant())
        .bind(earlier.0)
        .bind(earlier.1)
        .fetch_optional(&mut *tx)
        .await
        .map_err(internal("read earlier job due_at"))?;
        let Some(earlier_us) = earlier_us else {
            let _ = tx.rollback().await;
            return Err(intent_core::Error::NotFound(format!(
                "job ({}, {}) not found",
                earlier.0, earlier.1
            )));
        };
        let later_us: Option<i64> = sqlx::query_scalar(
            "SELECT (EXTRACT(EPOCH FROM due_at) * 1000000)::bigint \
             FROM job WHERE tenant_id = $1 AND kind = $2 AND job_key = $3",
        )
        .bind(self.tenant())
        .bind(later.0)
        .bind(later.1)
        .fetch_optional(&mut *tx)
        .await
        .map_err(internal("read later job due_at"))?;
        let Some(later_us) = later_us else {
            let _ = tx.rollback().await;
            return Err(intent_core::Error::NotFound(format!(
                "job ({}, {}) not found",
                later.0, later.1
            )));
        };
        let target = later_us.saturating_sub(ORDER_GAP_US);
        if earlier_us > target {
            let delta_us = earlier_us.saturating_sub(target);
            sqlx::query(
                "UPDATE job SET due_at = due_at - $4 * interval '1 microsecond', \
                 wake_due_at = wake_due_at - $4 * interval '1 microsecond', \
                 last_started_at = last_started_at - $4 * interval '1 microsecond', \
                 last_finished_at = last_finished_at - $4 * interval '1 microsecond' \
                 WHERE tenant_id = $1 AND kind = $2 AND job_key = $3",
            )
            .bind(self.tenant())
            .bind(earlier.0)
            .bind(earlier.1)
            .bind(delta_us)
            .execute(&mut *tx)
            .await
            .map_err(internal("order job due before"))?;
        }
        tx.commit().await.map_err(db)?;
        Ok(())
    }
}
