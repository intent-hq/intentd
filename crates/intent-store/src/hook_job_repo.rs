//! Hooks as keyed jobs: each active hook has one `job` row of kind
//! [`HOOK_JOB_KIND`], keyed by hook id, which the hook's own writes keep
//! (`keyed_job_repo` states the rules every keyed row follows).
//!
//! - **The row follows the hook.** An active insert writes the row in the
//!   same transaction, due at the hook's `next_run_at` capped at its
//!   `expires_at` (so the expiry is a run, not a second timer). Every
//!   terminal write ([`Store::finish_hook`], [`Store::cancel_hook`]) deletes
//!   it in the same transaction. A run's next due time is the runner's
//!   (`JobNext::After`), so a reschedule leaves the row alone.
//! - **Guarded writes.** Every state write of a run is a compare-and-set on
//!   the hook still being active (`scheduled` or `running`): a cancel on any
//!   process makes the run's next write a no-op that returns `false`, so a
//!   cancelled hook never dispatches, reschedules or wakes its owner.
//! - **Wake outbox.** A write that wakes the owner (a dispatch, an eviction,
//!   an expiry, a cancel from the app) adds the wakes to `pending_wake`, a
//!   JSON array of objects with a deterministic `id`, in the same statement
//!   as the state. Delivery clears them by id ([`Store::clear_hook_wakes`]);
//!   a crash in between leaves them for [`Store::hook_pending_wakes`] to
//!   redeliver. The store treats a wake as opaque JSON beyond its `id`.
//! - **Reconcile.** [`HOOK_KEYED_KIND`] inserts the missing rows of active
//!   hooks (pre-upgrade hooks, imported ones) and deletes rows whose hook is
//!   gone or terminal.

use std::time::Duration;

use intent_core::{AgentId, Error, Hook, HookId, HookState, Result, WorkspaceId};
use sqlx::Row;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::hook_repo::state_to_db;
use crate::job_repo::JOB_DELAY_MAX;
use crate::keyed_job_repo::{KeyedKind, KeyedKindSql};
use crate::Store;

/// The job kind of a hook's run; the key is the hook id.
pub const HOOK_JOB_KIND: &str = "hook";

/// The period of a hook row that has no fixed delay (a `cron` or `runAt`
/// hook). It only caps the retry delay of a failed run: every run sets its
/// own next due time.
pub const HOOK_JOB_FALLBACK_PERIOD: Duration = Duration::from_secs(3600);

/// One text column of a [`HookRunRecord`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookColumn<'a> {
    /// Leave the stored value.
    Keep,
    Set(&'a str),
    /// Write NULL.
    Clear,
}

impl<'a> HookColumn<'a> {
    /// `Set` for `Some`, `Clear` for `None`.
    #[must_use]
    pub fn from_value(value: Option<&'a str>) -> Self {
        value.map_or(Self::Clear, Self::Set)
    }

    pub(crate) fn writes(self) -> bool {
        self != Self::Keep
    }

    pub(crate) fn value(self) -> Option<&'a str> {
        match self {
            Self::Set(v) => Some(v),
            Self::Keep | Self::Clear => None,
        }
    }
}

/// A finished run's outcome ([`Store::record_hook_run`]).
#[derive(Debug, Clone, Copy)]
pub struct HookRunRecord<'a> {
    /// When the run finished; keys the run count's bump.
    pub last_run_at: &'a str,
    pub last_logs: HookColumn<'a>,
    pub last_state: HookColumn<'a>,
    pub last_error: HookColumn<'a>,
    /// The dispatch count is raised to at least this.
    pub dispatch_count: Option<i64>,
    pub end: HookRunEnd<'a>,
    /// Wakes added to the outbox (a JSON array), as [`Store::finish_hook`].
    pub wakes: Option<&'a str>,
}

/// Where a finished run leaves its hook.
#[derive(Debug, Clone, Copy)]
pub enum HookRunEnd<'a> {
    /// Back to `scheduled`, next due at `next_run_at`.
    Reschedule { next_run_at: &'a str },
    /// A terminal state; the hook's job row goes too.
    Finish(HookState),
}

impl HookRunRecord<'_> {
    /// The row's state and `next_run_at` after the run.
    pub(crate) fn end_columns(&self) -> (&'static str, Option<&str>) {
        match self.end {
            HookRunEnd::Reschedule { next_run_at } => ("scheduled", Some(next_run_at)),
            HookRunEnd::Finish(state) => (state_to_db(state), None),
        }
    }

    pub(crate) fn finishes(&self) -> bool {
        matches!(self.end, HookRunEnd::Finish(_))
    }
}

/// The reconcile of the hook rows ([`Store::reconcile_keyed_jobs`]). A
/// missing row is due as [`hook_job_schedule`] computes it (now when
/// overdue, both the due time and the period capped at [`JOB_DELAY_MAX`],
/// ten years; a timestamp that does not parse counts as absent, on both
/// backends alike (`julianday`, and Postgres's `sqlite_julianday`, which
/// returns NULL instead of raising), so one bad row cannot fail the
/// tenant's reconcile); a `running` delay hook (a run cut short before the upgrade)
/// waits a fresh delay instead, so the interrupted run is not repeated at
/// once.
pub const HOOK_KEYED_KIND: KeyedKind = KeyedKind {
    kind: HOOK_JOB_KIND,
    sqlite: KeyedKindSql {
        insert_missing: "INSERT INTO job (kind, job_key, period_ms, due_at, created_at) \
            SELECT 'hook', hook_id, \
            CASE WHEN delay_ms > 0 THEN MIN(delay_ms, 315360000000) ELSE 3600000 END, \
            MAX(?1, MIN(?1 + 315360000000, \
              CASE WHEN state = 'running' AND delay_ms > 0 AND cron IS NULL AND run_at IS NULL \
                THEN ?1 + delay_ms \
                ELSE COALESCE( \
                  CAST((julianday(next_run_at) - 2440587.5) * 86400000 AS INTEGER), \
                  CAST((julianday(run_at) - 2440587.5) * 86400000 AS INTEGER), \
                  ?1 + delay_ms) \
              END, \
              COALESCE(CAST((julianday(expires_at) - 2440587.5) * 86400000 AS INTEGER), \
                9223372036854775807))), \
            ?1 \
            FROM hook WHERE state IN ('scheduled', 'running') \
            ON CONFLICT (kind, job_key) DO NOTHING",
        delete_orphans: "DELETE FROM job WHERE kind = 'hook' AND NOT EXISTS ( \
            SELECT 1 FROM hook WHERE hook.hook_id = job.job_key \
            AND hook.state IN ('scheduled', 'running'))",
    },
    postgres: KeyedKindSql {
        insert_missing:
            "INSERT INTO job (tenant_id, kind, job_key, period_ms, due_at, created_at) \
            SELECT $1, 'hook', h.hook_id, \
            CASE WHEN h.delay_ms > 0 THEN LEAST(h.delay_ms, 315360000000) ELSE 3600000 END, \
            GREATEST(clock_timestamp(), LEAST(clock_timestamp() + interval '3650 days', \
              CASE WHEN h.state = 'running' AND h.delay_ms > 0 AND h.cron IS NULL \
                AND h.run_at IS NULL \
                THEN clock_timestamp() + h.delay_ms * interval '1 millisecond' \
                ELSE COALESCE( \
                  to_timestamp((sqlite_julianday(h.next_run_at) - 2440587.5) * 86400), \
                  to_timestamp((sqlite_julianday(h.run_at) - 2440587.5) * 86400), \
                  clock_timestamp() + h.delay_ms * interval '1 millisecond') \
              END, \
              COALESCE(to_timestamp((sqlite_julianday(h.expires_at) - 2440587.5) * 86400), \
                'infinity'::timestamptz))), \
            clock_timestamp() \
            FROM hook h WHERE h.tenant_id = $1 AND h.state IN ('scheduled', 'running') \
            ON CONFLICT (tenant_id, kind, job_key) DO NOTHING",
        delete_orphans: "DELETE FROM job WHERE tenant_id = $1 AND kind = 'hook' AND NOT EXISTS ( \
            SELECT 1 FROM hook h WHERE h.tenant_id = $1 AND h.hook_id = job.job_key \
            AND h.state IN ('scheduled', 'running'))",
    },
};

/// A hook whose outbox holds wakes delivery has not cleared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookPendingWakes {
    pub hook_id: HookId,
    pub agent_id: AgentId,
    pub workspace_id: WorkspaceId,
    /// The JSON array of wakes, each an object with an `id`.
    pub wakes: String,
}

/// Whether `state` is active (`scheduled` or `running`).
fn is_active(state: HookState) -> bool {
    matches!(state, HookState::Scheduled | HookState::Running)
}

fn parse_iso(raw: Option<&str>) -> Option<OffsetDateTime> {
    raw.and_then(|raw| OffsetDateTime::parse(raw, &Rfc3339).ok())
}

fn until(deadline: OffsetDateTime, now: OffsetDateTime) -> Duration {
    Duration::try_from(deadline - now).unwrap_or(Duration::ZERO)
}

/// The job row of an active hook: due at its `next_run_at`, else its
/// `runAt`, else one `delayMs` from now (a fresh countdown, as a schedule
/// starts), else now; capped at its `expires_at` (now when overdue). And its
/// period: the delay of a delay hook, else [`HOOK_JOB_FALLBACK_PERIOD`].
#[must_use]
pub fn hook_job_schedule(h: &Hook) -> (Duration, Duration) {
    let now = OffsetDateTime::now_utc();
    let delay = u64::try_from(h.delay_ms)
        .ok()
        .filter(|ms| *ms > 0)
        .map(Duration::from_millis);
    let mut due_in = parse_iso(h.next_run_at.as_deref())
        .or_else(|| parse_iso(h.run_at.as_deref()))
        .map(|at| until(at, now))
        .or(delay)
        .unwrap_or(Duration::ZERO);
    if let Some(expires) = parse_iso(h.expires_at.as_deref()) {
        due_in = due_in.min(until(expires, now));
    }
    let period = delay.unwrap_or(HOOK_JOB_FALLBACK_PERIOD);
    (due_in.min(JOB_DELAY_MAX), period.min(JOB_DELAY_MAX))
}

fn internal(what: &str) -> impl Fn(sqlx::Error) -> Error + '_ {
    move |e| Error::Internal(format!("{what} failed: {e}"))
}

fn check_wakes(wakes: Option<&str>) -> Result<()> {
    let Some(wakes) = wakes else {
        return Ok(());
    };
    let parsed: serde_json::Value = serde_json::from_str(wakes)
        .map_err(|e| Error::InvalidParams(format!("hook wakes are not JSON: {e}")))?;
    let ok = parsed
        .as_array()
        .is_some_and(|a| a.iter().all(|w| w["id"].is_string()));
    if !ok {
        return Err(Error::InvalidParams(
            "hook wakes must be a JSON array of objects with a string id".into(),
        ));
    }
    Ok(())
}

impl Store {
    /// Inserts a new hook row with `wakes` in its outbox (a terminal insert
    /// that wakes its owner) and, when the hook is active, its job row, in
    /// one transaction.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for malformed wakes; `Error::Internal` if the
    /// write fails.
    pub async fn insert_hook_with_wakes(&self, h: &Hook, wakes: Option<&str>) -> Result<()> {
        check_wakes(wakes)?;
        dispatch!(self, backend => backend.insert_hook_with_wakes(h, wakes).await)
    }

    /// Starts a run: sets an active hook `running`. `false` when the hook is
    /// gone or no longer active (cancelled, or ended by another run).
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the write fails.
    pub async fn claim_hook_run(&self, hook_id: &HookId) -> Result<bool> {
        dispatch!(self, backend => backend.claim_hook_run(hook_id).await)
    }

    /// Ends a run that keeps the hook active: `scheduled` with
    /// `next_run_at`, adding `wakes` to the outbox. `false` (nothing
    /// written) when the hook is no longer active.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for malformed wakes; `Error::Internal` if the
    /// write fails.
    pub async fn reschedule_hook(
        &self,
        hook_id: &HookId,
        next_run_at: &str,
        wakes: Option<&str>,
    ) -> Result<bool> {
        check_wakes(wakes)?;
        dispatch!(self, backend => backend.reschedule_hook(hook_id, next_run_at, wakes).await)
    }

    /// Ends an active hook in terminal `state`: clears `next_run_at`, adds
    /// `wakes` to the outbox and deletes its job row, in one transaction.
    /// `false` (nothing written) when the hook is no longer active, so a
    /// cancelled hook's run never dispatches.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an active `state` or malformed wakes;
    /// `Error::Internal` if the write fails.
    pub async fn finish_hook(
        &self,
        hook_id: &HookId,
        state: HookState,
        wakes: Option<&str>,
    ) -> Result<bool> {
        if is_active(state) {
            return Err(Error::InvalidParams(format!(
                "finish_hook takes a terminal state, not {}",
                state_to_db(state)
            )));
        }
        check_wakes(wakes)?;
        dispatch!(self, backend => backend.finish_hook(hook_id, state, wakes).await)
    }

    /// Records a finished run's whole outcome in one guarded write: the
    /// run count (bumped once per `last_run_at`, so a retried write never
    /// double-counts), `last_run_at`, the logs, state and error the record
    /// sets, the dispatch count (raised to a floor), the hook's end (back to
    /// `scheduled` with its next run, or a terminal state that also deletes
    /// its job row) and the outbox wakes. A stop either keeps all of it or
    /// none, so the run count never covers a run whose state was lost.
    /// `false` (nothing written) when the hook is no longer active.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an active terminal state or malformed
    /// wakes; `Error::Internal` if the write fails.
    pub async fn record_hook_run(&self, hook_id: &HookId, run: &HookRunRecord<'_>) -> Result<bool> {
        if let HookRunEnd::Finish(state) = run.end {
            if is_active(state) {
                return Err(Error::InvalidParams(format!(
                    "a finished run ends in a terminal state, not {}",
                    state_to_db(state)
                )));
            }
        }
        check_wakes(run.wakes)?;
        dispatch!(self, backend => backend.record_hook_run(hook_id, run).await)
    }

    /// `hook.cancel`: [`Store::finish_hook`] to `cancelled`. A run in flight
    /// on any process fails its next guarded write.
    ///
    /// # Errors
    ///
    /// As [`Store::finish_hook`].
    pub async fn cancel_hook(&self, hook_id: &HookId, wakes: Option<&str>) -> Result<bool> {
        self.finish_hook(hook_id, HookState::Cancelled, wakes).await
    }

    /// Every hook whose outbox holds wakes, oldest hook first.
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the read fails.
    pub async fn hook_pending_wakes(&self) -> Result<Vec<HookPendingWakes>> {
        dispatch!(self, backend => backend.hook_pending_wakes().await)
    }

    /// Removes the wakes with `ids` from a hook's outbox (delivered); the
    /// others stay. A missing hook is not an error.
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the write fails.
    pub async fn clear_hook_wakes(&self, hook_id: &HookId, ids: &[&str]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        dispatch!(self, backend => backend.clear_hook_wakes(hook_id, ids).await)
    }

    /// Deletes a hook's job row, for a hook whose row is about to go
    /// without a terminal write (its workspace's delete cascade), so no run
    /// is left due for it. If the hook outlives this after all (the delete
    /// fails), `jobs.reconcile-keyed` restores its row. Returns whether a
    /// row was deleted.
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the write fails.
    pub async fn drop_hook_job(&self, hook_id: &HookId) -> Result<bool> {
        dispatch!(self, backend => backend.drop_hook_job(hook_id).await)
    }

    /// Whether `agent_id`'s saved queue (`agent_queue`, not the process's
    /// in-memory copy) has an entry with id `id`: a hook wake is cleared
    /// from its outbox only once its delivery is durable, in this queue or
    /// in the owner's messages.
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the read fails.
    pub async fn agent_queue_has(&self, agent_id: &AgentId, id: &str) -> Result<bool> {
        dispatch!(self, backend => backend.agent_queue_has(agent_id, id).await)
    }
}

/// `pending_wake` with the wakes of bind `?N` appended (`SQLite`).
fn sqlite_append(param: u8) -> String {
    format!(
        "CASE WHEN ?{param} IS NULL THEN pending_wake WHEN pending_wake IS NULL THEN ?{param} \
         ELSE (SELECT json_group_array(json(value)) FROM ( \
           SELECT value FROM json_each(hook.pending_wake) \
           UNION ALL SELECT value FROM json_each(?{param}))) END"
    )
}

impl crate::SqliteStore {
    pub async fn insert_hook_with_wakes(&self, h: &Hook, wakes: Option<&str>) -> Result<()> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let mut tx = pool.begin().await.map_err(internal("insert hook begin"))?;
            crate::hook_repo::insert_hook_sqlite(&mut tx, h, wakes).await?;
            if is_active(h.state) {
                let (due_in, period) = hook_job_schedule(h);
                crate::keyed_job_repo::ensure_keyed_job_tx(
                    &mut tx,
                    HOOK_JOB_KIND,
                    &h.hook_id.0,
                    due_in,
                    Some(period),
                    None,
                )
                .await?;
            }
            tx.commit().await.map_err(internal("insert hook commit"))
        })
        .await
    }

    pub async fn claim_hook_run(&self, hook_id: &HookId) -> Result<bool> {
        let claimed = sqlx::query(
            "UPDATE hook SET state = 'running' \
             WHERE hook_id = ? AND state IN ('scheduled', 'running')",
        )
        .bind(&hook_id.0)
        .execute(self.write_pool())
        .await
        .map_err(internal("claim hook run"))?
        .rows_affected();
        Ok(claimed > 0)
    }

    pub async fn reschedule_hook(
        &self,
        hook_id: &HookId,
        next_run_at: &str,
        wakes: Option<&str>,
    ) -> Result<bool> {
        let sql = format!(
            "UPDATE hook SET state = 'scheduled', next_run_at = ?2, pending_wake = {} \
             WHERE hook_id = ?3 AND state IN ('scheduled', 'running')",
            sqlite_append(1)
        );
        let updated = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(wakes)
            .bind(next_run_at)
            .bind(&hook_id.0)
            .execute(self.write_pool())
            .await
            .map_err(internal("reschedule hook"))?
            .rows_affected();
        Ok(updated > 0)
    }

    pub async fn finish_hook(
        &self,
        hook_id: &HookId,
        state: HookState,
        wakes: Option<&str>,
    ) -> Result<bool> {
        let pool = self.write_pool().clone();
        let sql = format!(
            "UPDATE hook SET state = ?2, next_run_at = NULL, pending_wake = {} \
             WHERE hook_id = ?3 AND state IN ('scheduled', 'running')",
            sqlite_append(1)
        );
        crate::with_write_txn_retry(|| async {
            let mut tx = pool.begin().await.map_err(internal("finish hook begin"))?;
            let updated = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(wakes)
                .bind(state_to_db(state))
                .bind(&hook_id.0)
                .execute(&mut *tx)
                .await
                .map_err(internal("finish hook"))?
                .rows_affected();
            if updated > 0 {
                crate::keyed_job_repo::delete_keyed_job_tx(&mut tx, HOOK_JOB_KIND, &hook_id.0)
                    .await?;
            }
            tx.commit().await.map_err(internal("finish hook commit"))?;
            Ok(updated > 0)
        })
        .await
    }

    pub async fn record_hook_run(&self, hook_id: &HookId, run: &HookRunRecord<'_>) -> Result<bool> {
        let pool = self.write_pool().clone();
        let sql = format!(
            "UPDATE hook SET \
             run_count = CASE WHEN last_run_at IS ?1 THEN run_count ELSE run_count + 1 END, \
             last_run_at = ?1, \
             last_logs = CASE WHEN ?2 THEN ?3 ELSE last_logs END, \
             last_state = CASE WHEN ?4 THEN ?5 ELSE last_state END, \
             last_error = CASE WHEN ?6 THEN ?7 ELSE last_error END, \
             dispatch_count = MAX(dispatch_count, COALESCE(?8, dispatch_count)), \
             state = ?9, next_run_at = ?10, pending_wake = {} \
             WHERE hook_id = ?12 AND state IN ('scheduled', 'running')",
            sqlite_append(11)
        );
        let (state, next_run_at) = run.end_columns();
        crate::with_write_txn_retry(|| async {
            let mut tx = pool
                .begin()
                .await
                .map_err(internal("record hook run begin"))?;
            let updated = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(run.last_run_at)
                .bind(run.last_logs.writes())
                .bind(run.last_logs.value())
                .bind(run.last_state.writes())
                .bind(run.last_state.value())
                .bind(run.last_error.writes())
                .bind(run.last_error.value())
                .bind(run.dispatch_count)
                .bind(state)
                .bind(next_run_at)
                .bind(run.wakes)
                .bind(&hook_id.0)
                .execute(&mut *tx)
                .await
                .map_err(internal("record hook run"))?
                .rows_affected();
            if updated > 0 && run.finishes() {
                crate::keyed_job_repo::delete_keyed_job_tx(&mut tx, HOOK_JOB_KIND, &hook_id.0)
                    .await?;
            }
            tx.commit()
                .await
                .map_err(internal("record hook run commit"))?;
            Ok(updated > 0)
        })
        .await
    }

    pub async fn hook_pending_wakes(&self) -> Result<Vec<HookPendingWakes>> {
        let rows = sqlx::query(
            "SELECT hook_id, agent_id, workspace_id, pending_wake FROM hook \
             WHERE pending_wake IS NOT NULL ORDER BY created_at, hook_id",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(internal("list pending hook wakes"))?;
        Ok(rows
            .into_iter()
            .map(|r| HookPendingWakes {
                hook_id: HookId(r.get("hook_id")),
                agent_id: AgentId(r.get("agent_id")),
                workspace_id: WorkspaceId(r.get("workspace_id")),
                wakes: r.get("pending_wake"),
            })
            .collect())
    }

    pub async fn clear_hook_wakes(&self, hook_id: &HookId, ids: &[&str]) -> Result<()> {
        let ids = serde_json::to_string(ids)
            .map_err(|e| Error::Internal(format!("encode hook wake ids: {e}")))?;
        sqlx::query(
            "UPDATE hook SET pending_wake = ( \
               SELECT CASE WHEN COUNT(*) = 0 THEN NULL ELSE json_group_array(json(value)) END \
               FROM json_each(hook.pending_wake) \
               WHERE json_extract(value, '$.id') NOT IN (SELECT value FROM json_each(?1))) \
             WHERE hook_id = ?2 AND pending_wake IS NOT NULL",
        )
        .bind(ids)
        .bind(&hook_id.0)
        .execute(self.write_pool())
        .await
        .map_err(internal("clear hook wakes"))?;
        Ok(())
    }

    pub async fn agent_queue_has(&self, agent_id: &AgentId, id: &str) -> Result<bool> {
        sqlx::query_scalar::<_, i64>(
            "SELECT EXISTS(SELECT 1 FROM agent_queue WHERE agent_id = ? AND id = ?)",
        )
        .bind(&agent_id.0)
        .bind(id)
        .fetch_one(self.read_pool())
        .await
        .map(|found| found != 0)
        .map_err(internal("read agent queue entry"))
    }

    pub async fn drop_hook_job(&self, hook_id: &HookId) -> Result<bool> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let mut tx = pool
                .begin()
                .await
                .map_err(internal("drop hook job begin"))?;
            let deleted =
                crate::keyed_job_repo::delete_keyed_job_tx(&mut tx, HOOK_JOB_KIND, &hook_id.0)
                    .await?;
            tx.commit()
                .await
                .map_err(internal("drop hook job commit"))?;
            Ok(deleted)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hook(next: Option<&str>, expires: Option<&str>, delay_ms: i64) -> Hook {
        Hook {
            hook_id: HookId("h".into()),
            workspace_id: WorkspaceId("w".into()),
            agent_id: AgentId("a".into()),
            name: "h".into(),
            code: String::new(),
            delay_ms,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: String::new(),
            last_run_at: None,
            next_run_at: next.map(str::to_owned),
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: expires.map(str::to_owned),
            perpetual: false,
            dispatch_count: 0,
        }
    }

    fn iso(offset: time::Duration) -> String {
        (OffsetDateTime::now_utc() + offset)
            .format(&Rfc3339)
            .unwrap()
    }

    #[test]
    fn a_hook_row_is_due_at_its_next_run_capped_at_its_expiry() {
        let (due, period) = hook_job_schedule(&hook(
            Some(&iso(time::Duration::minutes(10))),
            Some(&iso(time::Duration::minutes(5))),
            30_000,
        ));
        assert!(due <= Duration::from_secs(300) && due > Duration::from_secs(290));
        assert_eq!(period, Duration::from_secs(30));

        let (due, period) = hook_job_schedule(&hook(None, None, 0));
        assert_eq!(due, Duration::ZERO, "no next run and no delay: due now");
        assert_eq!(period, HOOK_JOB_FALLBACK_PERIOD);

        let (due, _) = hook_job_schedule(&hook(None, None, 30_000));
        assert_eq!(due, Duration::from_secs(30), "no next run: a fresh delay");

        let (due, _) = hook_job_schedule(&hook(Some(&iso(-time::Duration::minutes(1))), None, 1));
        assert_eq!(due, Duration::ZERO, "overdue: due now");
    }

    /// The reconcile SQL spells [`JOB_DELAY_MAX`] out (milliseconds, and
    /// `3650 days` on Postgres): keep them in step.
    #[test]
    fn the_reconcile_caps_match_the_job_delay_max() {
        assert_eq!(JOB_DELAY_MAX.as_millis(), 315_360_000_000);
        assert_eq!(JOB_DELAY_MAX, Duration::from_secs(3650 * 86_400));
        for sql in [
            HOOK_KEYED_KIND.sqlite.insert_missing,
            HOOK_KEYED_KIND.postgres.insert_missing,
        ] {
            assert_eq!(
                sql.matches("315360000000").count(),
                if sql.contains("$1") { 1 } else { 2 }
            );
        }
        assert!(HOOK_KEYED_KIND
            .postgres
            .insert_missing
            .contains("interval '3650 days'"));
    }

    #[test]
    fn wakes_must_be_an_array_of_objects_with_ids() {
        assert!(check_wakes(None).is_ok());
        assert!(check_wakes(Some(r#"[{"id":"a"}]"#)).is_ok());
        assert!(check_wakes(Some(r#"{"id":"a"}"#)).is_err());
        assert!(check_wakes(Some(r#"[{"no":"id"}]"#)).is_err());
        assert!(check_wakes(Some("not json")).is_err());
    }
}
