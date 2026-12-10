//! Hooks as keyed jobs (Postgres). Mirrors `hook_job_repo.rs`, which states
//! the rules. Every write is a hook write (`begin_write`), so it takes the
//! handle's fence as the other hook writes do.

use intent_core::{AgentId, Error, Hook, HookId, HookState, Result, WorkspaceId};
use sqlx::Row;

use super::{db, PgStore, WriteTx};
use crate::hook_job_repo::{hook_job_schedule, HookPendingWakes, HookRunRecord, HOOK_JOB_KIND};
use crate::hook_repo::state_to_db;

const HOOK_INSERT_COLUMNS: &str = "hook_id, workspace_id, agent_id, name, code, delay_ms, state, \
    created_at, last_run_at, next_run_at, run_count, last_error, last_logs, last_state, \
    expires_at, perpetual, dispatch_count, cron, run_at, pending_wake";

/// `pending_wake` with the wakes of bind `$N` appended.
fn append(param: u8) -> String {
    format!(
        "CASE WHEN ${param}::text IS NULL THEN pending_wake \
         WHEN pending_wake IS NULL THEN ${param}::text \
         ELSE (pending_wake::jsonb || ${param}::jsonb)::text END"
    )
}

fn internal(what: &'static str) -> impl Fn(sqlx::Error) -> Error {
    move |e| Error::Internal(format!("{what} failed: {e}"))
}

impl PgStore {
    pub async fn insert_hook_with_wakes(&self, h: &Hook, wakes: Option<&str>) -> Result<()> {
        let sql = format!(
            "INSERT INTO hook (tenant_id, {HOOK_INSERT_COLUMNS}) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, \
             $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)"
        );
        let mut tx: WriteTx = self.begin_write().await?;
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(self.tenant())
            .bind(&h.hook_id.0)
            .bind(&h.workspace_id.0)
            .bind(&h.agent_id.0)
            .bind(&h.name)
            .bind(&h.code)
            .bind(h.delay_ms)
            .bind(state_to_db(h.state))
            .bind(&h.created_at)
            .bind(&h.last_run_at)
            .bind(&h.next_run_at)
            .bind(h.run_count)
            .bind(&h.last_error)
            .bind(&h.last_logs)
            .bind(&h.last_state)
            .bind(&h.expires_at)
            .bind(i64::from(h.perpetual))
            .bind(h.dispatch_count)
            .bind(&h.cron)
            .bind(&h.run_at)
            .bind(wakes)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("insert hook failed: {e}")))?;
        if matches!(h.state, HookState::Scheduled | HookState::Running) {
            let (due_in, period) = hook_job_schedule(h);
            super::keyed_jobs::ensure_keyed_job_tx(
                &mut tx,
                self.tenant(),
                HOOK_JOB_KIND,
                &h.hook_id.0,
                due_in,
                Some(period),
                None,
            )
            .await?;
        }
        tx.commit().await.map_err(db)
    }

    pub async fn claim_hook_run(&self, hook_id: &HookId) -> Result<bool> {
        let mut tx: WriteTx = self.begin_write().await?;
        let claimed = sqlx::query(
            "UPDATE hook SET state = 'running' \
             WHERE tenant_id = $1 AND hook_id = $2 AND state IN ('scheduled', 'running')",
        )
        .bind(self.tenant())
        .bind(&hook_id.0)
        .execute(&mut *tx)
        .await
        .map_err(internal("claim hook run"))?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(claimed > 0)
    }

    pub async fn reschedule_hook(
        &self,
        hook_id: &HookId,
        next_run_at: &str,
        wakes: Option<&str>,
    ) -> Result<bool> {
        let sql = format!(
            "UPDATE hook SET state = 'scheduled', next_run_at = $3, pending_wake = {} \
             WHERE tenant_id = $1 AND hook_id = $2 AND state IN ('scheduled', 'running')",
            append(4)
        );
        let mut tx: WriteTx = self.begin_write().await?;
        let updated = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(self.tenant())
            .bind(&hook_id.0)
            .bind(next_run_at)
            .bind(wakes)
            .execute(&mut *tx)
            .await
            .map_err(internal("reschedule hook"))?
            .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(updated > 0)
    }

    pub async fn finish_hook(
        &self,
        hook_id: &HookId,
        state: HookState,
        wakes: Option<&str>,
    ) -> Result<bool> {
        let sql = format!(
            "UPDATE hook SET state = $3, next_run_at = NULL, pending_wake = {} \
             WHERE tenant_id = $1 AND hook_id = $2 AND state IN ('scheduled', 'running')",
            append(4)
        );
        let mut tx: WriteTx = self.begin_write().await?;
        let updated = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(self.tenant())
            .bind(&hook_id.0)
            .bind(state_to_db(state))
            .bind(wakes)
            .execute(&mut *tx)
            .await
            .map_err(internal("finish hook"))?
            .rows_affected();
        if updated > 0 {
            super::keyed_jobs::delete_keyed_job_tx(
                &mut tx,
                self.tenant(),
                HOOK_JOB_KIND,
                &hook_id.0,
            )
            .await?;
        }
        tx.commit().await.map_err(db)?;
        Ok(updated > 0)
    }

    pub async fn record_hook_run(&self, hook_id: &HookId, run: &HookRunRecord<'_>) -> Result<bool> {
        let sql = format!(
            "UPDATE hook SET \
             run_count = CASE WHEN last_run_at IS NOT DISTINCT FROM $3 THEN run_count ELSE run_count + 1 END, \
             last_run_at = $3, \
             last_logs = CASE WHEN $4::boolean THEN $5::text ELSE last_logs END, \
             last_state = CASE WHEN $6::boolean THEN $7::text ELSE last_state END, \
             last_error = CASE WHEN $8::boolean THEN $9::text ELSE last_error END, \
             dispatch_count = GREATEST(dispatch_count, COALESCE($10::bigint, dispatch_count)), \
             state = $11, next_run_at = $12, pending_wake = {} \
             WHERE tenant_id = $1 AND hook_id = $2 AND state IN ('scheduled', 'running')",
            append(13)
        );
        let (state, next_run_at) = run.end_columns();
        let mut tx: WriteTx = self.begin_write().await?;
        let updated = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(self.tenant())
            .bind(&hook_id.0)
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
            .execute(&mut *tx)
            .await
            .map_err(internal("record hook run"))?
            .rows_affected();
        if updated > 0 && run.finishes() {
            super::keyed_jobs::delete_keyed_job_tx(
                &mut tx,
                self.tenant(),
                HOOK_JOB_KIND,
                &hook_id.0,
            )
            .await?;
        }
        tx.commit().await.map_err(db)?;
        Ok(updated > 0)
    }

    pub async fn hook_pending_wakes(&self) -> Result<Vec<HookPendingWakes>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT hook_id, agent_id, workspace_id, pending_wake FROM hook \
             WHERE tenant_id = $1 AND pending_wake IS NOT NULL \
             ORDER BY created_at COLLATE \"C\", hook_id COLLATE \"C\"",
        )
        .bind(self.tenant())
        .fetch_all(&mut *tx)
        .await
        .map_err(internal("list pending hook wakes"))?;
        tx.commit().await.map_err(db)?;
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
        let mut tx: WriteTx = self.begin_write().await?;
        sqlx::query(
            "UPDATE hook SET pending_wake = ( \
               SELECT CASE WHEN count(*) = 0 THEN NULL \
               ELSE jsonb_agg(w.e ORDER BY w.o)::text END \
               FROM jsonb_array_elements(hook.pending_wake::jsonb) WITH ORDINALITY AS w(e, o) \
               WHERE NOT (w.e ->> 'id' = ANY($3))) \
             WHERE tenant_id = $1 AND hook_id = $2 AND pending_wake IS NOT NULL",
        )
        .bind(self.tenant())
        .bind(&hook_id.0)
        .bind(ids)
        .execute(&mut *tx)
        .await
        .map_err(internal("clear hook wakes"))?;
        tx.commit().await.map_err(db)
    }

    pub async fn agent_queue_has(&self, agent_id: &AgentId, id: &str) -> Result<bool> {
        let mut tx = self.begin().await?;
        let found: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM agent_queue \
             WHERE tenant_id = $1 AND agent_id = $2 AND id = $3)",
        )
        .bind(self.tenant())
        .bind(&agent_id.0)
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(internal("read agent queue entry"))?;
        tx.commit().await.map_err(db)?;
        Ok(found)
    }

    pub async fn drop_hook_job(&self, hook_id: &HookId) -> Result<bool> {
        let mut tx: WriteTx = self.begin_write().await?;
        let deleted = super::keyed_jobs::delete_keyed_job_tx(
            &mut tx,
            self.tenant(),
            HOOK_JOB_KIND,
            &hook_id.0,
        )
        .await?;
        tx.commit().await.map_err(db)?;
        Ok(deleted)
    }
}
