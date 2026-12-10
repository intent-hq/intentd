//! The shared forge-call budget (Postgres). Mirrors `forge_budget_repo.rs`,
//! which states the rules. A write locks the tenant's row
//! (`SELECT … FOR UPDATE`) in an owner write, applies the pure transition
//! at the database clock and writes the row back, so the processes of a
//! tenant serialize on it.

use intent_core::Result;
use sqlx::Row;

use super::{db, PgStore, WriteTx};
use crate::forge_budget_repo::{BudgetAnswer, BudgetOp, BudgetRow, ForgeBudgetStatus};

/// Creates tenant $1's budget row $2 empty (refilled at the epoch, so its
/// first refill fills it) when it is missing, so the lock below always has
/// a row to lock: two first writes then serialize instead of both starting
/// from an empty row.
const ENSURE_SQL: &str = "INSERT INTO forge_budget (tenant_id, forge_key, tokens, refilled_at) \
     VALUES ($1, $2, 0, to_timestamp(0)) ON CONFLICT (tenant_id, forge_key) DO NOTHING";

/// Tenant $1's budget row $2 in Unix milliseconds, with the database clock,
/// locked for the write.
const LOCK_SQL: &str = "SELECT tokens, \
     (extract(epoch FROM refilled_at) * 1000)::bigint AS refilled_at, \
     (extract(epoch FROM paused_until) * 1000)::bigint AS paused_until, \
     pause_early_lift, \
     (extract(epoch FROM probed_at) * 1000)::bigint AS probed_at, \
     (extract(epoch FROM probe_claimed_at) * 1000)::bigint AS probe_claimed_at, \
     probe_remaining, probe_limit, \
     (extract(epoch FROM probe_reset_at) * 1000)::bigint AS probe_reset_at, \
     waiting_cost, \
     (extract(epoch FROM waiting_since) * 1000)::bigint AS waiting_since, \
     (extract(epoch FROM waiting_until) * 1000)::bigint AS waiting_until \
     FROM forge_budget WHERE tenant_id = $1 AND forge_key = $2 FOR UPDATE";

/// Tenant $1's budget row $2 in Unix milliseconds, with the database clock,
/// a plain read.
const STATUS_SQL: &str = "SELECT tokens, \
     (extract(epoch FROM refilled_at) * 1000)::bigint AS refilled_at, \
     (extract(epoch FROM paused_until) * 1000)::bigint AS paused_until, \
     pause_early_lift, \
     (extract(epoch FROM probed_at) * 1000)::bigint AS probed_at, \
     (extract(epoch FROM probe_claimed_at) * 1000)::bigint AS probe_claimed_at, \
     probe_remaining, probe_limit, \
     (extract(epoch FROM probe_reset_at) * 1000)::bigint AS probe_reset_at, \
     waiting_cost, \
     (extract(epoch FROM waiting_since) * 1000)::bigint AS waiting_since, \
     (extract(epoch FROM waiting_until) * 1000)::bigint AS waiting_until, \
     (extract(epoch FROM clock_timestamp()) * 1000)::bigint AS now_ms \
     FROM forge_budget WHERE tenant_id = $1 AND forge_key = $2";

/// The database clock in Unix milliseconds.
const NOW_SQL: &str = "SELECT (extract(epoch FROM clock_timestamp()) * 1000)::bigint";

/// Writes tenant $1's budget row $2; times $4, $5, $7, $8, $11, $13 and $14
/// are Unix milliseconds (NULL stays NULL).
const UPSERT_SQL: &str = "INSERT INTO forge_budget (tenant_id, forge_key, tokens, refilled_at, \
     paused_until, pause_early_lift, probed_at, probe_claimed_at, probe_remaining, probe_limit, \
     probe_reset_at, waiting_cost, waiting_since, waiting_until, updated_at) VALUES ($1, $2, $3, \
     to_timestamp(0) + $4::bigint * interval '1 millisecond', \
     to_timestamp(0) + $5::bigint * interval '1 millisecond', $6, \
     to_timestamp(0) + $7::bigint * interval '1 millisecond', \
     to_timestamp(0) + $8::bigint * interval '1 millisecond', $9, $10, \
     to_timestamp(0) + $11::bigint * interval '1 millisecond', $12, \
     to_timestamp(0) + $13::bigint * interval '1 millisecond', \
     to_timestamp(0) + $14::bigint * interval '1 millisecond', clock_timestamp()) \
     ON CONFLICT (tenant_id, forge_key) DO UPDATE SET tokens = excluded.tokens, \
     refilled_at = excluded.refilled_at, paused_until = excluded.paused_until, \
     pause_early_lift = excluded.pause_early_lift, probed_at = excluded.probed_at, \
     probe_claimed_at = excluded.probe_claimed_at, \
     probe_remaining = excluded.probe_remaining, probe_limit = excluded.probe_limit, \
     probe_reset_at = excluded.probe_reset_at, waiting_cost = excluded.waiting_cost, \
     waiting_since = excluded.waiting_since, waiting_until = excluded.waiting_until, \
     updated_at = excluded.updated_at";

fn internal(what: &'static str) -> impl Fn(sqlx::Error) -> intent_core::Error {
    move |e| intent_core::Error::Internal(format!("{what} failed: {e}"))
}

fn row_from_pg(r: &sqlx::postgres::PgRow) -> BudgetRow {
    BudgetRow {
        tokens: r.get("tokens"),
        refilled_at_ms: r.get("refilled_at"),
        paused_until_ms: r.get("paused_until"),
        pause_early_lift: r.get("pause_early_lift"),
        probed_at_ms: r.get("probed_at"),
        probe_claimed_at_ms: r.get("probe_claimed_at"),
        probe_remaining: r.get("probe_remaining"),
        probe_limit: r.get("probe_limit"),
        probe_reset_at_ms: r.get("probe_reset_at"),
        waiting_cost: r.get("waiting_cost"),
        waiting_since_ms: r.get("waiting_since"),
        waiting_until_ms: r.get("waiting_until"),
    }
}

impl PgStore {
    pub(crate) async fn forge_budget_write(
        &self,
        key: &str,
        op: &BudgetOp<'_>,
    ) -> Result<BudgetAnswer> {
        let mut tx: WriteTx = self.begin_owner_write().await?;
        sqlx::query(ENSURE_SQL)
            .bind(self.tenant())
            .bind(key)
            .execute(&mut *tx)
            .await
            .map_err(internal("forge budget create"))?;
        let row = sqlx::query(LOCK_SQL)
            .bind(self.tenant())
            .bind(key)
            .fetch_one(&mut *tx)
            .await
            .map_err(internal("forge budget read"))?;
        let now: i64 = sqlx::query_scalar(NOW_SQL)
            .fetch_one(&mut *tx)
            .await
            .map_err(internal("forge budget clock"))?;
        let mut budget = row_from_pg(&row);
        let before = budget;
        let answer = op.apply(&mut budget, now);
        if budget != before {
            sqlx::query(UPSERT_SQL)
                .bind(self.tenant())
                .bind(key)
                .bind(budget.tokens)
                .bind(budget.refilled_at_ms)
                .bind(budget.paused_until_ms)
                .bind(budget.pause_early_lift)
                .bind(budget.probed_at_ms)
                .bind(budget.probe_claimed_at_ms)
                .bind(budget.probe_remaining)
                .bind(budget.probe_limit)
                .bind(budget.probe_reset_at_ms)
                .bind(budget.waiting_cost)
                .bind(budget.waiting_since_ms)
                .bind(budget.waiting_until_ms)
                .execute(&mut *tx)
                .await
                .map_err(internal("forge budget write"))?;
        }
        if let Some(sync) = op.monitor_sync(key, &answer) {
            super::pr_monitors::sync_monitor_pause_on(&mut tx, self.tenant(), &sync).await?;
        }
        tx.commit().await.map_err(db)?;
        Ok(answer)
    }

    pub(crate) async fn forge_budget_status(&self, key: &str) -> Result<Option<ForgeBudgetStatus>> {
        let mut tx = self.begin().await?;
        let row = sqlx::query(STATUS_SQL)
            .bind(self.tenant())
            .bind(key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(internal("forge budget status"))?;
        tx.commit().await.map_err(db)?;
        Ok(row.map(|r| row_from_pg(&r).status(r.get("now_ms"))))
    }
}
