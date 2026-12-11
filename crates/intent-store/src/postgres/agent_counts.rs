//! The tenant owner's agent counts (Postgres): the one
//! `tenant_agent_counts` row of the tenant. See `agent_counts_repo.rs` for
//! the rules.
//!
//! The write runs under the owner-only writer (`begin_owner_write`): the
//! writer lock, then the tenant lease compared with this process's claim, so
//! only the live owner writes, and it records that lease's id and token. The
//! read returns the counts only while the same lease is still the live
//! tenant lease and the row has not expired; every time is the database
//! clock.

use intent_core::Result;

use super::{db, PgStore, WriteTx};
use crate::agent_counts_repo::AgentCounts;

fn count(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn counted(n: i64) -> u64 {
    u64::try_from(n).unwrap_or(0)
}

impl PgStore {
    pub(crate) async fn publish_agent_counts(
        &self,
        counts: AgentCounts,
        fresh_for: std::time::Duration,
    ) -> Result<bool> {
        let fresh_ms = crate::lease_repo::ttl_millis(fresh_for)?;
        let mut tx: WriteTx = self.begin_owner_write().await?;
        let written = sqlx::query(
            "INSERT INTO tenant_agent_counts \
               (tenant_id, lease_id, token, agents, max_agents, busy_agents, updated_at, expires_at) \
             SELECT l.tenant_id, l.lease_id, l.token, $2, $3, $4, clock_timestamp(), \
                    clock_timestamp() + $5::bigint * interval '1 millisecond' \
             FROM lease l \
             WHERE l.tenant_id = $1 AND l.scope = 'tenant' AND l.lease_key = '' \
               AND l.lease_id IS NOT NULL AND l.expires_at > clock_timestamp() \
             ON CONFLICT (tenant_id) DO UPDATE SET \
               lease_id = EXCLUDED.lease_id, token = EXCLUDED.token, \
               agents = EXCLUDED.agents, max_agents = EXCLUDED.max_agents, \
               busy_agents = EXCLUDED.busy_agents, updated_at = EXCLUDED.updated_at, \
               expires_at = EXCLUDED.expires_at",
        )
        .bind(self.tenant())
        .bind(count(counts.agents))
        .bind(count(counts.max_agents))
        .bind(count(counts.busy_agents))
        .bind(fresh_ms)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected()
            == 1;
        tx.commit().await.map_err(db)?;
        Ok(written)
    }

    pub(crate) async fn owner_agent_counts(&self) -> Result<Option<AgentCounts>> {
        let mut tx = self.begin().await?;
        let row: Option<(i64, i64, i64)> = sqlx::query_as(
            "SELECT c.agents, c.max_agents, c.busy_agents \
             FROM tenant_agent_counts c \
             JOIN lease l ON l.tenant_id = $1 AND l.scope = 'tenant' \
               AND l.lease_key = '' AND l.lease_id = c.lease_id AND l.token = c.token \
             WHERE c.tenant_id = $1 AND c.expires_at > clock_timestamp() \
               AND l.expires_at > clock_timestamp()",
        )
        .bind(self.tenant())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(row.map(|(agents, max_agents, busy_agents)| AgentCounts {
            agents: counted(agents),
            max_agents: counted(max_agents),
            busy_agents: counted(busy_agents),
        }))
    }
}
