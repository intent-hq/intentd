//! Per-agent context state (Postgres). Mirrors `context_usage_repo.rs`.

use intent_core::{AgentId, Result};

use super::{db, PgStore};
use crate::context_usage_repo::{row_from_parts, to_i64};
use crate::AgentContextUsageRow;

/// `agent_id, used, size, updated_at, compactable` of one row.
type ContextUsageColumns = (String, Option<i64>, Option<i64>, Option<String>, bool);

impl PgStore {
    pub async fn upsert_agent_context_usage(&self, row: &AgentContextUsageRow) -> Result<()> {
        let usage = row.usage.as_ref();
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "INSERT INTO agent_context_usage \
             (tenant_id, agent_id, used, size, updated_at, compactable) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (tenant_id, agent_id) DO UPDATE SET used = EXCLUDED.used, \
             size = EXCLUDED.size, updated_at = EXCLUDED.updated_at, \
             compactable = EXCLUDED.compactable",
        )
        .bind(self.tenant())
        .bind(row.agent_id.as_str())
        .bind(usage.map(|u| to_i64(u.used)))
        .bind(usage.map(|u| to_i64(u.size)))
        .bind(usage.map(|u| u.updated_at.clone()))
        .bind(row.compactable)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)
    }

    pub async fn delete_agent_context_usage(&self, agent_id: &AgentId) -> Result<()> {
        let mut tx = self.begin_write().await?;
        sqlx::query("DELETE FROM agent_context_usage WHERE tenant_id = $1 AND agent_id = $2")
            .bind(self.tenant())
            .bind(agent_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)
    }

    pub async fn list_agent_context_usages(&self) -> Result<Vec<AgentContextUsageRow>> {
        let mut tx = self.begin().await?;
        let rows: Vec<ContextUsageColumns> = sqlx::query_as(
            "SELECT agent_id, used, size, updated_at, compactable FROM agent_context_usage \
             WHERE tenant_id = $1",
        )
        .bind(self.tenant())
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(rows
            .into_iter()
            .map(|(agent_id, used, size, updated_at, compactable)| {
                row_from_parts(agent_id, used, size, updated_at, compactable)
            })
            .collect())
    }
}
