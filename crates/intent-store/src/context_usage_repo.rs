//! Per-agent context state (intent-hq/intent#10787): the latest ACP
//! `usage_update` occupancy (`used`/`size`) and whether the adapter
//! advertised a `compact` command, so `AgentLite.contextUsage`, its cache
//! expiry and `compactable` survive a daemon restart. One latest-wins row per
//! agent; rows go with the agent (`ON DELETE CASCADE`).

use intent_core::{AgentId, Error, Result};
use sqlx::Row;

use crate::Store;

/// The latest `usage_update` occupancy of one agent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredContextUsage {
    pub used: u64,
    pub size: u64,
    pub updated_at: String,
}

/// One persisted per-agent context-state row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentContextUsageRow {
    pub agent_id: AgentId,
    pub usage: Option<StoredContextUsage>,
    pub compactable: bool,
}

pub(crate) fn to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

pub(crate) fn row_from_parts(
    agent_id: String,
    used: Option<i64>,
    size: Option<i64>,
    updated_at: Option<String>,
    compactable: bool,
) -> AgentContextUsageRow {
    let usage = match (used, size, updated_at) {
        (Some(used), Some(size), Some(updated_at)) => Some(StoredContextUsage {
            used: u64::try_from(used).unwrap_or(0),
            size: u64::try_from(size).unwrap_or(0),
            updated_at,
        }),
        _ => None,
    };
    AgentContextUsageRow {
        agent_id: AgentId::from(agent_id),
        usage,
        compactable,
    }
}

impl Store {
    /// Replace the agent's context-state row.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the write fails (for example, the agent
    /// does not exist).
    pub async fn upsert_agent_context_usage(&self, row: &AgentContextUsageRow) -> Result<()> {
        dispatch!(self, backend => backend.upsert_agent_context_usage(row).await)
    }

    /// Drop the agent's context-state row. Deleting a missing row succeeds.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the write fails.
    pub async fn delete_agent_context_usage(&self, agent_id: &AgentId) -> Result<()> {
        dispatch!(self, backend => backend.delete_agent_context_usage(agent_id).await)
    }

    /// Every persisted context-state row (startup hydration).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the read fails.
    pub async fn list_agent_context_usages(&self) -> Result<Vec<AgentContextUsageRow>> {
        dispatch!(self, backend => backend.list_agent_context_usages().await)
    }
}

impl crate::SqliteStore {
    pub async fn upsert_agent_context_usage(&self, row: &AgentContextUsageRow) -> Result<()> {
        let usage = row.usage.as_ref();
        sqlx::query(
            "INSERT INTO agent_context_usage (agent_id, used, size, updated_at, compactable) \
             VALUES (?, ?, ?, ?, ?) \
             ON CONFLICT(agent_id) DO UPDATE SET used = excluded.used, \
             size = excluded.size, updated_at = excluded.updated_at, \
             compactable = excluded.compactable",
        )
        .bind(row.agent_id.as_str())
        .bind(usage.map(|u| to_i64(u.used)))
        .bind(usage.map(|u| to_i64(u.size)))
        .bind(usage.map(|u| u.updated_at.as_str()))
        .bind(row.compactable)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("upsert agent_context_usage failed: {e}")))?;
        Ok(())
    }

    pub async fn delete_agent_context_usage(&self, agent_id: &AgentId) -> Result<()> {
        sqlx::query("DELETE FROM agent_context_usage WHERE agent_id = ?")
            .bind(agent_id.as_str())
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("delete agent_context_usage failed: {e}")))?;
        Ok(())
    }

    pub async fn list_agent_context_usages(&self) -> Result<Vec<AgentContextUsageRow>> {
        let rows = sqlx::query(
            "SELECT agent_id, used, size, updated_at, compactable FROM agent_context_usage",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list agent_context_usage failed: {e}")))?;
        rows.into_iter()
            .map(|r| {
                let decode =
                    |e: sqlx::Error| Error::Internal(format!("decode agent_context_usage: {e}"));
                Ok(row_from_parts(
                    r.try_get("agent_id").map_err(decode)?,
                    r.try_get("used").map_err(decode)?,
                    r.try_get("size").map_err(decode)?,
                    r.try_get("updated_at").map_err(decode)?,
                    r.try_get("compactable").map_err(decode)?,
                ))
            })
            .collect()
    }
}
