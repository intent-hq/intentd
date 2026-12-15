//! Once-per-PR-wait advisory-wake markers: one row per (parent, child) pair
//! recording that the parent already received the advisory wake for the
//! child's current PR-monitor wait. Consulted by completion-watch delivery so
//! monitoring idles in one wait stay silent; cleared when the wait ends — at
//! the child's genuine settlement (completion/failure/deletion) or when the
//! child goes idle with no active PR monitor — so the child's NEXT PR wait
//! may advise the still-armed watchers again. The row also keeps the PRs
//! (`owner/repo#number`) the period's advisories covered, so a PR the child
//! starts monitoring within the same wait advises once more.

use intent_core::{AgentId, Error, Result};

use crate::Store;

/// A stored advisory-delivered marker for one (parent, child) pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvisoryWakeDelivery {
    /// The PRs (`owner/repo#number`) the advisories of the current wait
    /// covered. `None` on a row written before the column existed, or when
    /// the stored value does not parse.
    pub advised_prs: Option<Vec<String>>,
}

pub(crate) fn encode_advised_prs(prs: &[String]) -> String {
    serde_json::to_string(prs).expect("serialize advised PRs")
}

pub(crate) fn decode_advised_prs(raw: Option<&str>) -> Option<Vec<String>> {
    let raw = raw?;
    match serde_json::from_str(raw) {
        Ok(prs) => Some(prs),
        Err(e) => {
            tracing::warn!(error = %e, "unreadable advisory_wake_delivery.advised_prs; treating the row as legacy");
            None
        }
    }
}

impl Store {
    /// Record (or refresh) the advisory-delivered marker for the pair, with
    /// the PRs the period's advisories now cover.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn record_advisory_wake_delivery(
        &self,
        parent_agent_id: &AgentId,
        child_agent_id: &AgentId,
        delivered_at: &str,
        advised_prs: &[String],
    ) -> Result<()> {
        dispatch!(self, backend => backend.record_advisory_wake_delivery(parent_agent_id, child_agent_id, delivered_at, advised_prs).await)
    }

    /// The advisory-delivered marker for the pair, if one stands.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_advisory_wake_delivery(
        &self,
        parent_agent_id: &AgentId,
        child_agent_id: &AgentId,
    ) -> Result<Option<AdvisoryWakeDelivery>> {
        dispatch!(self, backend => backend.get_advisory_wake_delivery(parent_agent_id, child_agent_id).await)
    }

    /// Whether an advisory-delivered marker stands for the pair.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn has_advisory_wake_delivery(
        &self,
        parent_agent_id: &AgentId,
        child_agent_id: &AgentId,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.has_advisory_wake_delivery(parent_agent_id, child_agent_id).await)
    }

    /// Clear the advisory-delivered marker for the pair (the child's genuine
    /// completion/failure/deletion wake delivered — the waiting period is
    /// over).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn clear_advisory_wake_delivery(
        &self,
        parent_agent_id: &AgentId,
        child_agent_id: &AgentId,
    ) -> Result<()> {
        dispatch!(self, backend => backend.clear_advisory_wake_delivery(parent_agent_id, child_agent_id).await)
    }

    /// Clear every advisory-delivered marker naming `child_agent_id` as the
    /// child: its genuine settlement — or a real turn start (the child left
    /// monitoring-idle, so the current waiting period is over) — ends the
    /// waiting period for EVERY advised parent, whether or not any still
    /// holds an armed watch (a parent that never re-armed after the advisory
    /// has no watch to clear through).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn clear_advisory_wake_deliveries_for_child(
        &self,
        child_agent_id: &AgentId,
    ) -> Result<()> {
        dispatch!(self, backend => backend.clear_advisory_wake_deliveries_for_child(child_agent_id).await)
    }

    /// Batched [`Store::clear_advisory_wake_deliveries_for_child`]: clear the
    /// markers naming ANY of `child_agent_ids` as the child in ONE `IN`-list
    /// statement per 32 000 ids (the workspace-delete sweep —
    /// intent-hq/monorepo#4130 — settles every session at once, so the
    /// per-child clear would otherwise cost one statement per agent). No-op
    /// on an empty list.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn clear_advisory_wake_deliveries_for_children(
        &self,
        child_agent_ids: &[AgentId],
    ) -> Result<()> {
        dispatch!(self, backend => backend.clear_advisory_wake_deliveries_for_children(child_agent_ids).await)
    }
}

impl crate::SqliteStore {
    pub async fn record_advisory_wake_delivery(
        &self,
        parent_agent_id: &AgentId,
        child_agent_id: &AgentId,
        delivered_at: &str,
        advised_prs: &[String],
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO advisory_wake_delivery (
                parent_agent_id, child_agent_id, delivered_at, advised_prs
            ) VALUES (?,?,?,?)
            ON CONFLICT(parent_agent_id, child_agent_id) DO UPDATE SET
                delivered_at = excluded.delivered_at,
                advised_prs = excluded.advised_prs",
        )
        .bind(&parent_agent_id.0)
        .bind(&child_agent_id.0)
        .bind(delivered_at)
        .bind(encode_advised_prs(advised_prs))
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("record advisory_wake_delivery failed: {e}")))?;
        Ok(())
    }

    pub async fn get_advisory_wake_delivery(
        &self,
        parent_agent_id: &AgentId,
        child_agent_id: &AgentId,
    ) -> Result<Option<AdvisoryWakeDelivery>> {
        let row: Option<(Option<String>,)> = sqlx::query_as(
            "SELECT advised_prs FROM advisory_wake_delivery \
             WHERE parent_agent_id = ? AND child_agent_id = ?",
        )
        .bind(&parent_agent_id.0)
        .bind(&child_agent_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get advisory_wake_delivery failed: {e}")))?;
        Ok(row.map(|(raw,)| AdvisoryWakeDelivery {
            advised_prs: decode_advised_prs(raw.as_deref()),
        }))
    }

    pub async fn has_advisory_wake_delivery(
        &self,
        parent_agent_id: &AgentId,
        child_agent_id: &AgentId,
    ) -> Result<bool> {
        let row = sqlx::query(
            "SELECT 1 FROM advisory_wake_delivery \
             WHERE parent_agent_id = ? AND child_agent_id = ?",
        )
        .bind(&parent_agent_id.0)
        .bind(&child_agent_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get advisory_wake_delivery failed: {e}")))?;
        Ok(row.is_some())
    }

    pub async fn clear_advisory_wake_delivery(
        &self,
        parent_agent_id: &AgentId,
        child_agent_id: &AgentId,
    ) -> Result<()> {
        sqlx::query(
            "DELETE FROM advisory_wake_delivery \
             WHERE parent_agent_id = ? AND child_agent_id = ?",
        )
        .bind(&parent_agent_id.0)
        .bind(&child_agent_id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("clear advisory_wake_delivery failed: {e}")))?;
        Ok(())
    }

    pub async fn clear_advisory_wake_deliveries_for_child(
        &self,
        child_agent_id: &AgentId,
    ) -> Result<()> {
        sqlx::query("DELETE FROM advisory_wake_delivery WHERE child_agent_id = ?")
            .bind(&child_agent_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| {
                Error::Internal(format!("clear advisory_wake_delivery by child failed: {e}"))
            })?;
        Ok(())
    }

    pub async fn clear_advisory_wake_deliveries_for_children(
        &self,
        child_agent_ids: &[AgentId],
    ) -> Result<()> {
        const IDS_PER_STATEMENT: usize = 32_000;
        for chunk in child_agent_ids.chunks(IDS_PER_STATEMENT) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "DELETE FROM advisory_wake_delivery WHERE child_agent_id IN ({placeholders})"
            );
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
            for id in chunk {
                query = query.bind(&id.0);
            }
            query.execute(self.write_pool()).await.map_err(|e| {
                Error::Internal(format!(
                    "clear advisory_wake_delivery by children failed: {e}"
                ))
            })?;
        }
        Ok(())
    }
}
