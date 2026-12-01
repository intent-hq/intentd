//! Bounded Assistant identity projection; no transcripts, mutation or schema changes.
use crate::{SqliteStore, Store};
use intent_core::{AgentId, Error, Result, WorkspaceId};
use sqlx::Row;

impl Store {
    /// At most two eligible Assistant ids (one when explicitly selected).
    ///
    /// # Errors
    /// Returns a storage error when the bounded read fails.
    pub async fn assistant_candidates(&self, selected: Option<&AgentId>) -> Result<Vec<AgentId>> {
        dispatch!(self, backend => backend.assistant_candidates(selected).await)
    }
}

impl SqliteStore {
    pub async fn assistant_candidates(&self, selected: Option<&AgentId>) -> Result<Vec<AgentId>> {
        let selected = selected.map(|id| id.0.as_str());
        let rows = sqlx::query(
            "SELECT id FROM agent_session WHERE workspace_id = ? \
             AND parent_agent_id IS NULL AND is_background = 0 AND retired_at IS NULL \
             AND COALESCE(specialist, json_extract(metadata, '$.specialist')) = 'chief-of-staff' \
             AND (? IS NULL OR id = ?) LIMIT 2",
        )
        .bind(WorkspaceId::chief().0)
        .bind(selected)
        .bind(selected)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("Assistant identity read failed: {e}")))?;
        rows.iter()
            .map(|row| {
                row.try_get::<String, _>("id")
                    .map(AgentId)
                    .map_err(|e| Error::Internal(format!("Assistant identity row failed: {e}")))
            })
            .collect()
    }
}
