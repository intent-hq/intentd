//! Tenant-bound counterpart of the bounded `SQLite` Assistant identity read.
use super::{db, PgStore};
use intent_core::{AgentId, Result, WorkspaceId};
use sqlx::Row;

impl PgStore {
    pub async fn assistant_candidates(&self, selected: Option<&AgentId>) -> Result<Vec<AgentId>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT id FROM agent_session WHERE tenant_id = $1 AND workspace_id = $2 \
             AND parent_agent_id IS NULL AND is_background = 0 AND retired_at IS NULL \
             AND COALESCE(specialist, SQLITE_JSON_EXTRACT(metadata, '$.specialist')) = 'chief-of-staff' \
             AND ($3::text IS NULL OR id = $3) LIMIT 2",
        )
        .bind(self.tenant())
        .bind(WorkspaceId::chief().0)
        .bind(selected.map(|id| id.0.as_str()))
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        rows.iter()
            .map(|row| row.try_get::<String, _>("id").map(AgentId).map_err(db))
            .collect()
    }
}
