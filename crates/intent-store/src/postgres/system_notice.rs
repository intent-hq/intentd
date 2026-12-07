//! In-place update of a transcript-only `system` notice row (Postgres).
//! Mirrors `system_notice_repo.rs`.

use intent_core::{AgentId, Result};

use super::{db, PgStore};
use crate::system_notice_repo::notice_columns;

impl PgStore {
    pub async fn update_agent_system_notice(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        content: &serde_json::Value,
        metadata: &serde_json::Value,
    ) -> Result<bool> {
        let (content, metadata) = notice_columns(content, metadata)?;
        let mut tx = self.begin_write().await?;
        let done = sqlx::query(
            "UPDATE agent_message SET content = $1, metadata = $2 \
             WHERE tenant_id = $3 AND id = $4 AND agent_id = $5 AND role = 'system'",
        )
        .bind(&content)
        .bind(&metadata)
        .bind(self.tenant())
        .bind(message_id)
        .bind(agent_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(done.rows_affected() > 0)
    }
}
