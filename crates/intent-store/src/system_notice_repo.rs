//! In-place update of a transcript-only `system` notice row
//! (intent-hq/intent#10787): a `context_compaction` notice is written as
//! `running` when the compaction starts and rewritten under the same id with
//! its terminal status. Only `system` rows qualify, so no user or assistant
//! row (and no preview, unread or `updatedAt` column) can change through it.

use intent_core::{AgentId, Error, Result};

use crate::Store;

/// The encoded `content` and `metadata` columns of a notice row.
pub(crate) fn notice_columns(
    content: &serde_json::Value,
    metadata: &serde_json::Value,
) -> Result<(String, String)> {
    if crate::message_payload::needs_extraction(content) {
        return Err(Error::InvalidParams(
            "a system notice row carries text blocks only".to_string(),
        ));
    }
    let content = serde_json::to_string(content)
        .map_err(|e| Error::Internal(format!("encode notice content failed: {e}")))?;
    let metadata = serde_json::to_string(metadata)
        .map_err(|e| Error::Internal(format!("encode notice metadata failed: {e}")))?;
    Ok((content, metadata))
}

impl Store {
    /// Replace the `content` and `metadata` of the agent's `system` row
    /// `message_id`. Returns `false` when no such `system` row exists (an
    /// unknown id, another agent's row, or a non-`system` row).
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidParams` when `content` holds a block that
    /// would need an externalized payload, and `Error::Internal` when the
    /// encode or the write fails.
    pub async fn update_agent_system_notice(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        content: &serde_json::Value,
        metadata: &serde_json::Value,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.update_agent_system_notice(agent_id, message_id, content, metadata).await)
    }
}

impl crate::SqliteStore {
    pub async fn update_agent_system_notice(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        content: &serde_json::Value,
        metadata: &serde_json::Value,
    ) -> Result<bool> {
        let (content, metadata) = notice_columns(content, metadata)?;
        let done = sqlx::query(
            "UPDATE agent_message SET content = ?, metadata = ? \
             WHERE id = ? AND agent_id = ? AND role = 'system'",
        )
        .bind(&content)
        .bind(&metadata)
        .bind(message_id)
        .bind(agent_id.as_str())
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("update system notice failed: {e}")))?;
        Ok(done.rows_affected() > 0)
    }
}
