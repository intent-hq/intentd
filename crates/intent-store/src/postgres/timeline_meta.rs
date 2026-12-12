//! Compact timeline classification index (`agent_message_timeline_meta`, Postgres).
//! Mirrors `timeline_meta_repo.rs`.

use intent_core::condensed_timeline::{
    classify_message_for_timeline, is_failure_echo_of, timeline_flags, AgentMessageTimelineMeta,
    TimelineEntryKind, TimelineSenderKind, TIMELINE_CLASSIFIER_VERSION,
};
use intent_core::{AgentId, AgentMessage, Result};
use serde_json::Value;

use super::{db, PgStore, WriteTx};
use crate::timeline_meta_repo::{
    decode_timeline_meta_parts, parse_optional_json, parse_stored_json,
    TIMELINE_BACKFILL_BATCH_SIZE, TIMELINE_META_COLUMNS,
};

type TimelineMetaRow = (
    String,
    i64,
    String,
    i32,
    i32,
    i32,
    i32,
    Option<String>,
    Option<i32>,
    Option<String>,
    Option<String>,
    String,
    i32,
    i32,
    Option<i64>,
);

pub(super) async fn upsert_timeline_meta_pg_tx(
    tx: &mut WriteTx,
    tenant: &str,
    meta: &AgentMessageTimelineMeta,
    raw_content: &Value,
) -> std::result::Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO agent_message_timeline_meta \
         (tenant_id, agent_id, seq, message_id, classifier_version, role, entry_kind, flags, \
          from_agent_id, sender_kind, sender_label, preview_text, created_at, \
          tool_count, thinking_count, duration_ms) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16) \
         ON CONFLICT (tenant_id, agent_id, seq) DO UPDATE SET \
          message_id = EXCLUDED.message_id, \
          classifier_version = EXCLUDED.classifier_version, \
          role = EXCLUDED.role, \
          entry_kind = EXCLUDED.entry_kind, \
          flags = EXCLUDED.flags, \
          from_agent_id = EXCLUDED.from_agent_id, \
          sender_kind = EXCLUDED.sender_kind, \
          sender_label = EXCLUDED.sender_label, \
          preview_text = EXCLUDED.preview_text, \
          created_at = EXCLUDED.created_at, \
          tool_count = EXCLUDED.tool_count, \
          thinking_count = EXCLUDED.thinking_count, \
          duration_ms = EXCLUDED.duration_ms",
    )
    .bind(tenant)
    .bind(&meta.agent_id.0)
    .bind(meta.seq)
    .bind(&meta.message_id)
    .bind(meta.classifier_version)
    .bind(meta.role.as_i32())
    .bind(meta.entry_kind.as_i32())
    .bind(i32::try_from(meta.flags).unwrap_or(0))
    .bind(meta.from_agent_id.as_deref())
    .bind(meta.sender_kind.map(TimelineSenderKind::as_i32))
    .bind(meta.sender_label.as_deref())
    .bind(meta.preview_text.as_deref())
    .bind(&meta.created_at)
    .bind(meta.tool_count)
    .bind(meta.thinking_count)
    .bind(meta.duration_ms)
    .execute(&mut **tx)
    .await?;

    if meta.entry_kind == TimelineEntryKind::NoticeTurnFailure && meta.seq > 0 {
        let prev_seq = meta.seq - 1;
        let prev: Option<(String, String)> = sqlx::query_as(
            "SELECT role, content FROM agent_message \
             WHERE tenant_id = $1 AND agent_id = $2 AND seq = $3",
        )
        .bind(tenant)
        .bind(&meta.agent_id.0)
        .bind(prev_seq)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some((prev_role, prev_content_raw)) = prev {
            let prev_content = parse_stored_json(&prev_content_raw);
            if is_failure_echo_of(&prev_role, &prev_content, raw_content) {
                let echo_bit = i32::try_from(timeline_flags::IS_FAILURE_ECHO).unwrap_or(0);
                sqlx::query(
                    "UPDATE agent_message_timeline_meta SET flags = (flags | $4) \
                     WHERE tenant_id = $1 AND agent_id = $2 AND seq = $3",
                )
                .bind(tenant)
                .bind(&meta.agent_id.0)
                .bind(prev_seq)
                .bind(echo_bit)
                .execute(&mut **tx)
                .await?;
            }
        }
    }
    Ok(())
}

impl PgStore {
    pub async fn ensure_agent_timeline_meta(&self, agent_id: &AgentId) -> Result<usize> {
        let mut rtx = self.begin().await?;
        let stats: (i64, i64, i64, i32, i64) = sqlx::query_as(
            "SELECT \
               (SELECT COUNT(*) FROM agent_message WHERE tenant_id = $1 AND agent_id = $2), \
               (SELECT COALESCE(MAX(seq), -1) FROM agent_message WHERE tenant_id = $1 AND agent_id = $2), \
               (SELECT COUNT(*) FROM agent_message_timeline_meta WHERE tenant_id = $1 AND agent_id = $2), \
               (SELECT COALESCE(MIN(classifier_version), 0) FROM agent_message_timeline_meta WHERE tenant_id = $1 AND agent_id = $2), \
               (SELECT COALESCE(MAX(seq), -1) FROM agent_message_timeline_meta WHERE tenant_id = $1 AND agent_id = $2)",
        )
        .bind(self.tenant())
        .bind(&agent_id.0)
        .fetch_one(&mut *rtx)
        .await
        .map_err(db)?;
        rtx.commit().await.map_err(db)?;

        let (msg_count, msg_max_seq, meta_count, min_version, meta_max_seq) = stats;
        if msg_count == meta_count
            && msg_max_seq == meta_max_seq
            && (meta_count == 0 || min_version >= TIMELINE_CLASSIFIER_VERSION)
        {
            return Ok(0);
        }

        if meta_count > msg_count || meta_max_seq > msg_max_seq {
            let mut ptx = self.begin_write().await?;
            sqlx::query(
                "DELETE FROM agent_message_timeline_meta \
                 WHERE tenant_id = $1 AND agent_id = $2 \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM agent_message m \
                     WHERE m.tenant_id = $1 \
                       AND m.agent_id = agent_message_timeline_meta.agent_id \
                       AND m.seq = agent_message_timeline_meta.seq \
                       AND m.id = agent_message_timeline_meta.message_id \
                   )",
            )
            .bind(self.tenant())
            .bind(&agent_id.0)
            .execute(&mut *ptx)
            .await
            .map_err(db)?;
            ptx.commit().await.map_err(db)?;
        }

        let mut stx = self.begin().await?;
        let parent_agent_id: Option<String> = sqlx::query_scalar(
            "SELECT parent_agent_id FROM agent_session WHERE tenant_id = $1 AND id = $2",
        )
        .bind(self.tenant())
        .bind(&agent_id.0)
        .fetch_optional(&mut *stx)
        .await
        .map_err(db)?
        .flatten();
        stx.commit().await.map_err(db)?;

        let mut total_backfilled = 0usize;
        let mut cursor_seq: i64 = -1;

        loop {
            let mut btx = self.begin().await?;
            let batch: Vec<(String, i64, String, String, Option<String>, String)> = sqlx::query_as(
                "SELECT m.id, m.seq, m.role, m.content, m.metadata, m.created_at \
                     FROM agent_message m \
                     WHERE m.tenant_id = $1 AND m.agent_id = $2 AND m.seq > $3 \
                       AND NOT EXISTS ( \
                         SELECT 1 FROM agent_message_timeline_meta tm \
                         WHERE tm.tenant_id = $1 AND tm.agent_id = m.agent_id \
                           AND tm.seq = m.seq AND tm.classifier_version >= $4 \
                       ) \
                     ORDER BY m.seq ASC LIMIT $5",
            )
            .bind(self.tenant())
            .bind(&agent_id.0)
            .bind(cursor_seq)
            .bind(TIMELINE_CLASSIFIER_VERSION)
            .bind(TIMELINE_BACKFILL_BATCH_SIZE)
            .fetch_all(&mut *btx)
            .await
            .map_err(db)?;
            btx.commit().await.map_err(db)?;

            if batch.is_empty() {
                break;
            }

            let mut classified: Vec<(AgentMessageTimelineMeta, Value)> =
                Vec::with_capacity(batch.len());
            for (id, seq, role, content_raw, metadata_raw, created_at) in &batch {
                let content = parse_stored_json(content_raw);
                let metadata = parse_optional_json(metadata_raw.as_deref());
                let meta = classify_message_for_timeline(
                    agent_id,
                    *seq,
                    id,
                    role,
                    &content,
                    metadata.as_ref(),
                    created_at,
                    parent_agent_id.as_deref(),
                );
                classified.push((meta, content));
            }
            if let Some(last) = batch.last() {
                cursor_seq = last.1;
            }

            let mut wtx = self.begin_write().await?;
            for (meta, content) in &classified {
                let still_present: Option<i32> = sqlx::query_scalar(
                    "SELECT 1 FROM agent_message \
                     WHERE tenant_id = $1 AND agent_id = $2 AND seq = $3 AND id = $4",
                )
                .bind(self.tenant())
                .bind(&meta.agent_id.0)
                .bind(meta.seq)
                .bind(&meta.message_id)
                .fetch_optional(&mut *wtx)
                .await
                .map_err(db)?;
                if still_present.is_some() {
                    upsert_timeline_meta_pg_tx(&mut wtx, self.tenant(), meta, content)
                        .await
                        .map_err(db)?;
                }
            }
            wtx.commit().await.map_err(db)?;

            total_backfilled += classified.len();
            if i64::try_from(batch.len()).unwrap_or(0) < TIMELINE_BACKFILL_BATCH_SIZE {
                break;
            }
        }

        Ok(total_backfilled)
    }

    pub async fn get_agent_timeline_meta_range(
        &self,
        agent_id: &AgentId,
        start_seq: i64,
        end_seq: i64,
    ) -> Result<Vec<AgentMessageTimelineMeta>> {
        if end_seq < start_seq {
            return Ok(Vec::new());
        }
        let sql = format!(
            "SELECT {TIMELINE_META_COLUMNS} FROM agent_message_timeline_meta \
             WHERE tenant_id = $1 AND agent_id = $2 AND seq >= $3 AND seq <= $4 ORDER BY seq ASC"
        );
        let mut tx = self.begin().await?;
        let rows: Vec<TimelineMetaRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(self.tenant())
            .bind(&agent_id.0)
            .bind(start_seq)
            .bind(end_seq)
            .fetch_all(&mut *tx)
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)?;

        Ok(rows
            .into_iter()
            .map(|r| {
                decode_timeline_meta_parts(
                    r.0, r.1, r.2, r.3, r.4, r.5, r.6, r.7, r.8, r.9, r.10, r.11, r.12, r.13, r.14,
                )
            })
            .collect())
    }

    pub async fn find_agent_timeline_request_seqs_before(
        &self,
        agent_id: &AgentId,
        before_seq: i64,
        limit: i64,
    ) -> Result<Vec<i64>> {
        if limit <= 0 {
            return Ok(Vec::new());
        }
        let mut tx = self.begin().await?;
        let seqs: Vec<i64> = sqlx::query_scalar(
            "SELECT seq FROM agent_message_timeline_meta \
             WHERE tenant_id = $1 AND agent_id = $2 AND entry_kind IN (1, 2) AND seq < $3 \
             ORDER BY seq DESC LIMIT $4",
        )
        .bind(self.tenant())
        .bind(&agent_id.0)
        .bind(before_seq)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(seqs)
    }

    pub async fn find_agent_timeline_next_request_seq(
        &self,
        agent_id: &AgentId,
        from_seq: i64,
    ) -> Result<Option<i64>> {
        let mut tx = self.begin().await?;
        let seq: Option<i64> = sqlx::query_scalar(
            "SELECT seq FROM agent_message_timeline_meta \
             WHERE tenant_id = $1 AND agent_id = $2 AND entry_kind IN (1, 2) AND seq >= $3 \
             ORDER BY seq ASC LIMIT 1",
        )
        .bind(self.tenant())
        .bind(&agent_id.0)
        .bind(from_seq)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(seq)
    }

    pub async fn get_agent_messages_by_seqs_as_stored(
        &self,
        agent_id: &AgentId,
        seqs: &[i64],
    ) -> Result<Vec<AgentMessage>> {
        if seqs.is_empty() {
            return Ok(Vec::new());
        }
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT id, agent_id, seq, role, content, metadata, created_at \
             FROM agent_message \
             WHERE tenant_id = $1 AND agent_id = $2 AND seq = ANY($3) \
             ORDER BY seq ASC",
        )
        .bind(self.tenant())
        .bind(&agent_id.0)
        .bind(seqs)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        rows.iter()
            .map(super::agent_messages::map_message_row)
            .collect()
    }

    pub async fn get_agent_timeline_bounds(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<(i64, i64)>> {
        let mut tx = self.begin().await?;
        let row: (Option<i64>, Option<i64>) = sqlx::query_as(
            "SELECT MIN(seq), MAX(seq) FROM agent_message_timeline_meta \
             WHERE tenant_id = $1 AND agent_id = $2",
        )
        .bind(self.tenant())
        .bind(&agent_id.0)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(row.0.zip(row.1))
    }

    pub async fn get_agent_message_seq_by_id(
        &self,
        agent_id: &AgentId,
        message_id: &str,
    ) -> Result<Option<i64>> {
        let mut tx = self.begin().await?;
        let seq: Option<i64> = sqlx::query_scalar(
            "SELECT seq FROM agent_message WHERE tenant_id = $1 AND agent_id = $2 AND id = $3",
        )
        .bind(self.tenant())
        .bind(&agent_id.0)
        .bind(message_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(seq)
    }

    pub async fn get_agent_messages_seq_range_as_stored(
        &self,
        agent_id: &AgentId,
        start_seq: i64,
        end_seq: i64,
        limit: i64,
    ) -> Result<Vec<AgentMessage>> {
        if end_seq < start_seq || limit <= 0 {
            return Ok(Vec::new());
        }
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT id, agent_id, seq, role, content, metadata, created_at \
             FROM agent_message \
             WHERE tenant_id = $1 AND agent_id = $2 AND seq >= $3 AND seq <= $4 \
             ORDER BY seq ASC LIMIT $5",
        )
        .bind(self.tenant())
        .bind(&agent_id.0)
        .bind(start_seq)
        .bind(end_seq)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        rows.iter()
            .map(super::agent_messages::map_message_row)
            .collect()
    }
}
