//! Compact timeline classification index (`agent_message_timeline_meta`, 0223).
//!
//! Stores narrow per-message classification rows clustered by `(agent_id, seq)`
//! so condensed timeline pagination scans enclosing request scopes without
//! reading multi-kilobyte `agent_message.content` JSON or `agent_message_payload`
//! blobs. New writes populate this table in the same transaction; older
//! transcripts backfill lazily per agent in bounded chunks on first read.

use intent_core::condensed_timeline::{
    classify_message_for_timeline, is_failure_echo_of, timeline_flags, AgentMessageTimelineMeta,
    TimelineEntryKind, TimelineRole, TimelineSenderKind, TIMELINE_CLASSIFIER_VERSION,
};
use intent_core::{AgentId, AgentMessage, Error, Result};
use serde_json::Value;
use sqlx::Row;

use crate::Store;

/// Rows classified per transaction during lazy per-agent backfill.
pub(crate) const TIMELINE_BACKFILL_BATCH_SIZE: i64 = 500;

pub(crate) const TIMELINE_META_COLUMNS: &str = "agent_id, seq, message_id, classifier_version, \
    role, entry_kind, flags, from_agent_id, sender_kind, sender_label, preview_text, \
    created_at, tool_count, thinking_count, duration_ms";

#[expect(clippy::too_many_arguments)]
pub(crate) fn decode_timeline_meta_parts(
    agent_id: String,
    seq: i64,
    message_id: String,
    classifier_version: i32,
    role: i32,
    entry_kind: i32,
    flags: i32,
    from_agent_id: Option<String>,
    sender_kind: Option<i32>,
    sender_label: Option<String>,
    preview_text: Option<String>,
    created_at: String,
    tool_count: i32,
    thinking_count: i32,
    duration_ms: Option<i64>,
) -> AgentMessageTimelineMeta {
    AgentMessageTimelineMeta {
        agent_id: AgentId(agent_id),
        seq,
        message_id,
        classifier_version,
        role: TimelineRole::from_i32(role),
        entry_kind: TimelineEntryKind::from_i32(entry_kind),
        flags: u32::try_from(flags).unwrap_or(0),
        from_agent_id,
        sender_kind: sender_kind.and_then(TimelineSenderKind::from_i32),
        sender_label,
        preview_text,
        created_at,
        tool_count,
        thinking_count,
        duration_ms,
    }
}

pub(crate) fn parse_stored_json(raw: &str) -> Value {
    serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.to_string()))
}

pub(crate) fn parse_optional_json(raw: Option<&str>) -> Option<Value> {
    raw.and_then(|s| serde_json::from_str(s).ok())
}

impl Store {
    /// Ensure every persisted message of `agent_id` has an up-to-date
    /// `agent_message_timeline_meta` row at [`TIMELINE_CLASSIFIER_VERSION`].
    ///
    /// Returns the number of rows backfilled (`0` on the fast path). Never
    /// hydrates `agent_message_payload`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if a database read or write fails.
    pub async fn ensure_agent_timeline_meta(&self, agent_id: &AgentId) -> Result<usize> {
        dispatch!(self, backend => backend.ensure_agent_timeline_meta(agent_id).await)
    }

    /// Read compact timeline metadata rows for `agent_id` over inclusive
    /// `[start_seq, end_seq]` in `seq ASC` order.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the read fails.
    pub async fn get_agent_timeline_meta_range(
        &self,
        agent_id: &AgentId,
        start_seq: i64,
        end_seq: i64,
    ) -> Result<Vec<AgentMessageTimelineMeta>> {
        dispatch!(
            self,
            backend => backend.get_agent_timeline_meta_range(agent_id, start_seq, end_seq).await
        )
    }

    /// Find up to `limit` request-boundary `seq` values (`entry_kind IN (1, 2)`)
    /// strictly before `before_seq`, returned in descending (`seq DESC`) order.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the read fails.
    pub async fn find_agent_timeline_request_seqs_before(
        &self,
        agent_id: &AgentId,
        before_seq: i64,
        limit: i64,
    ) -> Result<Vec<i64>> {
        dispatch!(
            self,
            backend => backend.find_agent_timeline_request_seqs_before(agent_id, before_seq, limit).await
        )
    }

    /// Find the smallest request-boundary `seq >= from_seq` (`entry_kind IN (1, 2)`),
    /// if any exists.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the read fails.
    pub async fn find_agent_timeline_next_request_seq(
        &self,
        agent_id: &AgentId,
        from_seq: i64,
    ) -> Result<Option<i64>> {
        dispatch!(
            self,
            backend => backend.find_agent_timeline_next_request_seq(agent_id, from_seq).await
        )
    }

    /// Fetch specific `agent_message` rows by `seq` as stored (no
    /// `agent_message_payload` hydration), ordered by `seq ASC`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the read fails.
    pub async fn get_agent_messages_by_seqs_as_stored(
        &self,
        agent_id: &AgentId,
        seqs: &[i64],
    ) -> Result<Vec<AgentMessage>> {
        dispatch!(
            self,
            backend => backend.get_agent_messages_by_seqs_as_stored(agent_id, seqs).await
        )
    }

    /// Return `(min_seq, max_seq)` of `agent_message_timeline_meta` for `agent_id`,
    /// or `None` when the agent has no indexed rows.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the read fails.
    pub async fn get_agent_timeline_bounds(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<(i64, i64)>> {
        dispatch!(self, backend => backend.get_agent_timeline_bounds(agent_id).await)
    }

    /// Look up the `seq` of a persisted message by `(agent_id, message_id)`
    /// without hydrating `content` or `agent_message_payload`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the read fails.
    pub async fn get_agent_message_seq_by_id(
        &self,
        agent_id: &AgentId,
        message_id: &str,
    ) -> Result<Option<i64>> {
        dispatch!(
            self,
            backend => backend.get_agent_message_seq_by_id(agent_id, message_id).await
        )
    }

    /// Read up to `limit` as-stored messages strictly within inclusive
    /// `[start_seq, end_seq]` in `seq ASC` order. Never hydrates
    /// `agent_message_payload`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the read fails.
    pub async fn get_agent_messages_seq_range_as_stored(
        &self,
        agent_id: &AgentId,
        start_seq: i64,
        end_seq: i64,
        limit: i64,
    ) -> Result<Vec<AgentMessage>> {
        dispatch!(
            self,
            backend => backend
                .get_agent_messages_seq_range_as_stored(agent_id, start_seq, end_seq, limit)
                .await
        )
    }
}

/// Insert or update one timeline metadata row inside an active `SQLite` write
/// transaction. When `meta.entry_kind` is `NoticeTurnFailure`, also checks the
/// immediately preceding row at `seq - 1` and retroactively marks
/// `IS_FAILURE_ECHO` if it is a text-only assistant echo of this failure.
pub(crate) async fn upsert_timeline_meta_sqlite_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    meta: &AgentMessageTimelineMeta,
    raw_content: &Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO agent_message_timeline_meta \
         (agent_id, seq, message_id, classifier_version, role, entry_kind, flags, \
          from_agent_id, sender_kind, sender_label, preview_text, created_at, \
          tool_count, thinking_count, duration_ms) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
         ON CONFLICT(agent_id, seq) DO UPDATE SET \
          message_id = excluded.message_id, \
          classifier_version = excluded.classifier_version, \
          role = excluded.role, \
          entry_kind = excluded.entry_kind, \
          flags = excluded.flags, \
          from_agent_id = excluded.from_agent_id, \
          sender_kind = excluded.sender_kind, \
          sender_label = excluded.sender_label, \
          preview_text = excluded.preview_text, \
          created_at = excluded.created_at, \
          tool_count = excluded.tool_count, \
          thinking_count = excluded.thinking_count, \
          duration_ms = excluded.duration_ms",
    )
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
    .await
    .map_err(|e| Error::Internal(format!("upsert agent_message_timeline_meta failed: {e}")))?;

    if meta.entry_kind == TimelineEntryKind::NoticeTurnFailure && meta.seq > 0 {
        let prev_seq = meta.seq - 1;
        let prev: Option<(String, String)> = sqlx::query_as(
            "SELECT role, content FROM agent_message WHERE agent_id = ? AND seq = ?",
        )
        .bind(&meta.agent_id.0)
        .bind(prev_seq)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| Error::Internal(format!("read prior message for echo check failed: {e}")))?;
        if let Some((prev_role, prev_content_raw)) = prev {
            let prev_content = parse_stored_json(&prev_content_raw);
            if is_failure_echo_of(&prev_role, &prev_content, raw_content) {
                let echo_bit = i32::try_from(timeline_flags::IS_FAILURE_ECHO).unwrap_or(0);
                sqlx::query(
                    "UPDATE agent_message_timeline_meta SET flags = (flags | ?) \
                     WHERE agent_id = ? AND seq = ?",
                )
                .bind(echo_bit)
                .bind(&meta.agent_id.0)
                .bind(prev_seq)
                .execute(&mut **tx)
                .await
                .map_err(|e| {
                    Error::Internal(format!("mark failure echo on timeline meta failed: {e}"))
                })?;
            }
        }
    }
    Ok(())
}

impl crate::SqliteStore {
    pub async fn ensure_agent_timeline_meta(&self, agent_id: &AgentId) -> Result<usize> {
        let stats: (i64, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT \
               (SELECT COUNT(*) FROM agent_message WHERE agent_id = ?), \
               (SELECT COALESCE(MAX(seq), -1) FROM agent_message WHERE agent_id = ?), \
               (SELECT COUNT(*) FROM agent_message_timeline_meta WHERE agent_id = ?), \
               (SELECT COALESCE(MIN(classifier_version), 0) FROM agent_message_timeline_meta WHERE agent_id = ?), \
               (SELECT COALESCE(MAX(seq), -1) FROM agent_message_timeline_meta WHERE agent_id = ?)",
        )
        .bind(&agent_id.0)
        .bind(&agent_id.0)
        .bind(&agent_id.0)
        .bind(&agent_id.0)
        .bind(&agent_id.0)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("timeline meta freshness check failed: {e}")))?;

        let (msg_count, msg_max_seq, meta_count, min_version, meta_max_seq) = stats;
        if msg_count == meta_count
            && msg_max_seq == meta_max_seq
            && (meta_count == 0 || min_version >= i64::from(TIMELINE_CLASSIFIER_VERSION))
        {
            return Ok(0);
        }

        if meta_count > msg_count || meta_max_seq > msg_max_seq {
            let pool = self.write_pool();
            crate::with_write_txn_retry(|| async {
                let mut tx = pool.begin().await.map_err(|e| {
                    Error::Internal(format!("timeline orphan prune begin failed: {e}"))
                })?;
                sqlx::query(
                    "DELETE FROM agent_message_timeline_meta \
                     WHERE agent_id = ? \
                       AND NOT EXISTS ( \
                         SELECT 1 FROM agent_message m \
                         WHERE m.agent_id = agent_message_timeline_meta.agent_id \
                           AND m.seq = agent_message_timeline_meta.seq \
                           AND m.id = agent_message_timeline_meta.message_id \
                       )",
                )
                .bind(&agent_id.0)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("timeline orphan prune failed: {e}")))?;
                tx.commit().await.map_err(|e| {
                    Error::Internal(format!("timeline orphan prune commit failed: {e}"))
                })?;
                Ok(())
            })
            .await?;
        }

        let parent_agent_id: Option<String> =
            sqlx::query_scalar("SELECT parent_agent_id FROM agent_session WHERE id = ?")
                .bind(&agent_id.0)
                .fetch_optional(self.read_pool())
                .await
                .map_err(|e| {
                    Error::Internal(format!("timeline backfill session read failed: {e}"))
                })?
                .flatten();

        let mut total_backfilled = 0usize;
        let mut cursor_seq: i64 = -1;

        loop {
            let batch: Vec<(String, i64, String, String, Option<String>, String)> = sqlx::query_as(
                "SELECT m.id, m.seq, m.role, m.content, m.metadata, m.created_at \
                     FROM agent_message m \
                     WHERE m.agent_id = ? AND m.seq > ? \
                       AND NOT EXISTS ( \
                         SELECT 1 FROM agent_message_timeline_meta tm \
                         WHERE tm.agent_id = m.agent_id AND tm.seq = m.seq \
                           AND tm.classifier_version >= ? \
                       ) \
                     ORDER BY m.seq ASC LIMIT ?",
            )
            .bind(&agent_id.0)
            .bind(cursor_seq)
            .bind(TIMELINE_CLASSIFIER_VERSION)
            .bind(TIMELINE_BACKFILL_BATCH_SIZE)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("timeline backfill batch read failed: {e}")))?;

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

            let pool = self.write_pool();
            crate::with_write_txn_retry(|| async {
                let mut tx = pool
                    .begin()
                    .await
                    .map_err(|e| Error::Internal(format!("timeline backfill begin failed: {e}")))?;
                for (meta, content) in &classified {
                    let still_present: Option<i64> = sqlx::query_scalar(
                        "SELECT 1 FROM agent_message WHERE agent_id = ? AND seq = ? AND id = ?",
                    )
                    .bind(&meta.agent_id.0)
                    .bind(meta.seq)
                    .bind(&meta.message_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| {
                        Error::Internal(format!("timeline backfill existence check failed: {e}"))
                    })?;
                    if still_present.is_some() {
                        upsert_timeline_meta_sqlite_tx(&mut tx, meta, content).await?;
                    }
                }
                tx.commit().await.map_err(|e| {
                    Error::Internal(format!("timeline backfill commit failed: {e}"))
                })?;
                Ok(())
            })
            .await?;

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
             WHERE agent_id = ? AND seq >= ? AND seq <= ? ORDER BY seq ASC"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&agent_id.0)
            .bind(start_seq)
            .bind(end_seq)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get timeline meta range failed: {e}")))?;

        Ok(rows
            .into_iter()
            .map(|r| {
                decode_timeline_meta_parts(
                    r.get("agent_id"),
                    r.get("seq"),
                    r.get("message_id"),
                    r.get("classifier_version"),
                    r.get("role"),
                    r.get("entry_kind"),
                    r.get("flags"),
                    r.get("from_agent_id"),
                    r.get("sender_kind"),
                    r.get("sender_label"),
                    r.get("preview_text"),
                    r.get("created_at"),
                    r.get("tool_count"),
                    r.get("thinking_count"),
                    r.get("duration_ms"),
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
        sqlx::query_scalar(
            "SELECT seq FROM agent_message_timeline_meta \
             WHERE agent_id = ? AND entry_kind IN (1, 2) AND seq < ? \
             ORDER BY seq DESC LIMIT ?",
        )
        .bind(&agent_id.0)
        .bind(before_seq)
        .bind(limit)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("find timeline requests before failed: {e}")))
    }

    pub async fn find_agent_timeline_next_request_seq(
        &self,
        agent_id: &AgentId,
        from_seq: i64,
    ) -> Result<Option<i64>> {
        sqlx::query_scalar(
            "SELECT seq FROM agent_message_timeline_meta \
             WHERE agent_id = ? AND entry_kind IN (1, 2) AND seq >= ? \
             ORDER BY seq ASC LIMIT 1",
        )
        .bind(&agent_id.0)
        .bind(from_seq)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("find next timeline request failed: {e}")))
    }

    pub async fn get_agent_messages_by_seqs_as_stored(
        &self,
        agent_id: &AgentId,
        seqs: &[i64],
    ) -> Result<Vec<AgentMessage>> {
        if seqs.is_empty() {
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(seqs.len());
        for chunk in seqs.chunks(500) {
            let mut qb = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
                "SELECT id, agent_id, seq, role, content, metadata, created_at \
                 FROM agent_message WHERE agent_id = ",
            );
            qb.push_bind(&agent_id.0);
            qb.push(" AND seq IN (");
            let mut separated = qb.separated(", ");
            for seq in chunk {
                separated.push_bind(*seq);
            }
            separated.push_unseparated(") ORDER BY seq ASC");
            let rows = qb
                .build()
                .persistent(false)
                .fetch_all(self.read_pool())
                .await
                .map_err(|e| Error::Internal(format!("get messages by seqs failed: {e}")))?;

            for row in &rows {
                out.push(crate::agent_repo::map_message_row(row)?);
            }
        }
        out.sort_by_key(|m| m.seq);
        Ok(out)
    }

    pub async fn get_agent_timeline_bounds(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<(i64, i64)>> {
        let row: (Option<i64>, Option<i64>) = sqlx::query_as(
            "SELECT MIN(seq), MAX(seq) FROM agent_message_timeline_meta WHERE agent_id = ?",
        )
        .bind(&agent_id.0)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get timeline bounds failed: {e}")))?;
        Ok(row.0.zip(row.1))
    }

    pub async fn get_agent_message_seq_by_id(
        &self,
        agent_id: &AgentId,
        message_id: &str,
    ) -> Result<Option<i64>> {
        sqlx::query_scalar("SELECT seq FROM agent_message WHERE agent_id = ? AND id = ?")
            .bind(&agent_id.0)
            .bind(message_id)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get agent message seq by id failed: {e}")))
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
        let rows = sqlx::query(
            "SELECT id, agent_id, seq, role, content, metadata, created_at \
             FROM agent_message \
             WHERE agent_id = ? AND seq >= ? AND seq <= ? \
             ORDER BY seq ASC LIMIT ?",
        )
        .bind(&agent_id.0)
        .bind(start_seq)
        .bind(end_seq)
        .bind(limit)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get messages seq range failed: {e}")))?;
        rows.iter()
            .map(crate::agent_repo::map_message_row)
            .collect()
    }
}
