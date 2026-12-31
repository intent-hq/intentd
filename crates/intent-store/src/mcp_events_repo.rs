//! Durable MCP Events extension subscription repository (`io.modelcontextprotocol/events`).
//!
//! Stores active and historical MCP event subscriptions, per-subscription replay
//! cursors, deduplication receipts (`mcp_event_seen_ids`), and a crash-safe
//! `pending_wake` outbox so events survive daemon restarts without loss or
//! duplicate wakes.

use intent_core::{Error, Result};
use serde::{Deserialize, Serialize};
use sqlx::Row;

use crate::Store;

/// Maximum number of deduplication `eventId` entries retained per subscription.
pub const MAX_SEEN_EVENT_IDS_PER_SUBSCRIPTION: i64 = 2_000;

/// One persisted row from `mcp_event_subscriptions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpEventSubscriptionRow {
    pub subscription_id: String,
    pub workspace_id: String,
    pub agent_id: String,
    pub server_id: String,
    pub event_name: String,
    pub arguments_json: String,
    pub delivery_mode: String,
    pub cursor: Option<String>,
    pub state: String,
    pub poll_interval_ms: i64,
    pub max_age_ms: Option<i64>,
    pub coalesce_ms: i64,
    pub expires_at: String,
    pub event_count: i64,
    pub wake_count: i64,
    pub last_event_at: Option<String>,
    pub last_error: Option<String>,
    pub pending_wake: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

fn row_from_sqlite(r: &sqlx::sqlite::SqliteRow) -> McpEventSubscriptionRow {
    McpEventSubscriptionRow {
        subscription_id: r.get("subscription_id"),
        workspace_id: r.get("workspace_id"),
        agent_id: r.get("agent_id"),
        server_id: r.get("server_id"),
        event_name: r.get("event_name"),
        arguments_json: r.get("arguments_json"),
        delivery_mode: r.get("delivery_mode"),
        cursor: r.get("cursor"),
        state: r.get("state"),
        poll_interval_ms: r.get("poll_interval_ms"),
        max_age_ms: r.get("max_age_ms"),
        coalesce_ms: r.get("coalesce_ms"),
        expires_at: r.get("expires_at"),
        event_count: r.get("event_count"),
        wake_count: r.get("wake_count"),
        last_event_at: r.get("last_event_at"),
        last_error: r.get("last_error"),
        pending_wake: r.get("pending_wake"),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
    }
}

impl Store {
    /// Persist a newly created MCP event subscription.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database insert fails.
    pub async fn insert_mcp_event_subscription(&self, row: &McpEventSubscriptionRow) -> Result<()> {
        dispatch!(self, backend => backend.insert_mcp_event_subscription(row).await)
    }

    /// Fetch one subscription by id.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database query fails.
    pub async fn get_mcp_event_subscription(
        &self,
        subscription_id: &str,
    ) -> Result<Option<McpEventSubscriptionRow>> {
        dispatch!(self, backend => backend.get_mcp_event_subscription(subscription_id).await)
    }

    /// List subscriptions filtered optionally by workspace, agent, and active state.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database query fails.
    pub async fn list_mcp_event_subscriptions(
        &self,
        workspace_id: Option<&str>,
        agent_id: Option<&str>,
        include_inactive: bool,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        dispatch!(self, backend => backend.list_mcp_event_subscriptions(workspace_id, agent_id, include_inactive).await)
    }

    /// List every currently active subscription (for daemon startup recovery).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database query fails.
    pub async fn list_active_mcp_event_subscriptions(
        &self,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        dispatch!(self, backend => backend.list_active_mcp_event_subscriptions().await)
    }

    /// Count active subscriptions for `(agent_id, workspace_id)` to enforce caps.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database query fails.
    pub async fn count_active_mcp_event_subscriptions(
        &self,
        workspace_id: &str,
        agent_id: &str,
    ) -> Result<(i64, i64)> {
        dispatch!(self, backend => backend.count_active_mcp_event_subscriptions(workspace_id, agent_id).await)
    }

    /// Advance cursor / poll interval for an active subscription.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database write fails.
    pub async fn update_mcp_event_cursor(
        &self,
        subscription_id: &str,
        cursor: Option<&str>,
        poll_interval_ms: Option<i64>,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.update_mcp_event_cursor(subscription_id, cursor, poll_interval_ms, updated_at).await)
    }

    /// Atomically deduplicate `event_id` within `subscription_id`, advance `cursor`,
    /// increment `event_count`, prune old seen IDs, and optionally persist `pending_wake`.
    /// Returns `Ok(true)` if the event was new, `Ok(false)` if already seen.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database transaction fails.
    pub async fn record_mcp_event_delivery(
        &self,
        subscription_id: &str,
        event_id: &str,
        seen_at: &str,
        cursor: Option<&str>,
        pending_wake: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.record_mcp_event_delivery(subscription_id, event_id, seen_at, cursor, pending_wake, updated_at).await)
    }

    /// Set or clear the `pending_wake` outbox payload, optionally incrementing `wake_count`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database write fails.
    pub async fn set_mcp_event_pending_wake(
        &self,
        subscription_id: &str,
        pending_wake: Option<&str>,
        increment_wake_count: bool,
        updated_at: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_mcp_event_pending_wake(subscription_id, pending_wake, increment_wake_count, updated_at).await)
    }

    /// Update `last_error` for a subscription without changing its state.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database write fails.
    pub async fn set_mcp_event_last_error(
        &self,
        subscription_id: &str,
        last_error: Option<&str>,
        updated_at: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_mcp_event_last_error(subscription_id, last_error, updated_at).await)
    }

    /// Transition an active subscription into a terminal state (`cancelled`, `expired`, `terminated`).
    /// Returns `Ok(true)` if a row transitioned from `active`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database write fails.
    pub async fn transition_mcp_event_state(
        &self,
        subscription_id: &str,
        new_state: &str,
        last_error: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.transition_mcp_event_state(subscription_id, new_state, last_error, updated_at).await)
    }

    /// Cancel every active subscription owned by `agent_id`, returning the cancelled rows.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database write fails.
    pub async fn cancel_mcp_event_subscriptions_for_agent(
        &self,
        agent_id: &str,
        updated_at: &str,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        dispatch!(self, backend => backend.cancel_mcp_event_subscriptions_for_agent(agent_id, updated_at).await)
    }

    /// Cancel every active subscription in `workspace_id`, returning the cancelled rows.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database write fails.
    pub async fn cancel_mcp_event_subscriptions_for_workspace(
        &self,
        workspace_id: &str,
        updated_at: &str,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        dispatch!(self, backend => backend.cancel_mcp_event_subscriptions_for_workspace(workspace_id, updated_at).await)
    }

    /// Cancel every active subscription targeting `server_id`, returning the cancelled rows.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database write fails.
    pub async fn cancel_mcp_event_subscriptions_for_server(
        &self,
        server_id: &str,
        updated_at: &str,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        dispatch!(self, backend => backend.cancel_mcp_event_subscriptions_for_server(server_id, updated_at).await)
    }

    /// Cancel every active subscription in `workspace_id` targeting `server_id`,
    /// returning the cancelled rows (leaving other workspaces untouched).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database write fails.
    pub async fn cancel_mcp_event_subscriptions_for_workspace_server(
        &self,
        workspace_id: &str,
        server_id: &str,
        updated_at: &str,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        dispatch!(self, backend => backend.cancel_mcp_event_subscriptions_for_workspace_server(workspace_id, server_id, updated_at).await)
    }
}

impl crate::SqliteStore {
    pub async fn insert_mcp_event_subscription(&self, row: &McpEventSubscriptionRow) -> Result<()> {
        sqlx::query(
            "INSERT INTO mcp_event_subscriptions ( \
                 subscription_id, workspace_id, agent_id, server_id, event_name, \
                 arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                 max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                 last_event_at, last_error, pending_wake, created_at, updated_at \
             ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        )
        .bind(&row.subscription_id)
        .bind(&row.workspace_id)
        .bind(&row.agent_id)
        .bind(&row.server_id)
        .bind(&row.event_name)
        .bind(&row.arguments_json)
        .bind(&row.delivery_mode)
        .bind(&row.cursor)
        .bind(&row.state)
        .bind(row.poll_interval_ms)
        .bind(row.max_age_ms)
        .bind(row.coalesce_ms)
        .bind(&row.expires_at)
        .bind(row.event_count)
        .bind(row.wake_count)
        .bind(&row.last_event_at)
        .bind(&row.last_error)
        .bind(&row.pending_wake)
        .bind(&row.created_at)
        .bind(&row.updated_at)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("insert mcp event subscription failed: {e}")))?;
        Ok(())
    }

    pub async fn get_mcp_event_subscription(
        &self,
        subscription_id: &str,
    ) -> Result<Option<McpEventSubscriptionRow>> {
        let row = sqlx::query(
            "SELECT subscription_id, workspace_id, agent_id, server_id, event_name, \
                    arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                    max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                    last_event_at, last_error, pending_wake, created_at, updated_at \
             FROM mcp_event_subscriptions WHERE subscription_id = ?",
        )
        .bind(subscription_id)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get mcp event subscription failed: {e}")))?;
        Ok(row.as_ref().map(row_from_sqlite))
    }

    pub async fn list_mcp_event_subscriptions(
        &self,
        workspace_id: Option<&str>,
        agent_id: Option<&str>,
        include_inactive: bool,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        let include_flag: i64 = i64::from(include_inactive);
        let rows = sqlx::query(
            "SELECT subscription_id, workspace_id, agent_id, server_id, event_name, \
                    arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                    max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                    last_event_at, last_error, pending_wake, created_at, updated_at \
             FROM mcp_event_subscriptions \
             WHERE (? IS NULL OR workspace_id = ?) \
               AND (? IS NULL OR agent_id = ?) \
               AND (? = 1 OR state = 'active') \
             ORDER BY created_at ASC, subscription_id ASC",
        )
        .bind(workspace_id)
        .bind(workspace_id)
        .bind(agent_id)
        .bind(agent_id)
        .bind(include_flag)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list mcp event subscriptions failed: {e}")))?;
        Ok(rows.iter().map(row_from_sqlite).collect())
    }

    pub async fn list_active_mcp_event_subscriptions(
        &self,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        let rows = sqlx::query(
            "SELECT subscription_id, workspace_id, agent_id, server_id, event_name, \
                    arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                    max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                    last_event_at, last_error, pending_wake, created_at, updated_at \
             FROM mcp_event_subscriptions WHERE state = 'active' \
             ORDER BY created_at ASC, subscription_id ASC",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list active mcp event subscriptions failed: {e}")))?;
        Ok(rows.iter().map(row_from_sqlite).collect())
    }

    pub async fn count_active_mcp_event_subscriptions(
        &self,
        workspace_id: &str,
        agent_id: &str,
    ) -> Result<(i64, i64)> {
        let row = sqlx::query(
            "SELECT \
                 COALESCE(SUM(CASE WHEN agent_id = ? THEN 1 ELSE 0 END), 0) AS agent_count, \
                 COUNT(*) AS ws_count \
             FROM mcp_event_subscriptions \
             WHERE workspace_id = ? AND state = 'active'",
        )
        .bind(agent_id)
        .bind(workspace_id)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| {
            Error::Internal(format!("count active mcp event subscriptions failed: {e}"))
        })?;
        Ok((row.get("agent_count"), row.get("ws_count")))
    }

    pub async fn update_mcp_event_cursor(
        &self,
        subscription_id: &str,
        cursor: Option<&str>,
        poll_interval_ms: Option<i64>,
        updated_at: &str,
    ) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE mcp_event_subscriptions \
             SET cursor = COALESCE(?, cursor), \
                 poll_interval_ms = COALESCE(?, poll_interval_ms), \
                 updated_at = ? \
             WHERE subscription_id = ? AND state = 'active'",
        )
        .bind(cursor)
        .bind(poll_interval_ms)
        .bind(updated_at)
        .bind(subscription_id)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("update mcp event cursor failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn record_mcp_event_delivery(
        &self,
        subscription_id: &str,
        event_id: &str,
        seen_at: &str,
        cursor: Option<&str>,
        pending_wake: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        let mut tx = self
            .write_pool()
            .begin()
            .await
            .map_err(|e| Error::Internal(format!("begin mcp event delivery tx failed: {e}")))?;

        let inserted = sqlx::query(
            "INSERT OR IGNORE INTO mcp_event_seen_ids (subscription_id, event_id, seen_at) \
             VALUES (?,?,?)",
        )
        .bind(subscription_id)
        .bind(event_id)
        .bind(seen_at)
        .execute(&mut *tx)
        .await
        .map_err(|e| Error::Internal(format!("insert mcp event seen id failed: {e}")))?
        .rows_affected();

        if inserted == 0 {
            if let Some(c) = cursor {
                sqlx::query(
                    "UPDATE mcp_event_subscriptions \
                     SET cursor = ?, updated_at = ? \
                     WHERE subscription_id = ? AND state = 'active'",
                )
                .bind(c)
                .bind(updated_at)
                .bind(subscription_id)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("update cursor on dup event failed: {e}")))?;
            }
            tx.commit()
                .await
                .map_err(|e| Error::Internal(format!("commit dup mcp event tx failed: {e}")))?;
            return Ok(false);
        }

        sqlx::query(
            "UPDATE mcp_event_subscriptions \
             SET cursor = COALESCE(?, cursor), \
                 event_count = event_count + 1, \
                 last_event_at = ?, \
                 last_error = NULL, \
                 pending_wake = COALESCE(?, pending_wake), \
                 updated_at = ? \
             WHERE subscription_id = ? AND state = 'active'",
        )
        .bind(cursor)
        .bind(seen_at)
        .bind(pending_wake)
        .bind(updated_at)
        .bind(subscription_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| Error::Internal(format!("update mcp event delivery failed: {e}")))?;

        sqlx::query(
            "DELETE FROM mcp_event_seen_ids \
             WHERE subscription_id = ? AND rowid NOT IN ( \
                 SELECT rowid FROM mcp_event_seen_ids \
                 WHERE subscription_id = ? \
                 ORDER BY seen_at DESC, rowid DESC \
                 LIMIT ? \
             )",
        )
        .bind(subscription_id)
        .bind(subscription_id)
        .bind(MAX_SEEN_EVENT_IDS_PER_SUBSCRIPTION)
        .execute(&mut *tx)
        .await
        .map_err(|e| Error::Internal(format!("prune mcp event seen ids failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("commit mcp event delivery tx failed: {e}")))?;
        Ok(true)
    }

    pub async fn set_mcp_event_pending_wake(
        &self,
        subscription_id: &str,
        pending_wake: Option<&str>,
        increment_wake_count: bool,
        updated_at: &str,
    ) -> Result<()> {
        let delta: i64 = i64::from(increment_wake_count);
        sqlx::query(
            "UPDATE mcp_event_subscriptions \
             SET pending_wake = ?, \
                 wake_count = wake_count + ?, \
                 updated_at = ? \
             WHERE subscription_id = ?",
        )
        .bind(pending_wake)
        .bind(delta)
        .bind(updated_at)
        .bind(subscription_id)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set mcp event pending wake failed: {e}")))?;
        Ok(())
    }

    pub async fn set_mcp_event_last_error(
        &self,
        subscription_id: &str,
        last_error: Option<&str>,
        updated_at: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE mcp_event_subscriptions \
             SET last_error = ?, updated_at = ? \
             WHERE subscription_id = ?",
        )
        .bind(last_error)
        .bind(updated_at)
        .bind(subscription_id)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set mcp event last error failed: {e}")))?;
        Ok(())
    }

    pub async fn transition_mcp_event_state(
        &self,
        subscription_id: &str,
        new_state: &str,
        last_error: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE mcp_event_subscriptions \
             SET state = ?, \
                 last_error = COALESCE(?, last_error), \
                 pending_wake = NULL, \
                 updated_at = ? \
             WHERE subscription_id = ? AND state = 'active'",
        )
        .bind(new_state)
        .bind(last_error)
        .bind(updated_at)
        .bind(subscription_id)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("transition mcp event state failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn cancel_mcp_event_subscriptions_for_agent(
        &self,
        agent_id: &str,
        updated_at: &str,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        self.cancel_mcp_event_subscriptions_with_sql(
            "SELECT subscription_id, workspace_id, agent_id, server_id, event_name, \
                    arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                    max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                    last_event_at, last_error, pending_wake, created_at, updated_at \
             FROM mcp_event_subscriptions WHERE agent_id = ? AND state = 'active'",
            "UPDATE mcp_event_subscriptions \
             SET state = 'cancelled', pending_wake = NULL, updated_at = ? \
             WHERE agent_id = ? AND state = 'active'",
            agent_id,
            updated_at,
        )
        .await
    }

    pub async fn cancel_mcp_event_subscriptions_for_workspace(
        &self,
        workspace_id: &str,
        updated_at: &str,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        self.cancel_mcp_event_subscriptions_with_sql(
            "SELECT subscription_id, workspace_id, agent_id, server_id, event_name, \
                    arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                    max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                    last_event_at, last_error, pending_wake, created_at, updated_at \
             FROM mcp_event_subscriptions WHERE workspace_id = ? AND state = 'active'",
            "UPDATE mcp_event_subscriptions \
             SET state = 'cancelled', pending_wake = NULL, updated_at = ? \
             WHERE workspace_id = ? AND state = 'active'",
            workspace_id,
            updated_at,
        )
        .await
    }

    pub async fn cancel_mcp_event_subscriptions_for_server(
        &self,
        server_id: &str,
        updated_at: &str,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        self.cancel_mcp_event_subscriptions_with_sql(
            "SELECT subscription_id, workspace_id, agent_id, server_id, event_name, \
                    arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                    max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                    last_event_at, last_error, pending_wake, created_at, updated_at \
             FROM mcp_event_subscriptions WHERE server_id = ? AND state = 'active'",
            "UPDATE mcp_event_subscriptions \
             SET state = 'cancelled', pending_wake = NULL, updated_at = ? \
             WHERE server_id = ? AND state = 'active'",
            server_id,
            updated_at,
        )
        .await
    }

    pub async fn cancel_mcp_event_subscriptions_for_workspace_server(
        &self,
        workspace_id: &str,
        server_id: &str,
        updated_at: &str,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        let mut tx = self
            .write_pool()
            .begin()
            .await
            .map_err(|e| Error::Internal(format!("begin cancel mcp events tx failed: {e}")))?;
        let rows = sqlx::query(
            "SELECT subscription_id, workspace_id, agent_id, server_id, event_name, \
                    arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                    max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                    last_event_at, last_error, pending_wake, created_at, updated_at \
             FROM mcp_event_subscriptions \
             WHERE workspace_id = ? AND server_id = ? AND state = 'active'",
        )
        .bind(workspace_id)
        .bind(server_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| Error::Internal(format!("select mcp events to cancel failed: {e}")))?;
        let mut cancelled: Vec<McpEventSubscriptionRow> =
            rows.iter().map(row_from_sqlite).collect();
        if !cancelled.is_empty() {
            sqlx::query(
                "UPDATE mcp_event_subscriptions \
                 SET state = 'cancelled', pending_wake = NULL, updated_at = ? \
                 WHERE workspace_id = ? AND server_id = ? AND state = 'active'",
            )
            .bind(updated_at)
            .bind(workspace_id)
            .bind(server_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("cancel mcp events update failed: {e}")))?;
            for row in &mut cancelled {
                row.state = "cancelled".to_string();
                row.pending_wake = None;
                row.updated_at = updated_at.to_string();
            }
        }
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("commit cancel mcp events tx failed: {e}")))?;
        Ok(cancelled)
    }

    async fn cancel_mcp_event_subscriptions_with_sql(
        &self,
        select_sql: &'static str,
        update_sql: &'static str,
        value: &str,
        updated_at: &str,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        let mut tx = self
            .write_pool()
            .begin()
            .await
            .map_err(|e| Error::Internal(format!("begin cancel mcp events tx failed: {e}")))?;
        let rows = sqlx::query(select_sql)
            .bind(value)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("select mcp events to cancel failed: {e}")))?;
        let mut cancelled: Vec<McpEventSubscriptionRow> =
            rows.iter().map(row_from_sqlite).collect();
        if !cancelled.is_empty() {
            sqlx::query(update_sql)
                .bind(updated_at)
                .bind(value)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("cancel mcp events update failed: {e}")))?;
            for row in &mut cancelled {
                row.state = "cancelled".to_string();
                row.pending_wake = None;
                row.updated_at = updated_at.to_string();
            }
        }
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("commit cancel mcp events tx failed: {e}")))?;
        Ok(cancelled)
    }
}
