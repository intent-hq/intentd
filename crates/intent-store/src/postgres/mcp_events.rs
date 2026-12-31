//! Durable MCP Events extension subscriptions (Postgres). Mirrors `mcp_events_repo.rs`.

use intent_core::Result;
use sqlx::Row;

use super::{db, PgStore};
use crate::mcp_events_repo::{McpEventSubscriptionRow, MAX_SEEN_EVENT_IDS_PER_SUBSCRIPTION};

fn row_from_pg(r: &sqlx::postgres::PgRow) -> McpEventSubscriptionRow {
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

impl PgStore {
    pub async fn insert_mcp_event_subscription(&self, row: &McpEventSubscriptionRow) -> Result<()> {
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "INSERT INTO mcp_event_subscriptions ( \
                 tenant_id, subscription_id, workspace_id, agent_id, server_id, event_name, \
                 arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                 max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                 last_event_at, last_error, pending_wake, created_at, updated_at \
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)",
        )
        .bind(self.tenant())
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
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)
    }

    pub async fn get_mcp_event_subscription(
        &self,
        subscription_id: &str,
    ) -> Result<Option<McpEventSubscriptionRow>> {
        let mut tx = self.begin().await?;
        let row = sqlx::query(
            "SELECT subscription_id, workspace_id, agent_id, server_id, event_name, \
                    arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                    max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                    last_event_at, last_error, pending_wake, created_at, updated_at \
             FROM mcp_event_subscriptions \
             WHERE tenant_id = $1 AND subscription_id = $2",
        )
        .bind(self.tenant())
        .bind(subscription_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(row.as_ref().map(row_from_pg))
    }

    pub async fn list_mcp_event_subscriptions(
        &self,
        workspace_id: Option<&str>,
        agent_id: Option<&str>,
        include_inactive: bool,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT subscription_id, workspace_id, agent_id, server_id, event_name, \
                    arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                    max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                    last_event_at, last_error, pending_wake, created_at, updated_at \
             FROM mcp_event_subscriptions \
             WHERE tenant_id = $1 \
               AND ($2::text IS NULL OR workspace_id = $2) \
               AND ($3::text IS NULL OR agent_id = $3) \
               AND ($4::boolean OR state = 'active') \
             ORDER BY created_at COLLATE \"C\" ASC, subscription_id COLLATE \"C\" ASC",
        )
        .bind(self.tenant())
        .bind(workspace_id)
        .bind(agent_id)
        .bind(include_inactive)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(rows.iter().map(row_from_pg).collect())
    }

    pub async fn list_active_mcp_event_subscriptions(
        &self,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT subscription_id, workspace_id, agent_id, server_id, event_name, \
                    arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                    max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                    last_event_at, last_error, pending_wake, created_at, updated_at \
             FROM mcp_event_subscriptions \
             WHERE tenant_id = $1 AND state = 'active' \
             ORDER BY created_at COLLATE \"C\" ASC, subscription_id COLLATE \"C\" ASC",
        )
        .bind(self.tenant())
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(rows.iter().map(row_from_pg).collect())
    }

    pub async fn count_active_mcp_event_subscriptions(
        &self,
        workspace_id: &str,
        agent_id: &str,
    ) -> Result<(i64, i64)> {
        let mut tx = self.begin().await?;
        let row = sqlx::query(
            "SELECT \
                 COALESCE(SUM(CASE WHEN agent_id = $3 THEN 1 ELSE 0 END), 0)::bigint AS agent_count, \
                 COUNT(*)::bigint AS ws_count \
             FROM mcp_event_subscriptions \
             WHERE tenant_id = $1 AND workspace_id = $2 AND state = 'active'",
        )
        .bind(self.tenant())
        .bind(workspace_id)
        .bind(agent_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok((row.get("agent_count"), row.get("ws_count")))
    }

    pub async fn update_mcp_event_cursor(
        &self,
        subscription_id: &str,
        cursor: Option<&str>,
        poll_interval_ms: Option<i64>,
        updated_at: &str,
    ) -> Result<bool> {
        let mut tx = self.begin_write().await?;
        let affected = sqlx::query(
            "UPDATE mcp_event_subscriptions \
             SET cursor = COALESCE($3, cursor), \
                 poll_interval_ms = COALESCE($4, poll_interval_ms), \
                 updated_at = $5 \
             WHERE tenant_id = $1 AND subscription_id = $2 AND state = 'active'",
        )
        .bind(self.tenant())
        .bind(subscription_id)
        .bind(cursor)
        .bind(poll_interval_ms)
        .bind(updated_at)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(affected > 0)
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
        let mut tx = self.begin_write().await?;
        let inserted = sqlx::query(
            "INSERT INTO mcp_event_seen_ids (tenant_id, subscription_id, event_id, seen_at) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (tenant_id, subscription_id, event_id) DO NOTHING",
        )
        .bind(self.tenant())
        .bind(subscription_id)
        .bind(event_id)
        .bind(seen_at)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();

        if inserted == 0 {
            if let Some(c) = cursor {
                sqlx::query(
                    "UPDATE mcp_event_subscriptions \
                     SET cursor = $3, updated_at = $4 \
                     WHERE tenant_id = $1 AND subscription_id = $2 AND state = 'active'",
                )
                .bind(self.tenant())
                .bind(subscription_id)
                .bind(c)
                .bind(updated_at)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
            }
            tx.commit().await.map_err(db)?;
            return Ok(false);
        }

        sqlx::query(
            "UPDATE mcp_event_subscriptions \
             SET cursor = COALESCE($3, cursor), \
                 event_count = event_count + 1, \
                 last_event_at = $4, \
                 last_error = NULL, \
                 pending_wake = COALESCE($5, pending_wake), \
                 updated_at = $6 \
             WHERE tenant_id = $1 AND subscription_id = $2 AND state = 'active'",
        )
        .bind(self.tenant())
        .bind(subscription_id)
        .bind(cursor)
        .bind(seen_at)
        .bind(pending_wake)
        .bind(updated_at)
        .execute(&mut *tx)
        .await
        .map_err(db)?;

        sqlx::query(
            "DELETE FROM mcp_event_seen_ids \
             WHERE tenant_id = $1 AND subscription_id = $2 AND event_id NOT IN ( \
                 SELECT event_id FROM mcp_event_seen_ids \
                 WHERE tenant_id = $1 AND subscription_id = $2 \
                 ORDER BY seen_at DESC, row_seq DESC \
                 LIMIT $3 \
             )",
        )
        .bind(self.tenant())
        .bind(subscription_id)
        .bind(MAX_SEEN_EVENT_IDS_PER_SUBSCRIPTION)
        .execute(&mut *tx)
        .await
        .map_err(db)?;

        tx.commit().await.map_err(db)?;
        Ok(true)
    }

    pub async fn set_mcp_event_pending_wake(
        &self,
        subscription_id: &str,
        pending_wake: Option<&str>,
        increment_wake_count: bool,
        updated_at: &str,
    ) -> Result<()> {
        let mut tx = self.begin_write().await?;
        let delta: i64 = i64::from(increment_wake_count);
        sqlx::query(
            "UPDATE mcp_event_subscriptions \
             SET pending_wake = $3, \
                 wake_count = wake_count + $4, \
                 updated_at = $5 \
             WHERE tenant_id = $1 AND subscription_id = $2",
        )
        .bind(self.tenant())
        .bind(subscription_id)
        .bind(pending_wake)
        .bind(delta)
        .bind(updated_at)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)
    }

    pub async fn set_mcp_event_last_error(
        &self,
        subscription_id: &str,
        last_error: Option<&str>,
        updated_at: &str,
    ) -> Result<()> {
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "UPDATE mcp_event_subscriptions \
             SET last_error = $3, updated_at = $4 \
             WHERE tenant_id = $1 AND subscription_id = $2",
        )
        .bind(self.tenant())
        .bind(subscription_id)
        .bind(last_error)
        .bind(updated_at)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)
    }

    pub async fn transition_mcp_event_state(
        &self,
        subscription_id: &str,
        new_state: &str,
        last_error: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        let mut tx = self.begin_write().await?;
        let affected = sqlx::query(
            "UPDATE mcp_event_subscriptions \
             SET state = $3, \
                 last_error = COALESCE($4, last_error), \
                 pending_wake = NULL, \
                 updated_at = $5 \
             WHERE tenant_id = $1 AND subscription_id = $2 AND state = 'active'",
        )
        .bind(self.tenant())
        .bind(subscription_id)
        .bind(new_state)
        .bind(last_error)
        .bind(updated_at)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(affected > 0)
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
             FROM mcp_event_subscriptions \
             WHERE tenant_id = $1 AND agent_id = $2 AND state = 'active'",
            "UPDATE mcp_event_subscriptions \
             SET state = 'cancelled', pending_wake = NULL, updated_at = $3 \
             WHERE tenant_id = $1 AND agent_id = $2 AND state = 'active'",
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
             FROM mcp_event_subscriptions \
             WHERE tenant_id = $1 AND workspace_id = $2 AND state = 'active'",
            "UPDATE mcp_event_subscriptions \
             SET state = 'cancelled', pending_wake = NULL, updated_at = $3 \
             WHERE tenant_id = $1 AND workspace_id = $2 AND state = 'active'",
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
             FROM mcp_event_subscriptions \
             WHERE tenant_id = $1 AND server_id = $2 AND state = 'active'",
            "UPDATE mcp_event_subscriptions \
             SET state = 'cancelled', pending_wake = NULL, updated_at = $3 \
             WHERE tenant_id = $1 AND server_id = $2 AND state = 'active'",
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
        let mut tx = self.begin_write().await?;
        let rows = sqlx::query(
            "SELECT subscription_id, workspace_id, agent_id, server_id, event_name, \
                    arguments_json, delivery_mode, cursor, state, poll_interval_ms, \
                    max_age_ms, coalesce_ms, expires_at, event_count, wake_count, \
                    last_event_at, last_error, pending_wake, created_at, updated_at \
             FROM mcp_event_subscriptions \
             WHERE tenant_id = $1 AND workspace_id = $2 AND server_id = $3 AND state = 'active'",
        )
        .bind(self.tenant())
        .bind(workspace_id)
        .bind(server_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        let mut cancelled: Vec<McpEventSubscriptionRow> = rows.iter().map(row_from_pg).collect();
        if !cancelled.is_empty() {
            sqlx::query(
                "UPDATE mcp_event_subscriptions \
                 SET state = 'cancelled', pending_wake = NULL, updated_at = $4 \
                 WHERE tenant_id = $1 AND workspace_id = $2 AND server_id = $3 AND state = 'active'",
            )
            .bind(self.tenant())
            .bind(workspace_id)
            .bind(server_id)
            .bind(updated_at)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
            for row in &mut cancelled {
                row.state = "cancelled".to_string();
                row.pending_wake = None;
                row.updated_at = updated_at.to_string();
            }
        }
        tx.commit().await.map_err(db)?;
        Ok(cancelled)
    }

    async fn cancel_mcp_event_subscriptions_with_sql(
        &self,
        select_sql: &'static str,
        update_sql: &'static str,
        value: &str,
        updated_at: &str,
    ) -> Result<Vec<McpEventSubscriptionRow>> {
        let mut tx = self.begin_write().await?;
        let rows = sqlx::query(select_sql)
            .bind(self.tenant())
            .bind(value)
            .fetch_all(&mut *tx)
            .await
            .map_err(db)?;
        let mut cancelled: Vec<McpEventSubscriptionRow> = rows.iter().map(row_from_pg).collect();
        if !cancelled.is_empty() {
            sqlx::query(update_sql)
                .bind(self.tenant())
                .bind(value)
                .bind(updated_at)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
            for row in &mut cancelled {
                row.state = "cancelled".to_string();
                row.pending_wake = None;
                row.updated_at = updated_at.to_string();
            }
        }
        tx.commit().await.map_err(db)?;
        Ok(cancelled)
    }
}
