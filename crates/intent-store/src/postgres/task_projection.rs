//! Task projection baselines shared by every process of a tenant
//! (`task_projection_baseline`; see `Store::shares_task_baselines`).
//!
//! The event bus diffs a note write's task projection against the last one
//! published for the workspace. With one process, that baseline can live in
//! memory. With several, each would diff against its own last projection: a
//! write that puts back what this process last saw would publish nothing
//! after another process published a change, and a projection read before
//! another process's newer one could get the higher seq. So the baseline is
//! a row, replaced by a compare-and-swap on its version in the transaction
//! that appends the projection's events: projections form one chain in seq
//! order, each diffed against the one before it.

use std::sync::Arc;

use intent_core::{Error, Result, TaskListResult, WorkspaceId};

use super::{db, PgStore};
use crate::event_repo::{CommittedEvents, NewEvent};
use crate::SharedTaskBaseline;

fn encode(snapshot: &TaskListResult) -> Result<String> {
    serde_json::to_string(snapshot)
        .map_err(|e| Error::Internal(format!("encode task projection baseline failed: {e}")))
}

impl PgStore {
    pub async fn task_projection_baseline(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Option<SharedTaskBaseline>> {
        let mut tx = self.begin().await?;
        let row: Option<(i64, String)> = sqlx::query_as(
            "SELECT version, snapshot_json FROM task_projection_baseline \
             WHERE tenant_id = $1 AND workspace_id = $2",
        )
        .bind(self.tenant())
        .bind(workspace_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        row.map(|(version, json)| {
            let snapshot = serde_json::from_str(&json).map_err(|e| {
                Error::Internal(format!("decode task projection baseline failed: {e}"))
            })?;
            Ok(SharedTaskBaseline { version, snapshot })
        })
        .transpose()
    }

    pub async fn commit_task_projection(
        &self,
        workspace_id: &WorkspaceId,
        expected_version: Option<i64>,
        snapshot: &TaskListResult,
        events: &[NewEvent],
        after_commit: Arc<dyn CommittedEvents>,
    ) -> Result<bool> {
        let json = encode(snapshot)?;
        let mut tx = self.begin_write().await?;
        let replaced = match expected_version {
            // The workspace must still exist: a projection of a deleted
            // workspace stores nothing (`NotFound` below).
            None => sqlx::query(
                "INSERT INTO task_projection_baseline \
                     (tenant_id, workspace_id, version, snapshot_json) \
                 SELECT $1, $2, 1, $3 WHERE EXISTS (SELECT 1 FROM workspace \
                     WHERE tenant_id = $1 AND id = $2) \
                 ON CONFLICT (tenant_id, workspace_id) DO NOTHING",
            )
            .bind(self.tenant())
            .bind(workspace_id.as_str())
            .bind(&json),
            Some(version) => sqlx::query(
                "UPDATE task_projection_baseline \
                 SET version = version + 1, snapshot_json = $3 \
                 WHERE tenant_id = $1 AND workspace_id = $2 AND version = $4",
            )
            .bind(self.tenant())
            .bind(workspace_id.as_str())
            .bind(&json)
            .bind(version),
        }
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();
        if replaced == 0 {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM workspace WHERE tenant_id = $1 AND id = $2)",
            )
            .bind(self.tenant())
            .bind(workspace_id.as_str())
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
            tx.rollback().await.map_err(db)?;
            if !exists {
                return Err(Error::NotFound(format!("workspace {workspace_id}")));
            }
            return Ok(false);
        }
        if events.is_empty() {
            tx.commit().await.map_err(db)?;
            return Ok(true);
        }
        for event in events {
            tx.append_event(event).await?;
        }
        tx.commit_handing_off(after_commit).await?;
        Ok(true)
    }

    /// Store `snapshot` as the workspace's first baseline, unless one exists
    /// (or the workspace does not).
    pub(super) async fn seed_task_projection_baseline(
        &self,
        workspace_id: &WorkspaceId,
        snapshot: &TaskListResult,
    ) -> Result<()> {
        self.commit_task_projection(
            workspace_id,
            None,
            snapshot,
            &[],
            Arc::new(crate::NoHandOff),
        )
        .await
        .map(|_| ())
        .or_else(|e| match e {
            // A note of a workspace that is gone: its write fails on its own.
            Error::NotFound(_) => Ok(()),
            e => Err(e),
        })
    }
}
