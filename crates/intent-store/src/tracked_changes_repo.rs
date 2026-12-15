//! Tracked-changes repository: the per-file agent-change audit trail (§9.11,
//! §17.4). Written by the BE-internal file-tracking pipeline (track-change);
//! there is one row per agent per file per git stage (monorepo#957), upserted
//! in place as the file moves
//! `unstaged → staged → committed → pushed → pr → merged`. Raw content stays
//! lazy via the `old_blob_sha`/`new_blob_sha` columns — never inlined here.

use intent_core::{now_iso, Error, Result, WorkspaceId};
use sqlx::sqlite::SqliteRow;
use sqlx::Row;
use uuid::Uuid;

use crate::Store;

const TRACKED_CHANGE_COLUMNS: &str = "id, workspace_id, path, stage, status, agent_id, \
    session_id, turn, commit_hash, old_blob_sha, new_blob_sha, additions, deletions, \
    created_at, updated_at";

/// Input to [`Store::upsert_tracked_change`]: a tracked change without its id /
/// timestamps. The repository mints the id (on insert) and stamps `updated_at`.
#[derive(Debug, Clone)]
pub struct NewTrackedChange {
    pub workspace_id: WorkspaceId,
    pub path: String,
    pub stage: String,
    pub status: String,
    pub agent_id: Option<String>,
    pub session_id: Option<String>,
    pub turn: Option<i64>,
    pub commit_hash: Option<String>,
    pub old_blob_sha: Option<String>,
    pub new_blob_sha: Option<String>,
    pub additions: i64,
    pub deletions: i64,
}

/// A persisted `tracked_changes` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackedChangeRow {
    pub id: String,
    pub workspace_id: WorkspaceId,
    pub path: String,
    pub stage: String,
    pub status: String,
    pub agent_id: Option<String>,
    pub session_id: Option<String>,
    pub turn: Option<i64>,
    pub commit_hash: Option<String>,
    pub old_blob_sha: Option<String>,
    pub new_blob_sha: Option<String>,
    pub additions: i64,
    pub deletions: i64,
    pub created_at: String,
    pub updated_at: String,
}

impl Store {
    /// Upsert a tracked change keyed by `(workspace_id, path, stage, agent_id)`
    /// (monorepo#957): update the calling agent's existing row in place
    /// (preserving its id + `created_at`) or insert a new one with a minted
    /// `UUIDv7` id. Keying on the agent keeps one attribution row per agent when
    /// several agents touch the same path — a later touch by agent B no longer
    /// overwrites (and thus silently drops) agent A's attribution. `NULL`
    /// `agent_id` (unattributed pipeline) rows key separately via `IS`. There is
    /// no UNIQUE index on this quad (the audit trail keeps history across
    /// stages), so the upsert is done by hand.
    ///
    /// Returns the replaced row's `(additions, deletions)` (`None` when the row
    /// was created) so callers can derive the line-change **delta** this upsert
    /// represents (the global usage-stats recording needs the growth, not the
    /// replaced cumulative per-file counters).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn upsert_tracked_change(&self, c: &NewTrackedChange) -> Result<Option<(i64, i64)>> {
        dispatch!(self, backend => backend.upsert_tracked_change(c).await)
    }

    /// Max cumulative `(additions, deletions)` across the **sibling** rows for
    /// the same `(workspace, path, stage)` — every row except `agent_id`'s own
    /// (`NULL` keys separately via `IS NOT`). `Ok(None)` when the path has no
    /// sibling rows. Used by the file-tracking pipeline as the usage-stats
    /// baseline for a fresh row on an already-tracked path (monorepo#1009):
    /// each row carries the file's full diff counters, so a new agent's first
    /// row must not re-record lines a sibling row already accounted for.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn max_sibling_tracked_change_counters(
        &self,
        workspace_id: &WorkspaceId,
        path: &str,
        stage: &str,
        agent_id: Option<&str>,
    ) -> Result<Option<(i64, i64)>> {
        dispatch!(self, backend => backend.max_sibling_tracked_change_counters(workspace_id, path, stage, agent_id).await)
    }

    /// Transition the `stage` of a workspace's tracked-change rows for `path`
    /// from `from_stage` to `to_stage` in place, stamping `updated_at` and
    /// preserving every attribution column (`agent_id`/`session_id`/`turn`) and
    /// the recorded stats/blobs. Backs `file-tracking.stage`/`unstage` (M4.8):
    /// staging/unstaging a file moves its audit row across the git stage without
    /// dropping who produced it. Returns the number of rows transitioned.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn set_tracked_change_stage(
        &self,
        workspace_id: &WorkspaceId,
        path: &str,
        from_stage: &str,
        to_stage: &str,
    ) -> Result<u64> {
        dispatch!(self, backend => backend.set_tracked_change_stage(workspace_id, path, from_stage, to_stage).await)
    }

    /// Batched variant of [`Store::set_tracked_change_stage`]: transition all
    /// tracked-change rows in `workspace_id` whose `path` is in `paths` and
    /// whose `stage` is in `from_stages` to `to_stage` inside a single write
    /// transaction. Returns the total number of rows transitioned.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn set_tracked_change_stage_batch(
        &self,
        workspace_id: &WorkspaceId,
        paths: &[String],
        from_stages: &[&str],
        to_stage: &str,
    ) -> Result<u64> {
        dispatch!(self, backend => backend.set_tracked_change_stage_batch(workspace_id, paths, from_stages, to_stage).await)
    }

    /// Transition every tracked-change row in `workspace_id` currently at
    /// `from_stage` to `to_stage` in a single `UPDATE`. Returns the number of
    /// rows transitioned.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn set_workspace_tracked_change_stage(
        &self,
        workspace_id: &WorkspaceId,
        from_stage: &str,
        to_stage: &str,
    ) -> Result<u64> {
        dispatch!(self, backend => backend.set_workspace_tracked_change_stage(workspace_id, from_stage, to_stage).await)
    }

    /// Ids of the workspaces that have at least one tracked change at a
    /// working stage (`unstaged`/`staged`) — the candidate set for the
    /// stale-row sweep (intent-hq/intent#7266), so a pass never scans a
    /// workspace with nothing to prune.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_workspaces_with_working_tracked_changes(&self) -> Result<Vec<WorkspaceId>> {
        dispatch!(self, backend => backend.list_workspaces_with_working_tracked_changes().await)
    }

    /// Delete tracked-change rows of `workspace_id` named by `(id, updated_at)`
    /// pairs, but only while each row is still at a working stage
    /// (`unstaged`/`staged`) **and** its `updated_at` is exactly the value the
    /// caller judged — so a row re-recorded or moved to `committed` after the
    /// caller read it survives (the stale-row sweep, intent-hq/intent#7266).
    /// Returns the number of rows deleted.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn delete_unchanged_working_tracked_changes(
        &self,
        workspace_id: &WorkspaceId,
        rows: &[(String, String)],
    ) -> Result<u64> {
        dispatch!(self, backend => backend.delete_unchanged_working_tracked_changes(workspace_id, rows).await)
    }

    /// List a workspace's tracked changes, oldest first. Internal read used by the
    /// pipeline + tests (the UI-facing reads land in M4.8).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_tracked_changes(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<TrackedChangeRow>> {
        dispatch!(self, backend => backend.list_tracked_changes(workspace_id).await)
    }
}

impl crate::SqliteStore {
    pub async fn upsert_tracked_change(&self, c: &NewTrackedChange) -> Result<Option<(i64, i64)>> {
        let now = now_iso();
        let existing: Option<(String, i64, i64)> = sqlx::query(
            "SELECT id, additions, deletions FROM tracked_changes \
             WHERE workspace_id = ? AND path = ? AND stage = ? AND agent_id IS ?",
        )
        .bind(&c.workspace_id.0)
        .bind(&c.path)
        .bind(&c.stage)
        .bind(&c.agent_id)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("lookup tracked change failed: {e}")))?
        .map(|r| {
            (
                r.get::<String, _>("id"),
                r.get::<i64, _>("additions"),
                r.get::<i64, _>("deletions"),
            )
        });

        if let Some((id, prev_additions, prev_deletions)) = existing {
            sqlx::query(
                "UPDATE tracked_changes SET status = ?, agent_id = ?, session_id = ?, \
                 turn = ?, commit_hash = ?, old_blob_sha = ?, new_blob_sha = ?, \
                 additions = ?, deletions = ?, updated_at = ? WHERE id = ?",
            )
            .bind(&c.status)
            .bind(&c.agent_id)
            .bind(&c.session_id)
            .bind(c.turn)
            .bind(&c.commit_hash)
            .bind(&c.old_blob_sha)
            .bind(&c.new_blob_sha)
            .bind(c.additions)
            .bind(c.deletions)
            .bind(&now)
            .bind(&id)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("update tracked change failed: {e}")))?;
            Ok(Some((prev_additions, prev_deletions)))
        } else {
            let id = Uuid::now_v7().to_string();
            let sql = format!(
                "INSERT INTO tracked_changes ({TRACKED_CHANGE_COLUMNS}) \
                 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
            );
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&id)
                .bind(&c.workspace_id.0)
                .bind(&c.path)
                .bind(&c.stage)
                .bind(&c.status)
                .bind(&c.agent_id)
                .bind(&c.session_id)
                .bind(c.turn)
                .bind(&c.commit_hash)
                .bind(&c.old_blob_sha)
                .bind(&c.new_blob_sha)
                .bind(c.additions)
                .bind(c.deletions)
                .bind(&now)
                .bind(&now)
                .execute(self.write_pool())
                .await
                .map_err(|e| Error::Internal(format!("insert tracked change failed: {e}")))?;
            Ok(None)
        }
    }

    pub async fn max_sibling_tracked_change_counters(
        &self,
        workspace_id: &WorkspaceId,
        path: &str,
        stage: &str,
        agent_id: Option<&str>,
    ) -> Result<Option<(i64, i64)>> {
        let row = sqlx::query(
            "SELECT MAX(additions) AS additions, MAX(deletions) AS deletions \
             FROM tracked_changes \
             WHERE workspace_id = ? AND path = ? AND stage = ? AND agent_id IS NOT ?",
        )
        .bind(&workspace_id.0)
        .bind(path)
        .bind(stage)
        .bind(agent_id)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("max sibling tracked change failed: {e}")))?;
        let additions: Option<i64> = row.get("additions");
        let deletions: Option<i64> = row.get("deletions");
        Ok(additions.zip(deletions))
    }

    pub async fn set_tracked_change_stage(
        &self,
        workspace_id: &WorkspaceId,
        path: &str,
        from_stage: &str,
        to_stage: &str,
    ) -> Result<u64> {
        let now = now_iso();
        let result = sqlx::query(
            "UPDATE tracked_changes SET stage = ?, updated_at = ? \
             WHERE workspace_id = ? AND path = ? AND stage = ?",
        )
        .bind(to_stage)
        .bind(&now)
        .bind(&workspace_id.0)
        .bind(path)
        .bind(from_stage)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("transition tracked change failed: {e}")))?;
        Ok(result.rows_affected())
    }

    pub async fn set_tracked_change_stage_batch(
        &self,
        workspace_id: &WorkspaceId,
        paths: &[String],
        from_stages: &[&str],
        to_stage: &str,
    ) -> Result<u64> {
        const CHUNK: usize = 500;
        if paths.is_empty() || from_stages.is_empty() {
            return Ok(0);
        }
        let now = now_iso();
        let stage_placeholders = vec!["?"; from_stages.len()].join(", ");
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| Error::Internal(format!("begin tracked change batch tx failed: {e}")))?;
        let mut updated = 0u64;
        for chunk in paths.chunks(CHUNK) {
            let path_placeholders = vec!["?"; chunk.len()].join(", ");
            let sql = format!(
                "UPDATE tracked_changes SET stage = ?, updated_at = ? \
                 WHERE workspace_id = ? AND stage IN ({stage_placeholders}) \
                 AND path IN ({path_placeholders})"
            );
            let mut q = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .persistent(false)
                .bind(to_stage)
                .bind(&now)
                .bind(&workspace_id.0);
            for stage in from_stages {
                q = q.bind(*stage);
            }
            for path in chunk {
                q = q.bind(path);
            }
            let result = q.execute(&mut *tx).await.map_err(|e| {
                Error::Internal(format!("batch transition tracked changes failed: {e}"))
            })?;
            updated += result.rows_affected();
        }
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("commit tracked change batch tx failed: {e}")))?;
        Ok(updated)
    }

    pub async fn set_workspace_tracked_change_stage(
        &self,
        workspace_id: &WorkspaceId,
        from_stage: &str,
        to_stage: &str,
    ) -> Result<u64> {
        let now = now_iso();
        let result = sqlx::query(
            "UPDATE tracked_changes SET stage = ?, updated_at = ? \
             WHERE workspace_id = ? AND stage = ?",
        )
        .bind(to_stage)
        .bind(&now)
        .bind(&workspace_id.0)
        .bind(from_stage)
        .execute(self.write_pool())
        .await
        .map_err(|e| {
            Error::Internal(format!("transition workspace tracked changes failed: {e}"))
        })?;
        Ok(result.rows_affected())
    }

    pub async fn list_workspaces_with_working_tracked_changes(&self) -> Result<Vec<WorkspaceId>> {
        let rows = sqlx::query(
            "SELECT DISTINCT workspace_id FROM tracked_changes \
             WHERE stage IN ('unstaged', 'staged') ORDER BY workspace_id",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list tracked-change workspaces failed: {e}")))?;
        Ok(rows
            .iter()
            .map(|r| WorkspaceId(r.get("workspace_id")))
            .collect())
    }

    pub async fn delete_unchanged_working_tracked_changes(
        &self,
        workspace_id: &WorkspaceId,
        rows: &[(String, String)],
    ) -> Result<u64> {
        // Two parameters per row: stay well under SQLite's bound-parameter limit.
        const CHUNK: usize = 400;
        let mut deleted = 0;
        for chunk in rows.chunks(CHUNK) {
            let pairs = vec!["(?, ?)"; chunk.len()].join(", ");
            let sql = format!(
                "DELETE FROM tracked_changes WHERE workspace_id = ? \
                 AND stage IN ('unstaged', 'staged') \
                 AND (id, updated_at) IN (VALUES {pairs})"
            );
            let mut q = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .persistent(false)
                .bind(&workspace_id.0);
            for (id, updated_at) in chunk {
                q = q.bind(id).bind(updated_at);
            }
            let result = q
                .execute(self.write_pool())
                .await
                .map_err(|e| Error::Internal(format!("delete tracked changes failed: {e}")))?;
            deleted += result.rows_affected();
        }
        Ok(deleted)
    }

    pub async fn list_tracked_changes(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<TrackedChangeRow>> {
        let sql = format!(
            "SELECT {TRACKED_CHANGE_COLUMNS} FROM tracked_changes \
             WHERE workspace_id = ? ORDER BY created_at"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list tracked changes failed: {e}")))?;
        rows.iter().map(map_tracked_change_row).collect()
    }
}

#[expect(clippy::unnecessary_wraps)] // row mapper; call sites collect::<Result<_>> uniformly
fn map_tracked_change_row(r: &SqliteRow) -> Result<TrackedChangeRow> {
    Ok(TrackedChangeRow {
        id: r.get("id"),
        workspace_id: WorkspaceId(r.get("workspace_id")),
        path: r.get("path"),
        stage: r.get("stage"),
        status: r.get("status"),
        agent_id: r.get("agent_id"),
        session_id: r.get("session_id"),
        turn: r.get("turn"),
        commit_hash: r.get("commit_hash"),
        old_blob_sha: r.get("old_blob_sha"),
        new_blob_sha: r.get("new_blob_sha"),
        additions: r.get("additions"),
        deletions: r.get("deletions"),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("tracked.db")).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO workspace(id,title,branch,created_at,updated_at)
             VALUES ('w1','One','main','c','u'), ('w2','Two','main','c','u'),
                    ('w3','Three','main','c','u');",
        )
        .execute(store.write_pool())
        .await
        .unwrap();
        (dir, store)
    }

    fn change(ws: &str, path: &str, stage: &str) -> NewTrackedChange {
        NewTrackedChange {
            workspace_id: WorkspaceId(ws.to_string()),
            path: path.to_string(),
            stage: stage.to_string(),
            status: "modified".to_string(),
            agent_id: Some("agent".to_string()),
            session_id: None,
            turn: None,
            commit_hash: None,
            old_blob_sha: None,
            new_blob_sha: None,
            additions: 1,
            deletions: 0,
        }
    }

    #[tokio::test]
    async fn lists_only_workspaces_with_working_stage_rows() {
        let (_dir, store) = store().await;
        store
            .upsert_tracked_change(&change("w1", "a", "unstaged"))
            .await
            .unwrap();
        store
            .upsert_tracked_change(&change("w2", "b", "committed"))
            .await
            .unwrap();
        store
            .upsert_tracked_change(&change("w3", "c", "staged"))
            .await
            .unwrap();
        let ids = store
            .list_workspaces_with_working_tracked_changes()
            .await
            .unwrap();
        assert_eq!(
            ids,
            vec![WorkspaceId("w1".to_string()), WorkspaceId("w3".to_string())]
        );
    }

    #[tokio::test]
    async fn delete_requires_working_stage_and_unchanged_timestamp() {
        let (_dir, store) = store().await;
        let ws = WorkspaceId("w1".to_string());
        for (path, stage) in [
            ("stale", "unstaged"),
            ("staged", "staged"),
            ("touched", "unstaged"),
            ("committed", "unstaged"),
        ] {
            store
                .upsert_tracked_change(&change("w1", path, stage))
                .await
                .unwrap();
        }
        let judged: Vec<(String, String)> = store
            .list_tracked_changes(&ws)
            .await
            .unwrap()
            .into_iter()
            .map(|r| (r.id, r.updated_at))
            .collect();
        // After judging: one row is re-recorded, one moves to committed.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        store
            .upsert_tracked_change(&change("w1", "touched", "unstaged"))
            .await
            .unwrap();
        store
            .set_tracked_change_stage(&ws, "committed", "unstaged", "committed")
            .await
            .unwrap();
        // A different workspace's id never matches.
        let other = WorkspaceId("w2".to_string());
        assert_eq!(
            store
                .delete_unchanged_working_tracked_changes(&other, &judged)
                .await
                .unwrap(),
            0
        );

        let deleted = store
            .delete_unchanged_working_tracked_changes(&ws, &judged)
            .await
            .unwrap();
        assert_eq!(deleted, 2, "only the untouched working-stage rows go");
        let mut left: Vec<String> = store
            .list_tracked_changes(&ws)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.path)
            .collect();
        left.sort();
        assert_eq!(left, vec!["committed".to_string(), "touched".to_string()]);
    }

    #[tokio::test]
    async fn delete_handles_more_rows_than_one_chunk() {
        let (_dir, store) = store().await;
        let ws = WorkspaceId("w1".to_string());
        for i in 0..1_000 {
            store
                .upsert_tracked_change(&change("w1", &format!("f{i}"), "unstaged"))
                .await
                .unwrap();
        }
        let judged: Vec<(String, String)> = store
            .list_tracked_changes(&ws)
            .await
            .unwrap()
            .into_iter()
            .map(|r| (r.id, r.updated_at))
            .collect();
        assert_eq!(
            store
                .delete_unchanged_working_tracked_changes(&ws, &judged)
                .await
                .unwrap(),
            1_000
        );
        assert!(store.list_tracked_changes(&ws).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn set_tracked_change_stage_batch_handles_multi_stage_isolation_and_chunking() {
        let (_dir, store) = store().await;
        let w1 = WorkspaceId("w1".to_string());
        let w2 = WorkspaceId("w2".to_string());

        // Empty inputs are no-ops.
        assert_eq!(
            store
                .set_tracked_change_stage_batch(&w1, &[], &["staged"], "committed")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .set_tracked_change_stage_batch(&w1, &["a.rs".to_string()], &[], "committed")
                .await
                .unwrap(),
            0
        );

        // Seed 600 paths in w1 (crossing the 500-path chunk boundary):
        // even -> staged, odd -> unstaged, plus an untouched pushed row and a w2 row.
        let mut paths = Vec::with_capacity(600);
        for i in 0..600 {
            let path = format!("src/f{i}.rs");
            let stage = if i % 2 == 0 { "staged" } else { "unstaged" };
            store
                .upsert_tracked_change(&change("w1", &path, stage))
                .await
                .unwrap();
            paths.push(path);
        }
        store
            .upsert_tracked_change(&change("w1", "src/pushed.rs", "pushed"))
            .await
            .unwrap();
        store
            .upsert_tracked_change(&change("w2", "src/f0.rs", "staged"))
            .await
            .unwrap();

        let moved = store
            .set_tracked_change_stage_batch(&w1, &paths, &["staged", "unstaged"], "committed")
            .await
            .unwrap();
        assert_eq!(moved, 600);

        let w1_rows = store.list_tracked_changes(&w1).await.unwrap();
        assert_eq!(
            w1_rows.iter().filter(|r| r.stage == "committed").count(),
            600
        );
        assert_eq!(
            w1_rows
                .iter()
                .find(|r| r.path == "src/pushed.rs")
                .unwrap()
                .stage,
            "pushed"
        );
        // Workspace w2 must be unaffected.
        let w2_rows = store.list_tracked_changes(&w2).await.unwrap();
        assert_eq!(w2_rows.len(), 1);
        assert_eq!(w2_rows[0].stage, "staged");
    }

    #[tokio::test]
    async fn set_workspace_tracked_change_stage_moves_matching_stage_only() {
        let (_dir, store) = store().await;
        let w1 = WorkspaceId("w1".to_string());
        let w2 = WorkspaceId("w2".to_string());

        store
            .upsert_tracked_change(&change("w1", "a.rs", "committed"))
            .await
            .unwrap();
        store
            .upsert_tracked_change(&change("w1", "b.rs", "committed"))
            .await
            .unwrap();
        store
            .upsert_tracked_change(&change("w1", "c.rs", "unstaged"))
            .await
            .unwrap();
        store
            .upsert_tracked_change(&change("w2", "a.rs", "committed"))
            .await
            .unwrap();

        let moved = store
            .set_workspace_tracked_change_stage(&w1, "committed", "pushed")
            .await
            .unwrap();
        assert_eq!(moved, 2);

        let w1_rows = store.list_tracked_changes(&w1).await.unwrap();
        assert_eq!(w1_rows.iter().filter(|r| r.stage == "pushed").count(), 2);
        assert_eq!(w1_rows.iter().filter(|r| r.stage == "unstaged").count(), 1);
        let w2_rows = store.list_tracked_changes(&w2).await.unwrap();
        assert_eq!(w2_rows[0].stage, "committed");
    }
}
