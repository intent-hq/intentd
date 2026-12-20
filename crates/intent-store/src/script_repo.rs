//! Script-definition registry (`script.*`, PROTOCOL §5.8). Parity with the
//! FE's `.workspace/scripts.json` persistence: definitions survive a daemon
//! restart and are hydrated into the runtime registry on boot. Archive state
//! and the compact latest result are durable; PTY runtime/output remain transient.
//! Recovery uses the `was_running` marker
//! (stored-on-write), which records that a service-mode script was running
//! when the daemon died so hydration can surface `previouslyRunning`.

use std::collections::BTreeMap;

use intent_core::{Error, Result, Script, ScriptLastRun, WorkspaceId};
use sqlx::sqlite::SqliteRow;
use sqlx::Row;

use crate::{enum_from_db, enum_to_db, Store};

const SCRIPT_COLUMNS: &str = "id, workspace_id, name, command, cwd, env, mode, category, \
    source, auto_start, created_at, updated_at, purpose, archived_at, last_run, remote_author, health_url, ready_pattern";

impl Store {
    /// Whether this workspace has ever held a script definition. Unlike row
    /// membership, this remains true after the final script is removed.
    ///
    /// # Errors
    /// Returns `Error::Internal` if the database read fails.
    pub async fn workspace_scripts_initialized(&self, workspace_id: &WorkspaceId) -> Result<bool> {
        dispatch!(self, backend => backend.workspace_scripts_initialized(workspace_id).await)
    }

    /// Resolve a script's durable scope without reading its command or environment.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database read fails.
    pub async fn script_workspace(&self, id: &str) -> Result<Option<WorkspaceId>> {
        dispatch!(self, backend => backend.script_workspace(id).await)
    }

    /// Insert or replace a script definition, keyed on `id` (mirrors the FE
    /// `upsertScript`: an existing id is fully replaced). The replace resets
    /// the `was_running` marker to its default (cleared) — an upserted
    /// definition starts a fresh runtime life.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn upsert_script(&self, s: &Script) -> Result<()> {
        dispatch!(self, backend => backend.upsert_script(s).await)
    }

    /// Upsert a definition only if its id is new or already belongs to this
    /// workspace. The scope check and write use a single atomic statement.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` for an id in another workspace, or
    /// `Error::Internal` if the database operation fails.
    pub async fn upsert_script_in_workspace(&self, s: &Script) -> Result<()> {
        dispatch!(self, backend => backend.upsert_script_in_workspace(s).await)
    }

    /// Bulk [`upsert_script`](Self::upsert_script): insert or replace many
    /// definitions in chunked multi-row statements inside one transaction, so
    /// persisting N scripts costs O(1) statements and is all-or-nothing
    /// (intent-hq/monorepo#1778 — the `script.list` bootstrap used to trip the
    /// per-dispatch statement budget with one INSERT per repo-config script).
    /// Chunked to stay under the bundled `SQLite`'s `SQLITE_MAX_VARIABLE_NUMBER`
    /// (32766 since 3.32).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn upsert_scripts(&self, scripts: &[Script]) -> Result<()> {
        dispatch!(self, backend => backend.upsert_scripts(scripts).await)
    }

    /// Seed defaults only if no definition has ever been persisted in this
    /// workspace. The initialization claim and inserts commit together, so a
    /// stale first-use reader cannot undo a concurrent create followed by purge.
    /// Empty defaults do not initialize the workspace. Returns whether seeded.
    ///
    /// # Errors
    /// Returns `Error::InvalidParams` for a script in another workspace, or
    /// `Error::Internal` if the transaction fails (the claim is rolled back).
    pub async fn bootstrap_scripts(
        &self,
        workspace_id: &WorkspaceId,
        scripts: &[Script],
    ) -> Result<bool> {
        dispatch!(self, backend => backend.bootstrap_scripts(workspace_id, scripts).await)
    }

    /// Delete a script definition by `id` (FE `removeScript`). Returns whether
    /// a row was actually removed; deleting an unknown id is not an error.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn remove_script(&self, id: &str) -> Result<bool> {
        dispatch!(self, backend => backend.remove_script(id).await)
    }

    /// Delete only the definition in the admitted workspace. Scope validation
    /// and deletion are one statement, including when an id was moved after
    /// a caller's earlier runtime lookup.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` for an absent or foreign id, or
    /// `Error::Internal` if the database operation fails.
    pub async fn remove_script_in_workspace(
        &self,
        workspace_id: &WorkspaceId,
        id: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.remove_script_in_workspace(workspace_id, id).await)
    }

    /// List every persisted script definition (all workspaces), oldest first —
    /// the boot-time hydration read.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_all_scripts(&self) -> Result<Vec<Script>> {
        dispatch!(self, backend => backend.list_all_scripts().await)
    }

    /// Hydrate only unarchived definitions; archived output remains a known-ID read.
    /// # Errors
    /// Returns database or decoding errors.
    pub async fn list_unarchived_scripts(&self) -> Result<Vec<Script>> {
        dispatch!(self, backend => backend.list_unarchived_scripts().await)
    }

    /// Read one unarchived definition without fetching an excluded archived body.
    /// # Errors
    /// Returns database or decoding errors.
    pub async fn get_active_script(&self, ws: &WorkspaceId, id: &str) -> Result<Option<Script>> {
        dispatch!(self, backend => backend.get_active_script(ws, id).await)
    }

    /// Read one persisted definition only if it belongs to this workspace.
    ///
    /// # Errors
    /// Returns `Error::Internal` if the database read or decoding fails.
    pub async fn get_script_in_workspace(
        &self,
        workspace_id: &WorkspaceId,
        id: &str,
    ) -> Result<Option<Script>> {
        dispatch!(self, backend => backend.get_script_in_workspace(workspace_id, id).await)
    }

    /// Commit archive state without replacing the definition, result or recovery marker.
    /// # Errors
    /// Returns a database error or `NotFound` for a foreign/missing definition.
    pub async fn set_script_archived_at(
        &self,
        workspace_id: &WorkspaceId,
        id: &str,
        archived_at: Option<&str>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_script_archived_at(workspace_id, id, archived_at).await)
    }

    /// Persist command admission before spawn; retain the preceding result.
    /// # Errors
    /// Returns a database error or `NotFound` for a missing/foreign definition.
    pub async fn admit_script_run(&self, ws: &WorkspaceId, id: &str, token: &str) -> Result<()> {
        dispatch!(self, backend => backend.admit_script_run(ws, id, token).await)
    }

    /// Persist the observed start only for the still-current admission.
    /// # Errors
    /// Returns a database error.
    pub async fn start_script_run(
        &self,
        ws: &WorkspaceId,
        id: &str,
        token: &str,
        started: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.start_script_run(ws, id, token, started).await)
    }

    /// Cancel an unspawned RPC reservation without inventing a result.
    /// # Errors
    /// Returns a database error.
    pub async fn abandon_script_run(
        &self,
        ws: &WorkspaceId,
        id: &str,
        token: &str,
        preserve_marker: bool,
    ) -> Result<()> {
        dispatch!(self, backend => backend.abandon_script_run(ws, id, token, preserve_marker).await)
    }

    /// Atomically settle the matching admission and retire explicit one-offs.
    /// A replaced, removed, already settled or newer run is an unchanged false.
    /// Recovery keeps the command lost marker or existing service restore marker,
    /// but never recreates a dismissed service marker; it consumes the token.
    /// # Errors
    /// Returns a database/encoding error; neither result nor archive is changed.
    pub async fn settle_script_run(
        &self,
        ws: &WorkspaceId,
        id: &str,
        token: &str,
        result: &ScriptLastRun,
        recovery: bool,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.settle_script_run(ws, id, token, result, recovery).await)
    }

    /// Outstanding durable command admissions, including pre-spawn/restart gaps.
    /// # Errors
    /// Returns a database error.
    pub async fn pending_script_runs(
        &self,
    ) -> Result<Vec<(WorkspaceId, String, String, Option<String>)>> {
        dispatch!(self, backend => backend.pending_script_runs().await)
    }

    /// Set or clear the service was-running marker (stored-on-write): set on a
    /// service-mode script's successful start, cleared on user `script.stop`
    /// and natural exit (`script.remove` deletes the row). Scoped to
    /// `workspace_id` — the runtime registry permits the same client-supplied
    /// id in separate workspaces, so an id-only write could mark a row owned
    /// by another workspace. Unknown ids are a no-op, not an error.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn set_script_was_running(
        &self,
        workspace_id: &str,
        id: &str,
        was_running: bool,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_script_was_running(workspace_id, id, was_running).await)
    }

    /// Change only a definition's `autoStart` (and `updatedAt`), leaving the
    /// was-running marker and last run untouched. Returns whether a row in
    /// `workspace_id` changed.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn set_script_auto_start(
        &self,
        workspace_id: &str,
        id: &str,
        auto_start: Option<bool>,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_script_auto_start(workspace_id, id, auto_start, updated_at).await)
    }

    /// `(workspace_id, id)` pairs of scripts still carrying the was-running
    /// marker — the boot-time hydration read behind the `previouslyRunning`
    /// runtime field. Workspace-qualified because the same client-supplied id
    /// may exist in separate workspaces.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_was_running_script_ids(&self) -> Result<Vec<(String, String)>> {
        dispatch!(self, backend => backend.list_was_running_script_ids().await)
    }
}

impl crate::SqliteStore {
    pub async fn workspace_scripts_initialized(&self, workspace_id: &WorkspaceId) -> Result<bool> {
        sqlx::query_scalar::<_, bool>("SELECT scripts_initialized FROM workspace WHERE id = ?")
            .bind(workspace_id.as_str())
            .fetch_optional(self.read_pool())
            .await
            .map(|value| value.unwrap_or(false))
            .map_err(|e| Error::Internal(format!("get scripts initialization failed: {e}")))
    }

    pub async fn script_workspace(&self, id: &str) -> Result<Option<WorkspaceId>> {
        let workspace =
            sqlx::query_scalar::<_, String>("SELECT workspace_id FROM script WHERE id = ?")
                .bind(id)
                .fetch_optional(self.read_pool())
                .await
                .map_err(|e| Error::Internal(format!("get script workspace failed: {e}")))?;
        Ok(workspace.map(WorkspaceId::from))
    }

    pub async fn upsert_script(&self, s: &Script) -> Result<()> {
        self.upsert_script_with_scope(s, false).await
    }

    pub async fn upsert_script_in_workspace(&self, s: &Script) -> Result<()> {
        self.upsert_script_with_scope(s, true).await
    }

    async fn upsert_script_with_scope(&self, s: &Script, scoped: bool) -> Result<()> {
        let sql = format!(
            "INSERT OR REPLACE INTO script ({SCRIPT_COLUMNS}) SELECT ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,? \
             WHERE ? = 0 OR NOT EXISTS (SELECT 1 FROM script WHERE id = ? AND workspace_id != ?)"
        );
        let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&s.id)
            .bind(&s.workspace_id)
            .bind(&s.name)
            .bind(&s.command)
            .bind(&s.cwd)
            .bind(env_to_db(s)?)
            .bind(enum_to_db(&s.mode)?)
            .bind(&s.category)
            .bind(&s.source)
            .bind(s.auto_start.map(i64::from))
            .bind(&s.created_at)
            .bind(&s.updated_at)
            .bind(enum_to_db(&s.purpose)?)
            .bind(&s.archived_at)
            .bind(
                s.last_run
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|e| Error::Internal(format!("encode script result failed: {e}")))?,
            )
            .bind(remote_author_to_db(s)?)
            .bind(&s.health_url)
            .bind(&s.ready_pattern)
            .bind(scoped)
            .bind(&s.id)
            .bind(&s.workspace_id)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("upsert script failed: {e}")))?;
        if result.rows_affected() == 0 {
            return Err(Error::NotFound(format!("script {}", s.id)));
        }
        self.bump_auth_epoch();
        Ok(())
    }

    pub async fn upsert_scripts(&self, scripts: &[Script]) -> Result<()> {
        self.upsert_scripts_inner(scripts, None).await.map(|_| ())
    }

    pub async fn bootstrap_scripts(
        &self,
        workspace_id: &WorkspaceId,
        scripts: &[Script],
    ) -> Result<bool> {
        if scripts.is_empty() {
            return Ok(false);
        }
        if scripts
            .iter()
            .any(|s| s.workspace_id != workspace_id.as_str())
        {
            return Err(Error::InvalidParams(
                "bootstrap scripts workspace mismatch".into(),
            ));
        }
        self.upsert_scripts_inner(scripts, Some(workspace_id)).await
    }

    async fn upsert_scripts_inner(
        &self,
        scripts: &[Script],
        initialize_workspace: Option<&WorkspaceId>,
    ) -> Result<bool> {
        // Per-row bind count derived from SCRIPT_COLUMNS so the placeholder
        // row and chunk math cannot drift if the persisted set changes: each
        // statement stays under SQLite's 32766-variable cap, and one chunk
        // covers any plausible repo config, so the statement count stays flat.
        const MAX_BINDS_PER_STATEMENT: usize = 32_000;
        let binds_per_row = SCRIPT_COLUMNS.split(',').count();
        let rows_per_statement = MAX_BINDS_PER_STATEMENT / binds_per_row;
        let row = format!("({})", vec!["?"; binds_per_row].join(","));
        let mut tx = self
            .write_pool()
            .begin()
            .await
            .map_err(|e| Error::Internal(format!("bulk upsert scripts begin failed: {e}")))?;
        if let Some(workspace_id) = initialize_workspace {
            let claimed = sqlx::query(
                "UPDATE workspace SET scripts_initialized = 1 WHERE id = ? AND scripts_initialized = 0",
            )
            .bind(workspace_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("claim script initialization failed: {e}")))?;
            if claimed.rows_affected() == 0 {
                tx.rollback().await.map_err(|e| {
                    Error::Internal(format!("script initialization rollback failed: {e}"))
                })?;
                return Ok(false);
            }
        }
        for chunk in scripts.chunks(rows_per_statement) {
            let placeholders = vec![row.as_str(); chunk.len()].join(",");
            let sql =
                format!("INSERT OR REPLACE INTO script ({SCRIPT_COLUMNS}) VALUES {placeholders}");
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
            for s in chunk {
                query = query
                    .bind(&s.id)
                    .bind(&s.workspace_id)
                    .bind(&s.name)
                    .bind(&s.command)
                    .bind(&s.cwd)
                    .bind(env_to_db(s)?)
                    .bind(enum_to_db(&s.mode)?)
                    .bind(&s.category)
                    .bind(&s.source)
                    .bind(s.auto_start.map(i64::from))
                    .bind(&s.created_at)
                    .bind(&s.updated_at)
                    .bind(enum_to_db(&s.purpose)?)
                    .bind(&s.archived_at)
                    .bind(
                        s.last_run
                            .as_ref()
                            .map(serde_json::to_string)
                            .transpose()
                            .map_err(|e| {
                                Error::Internal(format!("encode script result failed: {e}"))
                            })?,
                    )
                    .bind(remote_author_to_db(s)?)
                    .bind(&s.health_url)
                    .bind(&s.ready_pattern);
            }
            query
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("bulk upsert scripts failed: {e}")))?;
        }
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("bulk upsert scripts commit failed: {e}")))?;
        self.bump_auth_epoch();
        Ok(true)
    }

    pub async fn remove_script(&self, id: &str) -> Result<bool> {
        let res = sqlx::query("DELETE FROM script WHERE id = ?")
            .bind(id)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("remove script failed: {e}")))?;
        if res.rows_affected() > 0 {
            self.bump_auth_epoch();
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub async fn remove_script_in_workspace(
        &self,
        workspace_id: &WorkspaceId,
        id: &str,
    ) -> Result<()> {
        let res = sqlx::query("DELETE FROM script WHERE id = ? AND workspace_id = ?")
            .bind(id)
            .bind(workspace_id.as_str())
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("remove script failed: {e}")))?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound(format!("script {id}")));
        }
        self.bump_auth_epoch();
        Ok(())
    }

    pub async fn list_all_scripts(&self) -> Result<Vec<Script>> {
        let sql = format!("SELECT {SCRIPT_COLUMNS} FROM script ORDER BY created_at, id");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list scripts failed: {e}")))?;
        rows.iter().map(map_script_row).collect()
    }

    pub async fn list_unarchived_scripts(&self) -> Result<Vec<Script>> {
        let sql = format!(
            "SELECT {SCRIPT_COLUMNS} FROM script WHERE archived_at IS NULL ORDER BY created_at,id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(e.to_string()))?;
        rows.iter().map(map_script_row).collect()
    }
    pub async fn get_active_script(&self, ws: &WorkspaceId, id: &str) -> Result<Option<Script>> {
        let sql=format!("SELECT {SCRIPT_COLUMNS} FROM script WHERE workspace_id=? AND id=? AND archived_at IS NULL");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(ws.as_str())
            .bind(id)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(e.to_string()))?;
        row.as_ref().map(map_script_row).transpose()
    }

    pub async fn get_script_in_workspace(
        &self,
        workspace_id: &WorkspaceId,
        id: &str,
    ) -> Result<Option<Script>> {
        let sql = format!("SELECT {SCRIPT_COLUMNS} FROM script WHERE id = ? AND workspace_id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(id)
            .bind(&workspace_id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get script failed: {e}")))?;
        row.as_ref().map(map_script_row).transpose()
    }

    pub async fn set_script_archived_at(
        &self,
        workspace_id: &WorkspaceId,
        id: &str,
        archived_at: Option<&str>,
    ) -> Result<()> {
        let result =
            sqlx::query("UPDATE script SET archived_at = ? WHERE workspace_id = ? AND id = ?")
                .bind(archived_at)
                .bind(workspace_id.as_str())
                .bind(id)
                .execute(self.write_pool())
                .await
                .map_err(|e| Error::Internal(format!("archive script failed: {e}")))?;
        if result.rows_affected() == 0 {
            return Err(Error::NotFound(format!("script {id}")));
        }
        self.bump_auth_epoch();
        Ok(())
    }

    pub async fn admit_script_run(&self, ws: &WorkspaceId, id: &str, token: &str) -> Result<()> {
        let result = sqlx::query("UPDATE script SET pending_run_id = ?, latest_run_id = ?, latest_run_result = NULL, pending_started_at = NULL, was_running = CASE WHEN mode = 'command' THEN 1 ELSE was_running END WHERE workspace_id = ? AND id = ?")
            .bind(token).bind(token).bind(ws.as_str()).bind(id).execute(self.write_pool()).await
            .map_err(|e| Error::Internal(format!("admit script run failed: {e}")))?;
        if result.rows_affected() == 0 {
            return Err(Error::NotFound(format!("script {id}")));
        }
        Ok(())
    }

    pub async fn start_script_run(
        &self,
        ws: &WorkspaceId,
        id: &str,
        token: &str,
        started: &str,
    ) -> Result<()> {
        sqlx::query("UPDATE script SET pending_started_at = ?, was_running = 1 WHERE workspace_id = ? AND id = ? AND pending_run_id = ?")
            .bind(started).bind(ws.as_str()).bind(id).bind(token).execute(self.write_pool()).await
            .map_err(|e| Error::Internal(format!("start script run failed: {e}")))?;
        Ok(())
    }

    pub async fn abandon_script_run(
        &self,
        ws: &WorkspaceId,
        id: &str,
        token: &str,
        preserve_marker: bool,
    ) -> Result<()> {
        sqlx::query("UPDATE script SET pending_run_id = NULL, pending_started_at = NULL, was_running = ? WHERE workspace_id = ? AND id = ? AND pending_run_id = ?")
            .bind(preserve_marker).bind(ws.as_str()).bind(id).bind(token).execute(self.write_pool()).await
            .map_err(|e| Error::Internal(format!("abandon script run failed: {e}")))?;
        Ok(())
    }

    pub async fn settle_script_run(
        &self,
        ws: &WorkspaceId,
        id: &str,
        token: &str,
        result: &ScriptLastRun,
        recovery: bool,
    ) -> Result<bool> {
        let encoded = serde_json::to_string(result).map_err(|e| Error::Internal(e.to_string()))?;
        let result = sqlx::query("UPDATE script SET last_run = CASE WHEN mode = 'command' THEN ? ELSE last_run END, latest_run_result = ?, archived_at = CASE WHEN purpose = 'oneOff' THEN coalesce(archived_at, ?) ELSE archived_at END, pending_run_id = NULL, pending_started_at = NULL, was_running = CASE WHEN ? THEN CASE WHEN mode = 'command' THEN 1 ELSE was_running END ELSE 0 END WHERE workspace_id = ? AND id = ? AND pending_run_id = ?")
            .bind(&encoded).bind(&encoded).bind(&result.stopped_at).bind(recovery).bind(ws.as_str()).bind(id).bind(token)
            .execute(self.write_pool()).await.map_err(|e| Error::Internal(format!("settle script run failed: {e}")))?;
        if result.rows_affected() != 0 {
            self.bump_auth_epoch();
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub async fn pending_script_runs(
        &self,
    ) -> Result<Vec<(WorkspaceId, String, String, Option<String>)>> {
        let rows = sqlx::query("SELECT workspace_id, id, pending_run_id, pending_started_at FROM script WHERE pending_run_id IS NOT NULL")
            .fetch_all(self.read_pool()).await.map_err(|e| Error::Internal(format!("read pending script runs failed: {e}")))?;
        Ok(rows
            .iter()
            .map(|r| {
                (
                    WorkspaceId::from(r.get::<String, _>("workspace_id")),
                    r.get("id"),
                    r.get("pending_run_id"),
                    r.get("pending_started_at"),
                )
            })
            .collect())
    }

    pub async fn set_script_was_running(
        &self,
        workspace_id: &str,
        id: &str,
        was_running: bool,
    ) -> Result<()> {
        sqlx::query("UPDATE script SET was_running = ? WHERE id = ? AND workspace_id = ?")
            .bind(i64::from(was_running))
            .bind(id)
            .bind(workspace_id)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("set script was_running failed: {e}")))?;
        Ok(())
    }

    pub async fn set_script_auto_start(
        &self,
        workspace_id: &str,
        id: &str,
        auto_start: Option<bool>,
        updated_at: &str,
    ) -> Result<bool> {
        sqlx::query(
            "UPDATE script SET auto_start = ?, updated_at = ? WHERE id = ? AND workspace_id = ?",
        )
        .bind(auto_start.map(i64::from))
        .bind(updated_at)
        .bind(id)
        .bind(workspace_id)
        .execute(self.write_pool())
        .await
        .map(|r| r.rows_affected() > 0)
        .map_err(|e| Error::Internal(format!("set script auto_start failed: {e}")))
    }

    pub async fn list_was_running_script_ids(&self) -> Result<Vec<(String, String)>> {
        let rows = sqlx::query("SELECT workspace_id, id FROM script WHERE was_running = 1")
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list was-running scripts failed: {e}")))?;
        Ok(rows
            .iter()
            .map(|r| (r.get("workspace_id"), r.get("id")))
            .collect())
    }
}

/// Encode the optional `env` string map to a JSON TEXT column.
pub(crate) fn env_to_db(s: &Script) -> Result<Option<String>> {
    s.env
        .as_ref()
        .map(|env| {
            serde_json::to_string(env)
                .map_err(|e| Error::Internal(format!("encode script env failed: {e}")))
        })
        .transpose()
}

/// Decode the optional `env` JSON TEXT column.
pub(crate) fn env_from_db(s: Option<String>) -> Result<Option<BTreeMap<String, String>>> {
    s.map(|json| {
        serde_json::from_str::<BTreeMap<String, String>>(&json)
            .map_err(|e| Error::Internal(format!("decode script env failed: {e}")))
    })
    .transpose()
}

/// Encode the optional `remote_author` JSON TEXT column.
pub(crate) fn remote_author_to_db(s: &Script) -> Result<Option<String>> {
    s.remote_author
        .as_ref()
        .map(|remote_author| {
            serde_json::to_string(remote_author)
                .map_err(|e| Error::Internal(format!("encode script remoteAuthor failed: {e}")))
        })
        .transpose()
}

fn map_script_row(r: &SqliteRow) -> Result<Script> {
    let col = |name: &str| -> Result<Option<String>> {
        r.try_get::<Option<String>, _>(name)
            .map_err(|e| Error::Internal(format!("column {name}: {e}")))
    };
    Ok(Script {
        purpose: enum_from_db(&r.get::<String, _>("purpose"))?,
        archived_at: col("archived_at")?,
        last_run: col("last_run")?
            .map(|value| serde_json::from_str(&value))
            .transpose()
            .map_err(|e| Error::Internal(format!("decode script result failed: {e}")))?,
        id: r.get("id"),
        workspace_id: r.get("workspace_id"),
        name: r.get("name"),
        command: r.get("command"),
        cwd: col("cwd")?,
        env: env_from_db(col("env")?)?,
        mode: enum_from_db(&r.get::<String, _>("mode"))?,
        category: col("category")?,
        source: r.get("source"),
        auto_start: r
            .try_get::<Option<i64>, _>("auto_start")
            .map_err(|e| Error::Internal(format!("column auto_start: {e}")))?
            .map(|v| v != 0),
        created_at: r.get("created_at"),
        updated_at: col("updated_at")?,
        remote_author: col("remote_author")?
            .map(|value| serde_json::from_str(&value))
            .transpose()
            .map_err(|e| Error::Internal(format!("decode script remoteAuthor failed: {e}")))?,
        health_url: col("health_url")?,
        ready_pattern: col("ready_pattern")?,
    })
}
