//! Hook repository: CRUD for background hooks (agent-owned scheduled
//! scripts). Rows are written through by the hook scheduler and rehydrated at
//! boot via [`Store::load_active_hooks`].

use intent_core::{
    AgentId, Hook, HookId, HookListRow, HookState, HookSummary, Result, WorkspaceId,
};
use sqlx::sqlite::SqliteRow;
use sqlx::Row;

use crate::Store;

const COLUMNS: &str = "hook_id, workspace_id, agent_id, name, code, delay_ms, state, \
    created_at, last_run_at, next_run_at, run_count, last_error, last_logs, last_state, \
    expires_at, perpetual, dispatch_count, cron, run_at";

/// `hook.list` projection: the heavy `code` / `last_logs` / `last_state`
/// columns are read only for ACTIVE rows — `SQLite` evaluates the `CASE` per
/// row, so a retired row's blobs are never hydrated (intent-hq/intent#5307).
const LIST_COLUMNS: &str = "hook_id, workspace_id, agent_id, name, delay_ms, state, \
    created_at, last_run_at, next_run_at, run_count, last_error, expires_at, perpetual, \
    dispatch_count, cron, run_at, \
    CASE WHEN state IN ('scheduled', 'running') THEN code END AS code, \
    CASE WHEN state IN ('scheduled', 'running') THEN last_logs END AS last_logs, \
    CASE WHEN state IN ('scheduled', 'running') THEN last_state END AS last_state";

/// Active hook identity and timing for agent waiting visibility. This internal
/// projection never loads scripts, logs, carried state, or retired hook rows.
#[derive(Debug)]
pub struct ActiveHookMetadata {
    /// Owning agent, used to group a workspace read.
    pub agent_id: AgentId,
    /// Hook identity.
    pub hook_id: HookId,
    /// User-facing hook name.
    pub name: String,
    /// Next scheduled run, absent while running or for legacy rows.
    pub next_run_at: Option<String>,
    /// Expiry, absent for legacy rows.
    pub expires_at: Option<String>,
}

const ACTIVE_BY_AGENT_SQL: &str =
    "SELECT agent_id, hook_id, name, next_run_at, expires_at FROM hook \
     WHERE agent_id = ? AND state IN ('scheduled', 'running') ORDER BY created_at";
const ACTIVE_BY_WORKSPACE_SQL: &str =
    "SELECT agent_id, hook_id, name, next_run_at, expires_at FROM hook \
     WHERE workspace_id = ? AND state IN ('scheduled', 'running') ORDER BY created_at";

pub(crate) fn state_to_db(state: HookState) -> &'static str {
    match state {
        HookState::Scheduled => "scheduled",
        HookState::Running => "running",
        HookState::Dispatched => "dispatched",
        HookState::Evicted => "evicted",
        HookState::Cancelled => "cancelled",
        HookState::Expired => "expired",
    }
}

pub(crate) fn state_from_db(s: &str) -> Result<HookState> {
    match s {
        "scheduled" => Ok(HookState::Scheduled),
        "running" => Ok(HookState::Running),
        "dispatched" => Ok(HookState::Dispatched),
        "evicted" => Ok(HookState::Evicted),
        "cancelled" => Ok(HookState::Cancelled),
        "expired" => Ok(HookState::Expired),
        _ => Err(intent_core::Error::Internal(format!(
            "invalid hook state: {s}"
        ))),
    }
}

fn hook_from_row(r: &SqliteRow) -> Result<Hook> {
    let state: String = r
        .try_get("state")
        .map_err(|e| intent_core::Error::Internal(format!("read hook row failed: {e}")))?;
    let get = |col: &str| -> Result<String> {
        r.try_get::<String, _>(col)
            .map_err(|e| intent_core::Error::Internal(format!("read hook row failed: {e}")))
    };
    let get_opt = |col: &str| -> Result<Option<String>> {
        r.try_get::<Option<String>, _>(col)
            .map_err(|e| intent_core::Error::Internal(format!("read hook row failed: {e}")))
    };
    let get_i64 = |col: &str| -> Result<i64> {
        r.try_get::<i64, _>(col)
            .map_err(|e| intent_core::Error::Internal(format!("read hook row failed: {e}")))
    };
    let perpetual = get_i64("perpetual")? != 0;
    Ok(Hook {
        hook_id: HookId(get("hook_id")?),
        workspace_id: WorkspaceId(get("workspace_id")?),
        agent_id: AgentId(get("agent_id")?),
        name: get("name")?,
        code: get("code")?,
        delay_ms: get_i64("delay_ms")?,
        cron: get_opt("cron")?,
        run_at: get_opt("run_at")?,
        state: state_from_db(&state)?,
        created_at: get("created_at")?,
        last_run_at: get_opt("last_run_at")?,
        next_run_at: get_opt("next_run_at")?,
        run_count: get_i64("run_count")?,
        last_error: get_opt("last_error")?,
        last_logs: get_opt("last_logs")?,
        last_state: get_opt("last_state")?,
        expires_at: get_opt("expires_at")?,
        perpetual,
        dispatch_count: get_i64("dispatch_count")?,
    })
}

/// Map a `LIST_COLUMNS` row: active rows carry their `CASE`-selected blobs
/// and decode as a full [`Hook`]; retired rows decode as a [`HookSummary`].
fn hook_list_row_from_row(r: &SqliteRow) -> Result<HookListRow> {
    let state: String = r
        .try_get("state")
        .map_err(|e| intent_core::Error::Internal(format!("read hook row failed: {e}")))?;
    let state = state_from_db(&state)?;
    if matches!(state, HookState::Scheduled | HookState::Running) {
        return hook_from_row(r).map(HookListRow::Active);
    }
    let get = |col: &str| -> Result<String> {
        r.try_get::<String, _>(col)
            .map_err(|e| intent_core::Error::Internal(format!("read hook row failed: {e}")))
    };
    let get_opt = |col: &str| -> Result<Option<String>> {
        r.try_get::<Option<String>, _>(col)
            .map_err(|e| intent_core::Error::Internal(format!("read hook row failed: {e}")))
    };
    let get_i64 = |col: &str| -> Result<i64> {
        r.try_get::<i64, _>(col)
            .map_err(|e| intent_core::Error::Internal(format!("read hook row failed: {e}")))
    };
    Ok(HookListRow::Retired(HookSummary {
        hook_id: HookId(get("hook_id")?),
        workspace_id: WorkspaceId(get("workspace_id")?),
        agent_id: AgentId(get("agent_id")?),
        name: get("name")?,
        delay_ms: get_i64("delay_ms")?,
        cron: get_opt("cron")?,
        run_at: get_opt("run_at")?,
        state,
        created_at: get("created_at")?,
        last_run_at: get_opt("last_run_at")?,
        next_run_at: get_opt("next_run_at")?,
        run_count: get_i64("run_count")?,
        last_error: get_opt("last_error")?,
        expires_at: get_opt("expires_at")?,
        perpetual: get_i64("perpetual")? != 0,
        dispatch_count: get_i64("dispatch_count")?,
    }))
}

/// Inserts hook row `h` with outbox `wakes` inside the caller's write
/// `conn` (`SQLite`); the caller writes its job row
/// (`hook_job_repo::insert_hook_with_wakes`).
pub(crate) async fn insert_hook_sqlite(
    conn: &mut sqlx::SqliteConnection,
    h: &Hook,
    wakes: Option<&str>,
) -> Result<()> {
    let sql = format!(
        "INSERT INTO hook ({COLUMNS}, pending_wake) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    );
    sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(&h.hook_id.0)
        .bind(&h.workspace_id.0)
        .bind(&h.agent_id.0)
        .bind(&h.name)
        .bind(&h.code)
        .bind(h.delay_ms)
        .bind(state_to_db(h.state))
        .bind(&h.created_at)
        .bind(&h.last_run_at)
        .bind(&h.next_run_at)
        .bind(h.run_count)
        .bind(&h.last_error)
        .bind(&h.last_logs)
        .bind(&h.last_state)
        .bind(&h.expires_at)
        .bind(i64::from(h.perpetual))
        .bind(h.dispatch_count)
        .bind(&h.cron)
        .bind(&h.run_at)
        .bind(wakes)
        .execute(&mut *conn)
        .await
        .map_err(|e| intent_core::Error::Internal(format!("insert hook failed: {e}")))?;
    Ok(())
}

impl Store {
    /// Insert a new hook row and, when it is active, its job row
    /// (`hook_job_repo`), in one transaction.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn insert_hook(&self, h: &Hook) -> Result<()> {
        dispatch!(self, backend => backend.insert_hook(h).await)
    }

    /// Get a hook by id; `NotFound` when absent.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the hook does not exist; `Error::Internal` if the database operation fails.
    pub async fn get_hook(&self, hook_id: &HookId) -> Result<Hook> {
        dispatch!(self, backend => backend.get_hook(hook_id).await)
    }

    /// List all hooks in a workspace, oldest first.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_hooks_by_workspace(&self, workspace_id: &WorkspaceId) -> Result<Vec<Hook>> {
        dispatch!(self, backend => backend.list_hooks_by_workspace(workspace_id).await)
    }

    /// Active hook metadata for one agent, oldest first. Filtering and payload
    /// projection happen in SQL, using the partial active-agent index.
    ///
    /// # Errors
    /// Returns `Error::Internal` if the database read or row decoding fails.
    pub async fn active_hook_metadata_by_agent(
        &self,
        agent_id: &AgentId,
    ) -> Result<Vec<ActiveHookMetadata>> {
        dispatch!(self, backend => backend.active_hook_metadata_by_agent(agent_id).await)
    }

    /// Active hook metadata for a workspace, oldest first, for batched agent
    /// decoration. The partial active-workspace index excludes retired history.
    ///
    /// # Errors
    /// Returns `Error::Internal` if the database read or row decoding fails.
    pub async fn active_hook_metadata_by_workspace(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<ActiveHookMetadata>> {
        dispatch!(self, backend => backend.active_hook_metadata_by_workspace(workspace_id).await)
    }

    /// The `hook.list` read for a workspace (optionally one agent's rows),
    /// oldest first, in ONE statement whose cost is O(rows returned): the
    /// state filter is applied in SQL (`include_retired = false` selects
    /// only `scheduled`/`running` rows), and the heavy `code` / `last_logs`
    /// / `last_state` columns are hydrated only for active rows, so the
    /// retired history a long-lived workspace accumulates is never read in
    /// full (intent-hq/intent#5307).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_hook_rows(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: Option<&AgentId>,
        include_retired: bool,
    ) -> Result<Vec<HookListRow>> {
        dispatch!(self, backend => backend.list_hook_rows(workspace_id, agent_id, include_retired).await)
    }

    /// One `hook.list` page: [`Self::list_hook_rows`]' rows (whole workspace)
    /// in ascending `(created_at, hook_id)` order, strictly after `after`,
    /// at most `limit` rows. Callers read `limit + 1` to learn whether
    /// another page follows.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_hook_rows_page(
        &self,
        workspace_id: &WorkspaceId,
        include_retired: bool,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Result<Vec<(String, HookListRow)>> {
        dispatch!(self, backend => backend.list_hook_rows_page(workspace_id, include_retired, after, limit).await)
    }

    /// Number of ACTIVE (`scheduled`/`running`) hooks owned by an agent —
    /// a count-only aggregate for per-turn surfaces (the agent state
    /// snapshot): no `code`/`last_state` blob hydration and no dependence on
    /// how many terminal rows the agent has accumulated, unlike
    /// [`Store::list_hooks_by_agent`] + in-memory filtering.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_active_hooks_by_agent(&self, agent_id: &AgentId) -> Result<u64> {
        dispatch!(self, backend => backend.count_active_hooks_by_agent(agent_id).await)
    }

    /// Number of ACTIVE (`scheduled`/`running`) hooks in a workspace — the
    /// count-only aggregate behind the `Workspace.waiting` hook probe: no
    /// `code`/`last_state` blob hydration and no dependence on how many
    /// terminal rows the workspace has accumulated over the daemon's
    /// lifetime, unlike [`Store::list_hooks_by_workspace`] + in-memory
    /// filtering (mirrors [`Store::count_active_hooks_by_agent`]).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_active_hooks_by_workspace(&self, workspace_id: &WorkspaceId) -> Result<u64> {
        dispatch!(self, backend => backend.count_active_hooks_by_workspace(workspace_id).await)
    }

    /// Requested workspaces that own at least one active hook, in one
    /// aggregate statement. No hook bodies are hydrated.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` when the aggregate query fails.
    pub async fn workspaces_with_active_hooks(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<std::collections::HashSet<WorkspaceId>> {
        dispatch!(self, backend => backend.workspaces_with_active_hooks(workspace_ids).await)
    }

    /// List all hooks owned by an agent, oldest first.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_hooks_by_agent(&self, agent_id: &AgentId) -> Result<Vec<Hook>> {
        dispatch!(self, backend => backend.list_hooks_by_agent(agent_id).await)
    }

    /// Set a hook's lifecycle state; `NotFound` when the row is absent.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the hook does not exist; `Error::Internal` if the database operation fails.
    pub async fn update_hook_state(&self, hook_id: &HookId, state: HookState) -> Result<()> {
        dispatch!(self, backend => backend.update_hook_state(hook_id, state).await)
    }

    /// Atomically persist a hook's TTL expiry: a single UPDATE sets
    /// `state = 'expired'` AND clears `next_run_at`, so no reader can ever
    /// observe an expired hook with a stale `next_run_at`; `NotFound` when
    /// the row is absent.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the hook does not exist; `Error::Internal` if the database operation fails.
    pub async fn expire_hook(&self, hook_id: &HookId) -> Result<()> {
        dispatch!(self, backend => backend.expire_hook(hook_id).await)
    }

    /// Record a completed run: bump `run_count`, set `last_run_at`, and set
    /// (or clear) `next_run_at`; `NotFound` when the row is absent.
    ///
    /// Idempotent per run: the `run_count` bump is keyed on `last_run_at`, so
    /// repeating the call with the same `last_run_at` (a retry after a store
    /// error reported on an already-committed write) does not count the run
    /// twice.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the hook does not exist; `Error::Internal` if the database operation fails.
    pub async fn update_hook_run(
        &self,
        hook_id: &HookId,
        last_run_at: &str,
        next_run_at: Option<&str>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.update_hook_run(hook_id, last_run_at, next_run_at).await)
    }

    /// Record a hook dispatch by raising `dispatch_count` to at least
    /// `dispatch_count` (the caller's count including this fire); `NotFound`
    /// when the row is absent.
    ///
    /// Idempotent: the write is a floor, not an increment, so repeating the
    /// call for the same fire (a retry after a store error reported on an
    /// already-committed write) leaves the count unchanged.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the hook does not exist; `Error::Internal` if the database operation fails.
    pub async fn record_hook_dispatch(&self, hook_id: &HookId, dispatch_count: i64) -> Result<()> {
        dispatch!(self, backend => backend.record_hook_dispatch(hook_id, dispatch_count).await)
    }

    /// Set (or clear) a hook's `next_run_at`; `NotFound` when the row is
    /// absent.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the hook does not exist; `Error::Internal` if the database operation fails.
    pub async fn update_hook_next_run(
        &self,
        hook_id: &HookId,
        next_run_at: Option<&str>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.update_hook_next_run(hook_id, next_run_at).await)
    }

    /// Set (or clear) a hook's `last_error`; `NotFound` when the row is
    /// absent.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the hook does not exist; `Error::Internal` if the database operation fails.
    pub async fn update_hook_last_error(
        &self,
        hook_id: &HookId,
        last_error: Option<&str>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.update_hook_last_error(hook_id, last_error).await)
    }

    /// Set (or clear) a hook's `last_logs`; `NotFound` when the row is
    /// absent.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the hook does not exist; `Error::Internal` if the database operation fails.
    pub async fn update_hook_last_logs(
        &self,
        hook_id: &HookId,
        last_logs: Option<&str>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.update_hook_last_logs(hook_id, last_logs).await)
    }

    /// Set (or clear) a hook's `last_state`; `NotFound` when the row is
    /// absent.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the hook does not exist; `Error::Internal` if the database operation fails.
    pub async fn update_hook_last_state(
        &self,
        hook_id: &HookId,
        last_state: Option<&str>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.update_hook_last_state(hook_id, last_state).await)
    }

    /// Load every active (`scheduled` or `running`) hook across all
    /// workspaces, oldest first — the boot rehydration read for the hook
    /// scheduler.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn load_active_hooks(&self) -> Result<Vec<Hook>> {
        dispatch!(self, backend => backend.load_active_hooks().await)
    }
}

impl crate::SqliteStore {
    pub async fn insert_hook(&self, h: &Hook) -> Result<()> {
        self.insert_hook_with_wakes(h, None).await
    }

    pub async fn get_hook(&self, hook_id: &HookId) -> Result<Hook> {
        let sql = format!("SELECT {COLUMNS} FROM hook WHERE hook_id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&hook_id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| intent_core::Error::Internal(format!("get hook failed: {e}")))?;
        match row {
            Some(r) => hook_from_row(&r),
            None => Err(intent_core::Error::NotFound(format!(
                "hook {} not found",
                hook_id.0
            ))),
        }
    }

    pub async fn list_hooks_by_workspace(&self, workspace_id: &WorkspaceId) -> Result<Vec<Hook>> {
        let sql = format!("SELECT {COLUMNS} FROM hook WHERE workspace_id = ? ORDER BY created_at");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| {
                intent_core::Error::Internal(format!("list hooks by workspace failed: {e}"))
            })?;
        rows.iter().map(hook_from_row).collect()
    }

    pub async fn active_hook_metadata_by_agent(
        &self,
        agent_id: &AgentId,
    ) -> Result<Vec<ActiveHookMetadata>> {
        self.active_hook_metadata(ACTIVE_BY_AGENT_SQL, &agent_id.0)
            .await
    }

    pub async fn active_hook_metadata_by_workspace(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<ActiveHookMetadata>> {
        self.active_hook_metadata(ACTIVE_BY_WORKSPACE_SQL, &workspace_id.0)
            .await
    }

    async fn active_hook_metadata(
        &self,
        sql: &'static str,
        id: &str,
    ) -> Result<Vec<ActiveHookMetadata>> {
        let read = async {
            let rows = sqlx::query(sql)
                .bind(id)
                .fetch_all(self.read_pool())
                .await?;
            rows.iter()
                .map(|row| {
                    Ok(ActiveHookMetadata {
                        agent_id: AgentId(row.try_get("agent_id")?),
                        hook_id: HookId(row.try_get("hook_id")?),
                        name: row.try_get("name")?,
                        next_run_at: row.try_get("next_run_at")?,
                        expires_at: row.try_get("expires_at")?,
                    })
                })
                .collect::<std::result::Result<Vec<_>, sqlx::Error>>()
        };
        read.await.map_err(|e| {
            intent_core::Error::Internal(format!("read active hook metadata failed: {e}"))
        })
    }

    pub async fn list_hook_rows(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: Option<&AgentId>,
        include_retired: bool,
    ) -> Result<Vec<HookListRow>> {
        let agent_clause = if agent_id.is_some() {
            " AND agent_id = ?"
        } else {
            ""
        };
        let state_clause = if include_retired {
            ""
        } else {
            " AND state IN ('scheduled', 'running')"
        };
        let sql = format!(
            "SELECT {LIST_COLUMNS} FROM hook WHERE workspace_id = ?{agent_clause}{state_clause} \
             ORDER BY created_at"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .persistent(false)
            .bind(&workspace_id.0);
        if let Some(a) = agent_id {
            query = query.bind(&a.0);
        }
        let rows = query
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| intent_core::Error::Internal(format!("list hook rows failed: {e}")))?;
        rows.iter().map(hook_list_row_from_row).collect()
    }

    pub async fn list_hook_rows_page(
        &self,
        workspace_id: &WorkspaceId,
        include_retired: bool,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Result<Vec<(String, HookListRow)>> {
        let state_clause = if include_retired {
            ""
        } else {
            " AND state IN ('scheduled', 'running')"
        };
        let after_clause = if after.is_some() {
            " AND (created_at, hook_id) > (?, ?)"
        } else {
            ""
        };
        let sql = format!(
            "SELECT {LIST_COLUMNS} FROM hook WHERE workspace_id = ?{state_clause}{after_clause} \
             ORDER BY created_at, hook_id LIMIT ?"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .persistent(false)
            .bind(&workspace_id.0);
        if let Some((created_at, hook_id)) = after {
            query = query.bind(created_at).bind(hook_id);
        }
        let rows = query
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| intent_core::Error::Internal(format!("list hook page failed: {e}")))?;
        rows.iter()
            .map(|row| {
                Ok((
                    row.get::<String, _>("created_at"),
                    hook_list_row_from_row(row)?,
                ))
            })
            .collect()
    }

    pub async fn count_active_hooks_by_agent(&self, agent_id: &AgentId) -> Result<u64> {
        let n: i64 = sqlx::query(
            "SELECT COUNT(*) AS n FROM hook \
             WHERE agent_id = ? AND state IN ('scheduled', 'running')",
        )
        .bind(&agent_id.0)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| intent_core::Error::Internal(format!("count active hooks failed: {e}")))?
        .get::<i64, _>("n");
        Ok(n.cast_unsigned())
    }

    pub async fn count_active_hooks_by_workspace(&self, workspace_id: &WorkspaceId) -> Result<u64> {
        let n: i64 = sqlx::query(
            "SELECT COUNT(*) AS n FROM hook \
             WHERE workspace_id = ? AND state IN ('scheduled', 'running')",
        )
        .bind(&workspace_id.0)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| {
            intent_core::Error::Internal(format!("count workspace active hooks failed: {e}"))
        })?
        .get::<i64, _>("n");
        Ok(n.cast_unsigned())
    }

    pub async fn workspaces_with_active_hooks(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<std::collections::HashSet<WorkspaceId>> {
        if workspace_ids.is_empty() {
            return Ok(std::collections::HashSet::new());
        }
        let placeholders = vec!["?"; workspace_ids.len()].join(",");
        let sql = format!(
            "SELECT DISTINCT workspace_id FROM hook WHERE workspace_id IN ({placeholders}) \
             AND state IN ('scheduled', 'running')"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
        for id in workspace_ids {
            query = query.bind(&id.0);
        }
        let rows = query.fetch_all(self.read_pool()).await.map_err(|e| {
            intent_core::Error::Internal(format!("batch active workspace hooks failed: {e}"))
        })?;
        Ok(rows
            .iter()
            .map(|row| WorkspaceId(row.get::<String, _>("workspace_id")))
            .collect())
    }

    pub async fn list_hooks_by_agent(&self, agent_id: &AgentId) -> Result<Vec<Hook>> {
        let sql = format!("SELECT {COLUMNS} FROM hook WHERE agent_id = ? ORDER BY created_at");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&agent_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| {
                intent_core::Error::Internal(format!("list hooks by agent failed: {e}"))
            })?;
        rows.iter().map(hook_from_row).collect()
    }

    pub async fn update_hook_state(&self, hook_id: &HookId, state: HookState) -> Result<()> {
        let res = sqlx::query("UPDATE hook SET state = ? WHERE hook_id = ?")
            .bind(state_to_db(state))
            .bind(&hook_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| intent_core::Error::Internal(format!("update hook state failed: {e}")))?;
        if res.rows_affected() == 0 {
            return Err(intent_core::Error::NotFound(format!(
                "hook {} not found",
                hook_id.0
            )));
        }
        #[cfg(any(test, feature = "test-support"))]
        crate::cancel_point::mark("store.hook_update_state.after").await;
        Ok(())
    }

    pub async fn expire_hook(&self, hook_id: &HookId) -> Result<()> {
        let res = sqlx::query("UPDATE hook SET state = ?, next_run_at = NULL WHERE hook_id = ?")
            .bind(state_to_db(HookState::Expired))
            .bind(&hook_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| intent_core::Error::Internal(format!("expire hook failed: {e}")))?;
        if res.rows_affected() == 0 {
            return Err(intent_core::Error::NotFound(format!(
                "hook {} not found",
                hook_id.0
            )));
        }
        #[cfg(any(test, feature = "test-support"))]
        crate::cancel_point::mark("store.hook_expire.after").await;
        Ok(())
    }

    pub async fn update_hook_run(
        &self,
        hook_id: &HookId,
        last_run_at: &str,
        next_run_at: Option<&str>,
    ) -> Result<()> {
        let res = sqlx::query(
            "UPDATE hook SET \
             run_count = CASE WHEN last_run_at IS ? THEN run_count ELSE run_count + 1 END, \
             last_run_at = ?, next_run_at = ? \
             WHERE hook_id = ?",
        )
        .bind(last_run_at)
        .bind(last_run_at)
        .bind(next_run_at)
        .bind(&hook_id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| intent_core::Error::Internal(format!("update hook run failed: {e}")))?;
        if res.rows_affected() == 0 {
            return Err(intent_core::Error::NotFound(format!(
                "hook {} not found",
                hook_id.0
            )));
        }
        #[cfg(any(test, feature = "test-support"))]
        crate::cancel_point::mark("store.hook_update_run.after").await;
        Ok(())
    }

    pub async fn record_hook_dispatch(&self, hook_id: &HookId, dispatch_count: i64) -> Result<()> {
        let res = sqlx::query(
            "UPDATE hook SET dispatch_count = MAX(dispatch_count, ?) WHERE hook_id = ?",
        )
        .bind(dispatch_count)
        .bind(&hook_id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| {
            intent_core::Error::Internal(format!("update hook dispatch count failed: {e}"))
        })?;
        if res.rows_affected() == 0 {
            return Err(intent_core::Error::NotFound(format!(
                "hook {} not found",
                hook_id.0
            )));
        }
        #[cfg(any(test, feature = "test-support"))]
        crate::cancel_point::mark("store.hook_record_dispatch.after").await;
        Ok(())
    }

    pub async fn update_hook_next_run(
        &self,
        hook_id: &HookId,
        next_run_at: Option<&str>,
    ) -> Result<()> {
        let res = sqlx::query("UPDATE hook SET next_run_at = ? WHERE hook_id = ?")
            .bind(next_run_at)
            .bind(&hook_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| {
                intent_core::Error::Internal(format!("update hook next run failed: {e}"))
            })?;
        if res.rows_affected() == 0 {
            return Err(intent_core::Error::NotFound(format!(
                "hook {} not found",
                hook_id.0
            )));
        }
        Ok(())
    }

    pub async fn update_hook_last_error(
        &self,
        hook_id: &HookId,
        last_error: Option<&str>,
    ) -> Result<()> {
        let res = sqlx::query("UPDATE hook SET last_error = ? WHERE hook_id = ?")
            .bind(last_error)
            .bind(&hook_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| {
                intent_core::Error::Internal(format!("update hook last error failed: {e}"))
            })?;
        if res.rows_affected() == 0 {
            return Err(intent_core::Error::NotFound(format!(
                "hook {} not found",
                hook_id.0
            )));
        }
        Ok(())
    }

    pub async fn update_hook_last_logs(
        &self,
        hook_id: &HookId,
        last_logs: Option<&str>,
    ) -> Result<()> {
        let res = sqlx::query("UPDATE hook SET last_logs = ? WHERE hook_id = ?")
            .bind(last_logs)
            .bind(&hook_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| {
                intent_core::Error::Internal(format!("update hook last logs failed: {e}"))
            })?;
        if res.rows_affected() == 0 {
            return Err(intent_core::Error::NotFound(format!(
                "hook {} not found",
                hook_id.0
            )));
        }
        Ok(())
    }

    pub async fn update_hook_last_state(
        &self,
        hook_id: &HookId,
        last_state: Option<&str>,
    ) -> Result<()> {
        let res = sqlx::query("UPDATE hook SET last_state = ? WHERE hook_id = ?")
            .bind(last_state)
            .bind(&hook_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| {
                intent_core::Error::Internal(format!("update hook last state failed: {e}"))
            })?;
        if res.rows_affected() == 0 {
            return Err(intent_core::Error::NotFound(format!(
                "hook {} not found",
                hook_id.0
            )));
        }
        #[cfg(any(test, feature = "test-support"))]
        crate::cancel_point::mark("store.hook_update_last_state.after").await;
        Ok(())
    }

    /// Delete a hook row; `NotFound` when absent.
    #[cfg(test)]
    pub(crate) async fn delete_hook(&self, hook_id: &HookId) -> Result<()> {
        let res = sqlx::query("DELETE FROM hook WHERE hook_id = ?")
            .bind(&hook_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| intent_core::Error::Internal(format!("delete hook failed: {e}")))?;
        if res.rows_affected() == 0 {
            return Err(intent_core::Error::NotFound(format!(
                "hook {} not found",
                hook_id.0
            )));
        }
        Ok(())
    }

    pub async fn load_active_hooks(&self) -> Result<Vec<Hook>> {
        let sql = format!(
            "SELECT {COLUMNS} FROM hook WHERE state IN ('scheduled', 'running') \
             ORDER BY created_at"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| intent_core::Error::Internal(format!("load active hooks failed: {e}")))?;
        rows.iter().map(hook_from_row).collect()
    }
}

#[cfg(test)]
mod projection_tests {
    use super::*;
    use sqlx::{Column, Executor};

    /// Exercise the production statements against migrated `SQLite`: scoped
    /// partial-index seeks avoid scanning history and already supply ordering.
    #[tokio::test]
    async fn active_hook_metadata_queries_use_partial_indexes_and_only_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        for (sql, index) in [
            (ACTIVE_BY_AGENT_SQL, "idx_hook_active_agent"),
            (ACTIVE_BY_WORKSPACE_SQL, "idx_hook_active_workspace"),
        ] {
            let description = store
                .read_pool()
                .describe(sqlx::SqlStr::from_static(sql))
                .await
                .unwrap();
            let columns: Vec<_> = description.columns().iter().map(Column::name).collect();
            assert_eq!(
                columns,
                ["agent_id", "hook_id", "name", "next_run_at", "expires_at"]
            );
            let plan = sqlx::query(sqlx::AssertSqlSafe(format!("EXPLAIN QUERY PLAN {sql}")))
                .bind("missing")
                .fetch_all(store.read_pool())
                .await
                .unwrap();
            let details: Vec<String> = plan.iter().map(|row| row.get("detail")).collect();
            assert!(
                details
                    .iter()
                    .any(|line| line.contains("SEARCH") && line.contains(index)),
                "{details:?}"
            );
            assert!(
                !details
                    .iter()
                    .any(|line| line.contains("SCAN ") || line.contains("TEMP B-TREE")),
                "{details:?}"
            );
        }
        assert!(store
            .active_hook_metadata_by_agent(&AgentId("missing".into()))
            .await
            .unwrap()
            .is_empty());
        assert!(store
            .active_hook_metadata_by_workspace(&WorkspaceId("missing".into()))
            .await
            .unwrap()
            .is_empty());
    }
}
