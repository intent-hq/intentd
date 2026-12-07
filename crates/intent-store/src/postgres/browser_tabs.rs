//! Daemon-owned browser tab registry (Postgres). Mirrors
//! `browser_tab_repo.rs`, including its process-local `displayed` overlay;
//! every mutation runs in one tenant write transaction.

use std::collections::HashSet;

use intent_core::{
    now_iso, AgentId, BrowserTab, BrowserTabInput, BrowserTabSize, BrowserTabSyncResult,
    BrowserTabUpsertOutcome, BrowserTabVisibility, ClientId, Error, Result, WorkspaceId,
};
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, Row};

use super::{PgStore, WriteTx};
use crate::browser_tab_repo::{
    moved_hosts, moved_ids, new_tab, reassigned, refuse_moved_pin, reject_foreign_host,
    reject_tombstone, reject_workspace_move, DisplayedOverlay, StoredTab, COLUMNS,
};
use crate::event_repo::TxEvents;

/// `SQLite` orders text by bytes.
const ORDER: &str = "ORDER BY created_at COLLATE \"C\", tab_id COLLATE \"C\"";

fn failed(what: &str) -> impl Fn(sqlx::Error) -> Error + '_ {
    move |e| Error::Internal(format!("{what} failed: {e}"))
}

fn map_row(r: &PgRow, displayed: &DisplayedOverlay) -> Result<StoredTab> {
    let get = failed("read browser tab");
    let width: Option<i64> = r.try_get("emulated_width").map_err(&get)?;
    let height: Option<i64> = r.try_get("emulated_height").map_err(&get)?;
    let emulated_size = match (width, height) {
        (Some(w), Some(h)) => Some(BrowserTabSize {
            width: u32::try_from(w)
                .map_err(|e| Error::Internal(format!("browser tab width out of range: {e}")))?,
            height: u32::try_from(h)
                .map_err(|e| Error::Internal(format!("browser tab height out of range: {e}")))?,
        }),
        _ => None,
    };
    let visibility: String = r.try_get("visibility").map_err(&get)?;
    let closed_at: Option<String> = r.try_get("closed_at").map_err(&get)?;
    let tab_id: String = r.try_get("tab_id").map_err(&get)?;
    Ok(StoredTab {
        tab: BrowserTab {
            displayed: displayed.get(&tab_id),
            tab_id,
            workspace_id: WorkspaceId(r.try_get("workspace_id").map_err(&get)?),
            host_client_id: ClientId(r.try_get("host_client_id").map_err(&get)?),
            url: r.try_get("url").map_err(&get)?,
            requested_url: r.try_get("requested_url").map_err(&get)?,
            title: r.try_get("title").map_err(&get)?,
            owner_agent_id: r
                .try_get::<Option<String>, _>("owner_agent_id")
                .map_err(&get)?
                .map(AgentId),
            owner_agent_name: r.try_get("owner_agent_name").map_err(&get)?,
            visibility: BrowserTabVisibility::parse(&visibility),
            navigation_only: r.try_get::<i64, _>("navigation_only").map_err(&get)? != 0,
            emulated_size,
            created_at: r.try_get("created_at").map_err(&get)?,
            updated_at: r.try_get("updated_at").map_err(&get)?,
        },
        closed: closed_at.is_some(),
    })
}

impl PgStore {
    async fn open_tabs_where(
        &self,
        filter: &str,
        value: &str,
        what: &str,
    ) -> Result<Vec<BrowserTab>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {COLUMNS} FROM browser_tab \
             WHERE tenant_id = $1 AND {filter} = $2 AND closed_at IS NULL {ORDER}"
        )))
        .bind(self.tenant())
        .bind(value)
        .fetch_all(&mut *tx)
        .await
        .map_err(failed(what))?;
        tx.commit().await.map_err(failed(what))?;
        rows.iter()
            .map(|r| map_row(r, &self.browser_tab_displayed).map(|s| s.tab))
            .collect()
    }

    pub async fn list_browser_tabs(&self, id: &WorkspaceId) -> Result<Vec<BrowserTab>> {
        self.open_tabs_where("workspace_id", &id.0, "list browser tabs")
            .await
    }

    pub async fn list_browser_tabs_by_host(&self, host: &ClientId) -> Result<Vec<BrowserTab>> {
        self.open_tabs_where("host_client_id", &host.0, "list browser tabs by host")
            .await
    }

    pub async fn get_browser_tab(&self, tab_id: &str) -> Result<Option<BrowserTab>> {
        let mut tx = self.begin().await?;
        let stored = self.fetch_stored_tab(&mut tx, tab_id).await?;
        tx.commit().await.map_err(failed("get browser tab"))?;
        Ok(stored.filter(|s| !s.closed).map(|s| s.tab))
    }

    async fn fetch_stored_tab(
        &self,
        conn: &mut PgConnection,
        tab_id: &str,
    ) -> Result<Option<StoredTab>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {COLUMNS} FROM browser_tab WHERE tenant_id = $1 AND tab_id = $2"
        )))
        .bind(self.tenant())
        .bind(tab_id)
        .fetch_optional(conn)
        .await
        .map_err(failed("get browser tab"))?;
        row.as_ref()
            .map(|r| map_row(r, &self.browser_tab_displayed))
            .transpose()
    }

    /// Insert a new row or refresh the host-reported fields of an open row;
    /// never re-homes, re-dates or revives one (see `write_tab` on `SQLite`).
    async fn write_tab(&self, tx: &mut WriteTx, tab: &BrowserTab) -> Result<()> {
        sqlx::query(
            "INSERT INTO browser_tab (tenant_id, tab_id, workspace_id, host_client_id, url, \
             requested_url, title, owner_agent_id, owner_agent_name, visibility, emulated_width, \
             emulated_height, created_at, updated_at, navigation_only, closed_at) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,NULL) \
             ON CONFLICT (tenant_id, tab_id) DO UPDATE SET \
             workspace_id = excluded.workspace_id, \
             url = excluded.url, requested_url = excluded.requested_url, title = excluded.title, \
             owner_agent_id = excluded.owner_agent_id, \
             owner_agent_name = excluded.owner_agent_name, visibility = excluded.visibility, \
             emulated_width = excluded.emulated_width, \
             emulated_height = excluded.emulated_height, updated_at = excluded.updated_at, \
             navigation_only = GREATEST(browser_tab.navigation_only, excluded.navigation_only)",
        )
        .bind(self.tenant())
        .bind(&tab.tab_id)
        .bind(&tab.workspace_id.0)
        .bind(&tab.host_client_id.0)
        .bind(&tab.url)
        .bind(&tab.requested_url)
        .bind(&tab.title)
        .bind(tab.owner_agent_id.as_ref().map(|a| a.0.as_str()))
        .bind(&tab.owner_agent_name)
        .bind(tab.visibility.as_str())
        .bind(tab.emulated_size.map(|s| i64::from(s.width)))
        .bind(tab.emulated_size.map(|s| i64::from(s.height)))
        .bind(&tab.created_at)
        .bind(&tab.updated_at)
        .bind(i64::from(tab.navigation_only))
        .execute(&mut **tx)
        .await
        .map_err(failed("write browser tab"))?;
        Ok(())
    }

    async fn rehome_tab(&self, tx: &mut WriteTx, tab: &BrowserTab) -> Result<()> {
        sqlx::query(
            "UPDATE browser_tab SET host_client_id = $2, owner_agent_id = $3, updated_at = $4 \
             WHERE tenant_id = $1 AND tab_id = $5 AND closed_at IS NULL",
        )
        .bind(self.tenant())
        .bind(&tab.host_client_id.0)
        .bind(tab.owner_agent_id.as_ref().map(|a| a.0.as_str()))
        .bind(&tab.updated_at)
        .bind(&tab.tab_id)
        .execute(&mut **tx)
        .await
        .map_err(failed("rehome browser tab"))?;
        Ok(())
    }

    async fn rehome_rows(
        &self,
        tx: &mut WriteTx,
        rows: &[PgRow],
        new_host: &ClientId,
    ) -> Result<Vec<(BrowserTab, serde_json::Value)>> {
        let mut moved = Vec::with_capacity(rows.len());
        let now = now_iso();
        for row in rows {
            let mut tab = map_row(row, &self.browser_tab_displayed)?.tab;
            let mut changes = serde_json::Map::new();
            changes.insert(
                "hostClientId".to_string(),
                serde_json::Value::String(new_host.0.clone()),
            );
            if tab.displayed.take().is_some() {
                changes.insert("displayed".to_string(), serde_json::Value::Null);
            }
            tab.host_client_id = new_host.clone();
            tab.updated_at.clone_from(&now);
            self.rehome_tab(tx, &tab).await?;
            moved.push((tab, serde_json::Value::Object(changes)));
        }
        Ok(moved)
    }

    async fn delete_tab_row(&self, tx: &mut WriteTx, tab_id: &str) -> Result<()> {
        sqlx::query("DELETE FROM browser_tab WHERE tenant_id = $1 AND tab_id = $2")
            .bind(self.tenant())
            .bind(tab_id)
            .execute(&mut **tx)
            .await
            .map_err(failed("delete browser tab"))?;
        Ok(())
    }

    pub async fn upsert_browser_tab(
        &self,
        host: &ClientId,
        input: BrowserTabInput,
        events: Option<&TxEvents<'_, BrowserTabUpsertOutcome>>,
    ) -> Result<BrowserTabUpsertOutcome> {
        let mut tx = self.begin_write().await?;
        let outcome = match self.fetch_stored_tab(&mut tx, &input.tab_id).await? {
            None => {
                let tab = new_tab(host, input);
                self.write_tab(&mut tx, &tab).await?;
                BrowserTabUpsertOutcome::Opened(tab)
            }
            Some(stored) => {
                reject_foreign_host(&stored.tab, host)?;
                reject_tombstone(&stored)?;
                reject_workspace_move(&stored.tab, &input)?;
                let changes = stored.tab.changes_from(&input);
                if changes.is_empty() {
                    BrowserTabUpsertOutcome::Unchanged(stored.tab)
                } else {
                    let mut updated = stored.tab;
                    updated.apply_input(input);
                    updated.updated_at = now_iso();
                    self.write_tab(&mut tx, &updated).await?;
                    BrowserTabUpsertOutcome::Updated {
                        tab: updated,
                        changes: serde_json::Value::Object(changes),
                    }
                }
            }
        };
        let local = self.browser_tab_displayed.after_upsert(Some(&outcome));
        tx.commit_with_events(&outcome, events, local).await?;
        Ok(outcome)
    }

    pub async fn remove_browser_tab(
        &self,
        host: &ClientId,
        tab_id: &str,
        events: Option<&TxEvents<'_, Option<BrowserTab>>>,
    ) -> Result<Option<BrowserTab>> {
        let mut tx = self.begin_write().await?;
        let Some(stored) = self.fetch_stored_tab(&mut tx, tab_id).await? else {
            return Ok(None);
        };
        reject_foreign_host(&stored.tab, host)?;
        self.delete_tab_row(&mut tx, tab_id).await?;
        let removed = (!stored.closed).then_some(stored.tab);
        let local = self
            .browser_tab_displayed
            .forgetting(vec![tab_id.to_owned()]);
        tx.commit_with_events(&removed, events, local).await?;
        Ok(removed)
    }

    pub async fn close_browser_tab(
        &self,
        tab_id: &str,
        events: Option<&TxEvents<'_, Option<BrowserTab>>>,
    ) -> Result<Option<BrowserTab>> {
        let mut tx = self.begin_write().await?;
        let Some(StoredTab { tab, closed: false }) = self.fetch_stored_tab(&mut tx, tab_id).await?
        else {
            return Ok(None);
        };
        sqlx::query("UPDATE browser_tab SET closed_at = $2 WHERE tenant_id = $1 AND tab_id = $3")
            .bind(self.tenant())
            .bind(now_iso())
            .bind(tab_id)
            .execute(&mut *tx)
            .await
            .map_err(failed("close browser tab"))?;
        let closed = Some(tab);
        let local = self
            .browser_tab_displayed
            .forgetting(vec![tab_id.to_owned()]);
        tx.commit_with_events(&closed, events, local).await?;
        Ok(closed)
    }

    #[expect(
        clippy::option_option,
        reason = "`None` skips the pin check; `Some(None)` expects no pin"
    )]
    pub async fn reassign_browser_tab_host(
        &self,
        tab_id: &str,
        new_host: &ClientId,
        owner_agent_id: Option<&AgentId>,
        expected_pin: Option<Option<&ClientId>>,
        events: Option<&TxEvents<'_, Option<(BrowserTab, serde_json::Value)>>>,
    ) -> Result<Option<(BrowserTab, serde_json::Value)>> {
        let mut tx = self.begin_write().await?;
        let Some(StoredTab { tab, closed: false }) = self.fetch_stored_tab(&mut tx, tab_id).await?
        else {
            return Ok(None);
        };
        if let Some(expected) = expected_pin {
            // Under the tenant writer lock: the pin as the last setter, in
            // any process, committed it.
            let pin: Option<Option<String>> = sqlx::query_scalar(
                "SELECT browser_client_id FROM workspace WHERE tenant_id = $1 AND id = $2",
            )
            .bind(self.tenant())
            .bind(&tab.workspace_id.0)
            .fetch_optional(&mut *tx)
            .await
            .map_err(failed("read browser client pin"))?;
            refuse_moved_pin(pin.flatten().as_deref(), expected)?;
        }
        let Some((updated, changes)) = reassigned(tab, new_host, owner_agent_id.cloned())? else {
            return Ok(None);
        };
        self.rehome_tab(&mut tx, &updated).await?;
        let moved = Some((updated, changes));
        let local = self
            .browser_tab_displayed
            .forgetting(moved_hosts(moved.as_ref()));
        tx.commit_with_events(&moved, events, local).await?;
        Ok(moved)
    }

    pub async fn reassign_claimed_browser_tabs(
        &self,
        id: &WorkspaceId,
        new_host: &ClientId,
        require_pin: bool,
        events: Option<&TxEvents<'_, Vec<(BrowserTab, serde_json::Value)>>>,
    ) -> Result<Vec<(BrowserTab, serde_json::Value)>> {
        let mut tx = self.begin_write().await?;
        if require_pin {
            // Under the tenant writer lock: the pin as the last setter, in
            // any process, committed it.
            let pin: Option<Option<String>> = sqlx::query_scalar(
                "SELECT browser_client_id FROM workspace WHERE tenant_id = $1 AND id = $2",
            )
            .bind(self.tenant())
            .bind(&id.0)
            .fetch_optional(&mut *tx)
            .await
            .map_err(failed("read browser client pin"))?;
            if pin.flatten().as_deref() != Some(new_host.as_str()) {
                return Ok(Vec::new());
            }
        }
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {COLUMNS} FROM browser_tab \
             WHERE tenant_id = $1 AND workspace_id = $2 AND closed_at IS NULL \
             AND owner_agent_id IS NOT NULL AND navigation_only = 0 AND host_client_id <> $3 {ORDER}"
        )))
        .bind(self.tenant())
        .bind(&id.0)
        .bind(&new_host.0)
        .fetch_all(&mut *tx)
        .await
        .map_err(failed("list claimed browser tabs"))?;
        let moved = self.rehome_rows(&mut tx, &rows, new_host).await?;
        let local = self.browser_tab_displayed.forgetting(moved_ids(&moved));
        tx.commit_with_events(&moved, events, local).await?;
        Ok(moved)
    }

    pub async fn reassign_browser_tabs_from_hosts(
        &self,
        new_host: &ClientId,
        old_hosts: &[ClientId],
        still_movable: &(dyn Fn(&ClientId) -> bool + Send + Sync),
        events: Option<&TxEvents<'_, Vec<(BrowserTab, serde_json::Value)>>>,
    ) -> Result<Vec<(BrowserTab, serde_json::Value)>> {
        if old_hosts.is_empty() {
            return Ok(Vec::new());
        }
        let mut tx = self.begin_write().await?;
        let old_hosts: Vec<String> = old_hosts
            .iter()
            .filter(|h| still_movable(h))
            .map(|h| h.0.clone())
            .collect();
        if old_hosts.is_empty() {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {COLUMNS} FROM browser_tab \
             WHERE tenant_id = $1 AND closed_at IS NULL AND navigation_only = 0 \
             AND host_client_id = ANY($2) {ORDER}"
        )))
        .bind(self.tenant())
        .bind(&old_hosts)
        .fetch_all(&mut *tx)
        .await
        .map_err(failed("list superseded browser tabs"))?;
        let moved = self.rehome_rows(&mut tx, &rows, new_host).await?;
        let local = self.browser_tab_displayed.forgetting(moved_ids(&moved));
        tx.commit_with_events(&moved, events, local).await?;
        Ok(moved)
    }

    pub async fn sync_browser_tabs(
        &self,
        host: &ClientId,
        snapshot: Vec<BrowserTabInput>,
        events: Option<&TxEvents<'_, BrowserTabSyncResult>>,
    ) -> Result<BrowserTabSyncResult> {
        let mut tx = self.begin_write().await?;
        let mut result = BrowserTabSyncResult::default();
        let mut seen: HashSet<String> = HashSet::new();
        let mut purged: Vec<String> = Vec::new();
        for input in snapshot {
            if !seen.insert(input.tab_id.clone()) {
                continue;
            }
            match self.fetch_stored_tab(&mut tx, &input.tab_id).await? {
                None => {
                    let tab = new_tab(host, input);
                    self.write_tab(&mut tx, &tab).await?;
                    result.opened.push(tab);
                }
                Some(StoredTab { tab, closed: false }) if tab.host_client_id == *host => {
                    reject_workspace_move(&tab, &input)?;
                    let changes = tab.changes_from(&input);
                    if changes.is_empty() {
                        continue;
                    }
                    let mut updated = tab;
                    updated.apply_input(input);
                    updated.updated_at = now_iso();
                    self.write_tab(&mut tx, &updated).await?;
                    result
                        .updated
                        .push((updated, serde_json::Value::Object(changes)));
                }
                Some(StoredTab { tab, .. }) => result.drop.push(tab.tab_id),
            }
        }
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {COLUMNS} FROM browser_tab WHERE tenant_id = $1 AND host_client_id = $2 {ORDER}"
        )))
        .bind(self.tenant())
        .bind(&host.0)
        .fetch_all(&mut *tx)
        .await
        .map_err(failed("list browser tabs by host"))?;
        for row in &rows {
            let stored = map_row(row, &self.browser_tab_displayed)?;
            if seen.contains(&stored.tab.tab_id) {
                continue;
            }
            self.delete_tab_row(&mut tx, &stored.tab.tab_id).await?;
            purged.push(stored.tab.tab_id.clone());
            if !stored.closed {
                result.closed.push(stored.tab);
            }
        }
        let done = (result, purged);
        let local = self.browser_tab_displayed.after_sync(Some(&done));
        let (result, _) = done;
        tx.commit_with_events(&result, events, local).await?;
        Ok(result)
    }
}
