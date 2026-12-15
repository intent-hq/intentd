//! Daemon-owned browser tab registry repository (REV-2 Model 2 & 6). One row
//! in `browser_tab` per logical tab; `host_client_id` is the logical client
//! (§5.17) that owns the live webview. Writes are host-scoped: a report about
//! a tab hosted elsewhere is rejected with `Error::InvalidParams`.
//!
//! `closed_at` is a reconciliation tombstone (see `0115_browser_tab.sql`):
//! rows closed daemon-side while their host was offline stay hidden from every
//! list until the host acknowledges the close — every
//! [`Store::sync_browser_tabs`] that still reports the id answers `drop`
//! (the tombstone is retained until a later snapshot omits the id), and the
//! host's own [`Store::remove_browser_tab`] purges it outright. A stale
//! upsert never revives a tombstone and never re-homes a tab.
//!
//! Every mutation runs its read / ownership check / write inside one
//! transaction on the single-connection write pool, so concurrent reports
//! (registry RPCs are dispatched on separate tasks) serialize and a failed
//! snapshot leaves nothing half-applied.
//!
//! `displayed` (intent-hq/intent#4835) is the one host-reported field that is
//! **not** a column: it is a layout fact of the live host — meaningful only
//! while that host process exists — so it lives in a process-local
//! [`DisplayedOverlay`] keyed by `tab_id` and merged into every row the
//! repository materializes. The overlay is updated after each committed host
//! report and dropped with the row (including rows a `workspace.delete`
//! cascades away); a daemon restart empties it, and the host's connect-time
//! `browser.syncTabs` re-reports the fact, so a row reads `displayed: None`
//! ("never reported") in between rather than a stale value. Because the fact
//! belongs to the host that reported it, a re-home to a *different* host
//! (`reassign_*` below) clears it too — the new host has not reported yet.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, PoisonError, RwLock};

use intent_core::{
    now_iso, AgentId, BrowserTab, BrowserTabInput, BrowserTabSize, BrowserTabSyncResult,
    BrowserTabUpsertOutcome, BrowserTabVisibility, ClientId, Error, Result, WorkspaceId,
};
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, SqliteConnection};

use crate::event_repo::{SqliteEventTx, TxEvents};
use crate::Store;

pub(crate) const COLUMNS: &str =
    "tab_id, workspace_id, host_client_id, url, requested_url, title, \
     owner_agent_id, owner_agent_name, visibility, emulated_width, emulated_height, \
     created_at, updated_at, closed_at, navigation_only";

/// Process-local `tab_id → displayed` overlay (see the module docs). Shared
/// by every clone of the [`Store`]; an id with no entry reads as `None`.
#[derive(Clone, Default)]
pub(crate) struct DisplayedOverlay(Arc<RwLock<HashMap<String, bool>>>);

/// The overlay's tripwire name (`intent_core::request_scope`): it is
/// process-local, so a request write that reads or updates it is not yet
/// safe across processes.
const DISPLAYED_GATE: &str = "browser_tab_displayed";

impl DisplayedOverlay {
    pub(crate) fn get(&self, tab_id: &str) -> Option<bool> {
        intent_core::request_scope::owner_local(DISPLAYED_GATE);
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(tab_id)
            .copied()
    }

    /// Remember `tab.displayed` for `tab.tab_id` (a `None` report clears it).
    pub(crate) fn record(&self, tab: &BrowserTab) {
        intent_core::request_scope::owner_local(DISPLAYED_GATE);
        let mut map = self.0.write().unwrap_or_else(PoisonError::into_inner);
        match tab.displayed {
            Some(displayed) => {
                map.insert(tab.tab_id.clone(), displayed);
            }
            None => {
                map.remove(&tab.tab_id);
            }
        }
    }

    /// Whether both handles are the same overlay.
    #[cfg(all(feature = "postgres", feature = "test-support"))]
    pub(crate) fn same_as(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Drop every listed id in one write lock (rows deleted in bulk, e.g. a
    /// workspace cascade).
    pub(crate) fn forget_all<'a>(&self, tab_ids: impl IntoIterator<Item = &'a str>) {
        intent_core::request_scope::owner_local(DISPLAYED_GATE);
        let mut map = self.0.write().unwrap_or_else(PoisonError::into_inner);
        for tab_id in tab_ids {
            map.remove(tab_id);
        }
    }

    /// The overlay update a committed upsert makes (`outcome`, `None` when
    /// the write failed): remember the reported fact of a changed row. Run
    /// after the commit and before the write's events are handed off.
    pub(crate) fn after_upsert(
        &self,
        outcome: Option<&BrowserTabUpsertOutcome>,
    ) -> impl Fn() + Send + Sync + 'static {
        let overlay = self.clone();
        let tab = outcome
            .filter(|o| !matches!(o, BrowserTabUpsertOutcome::Unchanged(_)))
            .map(|o| o.tab().clone());
        move || {
            if let Some(tab) = &tab {
                overlay.record(tab);
            }
        }
    }

    /// The overlay update of a committed write that deleted, tombstoned or
    /// re-homed the rows `tab_ids`: forget their facts.
    pub(crate) fn forgetting(&self, tab_ids: Vec<String>) -> impl Fn() + Send + Sync + 'static {
        let overlay = self.clone();
        move || overlay.forget_all(tab_ids.iter().map(String::as_str))
    }

    /// The overlay update of a committed snapshot reconcile (`outcome`, with
    /// the purged ids): remember the reported facts of the opened and
    /// updated rows, forget the purged ones.
    pub(crate) fn after_sync(
        &self,
        outcome: Option<&(BrowserTabSyncResult, Vec<String>)>,
    ) -> impl Fn() + Send + Sync + 'static {
        let overlay = self.clone();
        let (reported, purged) = outcome.map_or_else(Default::default, |(result, purged)| {
            let reported: Vec<BrowserTab> = result
                .opened
                .iter()
                .chain(result.updated.iter().map(|(t, _)| t))
                .cloned()
                .collect();
            (reported, purged.clone())
        });
        move || {
            for tab in &reported {
                overlay.record(tab);
            }
            overlay.forget_all(purged.iter().map(String::as_str));
        }
    }

    /// Number of ids currently carrying a fact (tests check the overlay does
    /// not leak ids whose rows are gone).
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.0.read().unwrap_or_else(PoisonError::into_inner).len()
    }
}

/// `tab_id` of every row (open or tombstoned) of workspace `id`, for
/// [`Store::delete_workspace`] to evict from the overlay once the cascade
/// that removes those rows has committed.
pub(crate) async fn workspace_tab_ids(
    conn: &mut SqliteConnection,
    id: &WorkspaceId,
) -> Result<Vec<String>> {
    sqlx::query_scalar("SELECT tab_id FROM browser_tab WHERE workspace_id = ?")
        .bind(&id.0)
        .fetch_all(conn)
        .await
        .map_err(|e| Error::Internal(format!("list workspace browser tab ids failed: {e}")))
}

/// A stored row including its tombstone marker.
pub(crate) struct StoredTab {
    pub(crate) tab: BrowserTab,
    pub(crate) closed: bool,
}

impl Store {
    /// Every open tab of workspace `id`, oldest first (stable wire order).
    /// Lenient on unknown workspaces (empty).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_browser_tabs(&self, id: &WorkspaceId) -> Result<Vec<BrowserTab>> {
        dispatch!(self, backend => backend.list_browser_tabs(id).await)
    }

    /// Every open tab hosted by `host`, across workspaces, oldest first.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_browser_tabs_by_host(&self, host: &ClientId) -> Result<Vec<BrowserTab>> {
        dispatch!(self, backend => backend.list_browser_tabs_by_host(host).await)
    }

    /// One open tab by id, or `None` (tombstoned rows count as absent).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_browser_tab(&self, tab_id: &str) -> Result<Option<BrowserTab>> {
        dispatch!(self, backend => backend.get_browser_tab(tab_id).await)
    }

    /// Host-reported upsert (`browser.upsertTab`): insert a new row hosted by
    /// `host`, or update the host-reported fields of an existing open row of
    /// the same host. Returns how the row changed so the caller can emit the
    /// matching event — `Unchanged` when the report matched the stored state
    /// (no write, no event). Read, ownership check and write share one write
    /// transaction, so two hosts racing on a fresh id cannot both win.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidParams` if the tab exists (open or tombstoned)
    /// with a different host, or is tombstoned — a daemon-side close the host
    /// has not acknowledged yet; the tombstone is kept so the next
    /// [`Store::sync_browser_tabs`] still tells the host to drop it.
    /// `Error::Internal` if the database operation fails.
    pub async fn upsert_browser_tab(
        &self,
        host: &ClientId,
        input: BrowserTabInput,
    ) -> Result<BrowserTabUpsertOutcome> {
        dispatch!(self, backend => backend.upsert_browser_tab(host, input, None).await)
    }

    /// [`Store::upsert_browser_tab`], appending the events `events` builds
    /// from the outcome in the same transaction ([`TxEvents`]).
    ///
    /// # Errors
    ///
    /// As [`Store::upsert_browser_tab`], and the error of building or
    /// appending the events (nothing is written then).
    pub async fn upsert_browser_tab_with_events(
        &self,
        host: &ClientId,
        input: BrowserTabInput,
        events: TxEvents<'_, BrowserTabUpsertOutcome>,
    ) -> Result<BrowserTabUpsertOutcome> {
        dispatch!(self, backend => backend.upsert_browser_tab(host, input, Some(&events)).await)
    }

    /// Host-reported close (`browser.removeTab`): delete the row outright and
    /// return it (for the `browser:tab-closed` payload). Unknown or already
    /// tombstoned ids are an idempotent `None` (the tombstone is purged since
    /// the host has now dropped the tab).
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidParams` if the tab is hosted by another client;
    /// `Error::Internal` if the database operation fails.
    pub async fn remove_browser_tab(
        &self,
        host: &ClientId,
        tab_id: &str,
    ) -> Result<Option<BrowserTab>> {
        dispatch!(self, backend => backend.remove_browser_tab(host, tab_id, None).await)
    }

    /// [`Store::remove_browser_tab`] with its events in the same
    /// transaction ([`TxEvents`]).
    ///
    /// # Errors
    ///
    /// As [`Store::remove_browser_tab`], and the error of building or
    /// appending the events.
    pub async fn remove_browser_tab_with_events(
        &self,
        host: &ClientId,
        tab_id: &str,
        events: TxEvents<'_, Option<BrowserTab>>,
    ) -> Result<Option<BrowserTab>> {
        dispatch!(self, backend => backend.remove_browser_tab(host, tab_id, Some(&events)).await)
    }

    /// Daemon-side close of a tab whose host may be offline (a viewer / agent
    /// `browser.closeTab { force }`, REV-2 Model 6): the row is tombstoned so
    /// it disappears from every list now and the host is told to drop it on
    /// its next [`Store::sync_browser_tabs`]. Returns the closed row, or
    /// `None` when there was no open row.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn close_browser_tab(&self, tab_id: &str) -> Result<Option<BrowserTab>> {
        dispatch!(self, backend => backend.close_browser_tab(tab_id, None).await)
    }

    /// [`Store::close_browser_tab`] with its events in the same transaction
    /// ([`TxEvents`]).
    ///
    /// # Errors
    ///
    /// As [`Store::close_browser_tab`], and the error of building or
    /// appending the events.
    pub async fn close_browser_tab_with_events(
        &self,
        tab_id: &str,
        events: TxEvents<'_, Option<BrowserTab>>,
    ) -> Result<Option<BrowserTab>> {
        dispatch!(self, backend => backend.close_browser_tab(tab_id, Some(&events)).await)
    }

    /// Claim migration (REV-2 Model 3 & 5): an agent `claimTab` on a tab
    /// hosted elsewhere was dispatched to the workspace's driving client, so
    /// the row moves there — `host_client_id` becomes `new_host` and
    /// `owner_agent_id` the claiming agent. Returns the updated row with the
    /// field-wise `changes` (`hostClientId` / `ownerAgentId`), or `None` when
    /// there is no open row or nothing differs (the host already matches and
    /// the owner is unchanged — the host's own report covers that case).
    /// An actual host change also clears `displayed` (the previous host's
    /// layout fact; `changes.displayed: null` when it was set) until the new
    /// host reports; a same-host owner-only claim keeps it.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn reassign_browser_tab_host(
        &self,
        tab_id: &str,
        new_host: &ClientId,
        owner_agent_id: Option<&AgentId>,
    ) -> Result<Option<(BrowserTab, serde_json::Value)>> {
        dispatch!(self, backend => backend.reassign_browser_tab_host(tab_id, new_host, owner_agent_id, None, None).await)
    }

    /// [`Store::reassign_browser_tab_host`] for a claim, with its events in
    /// the same transaction ([`TxEvents`]). `expected_pin` is the
    /// workspace's browser-client pin the caller chose `new_host` by: when
    /// the stored pin, read in this transaction, differs (another process's
    /// setter moved it since), nothing is written and the call fails with
    /// `Error::Conflict` carrying the stored pin, so the caller chooses its
    /// host again.
    ///
    /// # Errors
    ///
    /// As [`Store::reassign_browser_tab_host`]; `Error::Conflict` for a
    /// moved pin; the error of building or appending the events.
    pub async fn reassign_browser_tab_host_with_events(
        &self,
        tab_id: &str,
        new_host: &ClientId,
        owner_agent_id: Option<&AgentId>,
        expected_pin: Option<&ClientId>,
        events: TxEvents<'_, Option<(BrowserTab, serde_json::Value)>>,
    ) -> Result<Option<(BrowserTab, serde_json::Value)>> {
        dispatch!(self, backend => backend.reassign_browser_tab_host(tab_id, new_host, owner_agent_id, Some(expected_pin), Some(&events)).await)
    }

    /// Driving-client switch (REV-2 Model 10, `workspace.setBrowserClient`):
    /// every open **claimed** tab (`owner_agent_id` set) of workspace `id`
    /// not already hosted by `new_host` moves there. Returns each moved row
    /// with its `changes` (`{ hostClientId }`, plus `displayed: null` when the
    /// previous host had reported the layout fact — the move clears it),
    /// oldest first; unclaimed tabs stay on their physical host.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails; nothing is
    /// persisted in that case.
    pub async fn reassign_claimed_browser_tabs(
        &self,
        id: &WorkspaceId,
        new_host: &ClientId,
    ) -> Result<Vec<(BrowserTab, serde_json::Value)>> {
        dispatch!(self, backend => backend.reassign_claimed_browser_tabs(id, new_host, false, None).await)
    }

    /// [`Store::reassign_claimed_browser_tabs`] for the pin setter
    /// (`workspace.setBrowserClient`), with its events in the same
    /// transaction ([`TxEvents`]). The tabs move only while `new_host` is
    /// still the workspace's pinned browser client, read in the move's own
    /// transaction: a later setter (in any process) has already moved them
    /// to its own pin, so a stale one moves nothing.
    ///
    /// # Errors
    ///
    /// As [`Store::reassign_claimed_browser_tabs`], and the error of
    /// building or appending the events.
    pub async fn reassign_claimed_browser_tabs_to_pin(
        &self,
        id: &WorkspaceId,
        new_host: &ClientId,
        events: Option<TxEvents<'_, Vec<(BrowserTab, serde_json::Value)>>>,
    ) -> Result<Vec<(BrowserTab, serde_json::Value)>> {
        dispatch!(self, backend => backend.reassign_claimed_browser_tabs(id, new_host, true, events.as_ref()).await)
    }

    /// Superseded-host rehome (intent-hq/intent#8045): every **open** row
    /// hosted by one of `old_hosts` moves to `new_host`, claimed or not.
    /// Returns each moved row with its `changes` (`{ hostClientId }`, plus
    /// `displayed: null` when the old host had reported the layout fact),
    /// oldest first. Tombstones stay with their old host, which still owes the
    /// drop acknowledgement. An empty `old_hosts` is a no-op.
    ///
    /// `still_movable` is the caller's final decision per old host, evaluated
    /// inside the write transaction right before the rows are read and moved:
    /// a host it rejects is left untouched (no write, its `displayed` fact
    /// kept), so the move is never committed speculatively.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails; nothing is
    /// persisted in that case.
    pub async fn reassign_browser_tabs_from_hosts(
        &self,
        new_host: &ClientId,
        old_hosts: &[ClientId],
        still_movable: &(dyn Fn(&ClientId) -> bool + Send + Sync),
    ) -> Result<Vec<(BrowserTab, serde_json::Value)>> {
        dispatch!(self, backend => backend.reassign_browser_tabs_from_hosts(new_host, old_hosts, still_movable, None).await)
    }

    /// [`Store::reassign_browser_tabs_from_hosts`] with its events in the
    /// same transaction ([`TxEvents`]).
    ///
    /// # Errors
    ///
    /// As [`Store::reassign_browser_tabs_from_hosts`], and the error of
    /// building or appending the events.
    pub async fn reassign_browser_tabs_from_hosts_with_events(
        &self,
        new_host: &ClientId,
        old_hosts: &[ClientId],
        still_movable: &(dyn Fn(&ClientId) -> bool + Send + Sync),
        events: TxEvents<'_, Vec<(BrowserTab, serde_json::Value)>>,
    ) -> Result<Vec<(BrowserTab, serde_json::Value)>> {
        dispatch!(self, backend => backend.reassign_browser_tabs_from_hosts(new_host, old_hosts, still_movable, Some(&events)).await)
    }

    /// Host snapshot reconciliation (`browser.syncTabs`, REV-2 Model 6), one
    /// transaction for the whole reconcile. `snapshot` is the host's full tab
    /// set across workspaces (duplicate ids after the first are ignored). Per
    /// snapshot tab: unknown ⇒ created (`opened`); open and hosted by `host`
    /// ⇒ host fields refreshed (`updated` when anything differs); tombstoned
    /// ⇒ the host must `drop` it (the tombstone is retained, so a repeated
    /// stale snapshot keeps answering `drop` instead of reviving the tab);
    /// hosted elsewhere ⇒ `drop` (a tab has exactly one host; the row is
    /// untouched). Every row of `host` absent from the snapshot is deleted —
    /// open rows are reported in `closed`, tombstones are purged silently
    /// (the host has acknowledged the drop by omitting the id).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails; nothing is
    /// persisted in that case.
    pub async fn sync_browser_tabs(
        &self,
        host: &ClientId,
        snapshot: Vec<BrowserTabInput>,
    ) -> Result<BrowserTabSyncResult> {
        dispatch!(self, backend => backend.sync_browser_tabs(host, snapshot, None).await)
    }

    /// [`Store::sync_browser_tabs`] with its events in the same transaction
    /// ([`TxEvents`]).
    ///
    /// # Errors
    ///
    /// As [`Store::sync_browser_tabs`], and the error of building or
    /// appending the events.
    pub async fn sync_browser_tabs_with_events(
        &self,
        host: &ClientId,
        snapshot: Vec<BrowserTabInput>,
        events: TxEvents<'_, BrowserTabSyncResult>,
    ) -> Result<BrowserTabSyncResult> {
        dispatch!(self, backend => backend.sync_browser_tabs(host, snapshot, Some(&events)).await)
    }
}

impl crate::SqliteStore {
    pub async fn list_browser_tabs(&self, id: &WorkspaceId) -> Result<Vec<BrowserTab>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {COLUMNS} FROM browser_tab \
             WHERE workspace_id = ? AND closed_at IS NULL ORDER BY created_at, tab_id"
        )))
        .bind(&id.0)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list browser tabs failed: {e}")))?;
        rows.iter()
            .map(|r| map_row(r, &self.browser_tab_displayed).map(|s| s.tab))
            .collect()
    }

    pub async fn list_browser_tabs_by_host(&self, host: &ClientId) -> Result<Vec<BrowserTab>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {COLUMNS} FROM browser_tab \
             WHERE host_client_id = ? AND closed_at IS NULL ORDER BY created_at, tab_id"
        )))
        .bind(&host.0)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list browser tabs by host failed: {e}")))?;
        rows.iter()
            .map(|r| map_row(r, &self.browser_tab_displayed).map(|s| s.tab))
            .collect()
    }

    pub async fn get_browser_tab(&self, tab_id: &str) -> Result<Option<BrowserTab>> {
        Ok(self
            .get_stored_tab(tab_id)
            .await?
            .filter(|s| !s.closed)
            .map(|s| s.tab))
    }

    async fn get_stored_tab(&self, tab_id: &str) -> Result<Option<StoredTab>> {
        let mut conn = self
            .read_pool()
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("get browser tab acquire failed: {e}")))?;
        fetch_stored(&mut conn, tab_id, &self.browser_tab_displayed).await
    }

    pub async fn upsert_browser_tab(
        &self,
        host: &ClientId,
        input: BrowserTabInput,
        events: Option<&TxEvents<'_, BrowserTabUpsertOutcome>>,
    ) -> Result<BrowserTabUpsertOutcome> {
        let pool = self.write_pool().clone();
        let displayed = self.browser_tab_displayed.clone();
        crate::with_write_txn_retry(|| {
            let input = input.clone();
            let pool = pool.clone();
            let displayed = displayed.clone();
            async move {
                let mut tx = SqliteEventTx::begin_on(&pool).await?;
                let body = async {
                    Ok(
                        match fetch_stored(tx.conn(), &input.tab_id, &displayed).await? {
                            None => {
                                let tab = new_tab(host, input);
                                write_tab(tx.conn(), &tab).await?;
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
                                    write_tab(tx.conn(), &updated).await?;
                                    BrowserTabUpsertOutcome::Updated {
                                        tab: updated,
                                        changes: serde_json::Value::Object(changes),
                                    }
                                }
                            }
                        },
                    )
                }
                .await;
                let local = displayed.after_upsert(body.as_ref().ok());
                tx.commit_with_events(body, events, local).await
            }
        })
        .await
    }

    pub async fn remove_browser_tab(
        &self,
        host: &ClientId,
        tab_id: &str,
        events: Option<&TxEvents<'_, Option<BrowserTab>>>,
    ) -> Result<Option<BrowserTab>> {
        let pool = self.write_pool().clone();
        let displayed = self.browser_tab_displayed.clone();
        crate::with_write_txn_retry(|| {
            let pool = pool.clone();
            let displayed = displayed.clone();
            async move {
                let mut tx = SqliteEventTx::begin_on(&pool).await?;
                let body = async {
                    let Some(stored) = fetch_stored(tx.conn(), tab_id, &displayed).await? else {
                        return Ok(None);
                    };
                    reject_foreign_host(&stored.tab, host)?;
                    delete_row(tx.conn(), tab_id).await?;
                    Ok((!stored.closed).then_some(stored.tab))
                }
                .await;
                let local = displayed.forgetting(vec![tab_id.to_owned()]);
                tx.commit_with_events(body, events, local).await
            }
        })
        .await
    }

    pub async fn close_browser_tab(
        &self,
        tab_id: &str,
        events: Option<&TxEvents<'_, Option<BrowserTab>>>,
    ) -> Result<Option<BrowserTab>> {
        let pool = self.write_pool().clone();
        let displayed = self.browser_tab_displayed.clone();
        crate::with_write_txn_retry(|| {
            let pool = pool.clone();
            let displayed = displayed.clone();
            async move {
                let mut tx = SqliteEventTx::begin_on(&pool).await?;
                let body = async {
                    let Some(StoredTab { tab, closed: false }) =
                        fetch_stored(tx.conn(), tab_id, &displayed).await?
                    else {
                        return Ok(None);
                    };
                    sqlx::query("UPDATE browser_tab SET closed_at = ? WHERE tab_id = ?")
                        .bind(now_iso())
                        .bind(tab_id)
                        .execute(tx.conn())
                        .await
                        .map_err(|e| Error::Internal(format!("close browser tab failed: {e}")))?;
                    Ok(Some(tab))
                }
                .await;
                let closed = matches!(body, Ok(Some(_)));
                let local = displayed.forgetting(if closed {
                    vec![tab_id.to_owned()]
                } else {
                    Vec::new()
                });
                tx.commit_with_events(body, events, local).await
            }
        })
        .await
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
        let pool = self.write_pool().clone();
        let displayed = self.browser_tab_displayed.clone();
        crate::with_write_txn_retry(|| {
            let pool = pool.clone();
            let displayed = displayed.clone();
            let owner_agent_id = owner_agent_id.cloned();
            async move {
                let mut tx = SqliteEventTx::begin_on(&pool).await?;
                let body = async {
                    let Some(StoredTab { tab, closed: false }) =
                        fetch_stored(tx.conn(), tab_id, &displayed).await?
                    else {
                        return Ok(None);
                    };
                    if let Some(expected) = expected_pin {
                        let pin: Option<Option<String>> = sqlx::query_scalar(
                            "SELECT browser_client_id FROM workspace WHERE id = ?",
                        )
                        .bind(&tab.workspace_id.0)
                        .fetch_optional(tx.conn())
                        .await
                        .map_err(|e| {
                            Error::Internal(format!("read browser client pin failed: {e}"))
                        })?;
                        refuse_moved_pin(pin.flatten().as_deref(), expected)?;
                    }
                    let Some((updated, changes)) = reassigned(tab, new_host, owner_agent_id)?
                    else {
                        return Ok(None);
                    };
                    rehome_tab(tx.conn(), &updated).await?;
                    Ok(Some((updated, changes)))
                }
                .await;
                let local =
                    displayed.forgetting(moved_hosts(body.as_ref().ok().and_then(Option::as_ref)));
                tx.commit_with_events(body, events, local).await
            }
        })
        .await
    }

    pub async fn reassign_claimed_browser_tabs(
        &self,
        id: &WorkspaceId,
        new_host: &ClientId,
        require_pin: bool,
        events: Option<&TxEvents<'_, Vec<(BrowserTab, serde_json::Value)>>>,
    ) -> Result<Vec<(BrowserTab, serde_json::Value)>> {
        let pool = self.write_pool().clone();
        let displayed = self.browser_tab_displayed.clone();
        crate::with_write_txn_retry(|| {
            let pool = pool.clone();
            let displayed = displayed.clone();
            async move {
                let mut tx = SqliteEventTx::begin_on(&pool).await?;
                let body = async {
                    if require_pin {
                        let pin: Option<Option<String>> =
                            sqlx::query_scalar("SELECT browser_client_id FROM workspace WHERE id = ?")
                                .bind(&id.0)
                                .fetch_optional(tx.conn())
                                .await
                                .map_err(|e| {
                                    Error::Internal(format!("read browser client pin failed: {e}"))
                                })?;
                        if pin.flatten().as_deref() != Some(new_host.as_str()) {
                            return Ok(Vec::new());
                        }
                    }
                    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
                        "SELECT {COLUMNS} FROM browser_tab \
                         WHERE workspace_id = ? AND closed_at IS NULL \
                         AND owner_agent_id IS NOT NULL AND navigation_only = 0 AND host_client_id <> ? \
                         ORDER BY created_at, tab_id"
                    )))
                    .bind(&id.0)
                    .bind(&new_host.0)
                    .fetch_all(tx.conn())
                    .await
                    .map_err(|e| Error::Internal(format!("list claimed browser tabs failed: {e}")))?;
                    rehome_rows(tx.conn(), &rows, new_host, &displayed).await
                }
                .await;
                let local = displayed.forgetting(body.as_deref().map(moved_ids).unwrap_or_default());
                tx.commit_with_events(body, events, local).await
            }
        })
        .await
    }

    pub async fn reassign_browser_tabs_from_hosts(
        &self,
        new_host: &ClientId,
        old_hosts: &[ClientId],
        still_movable: &(dyn Fn(&ClientId) -> bool + Send + Sync),
        events: Option<&TxEvents<'_, Vec<(BrowserTab, serde_json::Value)>>>,
    ) -> Result<Vec<(BrowserTab, serde_json::Value)>> {
        let old_hosts: Vec<ClientId> = old_hosts.to_vec();
        if old_hosts.is_empty() {
            return Ok(Vec::new());
        }
        let pool = self.write_pool().clone();
        let displayed = self.browser_tab_displayed.clone();
        crate::with_write_txn_retry(|| {
            let pool = pool.clone();
            let displayed = displayed.clone();
            let old_hosts = old_hosts.clone();
            async move {
                let mut tx = SqliteEventTx::begin_on(&pool).await?;
                let body = async {
                    let old_hosts: Vec<ClientId> =
                        old_hosts.into_iter().filter(|h| still_movable(h)).collect();
                    if old_hosts.is_empty() {
                        return Ok(Vec::new());
                    }
                    let placeholders = vec!["?"; old_hosts.len()].join(", ");
                    let sql = format!(
                        "SELECT {COLUMNS} FROM browser_tab \
                         WHERE closed_at IS NULL AND navigation_only = 0 AND host_client_id IN ({placeholders}) \
                         ORDER BY created_at, tab_id"
                    );
                    let mut query =
                        sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
                    for host in &old_hosts {
                        query = query.bind(&host.0);
                    }
                    let rows = query.fetch_all(tx.conn()).await.map_err(|e| {
                        Error::Internal(format!("list superseded browser tabs failed: {e}"))
                    })?;
                    rehome_rows(tx.conn(), &rows, new_host, &displayed).await
                }
                .await;
                let local = displayed.forgetting(body.as_deref().map(moved_ids).unwrap_or_default());
                tx.commit_with_events(body, events, local).await
            }
        })
        .await
    }

    pub async fn sync_browser_tabs(
        &self,
        host: &ClientId,
        snapshot: Vec<BrowserTabInput>,
        events: Option<&TxEvents<'_, BrowserTabSyncResult>>,
    ) -> Result<BrowserTabSyncResult> {
        let pool = self.write_pool().clone();
        let displayed = self.browser_tab_displayed.clone();
        crate::with_write_txn_retry(|| {
            let snapshot = snapshot.clone();
            let pool = pool.clone();
            let displayed = displayed.clone();
            async move {
                let mut tx = SqliteEventTx::begin_on(&pool).await?;
                let body = async {
                    let mut result = BrowserTabSyncResult::default();
                    let mut seen: HashSet<String> = HashSet::new();
                    let mut purged: Vec<String> = Vec::new();
                    for input in snapshot {
                        if !seen.insert(input.tab_id.clone()) {
                            continue;
                        }
                        match fetch_stored(tx.conn(), &input.tab_id, &displayed).await? {
                            None => {
                                let tab = new_tab(host, input);
                                write_tab(tx.conn(), &tab).await?;
                                result.opened.push(tab);
                            }
                            Some(StoredTab { tab, closed: false })
                                if tab.host_client_id == *host =>
                            {
                                reject_workspace_move(&tab, &input)?;
                                let changes = tab.changes_from(&input);
                                if changes.is_empty() {
                                    continue;
                                }
                                let mut updated = tab;
                                updated.apply_input(input);
                                updated.updated_at = now_iso();
                                write_tab(tx.conn(), &updated).await?;
                                result
                                    .updated
                                    .push((updated, serde_json::Value::Object(changes)));
                            }
                            Some(StoredTab { tab, .. }) => result.drop.push(tab.tab_id),
                        }
                    }
                    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
                        "SELECT {COLUMNS} FROM browser_tab WHERE host_client_id = ? \
                         ORDER BY created_at, tab_id"
                    )))
                    .bind(&host.0)
                    .fetch_all(tx.conn())
                    .await
                    .map_err(|e| {
                        Error::Internal(format!("list browser tabs by host failed: {e}"))
                    })?;
                    for row in &rows {
                        let stored = map_row(row, &displayed)?;
                        if seen.contains(&stored.tab.tab_id) {
                            continue;
                        }
                        delete_row(tx.conn(), &stored.tab.tab_id).await?;
                        purged.push(stored.tab.tab_id.clone());
                        if !stored.closed {
                            result.closed.push(stored.tab);
                        }
                    }
                    Ok((result, purged))
                }
                .await;
                let local = displayed.after_sync(body.as_ref().ok());
                tx.commit_with_events(body.map(|(result, _)| result), events, local)
                    .await
            }
        })
        .await
    }
}

/// The re-homed row and its `changes` for a claim moving `tab` to
/// `new_host` (owned by `owner_agent_id` when given), or `None` when
/// nothing differs. A host change clears `displayed` (`changes.displayed:
/// null` when it was set).
///
/// # Errors
///
/// `Error::InvalidParams` for a native tab asked to change host.
pub(crate) fn reassigned(
    tab: BrowserTab,
    new_host: &ClientId,
    owner_agent_id: Option<AgentId>,
) -> Result<Option<(BrowserTab, serde_json::Value)>> {
    let mut changes = serde_json::Map::new();
    let host_changes = tab.host_client_id != *new_host;
    if tab.navigation_only && host_changes {
        return Err(Error::InvalidParams(
            "native browser tabs cannot move between clients".into(),
        ));
    }
    if host_changes {
        changes.insert(
            "hostClientId".to_string(),
            serde_json::Value::String(new_host.0.clone()),
        );
        if tab.displayed.is_some() {
            changes.insert("displayed".to_string(), serde_json::Value::Null);
        }
    }
    if owner_agent_id.is_some() && tab.owner_agent_id != owner_agent_id {
        changes.insert(
            "ownerAgentId".to_string(),
            serde_json::json!(owner_agent_id),
        );
    }
    if changes.is_empty() {
        return Ok(None);
    }
    let mut updated = tab;
    updated.host_client_id = new_host.clone();
    if host_changes {
        updated.displayed = None;
    }
    if owner_agent_id.is_some() {
        updated.owner_agent_id = owner_agent_id;
    }
    updated.updated_at = now_iso();
    Ok(Some((updated, serde_json::Value::Object(changes))))
}

/// `Error::Conflict` when the stored pin is not the one a claim chose its
/// host by.
pub(crate) fn refuse_moved_pin(stored: Option<&str>, expected: Option<&ClientId>) -> Result<()> {
    if stored == expected.map(ClientId::as_str) {
        return Ok(());
    }
    Err(Error::Conflict {
        current: serde_json::json!({ "browserClientId": stored }),
    })
}

/// The ids whose `displayed` fact a claim's re-home clears: the tab's, when
/// its host changed.
pub(crate) fn moved_hosts(moved: Option<&(BrowserTab, serde_json::Value)>) -> Vec<String> {
    match moved {
        Some((tab, changes)) if changes.get("hostClientId").is_some() => {
            vec![tab.tab_id.clone()]
        }
        _ => Vec::new(),
    }
}

/// The ids of the rows a multi-row re-home moved.
pub(crate) fn moved_ids(moved: &[(BrowserTab, serde_json::Value)]) -> Vec<String> {
    moved.iter().map(|(t, _)| t.tab_id.clone()).collect()
}

async fn fetch_stored(
    conn: &mut SqliteConnection,
    tab_id: &str,
    displayed: &DisplayedOverlay,
) -> Result<Option<StoredTab>> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM browser_tab WHERE tab_id = ?"
    )))
    .bind(tab_id)
    .fetch_optional(conn)
    .await
    .map_err(|e| Error::Internal(format!("get browser tab failed: {e}")))?;
    row.as_ref().map(|r| map_row(r, displayed)).transpose()
}

/// Insert a new row or refresh the host-reported fields of an open row.
/// Never re-homes (`host_client_id`), re-dates (`created_at`) or revives
/// (`closed_at`) an existing row — callers have already established the
/// row is theirs and open.
async fn write_tab(conn: &mut SqliteConnection, tab: &BrowserTab) -> Result<()> {
    sqlx::query(
        "INSERT INTO browser_tab (tab_id, workspace_id, host_client_id, url, requested_url, \
         title, owner_agent_id, owner_agent_name, visibility, emulated_width, \
         emulated_height, created_at, updated_at, navigation_only, closed_at) \
         VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL) \
         ON CONFLICT(tab_id) DO UPDATE SET \
         workspace_id = excluded.workspace_id, \
         url = excluded.url, requested_url = excluded.requested_url, title = excluded.title, \
         owner_agent_id = excluded.owner_agent_id, \
         owner_agent_name = excluded.owner_agent_name, visibility = excluded.visibility, \
         emulated_width = excluded.emulated_width, \
         emulated_height = excluded.emulated_height, updated_at = excluded.updated_at, \
         navigation_only = MAX(browser_tab.navigation_only, excluded.navigation_only)",
    )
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
    .bind(tab.navigation_only)
    .execute(conn)
    .await
    .map_err(|e| Error::Internal(format!("write browser tab failed: {e}")))?;
    Ok(())
}

/// The one write allowed to move an open row to another host: the daemon-
/// initiated claim / driving-client / superseded-host migration (`reassign_*` above). Only the
/// host, the owner and `updated_at` change; everything else stays as the
/// previous host last reported it.
async fn rehome_tab(conn: &mut SqliteConnection, tab: &BrowserTab) -> Result<()> {
    sqlx::query(
        "UPDATE browser_tab SET host_client_id = ?, owner_agent_id = ?, updated_at = ? \
         WHERE tab_id = ? AND closed_at IS NULL",
    )
    .bind(&tab.host_client_id.0)
    .bind(tab.owner_agent_id.as_ref().map(|a| a.0.as_str()))
    .bind(&tab.updated_at)
    .bind(&tab.tab_id)
    .execute(conn)
    .await
    .map_err(|e| Error::Internal(format!("rehome browser tab failed: {e}")))?;
    Ok(())
}

/// Move every selected open row to `new_host` within `tx` (the shared body of
/// the daemon-side migrations): each moved row with its `changes` —
/// `{ hostClientId }`, plus `displayed: null` when the previous host had
/// reported the layout fact, which the move clears. The caller commits, then
/// drops the moved ids from the `displayed` overlay.
async fn rehome_rows(
    tx: &mut SqliteConnection,
    rows: &[SqliteRow],
    new_host: &ClientId,
    displayed: &DisplayedOverlay,
) -> Result<Vec<(BrowserTab, serde_json::Value)>> {
    let mut moved = Vec::with_capacity(rows.len());
    let now = now_iso();
    for row in rows {
        let mut tab = map_row(row, displayed)?.tab;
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
        rehome_tab(tx, &tab).await?;
        moved.push((tab, serde_json::Value::Object(changes)));
    }
    Ok(moved)
}

async fn delete_row(conn: &mut SqliteConnection, tab_id: &str) -> Result<()> {
    sqlx::query("DELETE FROM browser_tab WHERE tab_id = ?")
        .bind(tab_id)
        .execute(conn)
        .await
        .map_err(|e| Error::Internal(format!("delete browser tab failed: {e}")))?;
    Ok(())
}

pub(crate) fn reject_foreign_host(tab: &BrowserTab, host: &ClientId) -> Result<()> {
    if tab.host_client_id == *host {
        return Ok(());
    }
    Err(Error::InvalidParams(format!(
        "browser tab {} is hosted by client {}",
        tab.tab_id, tab.host_client_id
    )))
}

/// A `tabId` is bound to the workspace that created it: `browser:tab-*`
/// events are workspace-scoped, so a row silently changing `workspaceId`
/// would leave the old workspace's subscribers with a ghost tab. A report
/// naming another workspace is rejected as invalid params (in a sync, the
/// whole snapshot is rolled back) and the row stays untouched.
pub(crate) fn reject_workspace_move(tab: &BrowserTab, input: &BrowserTabInput) -> Result<()> {
    if tab.workspace_id == input.workspace_id {
        return Ok(());
    }
    Err(Error::InvalidParams(format!(
        "browser tab {} belongs to workspace {}; tabs do not move between workspaces",
        tab.tab_id, tab.workspace_id
    )))
}

pub(crate) fn reject_tombstone(stored: &StoredTab) -> Result<()> {
    if !stored.closed {
        return Ok(());
    }
    Err(Error::InvalidParams(format!(
        "browser tab {} was closed by the daemon; drop it (browser.syncTabs reports it in drop)",
        stored.tab.tab_id
    )))
}

pub(crate) fn new_tab(host: &ClientId, input: BrowserTabInput) -> BrowserTab {
    let now = now_iso();
    let BrowserTabInput {
        navigation_only,
        tab_id,
        workspace_id,
        url,
        requested_url,
        title,
        owner_agent_id,
        owner_agent_name,
        visibility,
        emulated_size,
        displayed,
    } = input;
    BrowserTab {
        navigation_only,
        tab_id,
        workspace_id,
        host_client_id: host.clone(),
        url,
        requested_url,
        title,
        owner_agent_id,
        owner_agent_name,
        visibility,
        emulated_size,
        displayed,
        created_at: now.clone(),
        updated_at: now,
    }
}

/// Materialize a row, merging in the process-local `displayed` overlay.
fn map_row(r: &SqliteRow, displayed: &DisplayedOverlay) -> Result<StoredTab> {
    let width: Option<i64> = r.get("emulated_width");
    let height: Option<i64> = r.get("emulated_height");
    let emulated_size = match (width, height) {
        (Some(w), Some(h)) => Some(BrowserTabSize {
            width: u32::try_from(w)
                .map_err(|e| Error::Internal(format!("browser tab width out of range: {e}")))?,
            height: u32::try_from(h)
                .map_err(|e| Error::Internal(format!("browser tab height out of range: {e}")))?,
        }),
        _ => None,
    };
    let visibility: String = r.get("visibility");
    let closed_at: Option<String> = r.get("closed_at");
    let tab_id: String = r.get("tab_id");
    Ok(StoredTab {
        tab: BrowserTab {
            navigation_only: r.get("navigation_only"),
            displayed: displayed.get(&tab_id),
            tab_id,
            workspace_id: WorkspaceId(r.get("workspace_id")),
            host_client_id: ClientId(r.get("host_client_id")),
            url: r.get("url"),
            requested_url: r.get("requested_url"),
            title: r.get("title"),
            owner_agent_id: r.get::<Option<String>, _>("owner_agent_id").map(AgentId),
            owner_agent_name: r.get("owner_agent_name"),
            visibility: BrowserTabVisibility::parse(&visibility),
            emulated_size,
            created_at: r.get("created_at"),
            updated_at: r.get("updated_at"),
        },
        closed: closed_at.is_some(),
    })
}

#[cfg(test)]
mod tests;
